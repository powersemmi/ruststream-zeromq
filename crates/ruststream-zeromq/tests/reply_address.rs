//! The address of an answer: it reaches the requester that asked, or the publish fails.

use std::pin::pin;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use omq_tokio::{Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::{
    Broker, ConnectedBroker, FromFramework, IncomingMessage, OutgoingMessage, PendingResponse,
    PublishPolicy, Publisher, Requester, Subscribe, Subscriber,
};
use ruststream_zeromq::envelope::{Envelope, Frames, NoOp};
use ruststream_zeromq::rpc::prelude::*;
use ruststream_zeromq::{
    ConnectedZmqRpc, ZmqError, ZmqPendingResponse, ZmqRequest, ZmqRequester, ZmqRpcPublisher,
    ZmqRpcSubscriber,
};
use tokio::time::timeout;

/// A guard against a hang, never a synchronisation point.
const GUARD: Duration = Duration::from_secs(10);

/// The words of a refusal of an answer that another responder socket has to carry.
const OTHER_SOCKET: &str = "the request came through another responder socket";

async fn responder<Env: Envelope>(envelope: Env) -> (ConnectedZmqRpc<Env>, ZmqRpcSubscriber<Env>) {
    let connected = ZmqRpc::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .envelope(envelope)
        .connect()
        .await
        .expect("connects");
    let subscriber = connected.subscribe("echo").await.expect("subscribes");
    (connected, subscriber)
}

/// A requester of a broker of its own that dials the responder of `connected`.
async fn requester<Env: Envelope>(
    connected: &ConnectedZmqRpc<Env>,
    envelope: Env,
) -> (ConnectedZmqRpc<Env>, ZmqRequester<Env>) {
    let address = connected.bound_address().expect("bound");
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address))
        .envelope(envelope)
        .connect()
        .await
        .expect("connects");
    let requester = Request::default()
        .timeout(GUARD)
        .pair(&asking)
        .await
        .expect("pairs");
    (asking, requester)
}

async fn ask<Env: Envelope>(requester: &ZmqRequester<Env>, body: &[u8]) -> ZmqPendingResponse<Env> {
    requester
        .send_request(
            OutgoingMessage::new("echo", body),
            None,
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("sent")
}

async fn next<Env: Envelope>(subscriber: &mut ZmqRpcSubscriber<Env>) -> ZmqRequest<Env> {
    timeout(GUARD, pin!(subscriber.stream()).next())
        .await
        .expect("a request arrives")
        .expect("the stream is open")
        .expect("the request is ok")
}

/// Answers at `to` what `request` is matched on.
async fn answer<Env: Envelope>(
    publisher: &ZmqRpcPublisher<Env>,
    request: &ZmqRequest<Env>,
    to: &str,
    body: &[u8],
) -> Result<(), String> {
    let mut headers = HeaderMap::new();
    if let Some(correlation) = request.headers().correlation_id() {
        headers.insert("correlation-id", correlation.to_owned());
    }
    let message = OutgoingMessage::new(to, body).with_headers(headers);
    match publisher.publish(message, None).await {
        Ok(()) => Ok(()),
        Err(failed) => {
            let refused = failed.error().to_string();
            assert!(matches!(failed.error(), ZmqError::Send { .. }), "{refused}");
            let back = failed.into_message().expect("the message is handed back");
            assert_eq!(back.payload(), body);
            Err(refused)
        }
    }
}

fn reply_to<Env: Envelope>(request: &ZmqRequest<Env>) -> String {
    request.headers().reply_to().expect("addressed").to_owned()
}

fn assert_refused(answered: Result<(), String>) {
    let refused = answered.expect_err("another socket read the request");
    assert!(refused.contains(OTHER_SOCKET), "{refused}");
}

/// A handler of a closed subscription answers after the next one is open, whose first requester
/// the ROUTER numbers as the first one's was.
async fn a_late_answer_reaches_nobody_else<Env: Envelope>(envelope: Env) {
    let (connected, mut first) = responder(envelope.clone()).await;
    let publisher = connected.publisher();
    let (_asking_a, a) = requester(&connected, envelope.clone()).await;
    let pending_a = ask(&a, b"a").await;
    let from_a = next(&mut first).await;
    drop(first);

    let mut second = connected.subscribe("echo").await.expect("opens again");
    let (_asking_b, b) = requester(&connected, envelope).await;
    let pending_b = ask(&b, b"b").await;
    let from_b = next(&mut second).await;

    assert_refused(answer(&publisher, &from_a, &reply_to(&from_a), b"for a").await);
    answer(&publisher, &from_b, &reply_to(&from_b), b"for b")
        .await
        .expect("the answer for b leaves");

    let got = pending_b.wait().await.expect("b is answered");
    assert_eq!(got.payload(), b"for b");
    drop(pending_a);
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_is_refused_with_frames() {
    a_late_answer_reaches_nobody_else(Frames).await;
}

/// Without headers there is no correlation id to tell an answer apart, so a stranger would take
/// it as its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_is_refused_with_no_op() {
    a_late_answer_reaches_nobody_else(NoOp).await;
}

/// The retry of a request, read from a queue, may be answered by another replica of the service
/// or by the one that took its place after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_through_another_responder_is_refused() {
    let (one, mut first) = responder(NoOp).await;
    let (two, mut second) = responder(NoOp).await;
    let (_asking_a, a) = requester(&one, NoOp).await;
    let (_asking_b, b) = requester(&two, NoOp).await;
    let _pending_a = ask(&a, b"a").await;
    let from_a = next(&mut first).await;
    let pending_b = ask(&b, b"b").await;
    let from_b = next(&mut second).await;

    assert_refused(answer(&two.publisher(), &from_a, &reply_to(&from_a), b"for a").await);
    answer(&two.publisher(), &from_b, &reply_to(&from_b), b"for b")
        .await
        .expect("the answer for b leaves");
    assert_eq!(
        pending_b.wait().await.expect("answered").payload(),
        b"for b"
    );

    // The restart: the responder that read the request is gone.
    drop(first);
    one.shutdown().await.expect("shuts down");
    let (restarted, mut third) = responder(NoOp).await;
    let (_asking_c, c) = requester(&restarted, NoOp).await;
    let pending_c = ask(&c, b"c").await;
    let from_c = next(&mut third).await;
    assert_refused(
        answer(
            &restarted.publisher(),
            &from_a,
            &reply_to(&from_a),
            b"for a",
        )
        .await,
    );
    answer(
        &restarted.publisher(),
        &from_c,
        &reply_to(&from_c),
        b"for c",
    )
    .await
    .expect("the answer for c leaves");
    assert_eq!(
        pending_c.wait().await.expect("answered").payload(),
        b"for c"
    );
}

/// An address an earlier version of the crate wrote carries no number, and may have lain in a
/// queue since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_without_a_number_is_refused() {
    let (connected, mut subscriber) = responder(NoOp).await;
    let (_asking, asking) = requester(&connected, NoOp).await;
    let _pending = ask(&asking, b"ask").await;
    let request = next(&mut subscriber).await;

    let bare = "zmq-reply:000000000000000000";
    assert_refused(answer(&connected.publisher(), &request, bare, b"for whom").await);
}

/// A raw DEALER that greets with `identity` and dials the responder of `connected`.
async fn named(connected: &ConnectedZmqRpc<NoOp>, identity: &'static [u8]) -> Socket {
    let options = Options::default().identity(Bytes::from_static(identity));
    let dealer = Zmq::current().socket(SocketType::Dealer, options);
    dealer
        .connect(connected.bound_address().expect("bound").as_str())
        .await
        .expect("connects");
    dealer
}

/// A requester that named its connection is the same requester on every ROUTER, so an answer
/// follows it to the next one. Its name may look like an address with a number.
async fn a_named_requester_keeps_its_answer(identity: &'static [u8]) {
    let (connected, mut first) = responder(NoOp).await;
    let before = named(&connected, identity).await;
    before.send(Message::from("ask")).await.expect("sent");
    let request = next(&mut first).await;
    drop(first);
    drop(before);

    let mut second = connected.subscribe("echo").await.expect("opens again");
    let after = named(&connected, identity).await;
    after.send(Message::from("again")).await.expect("sent");
    let _again = next(&mut second).await;

    answer(
        &connected.publisher(),
        &request,
        &reply_to(&request),
        b"late",
    )
    .await
    .expect("the answer leaves");
    let got = timeout(GUARD, after.recv())
        .await
        .expect("an answer arrives")
        .expect("receives");
    assert_eq!(got.part_slice(0), Some(&b"late"[..]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_named_requester_gets_the_late_answer() {
    a_named_requester_keeps_its_answer(b"billing").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_shaped_like_a_numbered_address_is_still_a_name() {
    a_named_requester_keeps_its_answer(b"0123456789abcdef.000000000000000000").await;
}

/// Two responders of one broker dial the same DEALER, which hands them its requests in turn. Each
/// answer goes through the ROUTER that read its request, also once that responder has closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responders_that_dial_one_peer_each_answer_it() {
    let dealer = Zmq::current().socket(SocketType::Dealer, Options::default());
    let address = dealer.bind("tcp://127.0.0.1:0").await.expect("binds");
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address.to_string()))
        .envelope(NoOp)
        .connect()
        .await
        .expect("connects");
    let mut first = connected.subscribe("first").await.expect("subscribes");
    let mut second = connected.subscribe("second").await.expect("subscribes");
    dealer
        .wait_connected(2, GUARD)
        .await
        .expect("both have dialed");
    for _ in 0..2 {
        dealer.send(Message::from("ask")).await.expect("sent");
    }
    let to_first = next(&mut first).await;
    let to_second = next(&mut second).await;
    drop(first);

    let publisher = connected.publisher();
    for (request, body) in [(&to_first, b"from first"), (&to_second, b"from other")] {
        answer(&publisher, request, &reply_to(request), body)
            .await
            .expect("the answer leaves");
        let got = timeout(GUARD, dealer.recv())
            .await
            .expect("an answer arrives")
            .expect("receives");
        assert_eq!(got.part_slice(0), Some(&body[..]));
    }
}
