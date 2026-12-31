//! The address of an answer: it reaches the requester that asked, or the publish fails.

use std::pin::pin;
use std::sync::{Arc, Barrier};
use std::thread;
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

/// An address of a numbered requester that carries no ROUTER number names no socket, and every
/// ROUTER may have given that identity out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_address_without_a_number_is_refused() {
    let (connected, mut subscriber) = responder(NoOp).await;
    let (_asking, asking) = requester(&connected, NoOp).await;
    let _pending = ask(&asking, b"ask").await;
    let request = next(&mut subscriber).await;

    let bare = "zmq-reply:0000000001";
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

/// How long a ROUTER is watched to stay connected: a negative check, not a synchronisation.
const STAYS: Duration = Duration::from_millis(500);

/// The large answer of [`what_a_closed_responder_took_arrives`].
const LARGE: usize = 8 * 1024 * 1024;

/// Two responders of one broker that dial a DEALER, which hands them its requests in turn.
struct Dialed {
    dealer: Socket,
    connected: ConnectedZmqRpc<NoOp>,
    first: ZmqRpcSubscriber<NoOp>,
    second: ZmqRpcSubscriber<NoOp>,
}

async fn dialed(options: Options) -> Dialed {
    let dealer = Zmq::current().socket(SocketType::Dealer, options);
    let address = dealer.bind("tcp://127.0.0.1:0").await.expect("binds");
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address.to_string()))
        .envelope(NoOp)
        .connect()
        .await
        .expect("connects");
    let first = connected.subscribe("first").await.expect("subscribes");
    let second = connected.subscribe("second").await.expect("subscribes");
    dealer
        .wait_connected(2, GUARD)
        .await
        .expect("both have dialed");
    Dialed {
        dealer,
        connected,
        first,
        second,
    }
}

async fn sent(dealer: &Socket, times: usize) {
    for _ in 0..times {
        dealer.send(Message::from("ask")).await.expect("sent");
    }
}

async fn got(dealer: &Socket) -> Message {
    timeout(GUARD, dealer.recv())
        .await
        .expect("an answer arrives")
        .expect("receives")
}

/// The connections the DEALER holds now.
async fn connections(dealer: &Socket) -> Vec<u64> {
    let held = dealer.connections().await.expect("open");
    held.iter().map(|peer| peer.connection_id).collect()
}

/// Waits until `peers` ROUTERs are connected to the DEALER.
async fn connected_to(dealer: &Socket, peers: usize) {
    until_connections(
        dealer,
        |held| held.len() == peers,
        "as many ROUTERs as expected",
    )
    .await;
}

async fn until_connections(
    dealer: &Socket,
    met: impl Fn(&[u64]) -> bool + Send + Sync,
    what: &str,
) {
    timeout(GUARD, async {
        loop {
            let seen = dealer.connections_generation();
            if met(&connections(dealer).await) {
                return;
            }
            dealer.connections_changed(seen).await.expect("open");
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

async fn answered(
    publisher: &ZmqRpcPublisher<NoOp>,
    request: &ZmqRequest<NoOp>,
    body: &[u8],
) -> Result<(), String> {
    answer(publisher, request, &reply_to(request), body).await
}

/// Each answer goes through the ROUTER that read its request. A responder that closes beside an
/// open one takes its ROUTER with it, so its late answer is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responders_that_dial_one_peer_each_answer_it() {
    let Dialed {
        dealer,
        connected,
        mut first,
        mut second,
    } = dialed(Options::default()).await;
    sent(&dealer, 2).await;
    let to_first = next(&mut first).await;
    let to_second = next(&mut second).await;
    let publisher = connected.publisher();
    answered(&publisher, &to_first, b"from first")
        .await
        .expect("the answer leaves");
    assert_eq!(got(&dealer).await.part_slice(0), Some(&b"from first"[..]));

    drop(first);
    connected_to(&dealer, 1).await;
    assert_refused(answered(&publisher, &to_first, b"late").await);
    answered(&publisher, &to_second, b"from other")
        .await
        .expect("the answer leaves");
    assert_eq!(got(&dealer).await.part_slice(0), Some(&b"from other"[..]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_closed_responder_takes_no_more_requests() {
    let Dialed {
        dealer,
        connected,
        first,
        mut second,
    } = dialed(Options::default()).await;
    drop(first);
    connected_to(&dealer, 1).await;

    let publisher = connected.publisher();
    sent(&dealer, 10).await;
    for _ in 0..10 {
        let request = next(&mut second).await;
        answered(&publisher, &request, b"answer")
            .await
            .expect("the answer leaves");
    }
    for _ in 0..10 {
        got(&dealer).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_closed_responder_took_arrives() {
    // Room for one answer, so the rest are still on the ROUTER when its subscription goes.
    let Dialed {
        dealer,
        connected,
        mut first,
        second,
    } = dialed(Options::default().recv_hwm(1)).await;
    sent(&dealer, 2).await;
    let request = next(&mut first).await;
    let publisher = connected.publisher();
    for _ in 0..500 {
        answered(&publisher, &request, b"small")
            .await
            .expect("taken");
    }
    answered(&publisher, &request, &vec![7; LARGE])
        .await
        .expect("taken");
    drop(first);

    for _ in 0..500 {
        assert_eq!(got(&dealer).await.part_slice(0), Some(&b"small"[..]));
    }
    assert_eq!(
        got(&dealer).await.part_slice(0).map(<[u8]>::len),
        Some(LARGE)
    );
    connected_to(&dealer, 1).await;
    drop(second);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_responder_answers_late_until_another_opens() {
    let Dialed {
        dealer,
        connected,
        first,
        mut second,
    } = dialed(Options::default()).await;
    drop(first);
    connected_to(&dealer, 1).await;
    sent(&dealer, 2).await;
    let early = next(&mut second).await;
    let late = next(&mut second).await;
    drop(second);
    assert!(
        timeout(STAYS, connected_to(&dealer, 0)).await.is_err(),
        "the last ROUTER stays"
    );
    let publisher = connected.publisher();
    answered(&publisher, &early, b"late")
        .await
        .expect("the answer leaves");
    assert_eq!(got(&dealer).await.part_slice(0), Some(&b"late"[..]));

    let before = connections(&dealer).await;
    let mut third = connected.subscribe("third").await.expect("opens");
    assert_refused(answered(&publisher, &late, b"later").await);
    let replaced = |held: &[u64]| held.len() == 1 && held != before;
    until_connections(&dealer, replaced, "the third alone").await;
    sent(&dealer, 1).await;
    let request = next(&mut third).await;
    answered(&publisher, &request, b"new")
        .await
        .expect("the answer leaves");
    assert_eq!(got(&dealer).await.part_slice(0), Some(&b"new"[..]));
}

/// The first closed while the second was open, however soon the second followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_responders_the_one_closed_last_answers_late() {
    let Dialed {
        dealer,
        connected,
        mut first,
        mut second,
    } = dialed(Options::default()).await;
    sent(&dealer, 2).await;
    let to_first = next(&mut first).await;
    let to_second = next(&mut second).await;
    drop(first);
    drop(second);
    connected_to(&dealer, 1).await;

    let publisher = connected.publisher();
    assert_refused(answered(&publisher, &to_first, b"from first").await);
    answered(&publisher, &to_second, b"from other")
        .await
        .expect("the answer leaves");
    assert_eq!(got(&dealer).await.part_slice(0), Some(&b"from other"[..]));
}

/// Dropped at the same moment, on threads without a runtime: one ROUTER is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responders_dropped_at_once_leave_one_late_answer_path() {
    for _ in 0..20 {
        let Dialed {
            dealer,
            connected,
            mut first,
            mut second,
        } = dialed(Options::default()).await;
        sent(&dealer, 2).await;
        let requests = [next(&mut first).await, next(&mut second).await];
        let start = Arc::new(Barrier::new(2));
        let dropping = [first, second].map(|subscriber| {
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                drop(subscriber);
            })
        });
        for thread in dropping {
            thread.join().expect("dropped");
        }
        connected_to(&dealer, 1).await;

        let publisher = connected.publisher();
        let mut left = 0;
        for request in &requests {
            if answered(&publisher, request, b"late").await.is_ok() {
                left += 1;
            }
        }
        assert_eq!(left, 1);
        got(&dealer).await;
        connected.shutdown().await.expect("shuts down");
    }
}
