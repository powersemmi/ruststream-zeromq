//! Requests through `Requester`: what "not sent" means, how a wait ends, and who answers.

use std::net::TcpListener;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use futures::{Stream, StreamExt, future::join_all, poll};
use omq_tokio::{Context as Zmq, Message, Options, SocketType};
use ruststream::codec::JsonCodec;
use ruststream::runtime::{PublishExt, RequestError};
use ruststream::testing::{InProcess, TestApp, TestableBroker};
use ruststream::{
    Broker, ConnectedBroker, FromFramework, IncomingMessage, NoResponse, OutgoingMessage,
    PendingResponse, PublishPolicy, Publisher, Requester, Subscribe, Subscriber,
};
use ruststream_zeromq::envelope::{Envelope, Framed, Frames, NoOp};
use ruststream_zeromq::rpc::prelude::*;
use ruststream_zeromq::{
    ConnectedZmqRpc, EndpointRole, ZmqError, ZmqPendingResponse, ZmqQueue, ZmqRequest,
    ZmqRequester, ZmqRpcPublisher, ZmqRpcSubscriber,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

use crate::lost_copy::Warnings;

/// A guard against a hang, never a synchronisation point.
const GUARD: Duration = Duration::from_secs(10);

const LOOPBACK: &str = "tcp://127.0.0.1:0";

/// A time short enough to run out in a test where nothing answers.
const SHORT: Duration = Duration::from_millis(500);

#[derive(Debug, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "jobs")]
struct Job {
    n: u32,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Outgoing)]
#[outgoing(response = Answer)]
struct Ask {
    n: u32,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Outgoing)]
struct Answer {
    n: u32,
}

#[derive(OutSlot)]
#[publishes(Ask)]
struct Model;

/// An address with nobody at it: a port the system gave out and took back.
fn free_address() -> String {
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("a free port")
        .local_addr()
        .expect("its address")
        .port();
    format!("tcp://127.0.0.1:{port}")
}

async fn connect<Role: EndpointRole>(endpoint: ZmqEndpoint<Role>) -> ConnectedZmqRpc {
    ZmqRpc::new(endpoint).connect().await.expect("connects")
}

/// A requester of a broker of its own that dials `address`.
async fn requester(address: &str, wait: Duration) -> (ConnectedZmqRpc, ZmqRequester) {
    let connected = connect(ZmqEndpoint::connect(address)).await;
    let requester = Request::default()
        .timeout(wait)
        .pair(&connected)
        .await
        .expect("pairs");
    (connected, requester)
}

async fn send<Env: Envelope>(
    requester: &ZmqRequester<Env>,
    to: &str,
    body: &[u8],
) -> Result<ZmqPendingResponse<Env>, ZmqError> {
    requester
        .send_request(
            OutgoingMessage::new(to, body),
            None,
            None,
            FromFramework::__VALUE,
        )
        .await
}

async fn next(
    requests: &mut Pin<&mut (impl Stream<Item = Result<ZmqRequest, ZmqError>> + ?Sized)>,
) -> ZmqRequest {
    timeout(GUARD, requests.next())
        .await
        .expect("a request arrives")
        .expect("the stream is open")
        .expect("the request is ok")
}

async fn reply(publisher: &ZmqRpcPublisher, request: &ZmqRequest, correlation: &str, body: &[u8]) {
    let to = request.headers().reply_to().expect("addressed").to_owned();
    let mut headers = HeaderMap::new();
    headers.insert("correlation-id", correlation.to_owned());
    publisher
        .publish(OutgoingMessage::new(&to, body).with_headers(headers), None)
        .await
        .expect("the reply leaves");
}

fn correlation(request: &ZmqRequest) -> &str {
    request.headers().correlation_id().expect("stamped")
}

/// A responder binding `address`, its requests and the publisher answering them.
async fn responder(address: &str) -> (ConnectedZmqRpc, ZmqRpcSubscriber, ZmqRpcPublisher) {
    let connected = connect(ZmqEndpoint::bind(address)).await;
    let subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    (connected, subscriber, publisher)
}

/// The first request a responder that comes up at `address` now receives is the control one, so
/// nothing was left over for it.
async fn assert_nothing_was_left_for(address: &str) {
    let (_responder, mut subscriber, _publisher) = responder(address).await;
    let (_asking, asking) = requester(address, GUARD).await;
    let _pending = send(&asking, "echo", b"control").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    assert_eq!(next(&mut requests).await.payload(), b"control");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nobody_listening_is_not_sent_and_never_runs() {
    let address = free_address();
    let (_connected, asking) = requester(&address, SHORT).await;

    let asked = asking.message(&Ask { n: 1 }).to("echo").request().await;
    let refused = asked.map(drop).expect_err("nobody listens");
    assert!(
        matches!(&refused, RequestError::NotSent(error) if error.to_string().contains("timed out")),
        "{refused:?}"
    );

    assert_nothing_was_left_for(&address).await;
}

/// A peer that accepts the TCP connection and never completes the handshake has not got it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_never_completes_the_handshake_is_not_sent() {
    let mute = TcpListener::bind("127.0.0.1:0").expect("binds");
    let address = format!("tcp://{}", mute.local_addr().expect("its address"));
    let (_connected, asking) = requester(&address, SHORT).await;

    let error = send(&asking, "echo", b"ask").await.map(drop);
    assert!(matches!(error, Err(ZmqError::RequestTimeout)), "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_nobody_knows_is_not_sent() {
    let (_connected, asking) = requester("tcp://ruststream-zmq-nobody.invalid:5555", SHORT).await;

    let error = send(&asking, "echo", b"ask").await.map(drop);
    assert!(matches!(error, Err(ZmqError::RequestTimeout)), "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_that_comes_up_within_the_time_answers() {
    let address = free_address();
    let (_connected, asking) = requester(&address, GUARD).await;
    let asked = tokio::spawn(async move {
        asking
            .message(&Ask { n: 7 })
            .to("echo")
            .request()
            .response()
            .await
    });

    let (_responder, mut subscriber, publisher) = responder(&address).await;
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    reply(&publisher, &request, correlation(&request), br#"{"n":7}"#).await;

    let answer = asked.await.expect("joins").expect("answered");
    assert_eq!(answer, Answer { n: 7 });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_requests_on_a_fresh_connection_each_get_their_own_answer() {
    let (responder, mut subscriber, publisher) = responder(LOOPBACK).await;
    let address = responder.bound_address().expect("bound");
    let (_connected, asking) = requester(&address, GUARD).await;
    tokio::spawn(async move {
        let mut requests = pin!(subscriber.stream());
        while let Some(request) = requests.next().await {
            let request = request.expect("ok");
            let ask: Ask = serde_json::from_slice(request.payload()).expect("json");
            let answer = serde_json::to_vec(&Answer { n: ask.n }).expect("json");
            reply(&publisher, &request, correlation(&request), &answer).await;
        }
    });

    let answers = join_all((0..100).map(|n| {
        let asking = asking.clone();
        async move {
            let answer = asking
                .message(&Ask { n })
                .to("echo")
                .request()
                .response()
                .await;
            (n, answer)
        }
    }))
    .await;

    for (n, answer) in answers {
        assert_eq!(answer.expect("answered"), Answer { n });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_callers_correlation_id_is_kept_and_another_answer_is_passed_over() {
    let (responder, mut subscriber, publisher) = responder(LOOPBACK).await;
    let (_connected, asking) = requester(&responder.bound_address().expect("bound"), GUARD).await;
    let mut headers = HeaderMap::new();
    headers.insert("correlation-id", "order-42");
    let pending = asking
        .send_request(
            OutgoingMessage::new("echo", b"ask".as_slice()).with_headers(headers),
            None,
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("sent");

    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    assert_eq!(correlation(&request), "order-42");
    reply(&publisher, &request, "somebody-else", b"wrong").await;
    reply(&publisher, &request, "order-42", b"right").await;

    let response = pending.wait().await.expect("answered");
    assert_eq!(response.payload(), b"right");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frame_that_cannot_be_read_fails_the_wait_with_its_reason() {
    let router = Zmq::current().socket(SocketType::Router, Options::default());
    let bound = router.bind(LOOPBACK).await.expect("binds").to_string();
    let (_connected, asking) = requester(&bound, GUARD).await;
    let pending = send(&asking, "echo", b"ask").await.expect("sent");

    let request = timeout(GUARD, router.recv())
        .await
        .expect("arrives")
        .expect("receives");
    let identity = Bytes::copy_from_slice(request.part_slice(0).expect("identity"));
    // Four frames are no layout this envelope opens.
    let unreadable = [
        identity,
        "echo".into(),
        "".into(),
        "x".into(),
        "extra".into(),
    ];
    router
        .send(Message::multipart(unreadable))
        .await
        .expect("leaves");

    let outcome = pending.wait().await.map(drop);
    assert!(
        matches!(&outcome, Err(NoResponse::Failed(ZmqError::Wire(_)))),
        "{outcome:?}"
    );
}

/// An envelope without headers carries no correlation id, and the first answer on the request's
/// own socket is the one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_envelope_takes_the_first_answer() {
    let connected = ZmqRpc::new(ZmqEndpoint::bind(LOOPBACK))
        .envelope(NoOp)
        .connect()
        .await
        .expect("connects");
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let address = connected.bound_address().expect("bound");
    let asking_broker = ZmqRpc::new(ZmqEndpoint::connect(&address))
        .envelope(NoOp)
        .connect()
        .await
        .expect("connects");
    let asking = Request::default()
        .pair(&asking_broker)
        .await
        .expect("pairs");
    let pending = asking
        .send_request(
            OutgoingMessage::new("echo", b"ask".as_slice()),
            None,
            None,
            FromFramework::__VALUE,
        )
        .await
        .expect("sent");

    let mut requests = pin!(subscriber.stream());
    let request = timeout(GUARD, requests.next())
        .await
        .expect("arrives")
        .expect("open")
        .expect("ok");
    let to = request.headers().reply_to().expect("addressed").to_owned();
    connected
        .publisher()
        .publish(OutgoingMessage::new(&to, b"pong".as_slice()), None)
        .await
        .expect("leaves");

    let response = pending.wait().await.expect("answered");
    assert_eq!(response.payload(), b"pong");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_that_is_here_is_given_past_the_time_of_the_request() {
    let (responder, mut subscriber, publisher) = responder(LOOPBACK).await;
    let (_connected, asking) = requester(
        &responder.bound_address().expect("bound"),
        Duration::from_secs(2),
    )
    .await;
    let pending = send(&asking, "echo", b"ask").await.expect("sent");

    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    reply(&publisher, &request, correlation(&request), b"pong").await;
    // The time of the request running out is the subject.
    sleep(Duration::from_millis(2200)).await;

    assert_eq!(pending.time_left(), Duration::ZERO);
    let response = pending.wait().await.expect("the response is here");
    assert_eq!(response.payload(), b"pong");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_without_a_response_runs_out_of_time_and_says_so_once() {
    let (responder, mut subscriber, _publisher) = responder(LOOPBACK).await;
    let (_connected, asking) = requester(&responder.bound_address().expect("bound"), SHORT).await;
    let log = Warnings::default();
    let capture = tracing::subscriber::set_default(log.clone());
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let held = next(&mut requests).await;

    let outcome = pending.wait().await.map(drop);
    drop(capture);

    assert!(matches!(outcome, Err(NoResponse::TimedOut)), "{outcome:?}");
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("no response to the request"), "{lines:?}");
    assert!(lines[0].contains(r#"name="echo""#), "{lines:?}");
    drop(held);
}

#[tokio::test]
async fn a_request_not_sent_in_time_is_reported_as_not_sent() {
    let address = free_address();
    let (_connected, asking) = requester(&address, SHORT).await;
    let log = Warnings::default();
    let capture = tracing::subscriber::set_default(log.clone());

    let outcome = send(&asking, "echo", b"ask").await.map(drop);
    drop(capture);

    assert!(
        matches!(outcome, Err(ZmqError::RequestTimeout)),
        "{outcome:?}"
    );
    let lines = log.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("was not sent"), "{lines:?}");
    assert!(
        lines[0].contains(&format!("address={address:?}")),
        "{lines:?}"
    );
}

/// A shutdown while the request waits for its peer: not sent, and a responder that comes up
/// afterwards gets nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_while_waiting_for_a_peer_ends_the_call_as_not_sent() {
    // It accepts the dial and never completes the handshake, so the accept says the request is
    // waiting for its peer.
    let mute = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binds");
    let address = format!("tcp://{}", mute.local_addr().expect("its address"));
    let (connected, asking) = requester(&address, Duration::from_secs(60)).await;
    let asked = tokio::spawn(async move { send(&asking, "echo", b"ask").await.map(drop) });
    let accepted = timeout(GUARD, mute.accept())
        .await
        .expect("dialed")
        .expect("accepted");

    connected.shutdown().await.expect("shuts down");
    let outcome = timeout(GUARD, asked)
        .await
        .expect("ends at once")
        .expect("joins");
    assert!(
        matches!(outcome, Err(ZmqError::NotConnected)),
        "{outcome:?}"
    );

    drop(accepted);
    drop(mute);
    assert_nothing_was_left_for(&address).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_before_or_during_the_wait_fails_it_at_once() {
    let (responder, mut subscriber, _publisher) = responder(LOOPBACK).await;
    let address = responder.bound_address().expect("bound");
    let (connected, asking) = requester(&address, Duration::from_secs(60)).await;
    let waiting = send(&asking, "echo", b"one").await.expect("sent");
    let unwaited = send(&asking, "echo", b"two").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let held = [next(&mut requests).await, next(&mut requests).await];
    let waiting = tokio::spawn(async move { waiting.wait().await.map(drop) });

    connected.shutdown().await.expect("shuts down");

    for outcome in [
        timeout(GUARD, waiting).await.expect("ends").expect("joins"),
        timeout(GUARD, unwaited.wait())
            .await
            .expect("ends")
            .map(drop),
    ] {
        assert!(
            matches!(&outcome, Err(NoResponse::Failed(ZmqError::NotConnected))),
            "{outcome:?}"
        );
    }
    drop(held);
}

/// A handler on a pinned worker sends from a runtime of its own, which may end before the
/// response is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_sent_on_another_runtime_is_answered_after_it_ends() {
    let (responder, mut subscriber, publisher) = responder(LOOPBACK).await;
    let (_connected, asking) = requester(&responder.bound_address().expect("bound"), GUARD).await;
    let (tx, rx) = oneshot::channel();
    thread::spawn(move || {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("builds");
        let pending = runtime.block_on(send(&asking, "echo", b"ask"));
        drop(runtime);
        let _ = tx.send(pending);
    });
    let pending = rx.await.expect("sends").expect("sent");

    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    reply(&publisher, &request, correlation(&request), b"pong").await;

    let response = timeout(GUARD, pending.wait())
        .await
        .expect("ends")
        .expect("answered");
    assert_eq!(response.payload(), b"pong");
}

async fn in_process() -> (ConnectedZmqRpc, ZmqRequester) {
    let connected = ZmqRpc::new(ZmqEndpoint::bind(LOOPBACK))
        .connect_in_process()
        .await
        .expect("connects");
    let requester = Request::default()
        .timeout(Duration::from_secs(1))
        .pair(&connected)
        .await
        .expect("pairs");
    (connected, requester)
}

#[tokio::test(start_paused = true)]
async fn in_process_a_response_that_is_here_is_given_after_the_time_and_the_shutdown() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    reply(&publisher, &request, correlation(&request), b"pong").await;

    tokio::time::advance(Duration::from_secs(5)).await;
    connected.shutdown().await.expect("shuts down");

    let response = pending.wait().await.expect("the response is here");
    assert_eq!(response.payload(), b"pong");
}

/// A wait that begins after both: the shutdown is what it reports, and no time is said to run out.
#[tokio::test(start_paused = true)]
async fn in_process_a_wait_begun_after_the_shutdown_and_the_time_fails() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let log = Warnings::default();
    let capture = tracing::subscriber::set_default(log.clone());
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let held = next(&mut requests).await;

    connected.shutdown().await.expect("shuts down");
    tokio::time::advance(Duration::from_secs(5)).await;
    let outcome = pending.wait().await.map(drop);
    drop(capture);

    assert!(
        matches!(&outcome, Err(NoResponse::Failed(ZmqError::NotConnected))),
        "{outcome:?}"
    );
    let lines = log.lines();
    assert!(
        !lines.iter().any(|line| line.contains("in time")),
        "{lines:?}"
    );
    drop(held);
}

#[tokio::test]
async fn in_process_a_shutdown_fails_a_waiting_request() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let held = next(&mut requests).await;
    let waiting = tokio::spawn(async move { pending.wait().await.map(drop) });

    connected.shutdown().await.expect("shuts down");

    let outcome = timeout(GUARD, waiting).await.expect("ends").expect("joins");
    assert!(
        matches!(&outcome, Err(NoResponse::Failed(ZmqError::NotConnected))),
        "{outcome:?}"
    );
    drop(held);
}

/// The wait has parked when both arrive, so one poll finds the response and the shutdown together.
#[tokio::test]
async fn in_process_a_response_goes_before_the_shutdown_that_arrives_with_it() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;

    let mut waiting = pin!(pending.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    reply(&publisher, &request, correlation(&request), b"pong").await;
    connected.shutdown().await.expect("shuts down");

    let response = timeout(GUARD, waiting)
        .await
        .expect("ends")
        .expect("the response is here");
    assert_eq!(response.payload(), b"pong");
}

/// Answers to other requests spend the task's budget on every poll, and the shutdown is still seen
/// on the first one.
#[tokio::test]
async fn in_process_a_shutdown_ends_a_wait_flooded_with_other_answers() {
    let (connected, _short) = in_process().await;
    let asking = Request::default()
        .timeout(GUARD * 6)
        .pair(&connected)
        .await
        .expect("pairs");
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;

    let mut waiting = pin!(pending.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    for _ in 0..10_000 {
        reply(&publisher, &request, "somebody-else", b"wrong").await;
    }
    connected.shutdown().await.expect("shuts down");

    tokio::task::yield_now().await;
    let outcome = poll!(waiting.as_mut()).map(|outcome| outcome.map(drop));
    assert!(
        matches!(
            &outcome,
            Poll::Ready(Err(NoResponse::Failed(ZmqError::NotConnected)))
        ),
        "{outcome:?}"
    );
}

/// The same flood does not hold the time back either.
#[tokio::test(start_paused = true)]
async fn in_process_a_wait_flooded_with_other_answers_runs_out_of_time() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;

    let mut waiting = pin!(pending.wait());
    assert!(poll!(waiting.as_mut()).is_pending());
    for _ in 0..10_000 {
        reply(&publisher, &request, "somebody-else", b"wrong").await;
    }
    tokio::time::advance(Duration::from_secs(5)).await;

    tokio::task::yield_now().await;
    let outcome = poll!(waiting.as_mut()).map(|outcome| outcome.map(drop));
    assert!(
        matches!(&outcome, Poll::Ready(Err(NoResponse::TimedOut))),
        "{outcome:?}"
    );
}

/// The wait looks past a bounded number of other answers before it looks at the broker, so a
/// responder that never stops sending them cannot hold it.
#[tokio::test]
async fn in_process_a_wait_begun_behind_a_flood_of_other_answers_sees_the_shutdown() {
    let (connected, asking) = in_process().await;
    let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
    let publisher = connected.publisher();
    let pending = send(&asking, "echo", b"ask").await.expect("sent");
    let mut requests = pin!(subscriber.stream());
    let request = next(&mut requests).await;
    for _ in 0..10_000 {
        reply(&publisher, &request, "somebody-else", b"wrong").await;
    }
    // Only a wait that has read the whole flood gets here.
    reply(&publisher, &request, correlation(&request), b"pong").await;
    connected.shutdown().await.expect("shuts down");

    let outcome = pending.wait().await.map(drop);
    assert!(
        matches!(&outcome, Err(NoResponse::Failed(ZmqError::NotConnected))),
        "{outcome:?}"
    );
}

/// A request with no time left is not sent, over sockets and in process alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_with_no_time_is_not_sent_on_either_transport() {
    let (socket, mut over_sockets, _publisher) = responder(LOOPBACK).await;
    let (_asking, live) = requester(&socket.bound_address().expect("bound"), GUARD).await;
    let (connected, local) = in_process().await;
    let mut within = connected.subscribe("echo").await.expect("subscribes");

    for (asking, requests) in [(live, &mut over_sockets), (local, &mut within)] {
        let late = asking
            .send_request(
                OutgoingMessage::new("echo", b"late".as_slice()),
                None,
                Some(Duration::ZERO),
                FromFramework::__VALUE,
            )
            .await
            .map(drop);
        assert!(matches!(late, Err(ZmqError::RequestTimeout)), "{late:?}");

        let _pending = send(&asking, "echo", b"control").await.expect("sent");
        let mut requests = pin!(requests.stream());
        assert_eq!(next(&mut requests).await.payload(), b"control");
    }
}

/// A broker that binds `address` with no responder on it yet, over sockets and in process.
async fn both_without_a_responder(address: &str) -> [ConnectedZmqRpc; 2] {
    let broker = || ZmqRpc::new(ZmqEndpoint::bind(address.to_owned()));
    [
        broker().connect().await.expect("connects"),
        broker().connect_in_process().await.expect("connects"),
    ]
}

/// A service that binds the endpoint and has no responder on it: nobody gets the request, on
/// either transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bound_endpoint_without_a_responder_is_not_sent_on_either_transport() {
    for address in [LOOPBACK.to_owned(), free_address()] {
        for connected in both_without_a_responder(&address).await {
            let asking = Request::default()
                .timeout(SHORT)
                .pair(&connected)
                .await
                .expect("pairs");

            let asked = send(&asking, "echo", b"ask").await.map(drop);

            assert!(matches!(asked, Err(ZmqError::RequestTimeout)), "{asked:?}");
            assert_eq!(connected.published("echo").len(), 0);
        }
    }
}

/// What the client cannot dial before a responder has bound it, a wildcard host or a port the system
/// chooses, is not sent even where a responder opens within the time, on either transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_endpoint_nobody_can_dial_is_not_sent_on_either_transport() {
    let port = free_address()
        .rsplit(':')
        .next()
        .expect("a port")
        .to_owned();
    for (address, refused) in [
        (format!("tcp://*:{port}"), true),
        ("tcp://127.0.0.1:*".to_owned(), false),
    ] {
        for connected in both_without_a_responder(&address).await {
            let asking = Request::default()
                .timeout(SHORT)
                .pair(&connected)
                .await
                .expect("pairs");
            let mut asked = pin!(send(&asking, "echo", b"ask"));
            let asked = match poll!(asked.as_mut()) {
                Poll::Ready(asked) => asked,
                Poll::Pending => {
                    let _subscriber = connected.subscribe("echo").await.expect("subscribes");
                    asked.await
                }
            }
            .map(drop);

            if refused {
                assert!(matches!(asked, Err(ZmqError::Endpoint { .. })), "{asked:?}");
            } else {
                assert!(matches!(asked, Err(ZmqError::RequestTimeout)), "{asked:?}");
            }
            assert_eq!(connected.published("echo").len(), 0);
        }
    }
}

/// The request waits for a responder of its own service that opens within the time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_that_opens_within_the_time_is_reached_on_either_transport() {
    for connected in both_without_a_responder(&free_address()).await {
        let asking = Request::default()
            .timeout(GUARD)
            .pair(&connected)
            .await
            .expect("pairs");
        let mut asked = pin!(send(&asking, "echo", b"ask"));
        assert!(poll!(asked.as_mut()).is_pending());

        let mut subscriber = connected.subscribe("echo").await.expect("subscribes");
        let _pending = asked.await.expect("sent");

        let mut requests = pin!(subscriber.stream());
        assert_eq!(next(&mut requests).await.payload(), b"ask");
    }
}

#[tokio::test(start_paused = true)]
async fn in_process_a_shutdown_while_waiting_for_a_responder_is_not_sent() {
    let (connected, asking) = in_process().await;
    let mut asked = pin!(send(&asking, "echo", b"ask"));
    assert!(poll!(asked.as_mut()).is_pending());

    connected.shutdown().await.expect("shuts down");

    let outcome = poll!(asked.as_mut()).map(|asked| asked.map(drop));
    assert!(
        matches!(outcome, Poll::Ready(Err(ZmqError::NotConnected))),
        "{outcome:?}"
    );
}

#[subscriber("jobs")]
async fn work(job: &Job, Out(model): Out<impl Requester, Model>) -> HandlerOutcome {
    let ask = Ask { n: job.n };
    match model.message(&ask).to("echo").request().response().await {
        Ok(answer) if answer.n == job.n + 1 => HandlerOutcome::ack(),
        _ => HandlerOutcome::drop(),
    }
}

#[subscriber("echo", reply("reply"))]
async fn echo(ask: &Ask) -> Answer {
    Answer { n: ask.n + 1 }
}

#[subscriber("echo")]
async fn silent(_ask: &Ask) {}

fn answering_service() -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).bindable();
    let model = rpc.bind(Request::default().timeout(Duration::from_secs(2)));
    RustStream::new(AppInfo::new("worker", "0.1.0"))
        .with_broker(rpc, |b| {
            b.include(echo)
                .out_reply(Publish)
                .transform(ToRequester)
                .out_retry(Publish)
                .to("echo.retry")
        })
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| b.include(work).out(Model, model),
        )
}

fn silent_service() -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).bindable();
    let model = rpc.bind(Request::default().timeout(Duration::from_secs(2)));
    RustStream::new(AppInfo::new("worker", "0.1.0"))
        .with_broker(rpc, |b| {
            b.include(silent).out_retry(Publish).to("echo.retry")
        })
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| b.include(work).out(Model, model),
        )
}

#[tokio::test]
async fn a_service_asks_and_is_answered() {
    let tb = TestApp::start(answering_service()).await.expect("starts");
    tb.broker::<ZmqQueue>()
        .message(&Job { n: 1 })
        .publish()
        .await
        .expect("published");

    tb.broker::<ZmqQueue>()
        .subscriber("jobs")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.broker::<ZmqRpc>()
        .subscriber("echo")
        .assert_called_once()
        .with(&Ask { n: 1 });
    tb.shutdown().await.expect("shuts down");
}

#[tokio::test]
async fn a_service_times_out_as_the_clock_is_advanced() {
    tokio::time::pause();
    let tb = TestApp::start(silent_service()).await.expect("starts");
    tb.broker::<ZmqQueue>()
        .message(&Job { n: 1 })
        .publish()
        .await
        .expect("published");
    tb.advance(Duration::from_secs(3)).await.expect("advances");
    tb.settle().await.expect("settles");

    tb.broker::<ZmqQueue>()
        .subscriber("jobs")
        .assert_called_once()
        .settled(HandlerOutcome::drop());
    tb.shutdown().await.expect("shuts down");
}

/// The responder of the transform checks, reading and answering through envelopes of its own.
fn responding<Read: Envelope, Write: Envelope>(
    address: &str,
    read: Read,
    write: Write,
) -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind(address.to_owned())).envelope(read);
    RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(rpc, |b| {
        b.include(echo)
            .out_reply(Publish.envelope(write))
            .transform(ToRequester)
            .out_retry(Publish)
            .to("echo.retry")
    })
}

/// Asks a running responder through `asking` envelopes and returns what the request came to.
// The test hands back the builder's own outcome, whose size is the core's.
#[allow(clippy::result_large_err, clippy::future_not_send)]
async fn asked_through<Read: Envelope, Write: Envelope, Asking: Envelope>(
    read: Read,
    write: Write,
    asking: Asking,
) -> Result<Answer, RequestError<ZmqError>> {
    let address = free_address();
    let running = responding(&address, read, write)
        .start()
        .await
        .expect("starts");
    let broker = ZmqRpc::new(ZmqEndpoint::connect(address))
        .envelope(asking.clone())
        .connect()
        .await
        .expect("connects");
    let requester = Request::default()
        .timeout(SHORT * 4)
        .pair(&broker)
        .await
        .expect("pairs");
    let answer = requester
        .message(&Ask { n: 1 })
        .to("echo")
        .request()
        .response()
        .await;
    running.shutdown().await.expect("stops");
    answer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_ready_transform_answers_a_requester() {
    let framed = Framed::<JsonCodec>::default();
    for answer in [
        asked_through(Frames, Frames, Frames).await,
        asked_through(framed, framed, framed).await,
        asked_through(NoOp, NoOp, NoOp).await,
    ] {
        assert_eq!(answer.expect("answered"), Answer { n: 2 });
    }
}

/// An envelope of the policy's own writes the request and reads the response, whatever its broker
/// reads, and the policy keeps its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_asks_through_an_envelope_of_its_own() {
    let wait = Duration::from_secs(5);
    let framed = Framed::<JsonCodec>::default();
    let address = free_address();
    let running = responding(&address, framed, framed)
        .start()
        .await
        .expect("starts");
    let broker = ZmqRpc::new(ZmqEndpoint::connect(address))
        .envelope(NoOp)
        .connect()
        .await
        .expect("connects");
    let requester = Request::default()
        .timeout(wait)
        .envelope(framed)
        .pair(&broker)
        .await
        .expect("pairs");

    let pending = send(&requester, "echo", br#"{"n":1}"#).await.expect("sent");
    assert!(pending.time_left() <= wait, "{:?}", pending.time_left());
    let response = pending.wait().await.expect("answered");
    assert_eq!(response.payload(), br#"{"n":2}"#);
    running.shutdown().await.expect("stops");
}

/// A request that carries a correlation id, answered through an envelope that carries none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bare_answer_to_a_framed_request() {
    let answer = asked_through(Frames, NoOp, Frames).await;
    assert!(matches!(answer, Err(RequestError::TimedOut)), "{answer:?}");
}

#[tokio::test]
async fn in_process_the_ready_transform_answers_a_bare_and_a_framed_service() {
    let tb = TestApp::start(asking_service(NoOp)).await.expect("starts");
    tb.broker::<ZmqQueue>()
        .message(&Job { n: 1 })
        .publish()
        .await
        .expect("published");
    tb.broker::<ZmqQueue>()
        .subscriber("jobs")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("shuts down");

    let tb = TestApp::start(asking_service(Framed::<JsonCodec>::default()))
        .await
        .expect("starts");
    tb.broker::<ZmqQueue>()
        .message(&Job { n: 1 })
        .publish()
        .await
        .expect("published");
    tb.broker::<ZmqQueue>()
        .subscriber("jobs")
        .assert_called_once()
        .settled(HandlerOutcome::ack());
    tb.shutdown().await.expect("shuts down");
}

fn asking_service<Env: Envelope>(envelope: Env) -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557"))
        .envelope(envelope)
        .bindable();
    let model = rpc.bind(Request::default());
    RustStream::new(AppInfo::new("worker", "0.1.0"))
        .with_broker(rpc, |b| {
            b.include(echo)
                .out_reply(Publish)
                .transform(ToRequester)
                .out_retry(Publish)
                .to("echo.retry")
        })
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| b.include(work).out(Model, model),
        )
}

/// What that responder's publish says: the envelope refuses the header it cannot carry.
#[tokio::test]
async fn a_bare_reply_refuses_the_correlation_id() {
    let (connected, _asking) = in_process().await;
    let _subscriber = connected.subscribe("echo").await.expect("subscribes");
    let bare = PublishPolicy::pair(ruststream_zeromq::ZmqRpcPublish.envelope(NoOp), &connected)
        .await
        .expect("pairs");
    let mut headers = HeaderMap::new();
    headers.insert("correlation-id", "c-1");
    let refused = bare
        .publish(
            OutgoingMessage::new("zmq-reply:00", b"pong".as_slice()).with_headers(headers),
            None,
        )
        .await
        .expect_err("refused");
    assert!(
        refused.error().to_string().contains("has no place"),
        "{}",
        refused.error()
    );
}
