//! A bound endpoint with port zero gets its port once for a connected broker.
//!
//! The system picks it at the first bind, a subscription's or a publisher's, and every later bind
//! of the broker asks for it again, so from then on the endpoint behaves as one with a port of its
//! own: a publisher kept from before a reopening reaches the new subscription, and so does a peer
//! in another process that knows the address.

#![cfg(feature = "testing")]

use std::net::TcpListener;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use omq_tokio::{Context as Zmq, Options, SocketType};
use ruststream::testing::InProcess;
use ruststream::{
    Broker, BytesMut, ConnectedBroker, FromFramework, IncomingMessage, NoResponse, OutgoingMessage,
    PendingResponse, PublishPolicy, Publisher, Requester, Subscribe, Subscriber,
};
use ruststream_zeromq::rpc::prelude::*;
use ruststream_zeromq::{
    ConnectedZmqFanout, ConnectedZmqQueue, ConnectedZmqRpc, ZmqEndpoint, ZmqFanout, ZmqQueue,
    ZmqRpcPublisher, ZmqRpcSubscriber,
};
use tokio::time::{sleep, timeout};

use crate::loopback::address;
use crate::reopen::{pushed, request, sending};

/// A guard against a hang, never a synchronisation point.
const GUARD: Duration = Duration::from_secs(5);

const ZERO: &str = "tcp://127.0.0.1:0";

async fn queue(address: &str) -> ConnectedZmqQueue {
    ZmqQueue::new(ZmqEndpoint::bind(address))
        .connect()
        .await
        .expect("the queue connects")
}

async fn queue_in_process(address: &str) -> ConnectedZmqQueue {
    ZmqQueue::new(ZmqEndpoint::bind(address))
        .connect_in_process()
        .await
        .expect("the queue connects in process")
}

async fn fanout(address: &str) -> ConnectedZmqFanout {
    ZmqFanout::new(ZmqEndpoint::bind(address))
        .connect()
        .await
        .expect("the fan-out connects")
}

async fn fanout_in_process(address: &str) -> ConnectedZmqFanout {
    ZmqFanout::new(ZmqEndpoint::bind(address))
        .connect_in_process()
        .await
        .expect("the fan-out connects in process")
}

async fn rpc(address: &str) -> ConnectedZmqRpc {
    ZmqRpc::new(ZmqEndpoint::bind(address))
        .connect()
        .await
        .expect("the responder connects")
}

async fn rpc_in_process(address: &str) -> ConnectedZmqRpc {
    ZmqRpc::new(ZmqEndpoint::bind(address))
        .connect_in_process()
        .await
        .expect("the responder connects in process")
}

fn job(payload: &'static [u8]) -> OutgoingMessage<'static, BytesMut> {
    OutgoingMessage::produced("jobs", BytesMut::from(payload))
}

/// Publishes until the subscription receives: a publish may be lost in the connection that is
/// closing, and a PUB drops what it is handed before the new subscription's filter arrives.
macro_rules! reaches {
    ($publisher:expr, $subscriber:expr) => {{
        let mut stream = pin!($subscriber.stream());
        timeout(GUARD, async {
            loop {
                $publisher
                    .publish(job(b"job"), None)
                    .await
                    .expect("the publish is taken");
                if let Ok(Some(delivery)) = timeout(Duration::from_millis(50), stream.next()).await
                {
                    assert_eq!(delivery.expect("reads").payload(), b"job");
                    return;
                }
            }
        })
        .await
        .expect("the publish reaches the subscription");
    }};
}

macro_rules! a_kept_publisher_reaches_the_reopened {
    ($connected:expr) => {{
        let connected = $connected;
        let publisher = connected.publisher();
        let mut subscriber = connected.subscribe("jobs").await.expect("opens");
        reaches!(publisher, subscriber);
        drop(subscriber);
        assert_eq!(connected.bound_address(), None, "nothing is open");
        let mut again = connected.subscribe("jobs").await.expect("opens again");
        reaches!(publisher, again);
        connected.shutdown().await.expect("shuts down");
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_queue_publisher_reaches_the_reopened_subscription_on_port_zero() {
    a_kept_publisher_reaches_the_reopened!(queue(ZERO).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_queue_publisher_reaches_the_reopened_subscription_on_a_fixed_port() {
    a_kept_publisher_reaches_the_reopened!(queue(&address()).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_queue_publisher_reaches_the_reopened_subscription_in_process() {
    a_kept_publisher_reaches_the_reopened!(queue_in_process(ZERO).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_fanout_publisher_reaches_the_reopened_subscription_on_port_zero() {
    a_kept_publisher_reaches_the_reopened!(fanout(ZERO).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_fanout_publisher_reaches_the_reopened_subscription_on_a_fixed_port() {
    a_kept_publisher_reaches_the_reopened!(fanout(&address()).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_fanout_publisher_reaches_the_reopened_subscription_in_process() {
    a_kept_publisher_reaches_the_reopened!(fanout_in_process(ZERO).await);
}

/// Answers the next request through `publisher`.
async fn answer(subscriber: &mut ZmqRpcSubscriber, publisher: &ZmqRpcPublisher) {
    let mut requests = pin!(subscriber.stream());
    let request = timeout(GUARD, requests.next())
        .await
        .expect("a request arrives")
        .expect("the stream is open")
        .expect("the request reads");
    let to = request.headers().reply_to().expect("addressed").to_owned();
    let mut headers = HeaderMap::new();
    let correlation = request.headers().correlation_id().expect("stamped");
    headers.insert("correlation-id", correlation.to_owned());
    publisher
        .publish(
            OutgoingMessage::new(&to, b"pong").with_headers(headers),
            None,
        )
        .await
        .expect("the reply leaves");
}

fn ping() -> OutgoingMessage<'static, BytesMut> {
    OutgoingMessage::produced("echo", BytesMut::from(b"ping".as_slice()))
}

/// `request()` of a publisher and of a `Requester`, both kept from before the reopening.
async fn a_request_reaches_the_reopened(connected: ConnectedZmqRpc) {
    let publisher = connected.publisher();
    let requester = Request::default()
        .timeout(GUARD)
        .pair(&connected)
        .await
        .expect("pairs");
    for round in ["first", "reopened"] {
        let mut subscriber = connected.subscribe("echo").await.expect("opens");
        let (reply, ()) = tokio::join!(
            publisher.request(ping(), GUARD),
            answer(&mut subscriber, &publisher),
        );
        assert_eq!(reply.expect(round).payload(), b"pong");
        let asked = async {
            let pending = requester
                .send_request(ping(), None, None, FromFramework::__VALUE)
                .await
                .expect("sent");
            pending.wait().await
        };
        let (reply, ()) = tokio::join!(asked, answer(&mut subscriber, &publisher));
        let reply = reply.map_err(|unanswered: NoResponse<_>| unanswered.to_string());
        assert_eq!(reply.expect(round).payload(), b"pong");
        drop(subscriber);
    }
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reaches_the_reopened_responder_on_port_zero() {
    a_request_reaches_the_reopened(rpc(ZERO).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reaches_the_reopened_responder_on_a_fixed_port() {
    a_request_reaches_the_reopened(rpc(&address()).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_reaches_the_reopened_responder_in_process() {
    a_request_reaches_the_reopened(rpc_in_process(ZERO).await).await;
}

/// A request made while the responder is closed waits for it, once the port is known, as it does
/// on an endpoint with a port of its own.
async fn a_request_waits_for_the_responder_to_reopen(connected: ConnectedZmqRpc) {
    let publisher = connected.publisher();
    drop(connected.subscribe("echo").await.expect("opens"));
    let mut asked = pin!(publisher.request(ping(), GUARD));
    assert!(futures::poll!(asked.as_mut()).is_pending());

    let mut subscriber = connected.subscribe("echo").await.expect("opens again");
    let (reply, ()) = tokio::join!(asked, answer(&mut subscriber, &publisher));
    assert_eq!(reply.expect("answered").payload(), b"pong");
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_waits_for_the_responder_to_reopen_on_port_zero() {
    a_request_waits_for_the_responder_to_reopen(rpc(ZERO).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_waits_for_the_responder_to_reopen_in_process() {
    a_request_waits_for_the_responder_to_reopen(rpc_in_process(ZERO).await).await;
}

/// A peer that learned the address while the subscription was open finds a publisher there after
/// it closed, and the subscription there after it opens again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_and_then_a_subscription_listen_at_the_port_picked_first() {
    let connected = queue(ZERO).await;
    let subscriber = connected.subscribe("jobs").await.expect("opens");
    let picked = connected.bound_address().expect("bound");
    drop(subscriber);

    let publisher = connected.publisher();
    let peer = Zmq::current().socket(SocketType::Pull, Options::default());
    peer.connect(picked.as_str()).await.expect("dials");
    timeout(GUARD, publisher.publish(job(b"job"), None))
        .await
        .expect("the peer finds the publisher")
        .expect("the publish is taken");
    timeout(GUARD, peer.recv())
        .await
        .expect("the peer receives")
        .expect("reads");

    let again = connected
        .subscribe("jobs")
        .await
        .expect("takes the port over");
    assert_eq!(connected.bound_address(), Some(picked));
    drop(again);
    connected.shutdown().await.expect("shuts down");
}

/// Two brokers on port zero get two ports, and each keeps its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_broker_keeps_a_port_of_its_own() {
    let first = queue(ZERO).await;
    let second = queue(ZERO).await;
    let mut picked = Vec::new();
    for connected in [&first, &second] {
        let publisher = connected.publisher();
        let mut subscriber = connected.subscribe("jobs").await.expect("opens");
        reaches!(publisher, subscriber);
        picked.push(connected.bound_address().expect("bound"));
    }
    assert_ne!(picked[0], picked[1], "two brokers, two ports");
    for (connected, picked) in [&first, &second].into_iter().zip(&picked) {
        let again = connected.subscribe("jobs").await.expect("opens again");
        assert_eq!(connected.bound_address().as_ref(), Some(picked));
        drop(again);
    }
    first.shutdown().await.expect("shuts down");
    second.shutdown().await.expect("shuts down");
}

async fn reopens_at_the_same_address(address: &str) {
    let connected = queue(address).await;
    let subscriber = connected.subscribe("jobs").await.expect("opens");
    let picked = connected.bound_address().expect("bound");
    drop(subscriber);
    let again = connected.subscribe("jobs").await.expect("opens again");
    assert_eq!(connected.bound_address(), Some(picked));
    drop(again);
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wildcard_host_keeps_its_port() {
    reopens_at_the_same_address("tcp://*:0").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ipv6_host_keeps_its_port() {
    reopens_at_the_same_address("tcp://[::1]:0").await;
}

/// Reopenings of one address in a row. The suite keeps the number low.
const ROUNDS: usize = 20;

/// Closes and opens at once, with a peer that stays dialing the port the whole time, so the
/// closed socket has connections to let go of when the next one binds.
macro_rules! opens_again_at_once {
    ($name:ident, $broker:expr, $kind:expr, $message:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let connected = $broker(ZERO).await;
            let mut subscriber = connected.subscribe("echo").await.expect("opens");
            let picked = connected.bound_address().expect("bound");
            let sender = sending($kind, &picked, $message).await;
            for _ in 0..ROUNDS {
                {
                    let mut stream = pin!(subscriber.stream());
                    timeout(GUARD, stream.next())
                        .await
                        .expect("the peer reaches the subscription")
                        .expect("the stream is open")
                        .expect("reads");
                }
                drop(subscriber);
                subscriber = connected.subscribe("echo").await.expect("opens at once");
                assert_eq!(connected.bound_address().as_ref(), Some(&picked));
            }
            drop(subscriber);
            connected.shutdown().await.expect("shuts down");
            sender.abort();
        }
    };
}

opens_again_at_once!(
    a_queue_on_port_zero_opens_again_at_once,
    queue,
    SocketType::Push,
    pushed()
);
opens_again_at_once!(
    a_fanout_on_port_zero_opens_again_at_once,
    fanout,
    SocketType::Pub,
    pushed()
);
opens_again_at_once!(
    a_responder_on_port_zero_opens_again_at_once,
    rpc,
    SocketType::Dealer,
    request()
);

/// Takes the port of `address` once the broker's closed socket has let it go.
async fn take(address: &str) -> TcpListener {
    let port = address.strip_prefix("tcp://").expect("a TCP address");
    timeout(GUARD, async {
        loop {
            match TcpListener::bind(port) {
                Ok(taken) => return taken,
                Err(_) => sleep(Duration::from_millis(5)).await,
            }
        }
    })
    .await
    .expect("the port is let go")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_picked_port_another_process_took_says_where_the_number_comes_from() {
    let connected = queue(ZERO).await;
    let subscriber = connected.subscribe("jobs").await.expect("opens");
    let picked = connected.bound_address().expect("bound");
    drop(subscriber);
    let taken = take(&picked).await;

    let port = picked.rsplit(':').next().expect("a port");
    let words = [
        format!("zeromq endpoint error on '{picked}': "),
        format!("the system picked port {port} when this broker first opened '{ZERO}'"),
        "every later opening asks for it".to_owned(),
    ];
    let refused = connected
        .subscribe("jobs")
        .await
        .map(drop)
        .expect_err("the port is taken")
        .to_string();
    for word in &words {
        assert!(refused.contains(word), "{word}: {refused}");
    }

    // A publisher that listens there is told the same.
    let publisher = connected.publisher();
    let refused = publisher
        .publish(job(b"job"), None)
        .await
        .expect_err("the port is taken")
        .error()
        .to_string();
    for word in &words {
        assert!(refused.contains(word), "{word}: {refused}");
    }
    drop(taken);
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_port_of_the_service_keeps_its_error() {
    let address = address();
    let taken = take(&address).await;
    let connected = queue(&address).await;
    let refused = connected
        .subscribe("jobs")
        .await
        .map(drop)
        .expect_err("the port is taken")
        .to_string();
    assert!(
        refused.starts_with(&format!("zeromq endpoint error on '{address}': ")),
        "{refused}"
    );
    assert!(!refused.contains("picked"), "{refused}");
    drop(taken);
    connected.shutdown().await.expect("shuts down");
}

/// A first opening that fails leaves no port behind: the next one is asked as the first was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_first_opening_remembers_nothing() {
    // An address of the documentation range, which no interface of this machine has.
    let unbindable = "tcp://192.0.2.1:0";
    let connected = queue(unbindable).await;
    for _ in 0..2 {
        let refused = connected
            .subscribe("jobs")
            .await
            .map(drop)
            .expect_err("the host is not ours")
            .to_string();
        assert!(
            refused.starts_with(&format!("zeromq endpoint error on '{unbindable}': ")),
            "{refused}"
        );
        assert!(!refused.contains("picked"), "{refused}");
    }
    connected.shutdown().await.expect("shuts down");
}
