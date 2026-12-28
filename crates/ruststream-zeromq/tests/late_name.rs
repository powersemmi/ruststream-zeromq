//! A peer whose name nobody knows yet: what starts, what waits and what is refused.
//!
//! `.invalid` names never resolve, and a `.local` name nobody answers for takes the system
//! resolver longer than any limit here (half a minute on macOS, a few seconds with Avahi).

// Starting an app is not a `Send` future; each test drives it on its own thread.
#![allow(clippy::future_not_send)]

use std::time::{Duration, Instant};

use ruststream::prelude::*;
use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, PublishMessageError, Publisher, RequestReply,
    Subscribe,
};
use ruststream_zeromq::{ZmqEndpoint, ZmqError, ZmqFanout, ZmqQueue, ZmqQueuePublish, ZmqRpc};
use serde::Deserialize;
use tokio::runtime::Handle;
use tokio::task::yield_now;
use tokio::time::timeout;

/// How long something is waited for before it is called hung.
const HUNG: Duration = Duration::from_secs(20);
const NOBODY: &str = "tcp://ruststream-zmq-nobody.invalid:5555";

#[derive(Debug, Deserialize)]
struct Go {}

#[subscriber("go")]
async fn idle(_go: &Go) -> HandlerOutcome {
    HandlerOutcome::ack()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_dialing_a_name_nobody_knows_yet_starts_and_stops_at_once() {
    let tasks = Handle::current().metrics().num_alive_tasks();
    let retries = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0")).bindable();
    let copies = retries.bind(ZmqQueuePublish);
    let started = timeout(
        HUNG,
        RustStream::new(AppInfo::new("worker", "0.1.0"))
            .with_broker(ZmqQueue::new(ZmqEndpoint::connect(NOBODY)), |b| {
                b.include(idle).out_retry(copies).to("go.retry")
            })
            .register_broker(retries)
            .start(),
    )
    .await
    .expect("start returns");
    let running = started.expect("a dialing service starts");
    let began = Instant::now();
    timeout(HUNG, running.shutdown())
        .await
        .expect("the service stops")
        .expect("cleanly");
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "{:?}",
        began.elapsed()
    );
    timeout(HUNG, async {
        while Handle::current().metrics().num_alive_tasks() > tasks {
            yield_now().await;
        }
    })
    .await
    .expect("no task is left dialing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fanout_subscription_and_a_responder_open_on_a_name_nobody_knows_yet() {
    let fanout = ZmqFanout::new(ZmqEndpoint::connect(NOBODY))
        .connect()
        .await
        .expect("connects");
    let rpc = ZmqRpc::new(ZmqEndpoint::connect(NOBODY))
        .connect()
        .await
        .expect("connects");
    let ticks = timeout(HUNG, fanout.subscribe("tick"))
        .await
        .expect("returns");
    let asks = timeout(HUNG, rpc.subscribe("ask")).await.expect("returns");
    drop(ticks.expect("the subscription opens"));
    drop(asks.expect("the responder opens"));

    // A lookup that answers late does not hold the start past the wait for a peer.
    let slow = ZmqQueue::new(ZmqEndpoint::connect(
        "tcp://ruststream-zmq-nobody.local:5555",
    ))
    .connect()
    .await
    .expect("connects");
    let opened = timeout(Duration::from_secs(9), slow.subscribe("go"))
        .await
        .expect("opens within the wait for a peer");
    drop(opened.expect("the subscription opens"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_endpoint_wrong_in_itself_fails_the_start() {
    for wrong in ["tcp://no-port", "tcp://bad host:5555", "tcp://host:port"] {
        let queue = ZmqQueue::new(ZmqEndpoint::connect(wrong))
            .connect()
            .await
            .expect("connect records the endpoint");
        let refused = timeout(HUNG, queue.subscribe("go")).await.expect("returns");
        assert!(
            matches!(refused.map(drop), Err(ZmqError::Endpoint { .. })),
            "{wrong}"
        );
        let publisher = queue.publisher();
        let publish = publisher.publish(OutgoingMessage::new("go", b"1".as_slice()), None);
        let refused = timeout(HUNG, publish).await.expect("returns");
        let refused = refused.expect_err("refused");
        assert!(
            matches!(refused.error(), ZmqError::Endpoint { .. }),
            "{wrong}"
        );

        let rpc = ZmqRpc::new(ZmqEndpoint::connect(wrong))
            .connect()
            .await
            .expect("connects");
        let asked = rpc
            .publisher()
            .request(OutgoingMessage::new("ask", b"1".as_slice()), HUNG)
            .await;
        assert!(matches!(asked, Err(ZmqError::Endpoint { .. })), "{wrong}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_limit_covers_the_name_lookup() {
    for name in [NOBODY, "tcp://ruststream-zmq-nobody.local:5555"] {
        let rpc = ZmqRpc::new(ZmqEndpoint::connect(name))
            .connect()
            .await
            .expect("connects");
        let publisher = rpc.publisher();
        let began = Instant::now();
        let asked = publisher
            .request(
                OutgoingMessage::new("ask", b"1".as_slice()),
                Duration::from_millis(100),
            )
            .await;
        let took = began.elapsed();
        assert!(
            matches!(asked, Err(ZmqError::RequestTimeout)),
            "{name}: {:?}",
            asked.map(drop)
        );
        assert!(took < Duration::from_secs(2), "{name}: {took:?}");
    }
}

/// The publish failed under the message's own name and gave the message back.
fn handed_back<Message>(outcome: Result<(), PublishMessageError<ZmqError, Message>>) {
    let failed = outcome.expect_err("nobody to hand it to");
    assert!(
        matches!(failed.error(), ZmqError::Send { name, .. } if name == "jobs"),
        "{}",
        failed.error()
    );
    assert!(failed.into_message().is_some(), "the message comes back");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publishes_to_a_name_nobody_knows_wait_and_give_the_message_back() {
    let queue = ZmqQueue::new(ZmqEndpoint::connect(NOBODY))
        .connect()
        .await
        .expect("connects");
    let fanout = ZmqFanout::new(ZmqEndpoint::connect(NOBODY))
        .connect()
        .await
        .expect("connects");
    let (jobs, ticks) = (queue.publisher(), fanout.publisher());
    let began = Instant::now();
    let message = || OutgoingMessage::new("jobs", b"1".as_slice());
    let (first, second, tick) = timeout(HUNG, async {
        tokio::join!(
            jobs.publish(message(), None),
            jobs.publish(message(), None),
            ticks.publish(message(), None),
        )
    })
    .await
    .expect("the publishes return");
    let took = began.elapsed();
    handed_back(first);
    handed_back(second);
    handed_back(tick);
    assert!(took >= Duration::from_secs(5), "gave up early: {took:?}");
    assert!(
        took < Duration::from_secs(9),
        "waited in turn, each in full: {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_ends_a_publish_that_waits_for_a_name() {
    let queue = ZmqQueue::new(ZmqEndpoint::connect(NOBODY))
        .connect()
        .await
        .expect("connects");
    let publisher = queue.publisher();
    let publish = tokio::spawn(async move {
        publisher
            .publish(OutgoingMessage::new("jobs", b"1".as_slice()), None)
            .await
            .map_err(|failed| failed.to_string())
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let began = Instant::now();
    queue.shutdown().await.expect("stops");
    let outcome = timeout(HUNG, publish)
        .await
        .expect("returns")
        .expect("joins");
    assert!(outcome.expect_err("refused").contains("not connected"));
    assert!(
        began.elapsed() < Duration::from_secs(1),
        "{:?}",
        began.elapsed()
    );
}
