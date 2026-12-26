//! What a publish that is dropped mid-send leaves behind, over real sockets on the loopback.
//!
//! A send waits while the peer applies back-pressure, and a caller may give up on it (a
//! `select!` arm that loses, a timeout). The client takes a message whole or not at all, so the
//! dropped publish sends nothing, and the publisher stays usable: the next publish reaches the
//! peer once the peer reads again, after every message published before the dropped one.

use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use futures::{FutureExt, StreamExt, poll};
use omq_tokio::{Context, Options, SocketType};
use ruststream::{
    Broker, BytesMut, IncomingMessage, OutgoingMessage, Publisher, Subscribe, Subscriber,
};
use ruststream_zeromq::{ZmqEndpoint, ZmqQueue};
use tokio::sync::mpsc;

/// A guard against a hang, never a synchronization point: every wait below ends on an event.
const GUARD: Duration = Duration::from_secs(30);

/// Large enough that a few sends fill the loopback's buffers while the peer does not read.
const BULK: usize = 1 << 20;

/// How many bulk sends may complete before the peer's back-pressure must have stopped one.
const FILL_LIMIT: usize = 4096;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_dropped_under_back_pressure_leaves_the_publisher_usable() {
    // The peer is a PULL socket of its own, so the test decides when it reads.
    let peer = Context::current().socket(SocketType::Pull, Options::default());
    let address = peer
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("the peer binds")
        .to_string();

    let connected = ZmqQueue::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("the queue connects");
    let publisher = connected.publisher();

    // One message through proves the handshake is done, so a pending send below is the peer's
    // back-pressure and nothing else.
    publisher
        .publish(
            OutgoingMessage::produced("jobs", BytesMut::from(&b"first"[..])),
            None,
        )
        .await
        .expect("the first publish leaves");
    let first = tokio::time::timeout(GUARD, peer.recv())
        .await
        .expect("the first message arrives")
        .expect("the peer receives");
    assert_eq!(first.part_slice(2), Some(&b"first"[..]));

    // The peer stops reading. Publish until a send cannot complete, then drop it mid-send.
    let bulk = vec![0_u8; BULK];
    let mut stalled = false;
    let mut attempted = 0;
    for _ in 0..FILL_LIMIT {
        attempted += 1;
        let publish = publisher.publish(
            OutgoingMessage::produced("jobs", BytesMut::from(bulk.as_slice())),
            None,
        );
        match poll!(pin!(publish)) {
            Poll::Ready(result) => result.expect("a bulk publish leaves"),
            Poll::Pending => {
                stalled = true;
                break;
            }
        }
    }
    assert!(stalled, "the peer never applied back-pressure");

    // The peer reads again, and the publisher is asked for one more message.
    let (tx, mut received) = mpsc::unbounded_channel();
    let reader = tokio::spawn(async move {
        while let Ok(message) = peer.recv().await {
            if tx.send(message.part_bytes(2)).is_err() {
                break;
            }
        }
    });
    tokio::time::timeout(
        GUARD,
        publisher.publish(
            OutgoingMessage::produced("jobs", BytesMut::from(&b"last"[..])),
            None,
        ),
    )
    .await
    .expect("the publish after a dropped one does not hang")
    .expect("the publish after a dropped one leaves");

    // Every bulk message published before the dropped one arrives, and then the last one.
    let bulk_before_last = tokio::time::timeout(GUARD, async {
        let mut bulk = 0;
        while let Some(payload) = received.recv().await {
            if payload.as_deref() == Some(&b"last"[..]) {
                return Some(bulk);
            }
            bulk += 1;
        }
        None
    })
    .await
    .expect("the peer drains what was sent");
    assert_eq!(
        bulk_before_last,
        Some(attempted - 1),
        "the dropped publish sent nothing, and the message published after it reaches the peer \
         after every bulk message before it",
    );
    reader.abort();
}

/// Once a subscription of the service has closed, a publish also asks its socket who listens, for
/// the log. A publish dropped while it asks sends nothing, so a subscription that opens later
/// receives only the message published after it.
#[tokio::test]
async fn a_publish_dropped_after_its_subscription_closed_sends_nothing() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("a free port")
        .local_addr()
        .expect("its address")
        .port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(format!("tcp://127.0.0.1:{port}")))
        .connect()
        .await
        .expect("the queue connects");
    let mut first = queue.subscribe("jobs").await.expect("the subscription");
    let publisher = queue.publisher();
    publisher
        .publish(OutgoingMessage::new("jobs", b"first".as_slice()), None)
        .await
        .expect("the publish leaves");
    let received = tokio::time::timeout(GUARD, pin!(first.stream()).next())
        .await
        .expect("a message arrives")
        .expect("the stream is open")
        .expect("the message decodes");
    assert_eq!(received.payload(), b"first");
    drop(received);
    drop(first);
    // The publisher's socket sees its peer go.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let dropped = publisher
        .publish(OutgoingMessage::new("jobs", b"dropped".as_slice()), None)
        .now_or_never();
    assert!(dropped.is_none(), "the publish is dropped while it waits");
    publisher
        .publish(OutgoingMessage::new("jobs", b"after".as_slice()), None)
        .await
        .expect("the socket queues it");

    let mut second = queue.subscribe("jobs").await.expect("the address is free");
    let received = tokio::time::timeout(GUARD, pin!(second.stream()).next())
        .await
        .expect("a message arrives")
        .expect("the stream is open")
        .expect("the message decodes");
    assert_eq!(received.payload(), b"after");

    // The first publish finds the new subscription; the next has nothing left to ask.
    publisher
        .publish(OutgoingMessage::new("jobs", b"asks".as_slice()), None)
        .await
        .expect("the subscription takes it");
    publisher
        .publish(OutgoingMessage::new("jobs", b"runs".as_slice()), None)
        .now_or_never()
        .expect("a publish to a subscription that listens waits for nothing")
        .expect("the subscription takes it");
}
