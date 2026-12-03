//! What a publish that is dropped mid-send leaves behind, over real sockets on the loopback.
//!
//! A send waits while the peer applies back-pressure, and a caller may give up on it (a
//! `select!` arm that loses, a timeout). The client takes a message whole or not at all, so the
//! dropped publish sends nothing, and the publisher stays usable: the next publish reaches the
//! peer once the peer reads again, after every message published before the dropped one.

use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use futures::poll;
use omq_tokio::{Context, Options, SocketType};
use ruststream::{Broker, BytesMut, OutgoingMessage, Publisher};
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
