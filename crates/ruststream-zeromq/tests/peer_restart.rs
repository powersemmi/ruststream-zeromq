//! A publisher that dials its peer, after that peer restarts on the same address.
//!
//! The client dials a lost peer again by itself, so the publisher keeps its socket, no publish
//! fails while the peer is away, and the publishes after the restart reach it. A message the
//! dying connection had already taken goes with it, as on any socket. The subject is the
//! transport, so these drive the connected forms over the loopback against a raw peer that is
//! stopped and started again.

use std::net::TcpListener;
use std::time::Duration;

use bytes::Bytes;
use omq_tokio::{Context, Message, Options, Socket, SocketType};
use ruststream::{Broker, BytesMut, OutgoingMessage, Publisher, Take};
use ruststream_zeromq::{ZmqEndpoint, ZmqFanout, ZmqQueue};

/// Long enough that a slow machine does not fail a message that is already on its way.
const WAIT: Duration = Duration::from_secs(10);

/// How many publishes a test makes before it gives up on the restarted peer.
const ATTEMPTS: u32 = 20;

/// A loopback address with a port the operating system just handed out and took back, so the
/// peer can be started again on the same address.
fn fixed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    let port = listener.local_addr().expect("the port").port();
    format!("tcp://127.0.0.1:{port}")
}

fn message(name: &'static str, payload: &'static [u8]) -> OutgoingMessage<'static, BytesMut> {
    OutgoingMessage::produced(name, BytesMut::from(payload))
}

fn payload(frames: &Message) -> Option<Bytes> {
    frames.part_bytes(2)
}

/// A raw peer of `kind` bound on `address`; a SUB subscribes to `orders` first.
async fn peer(kind: SocketType, address: &str) -> Socket {
    let socket = Context::current().socket(kind, Options::default());
    if kind == SocketType::Sub {
        socket
            .subscribe("orders")
            .await
            .expect("the subscriber subscribes");
    }
    socket.bind(address).await.expect("the peer binds");
    socket
}

/// Publishes `payload_sent` under `name` until `receiver` reads one, and fails the test when a
/// publish fails: the publisher waits out the restart rather than reporting it.
async fn publish_until_received(
    publisher: &impl Publisher<Payload = Take, Options = ()>,
    receiver: &Socket,
    name: &'static str,
    payload_sent: &'static [u8],
) -> Option<Bytes> {
    for _ in 0..ATTEMPTS {
        publisher
            .publish(message(name, payload_sent), None)
            .await
            .expect("a publish to a restarting peer does not fail");
        if let Ok(received) = tokio::time::timeout(WAIT / ATTEMPTS, receiver.recv()).await {
            return payload(&received.expect("the peer reads it"));
        }
    }
    None
}

/// A queue publisher that dials a sink reaches it again after the sink restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialing_queue_publisher_reaches_a_restarted_sink() {
    let address = fixed_port();
    let sink = peer(SocketType::Pull, &address).await;
    let connected = ZmqQueue::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the queue connects");
    let publisher = connected.publisher();
    assert_eq!(
        publish_until_received(&publisher, &sink, "jobs", b"before")
            .await
            .as_deref(),
        Some(&b"before"[..]),
    );

    sink.close().await.expect("the sink closes");
    let sink = peer(SocketType::Pull, &address).await;

    assert_eq!(
        publish_until_received(&publisher, &sink, "jobs", b"after")
            .await
            .as_deref(),
        Some(&b"after"[..]),
        "the publisher reaches the restarted sink",
    );
}

/// A fan-out publisher that dials a subscriber reaches it again after the subscriber restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialing_fanout_publisher_reaches_a_restarted_subscriber() {
    let address = fixed_port();
    let subscriber = peer(SocketType::Sub, &address).await;
    let connected = ZmqFanout::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the fan-out connects");
    let publisher = connected.publisher();
    assert_eq!(
        publish_until_received(&publisher, &subscriber, "orders", b"before")
            .await
            .as_deref(),
        Some(&b"before"[..]),
    );

    subscriber.close().await.expect("the subscriber closes");
    let subscriber = peer(SocketType::Sub, &address).await;

    assert_eq!(
        publish_until_received(&publisher, &subscriber, "orders", b"after")
            .await
            .as_deref(),
        Some(&b"after"[..]),
        "the publisher reaches the restarted subscriber",
    );
}
