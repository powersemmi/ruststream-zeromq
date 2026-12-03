//! A queue whose peer is not up when the service talks to it, over real sockets on the loopback.
//!
//! The peer here is another service's broker, so each test runs two connected forms side by
//! side: one that dials and one that binds, started and stopped in the order the test names.

use std::net::TcpListener;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::{
    Broker, BytesMut, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Subscribe,
    Subscriber,
};
use ruststream_zeromq::{ZmqEndpoint, ZmqQueue};

/// Long enough that a slow machine does not fail a delivery that is already on its way.
const WAIT: Duration = Duration::from_secs(10);

/// How many publishes a test makes before it gives up on a peer that is starting again.
const ATTEMPTS: u32 = 50;

/// A loopback address with a port the operating system just handed out and took back, so the
/// peer can bind it, and bind it again after a restart.
fn fixed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    let port = listener.local_addr().expect("the port").port();
    format!("tcp://127.0.0.1:{port}")
}

fn job(payload: &'static [u8]) -> OutgoingMessage<'static, BytesMut> {
    OutgoingMessage::produced("jobs", BytesMut::from(payload))
}

/// A publisher that dials a queue no one has bound yet queues the message for that peer, and
/// the peer receives it once it binds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialing_publish_before_the_peer_binds_reaches_it_once_it_does() {
    let address = fixed_port();
    let dialing = ZmqQueue::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the dialing queue connects");
    let publisher = dialing.publisher();
    tokio::time::timeout(WAIT, publisher.publish(job(b"early"), None))
        .await
        .expect("the publish does not wait for the peer")
        .expect("the message is queued for the peer");

    let worker = ZmqQueue::new(ZmqEndpoint::bind(address))
        .connect()
        .await
        .expect("the worker connects");
    let mut subscriber = worker
        .subscribe("jobs")
        .await
        .expect("the worker binds the queue");
    let mut stream = pin!(subscriber.stream());
    let message = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("the queued message reaches the peer")
        .expect("the stream is open")
        .expect("the message reads");
    assert_eq!(message.payload(), b"early");

    dialing.shutdown().await.expect("shutdown succeeds");
}

/// A subscription that dials its ventilator opens before the ventilator is up, and receives from
/// every run of it on the same address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialing_subscription_receives_from_every_run_of_its_ventilator() {
    let address = fixed_port();
    let worker = ZmqQueue::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the worker connects");
    let mut subscriber = worker
        .subscribe("jobs")
        .await
        .expect("the worker dials the ventilator");
    let mut stream = pin!(subscriber.stream());

    for run in [&b"first run"[..], &b"second run"[..]] {
        let ventilator = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
            .connect()
            .await
            .expect("the ventilator connects");
        let publisher = ventilator.publisher();
        // The address may still be held for a moment by the previous run's listener.
        let mut sent = false;
        for _ in 0..ATTEMPTS {
            let payload = BytesMut::from(run);
            if tokio::time::timeout(
                WAIT / ATTEMPTS,
                publisher.publish(OutgoingMessage::produced("jobs", payload), None),
            )
            .await
            .is_ok_and(|outcome| outcome.is_ok())
            {
                sent = true;
                break;
            }
        }
        assert!(sent, "the ventilator binds its address and sends");
        let message = tokio::time::timeout(WAIT, stream.next())
            .await
            .expect("the job reaches the worker")
            .expect("the stream is open")
            .expect("the message reads");
        assert_eq!(message.payload(), run);
        drop(publisher);
        ventilator.shutdown().await.expect("shutdown succeeds");
    }
}
