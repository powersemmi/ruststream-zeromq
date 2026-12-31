//! A connection that breaks under a publisher that dials, with the receiver back right after it.
//!
//! The first receiver is a plain TCP listener that speaks as much ZMTP as the case needs, so it
//! shares no code with the client under test. The second one is a subscription of another process
//! on the same address.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc as std_mpsc;
use std::thread::{self, sleep as pause};
use std::time::Duration;

use ruststream::{Broker, ConnectedBroker, PublishPolicy};
use ruststream_zeromq::{ZmqEndpoint, ZmqQueue, ZmqQueuePublish};
use tokio::time::timeout;

use crate::loopback::address;
use crate::publishers_at_stop::{HUNG, Reader, publish, service_runtime};

/// More than the buffers of a loopback connection take, so a message of this size cannot have
/// left the client while the receiver reads none of it.
const HUGE: usize = 32 * 1024 * 1024;
/// What a publisher that has gone, or a stop under way, is given to begin the close.
const UNDER_WAY: Duration = Duration::from_millis(200);

/// What the first connection got to before it broke.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    /// The receiver sent no greeting. A ZMTP peer sends no message before the handshake, so
    /// nothing published can have reached it.
    BeforeHandshake,
    /// The handshake is complete and a message too large for the connection to have taken whole
    /// has begun to arrive; the receiver has read none of it, and what was published behind it
    /// is still in the publisher's queue.
    MidMessage,
}

/// What became of the publisher between the publish and the break.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kept {
    Held,
    Dropped,
    ClosedByStop,
}

/// Takes the connection the publisher dials and brings it to `broken`, without breaking it.
fn first_connection(listener: TcpListener, broken: Broken) -> (TcpListener, TcpStream) {
    let (accepted, connection) = std_mpsc::channel();
    let accepting = thread::spawn(move || {
        let _ = accepted.send(listener.accept().expect("the publisher dials").0);
        listener
    });
    let mut connection = connection.recv_timeout(HUNG).expect("the publisher dials");
    connection
        .set_read_timeout(Some(HUNG))
        .expect("a read timeout");
    // The signature of the client's greeting: the connection is a live ZMTP one.
    let mut signature = [0; 10];
    connection.read_exact(&mut signature).expect("a greeting");
    if broken == Broken::MidMessage {
        shake_hands(&mut connection);
        let mut first = [0];
        assert_eq!(connection.peek(&mut first).expect("the message"), 1);
    }
    (accepting.join().expect("accepted"), connection)
}

/// The receiving side of a ZMTP 3.1 handshake as a PULL, the signature of the peer's greeting
/// already read.
fn shake_hands(connection: &mut TcpStream) {
    let mut greeting = [0; 64];
    greeting[0] = 0xff;
    greeting[9] = 0x7f;
    greeting[10] = 3;
    greeting[11] = 1;
    greeting[12..16].copy_from_slice(b"NULL");
    connection.write_all(&greeting).expect("greets");
    let mut rest = [0; 54];
    connection.read_exact(&mut rest).expect("the greeting");
    connection
        .write_all(b"\x04\x1a\x05READY\x0bSocket-Type\x00\x00\x00\x04PULL")
        .expect("is ready");
    // A short command frame: its flags, its size in one byte, its body.
    let mut head = [0; 2];
    connection.read_exact(&mut head).expect("a command");
    assert_eq!(head[0], 0x04, "the peer is ready");
    let mut ready = vec![0; usize::from(head[1])];
    connection.read_exact(&mut ready).expect("the command");
}

/// Publishes to a receiver that breaks the connection, and answers what the receiver that takes
/// the address over got of the numbers published.
fn delivered_after(broken: Broken, kept: Kept, sizes: &[usize]) -> Vec<u64> {
    let at = address();
    let listener =
        TcpListener::bind(at.strip_prefix("tcp://").expect("a tcp address")).expect("listens");
    let runtime = service_runtime();
    let (connected, publisher) = runtime.block_on(async {
        let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
            .connect()
            .await
            .expect("connects");
        let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
        for (n, &len) in (0..).zip(sizes) {
            publish(&publisher, "jobs", n, len).await;
        }
        (connected, publisher)
    });
    let (listener, connection) = first_connection(listener, broken);
    let publisher = (kept != Kept::Dropped).then_some(publisher);
    let (running, stopping) = if kept == Kept::ClosedByStop {
        (None, Some(runtime.spawn(connected.shutdown())))
    } else {
        (Some(connected), None)
    };
    pause(UNDER_WAY);
    drop(connection);
    drop(listener);
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at)), "jobs");
    let got = reader.arrived(sizes.len() as u64).into_iter().collect();
    runtime.block_on(async {
        if let Some(stopping) = stopping {
            timeout(HUNG, stopping)
                .await
                .expect("the stop ends")
                .expect("the stop runs")
                .expect("the stop succeeds");
        }
        if let Some(connected) = running {
            timeout(HUNG, connected.shutdown())
                .await
                .expect("the stop ends")
                .expect("the stop succeeds");
        }
    });
    drop(publisher);
    got
}

/// The three fates of the publisher, each held to the numbers that had not begun to go out.
fn assert_delivered_after(broken: Broken, sizes: &[usize], expected: &[u64]) {
    let lost: Vec<_> = [Kept::Held, Kept::Dropped, Kept::ClosedByStop]
        .into_iter()
        .filter_map(|kept| {
            let got = delivered_after(broken, kept, sizes);
            let missed = expected.iter().any(|n| !got.contains(n));
            missed.then(|| format!("{kept:?}: arrived {got:?}, expected {expected:?}"))
        })
        .collect();
    assert!(lost.is_empty(), "lost after a break {broken:?}: {lost:?}");
}

#[test]
fn a_connection_broken_before_the_handshake_loses_nothing() {
    assert_delivered_after(Broken::BeforeHandshake, &[100], &[0]);
}

/// The message being sent when the connection breaks has no acknowledgement to be sent again by,
/// so what is held is the one waiting behind it.
#[test]
fn a_connection_broken_during_a_message_keeps_what_waits_behind_it() {
    assert_delivered_after(Broken::MidMessage, &[HUGE, 100], &[1]);
}
