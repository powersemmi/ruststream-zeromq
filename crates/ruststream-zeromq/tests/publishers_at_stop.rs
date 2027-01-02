//! What a stop does with what the publishers have accepted, and with the publishes still waiting.
//!
//! A service that has stopped ends its runtime, so each service here runs on a runtime of its own,
//! which is dropped right after `shutdown()`: what the stop did not deliver is then lost.

use std::collections::BTreeSet;
use std::sync::mpsc as std_mpsc;
use std::thread::{self, sleep as pause};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use omq_tokio::{Context as Zmq, MonitorEvent, Options, Socket, SocketType};
use ruststream::nonzero;
use ruststream::prelude::*;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, PublishPolicy, Subscribe, Subscriber,
};
use ruststream_zeromq::{
    ConnectedZmqFanout, ConnectedZmqQueue, ZmqEndpoint, ZmqError, ZmqFanout, ZmqFanoutPublish,
    ZmqQueue, ZmqQueuePublish,
};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{sleep, timeout};

use crate::loopback::address;
use crate::lost_copy::Warnings;

const SMALL: u64 = 500;
const LARGE: usize = 8 * 1024 * 1024;
/// The number of the message that shows the reader is there.
const WARM: u64 = u64::MAX;
/// How long nothing new may arrive before what has not arrived counts as lost.
const QUIET: Duration = Duration::from_secs(3);
/// How long something is waited for before it is called hung.
pub(crate) const HUNG: Duration = Duration::from_secs(30);
/// How long a publisher makes no progress before it is taken to be waiting for room.
const STALLED: Duration = Duration::from_millis(1500);
/// What a stop that has nothing to wait for takes at most.
const AT_ONCE: Duration = Duration::from_secs(1);

pub(crate) fn service_runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

fn body(number: u64, len: usize) -> BytesMut {
    let mut body = BytesMut::zeroed(len);
    body[..8].copy_from_slice(&number.to_be_bytes());
    body
}

fn number(payload: &[u8]) -> u64 {
    u64::from_be_bytes(payload[..8].try_into().expect("a number"))
}

pub(crate) async fn publish<P>(publisher: &P, name: &str, n: u64, len: usize)
where
    P: Publisher<Payload = ruststream::Take>,
{
    publisher
        .publish(OutgoingMessage::produced(name, body(n, len)), None)
        .await
        .map_err(|failed| failed.error().to_string())
        .expect("the publish is accepted");
}

/// A subscription of another process, on a runtime of its own, reading all the time.
pub(crate) struct Reader {
    got: std_mpsc::Receiver<u64>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Reader {
    pub(crate) fn start<B>(broker: B, name: &'static str) -> Self
    where
        B: Broker + Send + 'static,
        B::Connected: Subscribe,
    {
        let (seen, got) = std_mpsc::channel();
        let (stop, stopped) = oneshot::channel::<()>();
        let (ready, open) = std_mpsc::channel();
        let thread = thread::spawn(move || {
            service_runtime().block_on(async move {
                let connected = broker.connect().await.expect("the reader connects");
                let mut subscriber = connected.subscribe(name).await.expect("subscribes");
                ready.send(()).expect("the test waits");
                let read = async {
                    let mut stream = std::pin::pin!(subscriber.stream());
                    while let Some(delivery) = stream.next().await {
                        let delivery = delivery.expect("a delivery");
                        let _ = seen.send(number(delivery.payload()));
                    }
                };
                tokio::select! {
                    () = read => {}
                    _ = stopped => {}
                }
            });
        });
        open.recv_timeout(HUNG).expect("the reader opens");
        Self {
            got,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    /// Everything that arrives until all of `expected` has, or nothing has for [`QUIET`].
    pub(crate) fn arrived(&self, expected: u64) -> BTreeSet<u64> {
        let mut got = BTreeSet::new();
        while (got.len() as u64) < expected {
            match self.got.recv_timeout(QUIET) {
                Ok(WARM) => {}
                Ok(n) => {
                    got.insert(n);
                }
                Err(_) => break,
            }
        }
        got
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Publishes the warm-up message until the reader has it: the connection is up, and a PUB has the
/// reader's filter.
// Driven by the `block_on` of its test.
#[allow(clippy::future_not_send)]
async fn warm_up<P>(publisher: &P, name: &str, reader: &Reader)
where
    P: Publisher<Payload = ruststream::Take>,
{
    let started = Instant::now();
    loop {
        publish(publisher, name, WARM, 16).await;
        sleep(Duration::from_millis(50)).await;
        if reader.got.try_recv().is_ok() {
            return;
        }
        assert!(started.elapsed() < HUNG, "the reader never got a message");
    }
}

/// Publishes the load, stops the service and ends its runtime, and answers what arrived.
fn delivered<B, P>(
    service: B,
    publisher_of: fn(&B::Connected) -> P,
    name: &str,
    reader: &Reader,
    warm: bool,
    keep: bool,
) -> usize
where
    B: Broker,
    P: Publisher<Payload = ruststream::Take>,
{
    let runtime = service_runtime();
    let held = runtime.block_on(async {
        let connected = service.connect().await.expect("the service connects");
        let publisher = publisher_of(&connected);
        if warm {
            warm_up(&publisher, name, reader).await;
        }
        for n in 0..SMALL {
            publish(&publisher, name, n, 100).await;
        }
        publish(&publisher, name, SMALL, LARGE).await;
        let held = keep.then_some(publisher);
        timeout(HUNG, connected.shutdown())
            .await
            .expect("the stop ends")
            .expect("the stop succeeds");
        held
    });
    drop(runtime);
    drop(held);
    reader.arrived(SMALL + 1).len()
}

/// The reader is there and reads; everything a publish accepted arrives, whichever side dials.
#[test]
fn a_stop_delivers_what_publishers_accepted_to_a_reader_that_reads() {
    let mut lost = Vec::new();
    for keep in [true, false] {
        for service_binds in [false, true] {
            let at = address();
            let (queue, fan);
            if service_binds {
                let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at.clone())), "jobs");
                queue = delivered(
                    ZmqQueue::new(ZmqEndpoint::bind(at)),
                    ConnectedZmqQueue::publisher,
                    "jobs",
                    &reader,
                    true,
                    keep,
                );
                drop(reader);
                let at = address();
                let reader =
                    Reader::start(ZmqFanout::new(ZmqEndpoint::connect(at.clone())), "events");
                fan = delivered(
                    ZmqFanout::new(ZmqEndpoint::bind(at)),
                    ConnectedZmqFanout::publisher,
                    "events",
                    &reader,
                    true,
                    keep,
                );
            } else {
                let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at.clone())), "jobs");
                queue = delivered(
                    ZmqQueue::new(ZmqEndpoint::connect(at)),
                    ConnectedZmqQueue::publisher,
                    "jobs",
                    &reader,
                    true,
                    keep,
                );
                drop(reader);
                let at = address();
                let reader = Reader::start(ZmqFanout::new(ZmqEndpoint::bind(at.clone())), "events");
                fan = delivered(
                    ZmqFanout::new(ZmqEndpoint::connect(at)),
                    ConnectedZmqFanout::publisher,
                    "events",
                    &reader,
                    true,
                    keep,
                );
            }
            for (pattern, got) in [("queue", queue), ("fan-out", fan)] {
                if got as u64 != SMALL + 1 {
                    lost.push(format!(
                        "{pattern} service_binds={service_binds} publisher_held={keep}: {got}"
                    ));
                }
            }
            pause(Duration::from_millis(200));
        }
    }
    assert!(
        lost.is_empty(),
        "of {} messages arrived: {lost:#?}",
        SMALL + 1
    );
}

/// A queue publisher that stops right after its first publish, before its connection is ready.
#[test]
fn a_stop_delivers_what_a_fresh_connection_has_not_sent_yet() {
    for keep in [true, false] {
        for _ in 0..5 {
            let at = address();
            let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at.clone())), "jobs");
            let got = delivered(
                ZmqQueue::new(ZmqEndpoint::connect(at)),
                ConnectedZmqQueue::publisher,
                "jobs",
                &reader,
                false,
                keep,
            );
            assert_eq!(got as u64, SMALL + 1, "publisher held: {keep}");
            pause(Duration::from_millis(100));
        }
    }
}

/// A peer of another process that never reads.
async fn unread(kind: SocketType, service_binds: bool, at: &str) -> Socket {
    let socket = Zmq::current().socket(kind, Options::default().recv_hwm(1).linger(Duration::ZERO));
    if kind == SocketType::Sub {
        socket.subscribe(Bytes::new()).await.expect("subscribes");
    }
    if service_binds {
        socket.connect(at).await.expect("dials");
    } else {
        socket.bind(at).await.expect("binds");
    }
    socket
}

/// Publishes small messages until the SUB `peer` has one: its filter has reached the publisher, so
/// what is published from here on is queued for it. A PUB drops what it sends before that, and
/// drops are never held back.
async fn heard<P>(publisher: &P, name: &str, peer: &Socket)
where
    P: Publisher<Payload = ruststream::Take>,
{
    timeout(HUNG, async {
        loop {
            publish(publisher, name, WARM, 16).await;
            let got = timeout(Duration::from_millis(50), peer.recv()).await;
            if got.is_ok_and(|got| got.is_ok()) {
                return;
            }
        }
    })
    .await
    .expect("the peer's filter arrives");
}

/// Publishes large messages until one waits for room, and leaves none waiting.
async fn fill<P>(publisher: &P, name: &str, case: &str)
where
    P: Publisher<Payload = ruststream::Take>,
{
    for n in 0..10_000 {
        if timeout(STALLED, publish(publisher, name, n, 64 * 1024))
            .await
            .is_err()
        {
            println!("{case}: held back after {n}");
            return;
        }
        // The peer and its socket share the runtime.
        tokio::task::yield_now().await;
    }
    panic!("{case}: the peer that does not read never held the publisher back");
}

/// Publishes until a publish fails, and answers how it failed, after how long from `stopped`, and
/// whether the message came back whole.
async fn refused_at_the_stop<P>(
    publisher: P,
    name: &str,
    waiting: mpsc::UnboundedSender<()>,
) -> (ZmqError, Instant, bool)
where
    P: Publisher<Payload = ruststream::Take, Error = ZmqError>,
{
    for n in 0..100_000 {
        let message = OutgoingMessage::produced(name, body(n, 64 * 1024));
        match publisher.publish(message, None).await {
            Ok(()) => {
                let _ = waiting.send(());
            }
            Err(failed) => {
                let at = Instant::now();
                let error = failed.error().to_string();
                let whole = failed.into_message().is_some_and(|message| {
                    message.name() == name && message.payload()[..] == body(n, 64 * 1024)[..]
                });
                let error = if error == ZmqError::NotConnected.to_string() {
                    ZmqError::NotConnected
                } else {
                    ZmqError::Receive(error)
                };
                return (error, at, whole);
            }
        }
    }
    panic!("the peer that does not read never held the publisher back");
}

async fn assert_refused_at_once<B, P>(connected: B, publisher: P, name: &'static str, case: &str)
where
    B: ConnectedBroker<Error = ZmqError>,
    P: Publisher<Payload = ruststream::Take, Error = ZmqError> + Send + Sync + 'static,
{
    let (seen, mut progress) = mpsc::unbounded_channel();
    let publishing = tokio::spawn(refused_at_the_stop(publisher, name, seen));
    while timeout(STALLED, progress.recv())
        .await
        .is_ok_and(|p| p.is_some())
    {}
    assert!(!publishing.is_finished(), "{case}: no publish was waiting");
    let stopped = Instant::now();
    let publishing = async {
        timeout(HUNG, publishing)
            .await
            .unwrap_or_else(|_| panic!("{case}: the waiting publish never ended"))
            .expect("the publishing task")
    };
    let (stopping, (error, at, whole)) =
        tokio::join!(timeout(HUNG, connected.shutdown()), publishing);
    stopping
        .expect("the stop ends")
        .map_err(|_| ())
        .expect("the stop succeeds");
    assert!(
        matches!(error, ZmqError::NotConnected),
        "{case}: refused with {error}"
    );
    assert!(whole, "{case}: the message did not come back whole");
    let took = at - stopped;
    assert!(took < AT_ONCE, "{case}: refused after {took:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_waiting_for_room_at_a_stop_gets_its_message_back() {
    for service_binds in [true, false] {
        let case = format!("service binds: {service_binds}");
        let at = address();
        let peer = unread(SocketType::Pull, service_binds, &at).await;
        if service_binds {
            let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            assert_refused_at_once(connected, publisher, "jobs", &format!("queue, {case}")).await;
        } else {
            let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            assert_refused_at_once(connected, publisher, "jobs", &format!("queue, {case}")).await;
        }
        drop(peer);
        let at = address();
        let peer = unread(SocketType::Sub, service_binds, &at).await;
        if service_binds {
            let connected = ZmqFanout::new(ZmqEndpoint::bind(at.clone()))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            heard(&publisher, "events", &peer).await;
            assert_refused_at_once(connected, publisher, "events", &format!("fan-out, {case}"))
                .await;
        } else {
            let connected = ZmqFanout::new(ZmqEndpoint::connect(at.clone()))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            heard(&publisher, "events", &peer).await;
            assert_refused_at_once(connected, publisher, "events", &format!("fan-out, {case}"))
                .await;
        }
        drop(peer);
    }
}

/// How long the stop of `connected` takes.
async fn stop_time<B>(connected: B) -> Duration
where
    B: ConnectedBroker,
{
    let started = Instant::now();
    timeout(HUNG, connected.shutdown())
        .await
        .expect("the stop ends")
        .map_err(|_| ())
        .expect("the stop succeeds");
    started.elapsed()
}

#[test]
fn a_stop_with_nothing_queued_does_not_wait() {
    for service_binds in [true, false] {
        let at = address();
        let runtime = service_runtime();
        let (reader, took) = if service_binds {
            let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at.clone())), "jobs");
            let took = runtime.block_on(async {
                let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
                    .connect()
                    .await
                    .expect("connects");
                let publisher = connected.publisher();
                warm_up(&publisher, "jobs", &reader).await;
                sleep(Duration::from_millis(200)).await;
                stop_time(connected).await
            });
            (reader, took)
        } else {
            let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at.clone())), "jobs");
            let took = runtime.block_on(async {
                let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
                    .connect()
                    .await
                    .expect("connects");
                let publisher = connected.publisher();
                warm_up(&publisher, "jobs", &reader).await;
                sleep(Duration::from_millis(200)).await;
                stop_time(connected).await
            });
            (reader, took)
        };
        assert!(
            took < AT_ONCE,
            "with a reader, binds {service_binds}: {took:?}"
        );
        drop(reader);
    }
    // Nobody at all: a bound PUB drops what it is given.
    let took = service_runtime().block_on(async {
        let connected = ZmqFanout::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        publish(&publisher, "events", 0, 100).await;
        stop_time(connected).await
    });
    assert!(took < AT_ONCE, "with nobody: {took:?}");
}

/// The stop of a publisher whose peer never reads ends at its limit and says what that cost, once
/// for each socket, and the limit is one for all of them. The runtime has one thread, so that the
/// warnings are captured on it.
#[test]
fn a_peer_that_never_reads_holds_a_stop_for_one_limit_and_is_reported() {
    let (log, _capture) = Warnings::capture();
    let runtime = Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let at = address();
    let fan_at = address();
    let (queue_took, fan_took) = runtime.block_on(async {
        let peer = unread(SocketType::Pull, false, &at).await;
        let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
            .connect()
            .await
            .expect("connects");
        let (one, other) = (connected.publisher(), connected.publisher());
        fill(&one, "jobs", "one").await;
        fill(&other, "jobs", "other").await;
        let queue_took = stop_time(connected).await;
        drop(peer);

        let peer = unread(SocketType::Sub, false, &fan_at).await;
        let connected = ZmqFanout::new(ZmqEndpoint::connect(fan_at.clone()))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        heard(&publisher, "events", &peer).await;
        fill(&publisher, "events", "fan").await;
        let fan_took = stop_time(connected).await;
        drop(peer);
        (queue_took, fan_took)
    });
    for took in <[Duration; 2]>::from((queue_took, fan_took)) {
        assert!(
            took > Duration::from_millis(4500) && took < Duration::from_millis(7500),
            "the stop took {took:?}"
        );
    }
    let lost: Vec<_> = log
        .lines()
        .into_iter()
        .filter(|line| line.contains("is lost"))
        .collect();
    assert_eq!(lost.len(), 3, "{lost:#?}");
}

/// A publisher that dials a subscription of its own service: nobody reads what it sent once the
/// service stops, so the stop does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_does_not_wait_for_a_publisher_to_its_own_subscription() {
    let connected = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .read_ahead(nonzero!(8_usize))
        .connect()
        .await
        .expect("connects");
    let unread = connected.subscribe("jobs").await.expect("subscribes");
    let publisher = connected.publisher();
    fill(&publisher, "jobs", "own").await;
    let took = stop_time(connected).await;
    assert!(took < AT_ONCE, "the stop took {took:?}");
    drop(unread);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clone_after_a_stop_gets_its_message_back() {
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(at))
        .connect()
        .await
        .expect("connects");
    let publisher = connected.publisher();
    publish(&publisher, "jobs", 0, 16).await;
    let clone = publisher.clone();
    stop_time(connected).await;
    for publisher in [publisher, clone] {
        let failed = publisher
            .publish(OutgoingMessage::produced("jobs", body(7, 16)), None)
            .await
            .expect_err("refused");
        assert!(matches!(failed.error(), ZmqError::NotConnected));
        let returned = failed.into_message().expect("the message comes back");
        assert_eq!(number(returned.payload()), 7);
    }
}

/// The limit is one of a stop: a publisher dropped in a running service delivers for as long as
/// it takes.
#[test]
fn a_publisher_dropped_in_a_running_service_delivers_to_a_peer_that_comes_late() {
    let at = address();
    let runtime = service_runtime();
    let connected = runtime.block_on(async {
        let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        for n in 0..SMALL {
            publish(&publisher, "jobs", n, 100).await;
        }
        publish(&publisher, "jobs", SMALL, LARGE).await;
        connected
    });
    pause(Duration::from_millis(6500));
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at)), "jobs");
    assert_eq!(reader.arrived(SMALL + 1).len() as u64, SMALL + 1);
    runtime.block_on(async { connected.shutdown().await.expect("shuts down") });
}

/// Publishes through `publisher` while `connected` stops between the publish's first look at the
/// broker and the end of its attach, and checks the message comes back. The runtime has one
/// thread, so the attach has not run when the stop is called.
async fn assert_returned_by_an_attach_the_stop_overtook<B, P>(
    connected: B,
    publisher: P,
    name: &str,
    case: &str,
) where
    B: ConnectedBroker<Error = ZmqError>,
    P: Publisher<Payload = ruststream::Take, Error = ZmqError>,
{
    let publishing = publisher.publish(OutgoingMessage::produced(name, body(7, 16)), None);
    let mut publishing = std::pin::pin!(publishing);
    assert!(
        futures::poll!(&mut publishing).is_pending(),
        "{case}: attached at once"
    );
    let (stop, outcome) = tokio::join!(connected.shutdown(), publishing);
    stop.map_err(|_| ()).expect("the stop succeeds");
    let failed = outcome.expect_err("the broker stopped before the socket was there");
    assert!(matches!(failed.error(), ZmqError::NotConnected), "{case}");
    let returned = failed.into_message().expect("the message comes back");
    assert_eq!(number(returned.payload()), 7, "{case}");
}

#[tokio::test]
async fn a_publish_whose_attach_the_stop_overtakes_gets_its_message_back() {
    let connected = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .connect()
        .await
        .expect("connects");
    let subscriber = connected.subscribe("jobs").await.expect("subscribes");
    let publisher = connected.publisher();
    assert_returned_by_an_attach_the_stop_overtook(connected, publisher, "jobs", "queue").await;
    drop(subscriber);

    let connected = ZmqFanout::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .connect()
        .await
        .expect("connects");
    let subscriber = connected.subscribe("events").await.expect("subscribes");
    let publisher = connected.publisher();
    assert_returned_by_an_attach_the_stop_overtook(connected, publisher, "events", "fan-out").await;
    drop(subscriber);
}

/// A publisher listens, readers of other processes dial it, and only then does this service open
/// its own subscription, which the publisher dials from then on. The readers it accepted are still
/// waited for, though its own subscription is not.
#[test]
fn a_stop_delivers_to_the_readers_a_publisher_accepted_before_it_dialed_its_own_subscription() {
    for keep in [true, false] {
        let at = address();
        let runtime = service_runtime();
        let readers: Vec<_> = (0..2)
            .map(|_| Reader::start(ZmqFanout::new(ZmqEndpoint::connect(at.clone())), "events"))
            .collect();
        let held = runtime.block_on(async {
            let connected = ZmqFanout::new(ZmqEndpoint::bind(at))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            for reader in &readers {
                warm_up(&publisher, "events", reader).await;
            }
            let own = connected.subscribe("events").await.expect("subscribes");
            drop(own);
            for n in 0..SMALL {
                publish(&publisher, "events", n, 100).await;
            }
            publish(&publisher, "events", SMALL, LARGE).await;
            let held = keep.then_some(publisher);
            // A dropped publisher is gone well before the stop, as a handler's is.
            sleep(Duration::from_millis(100)).await;
            stop_time(connected).await;
            held
        });
        drop(runtime);
        drop(held);
        for reader in &readers {
            let got = reader.arrived(SMALL + 1).len() as u64;
            assert_eq!(got, SMALL + 1, "publisher held: {keep}");
        }
        pause(Duration::from_millis(200));
    }
}

/// The same publisher with nothing queued for anyone but the subscription of its own service,
/// which has closed: the stop does not wait.
#[test]
fn a_stop_does_not_wait_for_what_only_a_closed_own_subscription_was_sent() {
    let at = address();
    let runtime = service_runtime();
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at.clone())), "jobs");
    let took = runtime.block_on(async {
        let connected = ZmqQueue::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        warm_up(&publisher, "jobs", &reader).await;
        sleep(Duration::from_millis(200)).await;
        drop(reader);
        let own = connected.subscribe("jobs").await.expect("subscribes");
        drop(own);
        sleep(Duration::from_millis(200)).await;
        for n in 0..SMALL {
            publish(&publisher, "jobs", n, 100).await;
        }
        drop(publisher);
        sleep(Duration::from_millis(100)).await;
        stop_time(connected).await
    });
    assert!(took < AT_ONCE, "the stop took {took:?}");
}

/// How many times a publisher listens, its own subscription takes over, and both go.
const CYCLES: usize = 100;

/// Publishes until the subscription of the same service has a message, which shows the publisher
/// dials it: a PUB drops what it sends before the subscription's filter arrives.
// Driven by the test's own runtime.
#[allow(clippy::future_not_send)]
async fn reach_own<P, S>(publisher: &P, mut own: S, name: &str)
where
    P: Publisher<Payload = ruststream::Take>,
    S: Subscriber,
{
    let mut stream = std::pin::pin!(own.stream());
    loop {
        publish(publisher, name, 0, 16).await;
        if let Ok(delivery) = timeout(Duration::from_millis(50), stream.next()).await {
            delivery.expect("open").expect("a delivery");
            return;
        }
    }
}

/// Waits until the runtime has `expected` tasks.
async fn tasks_settle(expected: usize) {
    let alive = || Handle::current().metrics().num_alive_tasks();
    let settled = timeout(Duration::from_secs(10), async {
        while alive() != expected {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(settled.is_ok(), "{} tasks, {expected} before", alive());
}

/// A publisher that listened on the endpoint and then dialed its own service's subscription
/// leaves nothing behind once both are dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_publishers_of_a_running_service_leave_no_task_behind() {
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address()))
        .connect()
        .await
        .expect("connects");
    let fan_out = ZmqFanout::new(ZmqEndpoint::bind(address()))
        .connect()
        .await
        .expect("connects");
    let before = Handle::current().metrics().num_alive_tasks();
    for _ in 0..CYCLES {
        let publisher = ZmqQueuePublish.pair(&queue).await.expect("pairs");
        let own = queue.subscribe("jobs").await.expect("subscribes");
        reach_own(&publisher, own, "jobs").await;
        drop(publisher);
        let publisher = ZmqFanoutPublish.pair(&fan_out).await.expect("pairs");
        let own = fan_out.subscribe("events").await.expect("subscribes");
        reach_own(&publisher, own, "events").await;
        drop(publisher);
    }
    tasks_settle(before).await;
    queue.shutdown().await.expect("the stop succeeds");
    fan_out.shutdown().await.expect("the stop succeeds");
}

/// What a dropped publisher had queued for its closed own subscription goes to the next one on
/// the address.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_queued_for_a_closed_own_subscription_reaches_the_next_one() {
    let connected = ZmqQueue::new(ZmqEndpoint::bind(address()))
        .connect()
        .await
        .expect("connects");
    let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
    drop(connected.subscribe("jobs").await.expect("subscribes"));
    // The socket notices that the connection has gone.
    sleep(Duration::from_millis(200)).await;
    publish(&publisher, "jobs", 7, 16).await;
    drop(publisher);
    // A dropped publisher is gone well before the next subscription opens.
    sleep(Duration::from_millis(200)).await;
    let mut next = connected.subscribe("jobs").await.expect("subscribes");
    let mut stream = std::pin::pin!(next.stream());
    let delivery = timeout(QUIET, stream.next()).await.expect("a delivery");
    let delivery = delivery.expect("open").expect("a delivery");
    assert_eq!(number(delivery.payload()), 7);
}

/// A publisher dropped while a peer it accepted still has messages to take is waited for, up to
/// the limit, though its own subscription took the endpoint over since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_the_accepted_readers_of_a_dropped_publisher() {
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
        .connect()
        .await
        .expect("connects");
    let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
    let peer = unread(SocketType::Pull, true, &at).await;
    fill(&publisher, "jobs", "accepted").await;
    drop(connected.subscribe("jobs").await.expect("subscribes"));
    drop(publisher);
    // A dropped publisher is gone well before the stop, as a handler's is.
    sleep(Duration::from_millis(100)).await;
    let took = stop_time(connected).await;
    assert!(took > AT_ONCE, "the stop took {took:?}");
    drop(peer);
}

/// A direct `shutdown()` while the subscription is still open takes nothing from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_takes_nothing_queued_for_an_own_subscription_that_is_open() {
    let at = address();
    let connected = ZmqFanout::new(ZmqEndpoint::bind(at))
        .connect()
        .await
        .expect("connects");
    let publisher = connected.publisher();
    publish(&publisher, "events", WARM, 16).await;
    let mut own = connected.subscribe("events").await.expect("subscribes");
    for n in 0..SMALL {
        publish(&publisher, "events", n, 100).await;
    }
    publish(&publisher, "events", SMALL, LARGE).await;
    drop(publisher);
    let took = stop_time(connected).await;
    assert!(took < AT_ONCE, "the stop took {took:?}");
    let mut stream = std::pin::pin!(own.stream());
    let mut got = BTreeSet::new();
    while got.len() as u64 <= SMALL {
        let next = timeout(QUIET, stream.next()).await.expect("a delivery");
        got.insert(number(next.expect("open").expect("a delivery").payload()));
    }
}

/// Runs the stop of a broker whose publisher listens at `at` and whose peer does not read to its
/// limit, and answers what a subscription of another broker on that address got at once after it.
async fn bound_after_a_stop_at_the_limit(at: &str, fan_out: bool) -> Result<(), String> {
    let kind = if fan_out {
        SocketType::Sub
    } else {
        SocketType::Pull
    };
    let peer = unread(kind, true, at).await;
    let bound = if fan_out {
        let connected = ZmqFanout::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        heard(&publisher, "events", &peer).await;
        fill(&publisher, "events", "fan-out").await;
        connected.shutdown().await.expect("the stop succeeds");
        let next = ZmqFanout::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("the next broker connects");
        next.subscribe("events").await.map(drop)
    } else {
        let connected = ZmqQueue::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("connects");
        let publisher = connected.publisher();
        fill(&publisher, "jobs", "queue").await;
        connected.shutdown().await.expect("the stop succeeds");
        let next = ZmqQueue::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("the next broker connects");
        next.subscribe("jobs").await.map(drop)
    };
    drop(peer);
    bound.map_err(|error| error.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_that_reaches_its_limit_leaves_the_address_free() {
    for fan_out in [false, true] {
        let bound = bound_after_a_stop_at_the_limit(&address(), fan_out).await;
        assert_eq!(bound, Ok(()), "fan-out: {fan_out}");
    }
}

/// The readers a publisher accepted are waited for while the subscription that took the endpoint
/// over is still open, whether the publisher is held or dropped.
#[test]
fn a_stop_delivers_to_accepted_readers_beside_an_own_subscription_that_is_open() {
    for keep in [true, false] {
        let at = address();
        let runtime = service_runtime();
        let reader = Reader::start(ZmqFanout::new(ZmqEndpoint::connect(at.clone())), "events");
        let held = runtime.block_on(async {
            let connected = ZmqFanout::new(ZmqEndpoint::bind(at))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            warm_up(&publisher, "events", &reader).await;
            let own = connected.subscribe("events").await.expect("subscribes");
            for n in 0..SMALL {
                publish(&publisher, "events", n, 100).await;
            }
            publish(&publisher, "events", SMALL, LARGE).await;
            let held = keep.then_some(publisher);
            stop_time(connected).await;
            (held, own)
        });
        drop(runtime);
        drop(held);
        let got = reader.arrived(SMALL + 1).len() as u64;
        assert_eq!(got, SMALL + 1, "publisher held: {keep}");
    }
}

/// What a publisher had queued for the closed subscription of its own service goes with the stop:
/// a broker that listens on the address after it gets nothing of the stopped one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_broker_sends_nothing_to_the_next_one_on_its_address() {
    for keep in [true, false] {
        let at = address();
        let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
            .connect()
            .await
            .expect("connects");
        let own = connected.subscribe("jobs").await.expect("subscribes");
        let publisher = connected.publisher();
        reach_own(&publisher, own, "jobs").await;
        // The socket notices that the connection has gone.
        sleep(Duration::from_millis(200)).await;
        publish(&publisher, "jobs", 7, 16).await;
        let held = keep.then_some(publisher);
        sleep(Duration::from_millis(100)).await;
        let took = stop_time(connected).await;
        assert!(took < AT_ONCE, "publisher held: {keep}: {took:?}");

        let next = ZmqQueue::new(ZmqEndpoint::bind(at))
            .connect()
            .await
            .expect("the next broker connects");
        let mut next = next.subscribe("jobs").await.expect("subscribes");
        let mut stream = std::pin::pin!(next.stream());
        let late = timeout(QUIET, stream.next()).await;
        assert!(late.is_err(), "publisher held: {keep}: a message arrived");
        drop(held);
    }
}

/// Another process has taken the address of the closed subscription and reads there, more slowly
/// than the publisher sends: what the publisher accepted for it is delivered by the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_delivers_to_a_reader_that_took_the_address_of_a_closed_own_subscription() {
    const QUEUED: u64 = 40;
    // Whether the publisher accepted a peer before the subscription took its endpoint over, and
    // whether it is held at the stop.
    for (accepted, keep) in [(false, true), (false, false), (true, true), (true, false)] {
        let case = format!("accepted a peer: {accepted}, publisher held: {keep}");
        let at = address();
        let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
            .connect()
            .await
            .expect("connects");
        let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
        let dialed = if accepted {
            let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at.clone())), "jobs");
            warm_up(&publisher, "jobs", &reader).await;
            Some(reader)
        } else {
            None
        };
        drop(connected.subscribe("jobs").await.expect("subscribes"));
        // The socket notices that the connection has gone.
        sleep(Duration::from_millis(300)).await;

        let other = ZmqQueue::new(ZmqEndpoint::bind(at))
            .read_ahead(nonzero!(1))
            .connect()
            .await
            .expect("the address is free");
        let mut other = other.subscribe("jobs").await.expect("subscribes");
        {
            let mut stream = std::pin::pin!(other.stream());
            timeout(HUNG, async {
                loop {
                    publish(&publisher, "jobs", WARM, 16).await;
                    if let Ok(first) = timeout(Duration::from_millis(50), stream.next()).await {
                        first.expect("open").expect("a delivery");
                        return;
                    }
                }
            })
            .await
            .expect("the publisher dials the address again");
        }
        for n in 0..QUEUED {
            publish(&publisher, "jobs", n, 1024 * 1024).await;
        }
        let held = keep.then_some(publisher);
        let (_, mut got) = tokio::join!(stop_time(connected), async {
            // Longer than a connection of the closed subscription is given to end.
            sleep(Duration::from_secs(1)).await;
            yielded(other).await
        });
        if let Some(dialed) = dialed {
            got.extend(dialed.arrived(QUEUED - got.iter().filter(|n| **n != WARM).count() as u64));
        }
        got.remove(&WARM);
        assert_eq!(got.len() as u64, QUEUED, "{case}");
        drop(held);
    }
}

/// The subscription goes with messages on their way to it, and the stop follows at once, as the
/// runtime does it: their connection is no reader to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_right_after_an_own_subscription_closed_waits_for_nobody() {
    for keep in [true, false] {
        let connected = ZmqQueue::new(ZmqEndpoint::bind(address()))
            .read_ahead(nonzero!(1))
            .connect()
            .await
            .expect("connects");
        let own = connected.subscribe("jobs").await.expect("subscribes");
        let publisher = connected.publisher();
        for n in 0..40 {
            publish(&publisher, "jobs", n, 1024 * 1024).await;
        }
        let held = keep.then_some(publisher);
        drop(own);
        let took = stop_time(connected).await;
        assert!(took < AT_ONCE, "publisher held: {keep}: {took:?}");
        drop(held);
    }
}

/// What `subscriber` yields until nothing new has arrived for [`QUIET`].
async fn yielded<S: Subscriber>(mut subscriber: S) -> BTreeSet<u64> {
    let mut stream = std::pin::pin!(subscriber.stream());
    let mut got = BTreeSet::new();
    while let Ok(Some(delivery)) = timeout(QUIET, stream.next()).await {
        got.insert(number(delivery.expect("a delivery").payload()));
    }
    got
}

/// The limit is one of a stop: a broker dropped with its publisher and never shut down has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_dropped_without_a_stop_delivers_to_a_peer_that_comes_late() {
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
        .connect()
        .await
        .expect("connects");
    let publisher = connected.publisher();
    for n in 0..SMALL {
        publish(&publisher, "jobs", n, 100).await;
    }
    drop(connected);
    drop(publisher);
    // Longer than a stop gives a delivery.
    sleep(Duration::from_millis(6500)).await;
    let late = ZmqQueue::new(ZmqEndpoint::bind(at))
        .connect()
        .await
        .expect("the late peer connects");
    let got = yielded(late.subscribe("jobs").await.expect("subscribes")).await;
    assert_eq!(got.len() as u64, SMALL);
}

/// A subscription that took the place of a closed one on the address is an open one to a stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_takes_nothing_queued_for_an_own_subscription_that_reopened() {
    const QUEUED: u64 = 40;
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
        .connect()
        .await
        .expect("connects");
    let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at)), "jobs");
    warm_up(&publisher, "jobs", &reader).await;
    drop(connected.subscribe("jobs").await.expect("subscribes"));
    drop(reader);
    // The socket notices that both connections have gone.
    sleep(Duration::from_millis(300)).await;
    let mut own = connected.subscribe("jobs").await.expect("subscribes");
    {
        let mut stream = std::pin::pin!(own.stream());
        publish(&publisher, "jobs", WARM, 16).await;
        let first = timeout(HUNG, stream.next()).await.expect("dials again");
        first.expect("open").expect("a delivery");
    }
    for n in 0..QUEUED {
        publish(&publisher, "jobs", n, 1024 * 1024).await;
    }
    stop_time(connected).await;
    assert_eq!(yielded(own).await.len() as u64, QUEUED);
}

/// The same with the messages still in the publisher's own queue at the stop: the subscription
/// takes one ahead, and no peer the publisher accepted is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_keeps_what_is_still_queued_for_an_own_subscription_that_reopened() {
    const QUEUED: u64 = 40;
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::bind(at.clone()))
        .read_ahead(nonzero!(1))
        .connect()
        .await
        .expect("connects");
    let publisher = ZmqQueuePublish.pair(&connected).await.expect("pairs");
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::connect(at)), "jobs");
    warm_up(&publisher, "jobs", &reader).await;
    drop(connected.subscribe("jobs").await.expect("subscribes"));
    drop(reader);
    // The socket notices that both connections have gone.
    sleep(Duration::from_millis(300)).await;
    let mut own = connected.subscribe("jobs").await.expect("subscribes");
    {
        let mut stream = std::pin::pin!(own.stream());
        publish(&publisher, "jobs", WARM, 16).await;
        let first = timeout(HUNG, stream.next()).await.expect("dials again");
        first.expect("open").expect("a delivery");
    }
    for n in 0..QUEUED {
        publish(&publisher, "jobs", n, 1024 * 1024).await;
    }
    stop_time(connected).await;
    assert_eq!(yielded(own).await.len() as u64, QUEUED);
}

/// How many publishers the tests of short-lived publishers make.
const ONE_MESSAGE_EACH: u64 = 50;
/// How long a stop gives a socket to deliver what it accepted.
const LIMIT: Duration = Duration::from_secs(5);

/// Makes a publisher, publishes `n` through it and drops it.
async fn publish_once(connected: &ConnectedZmqQueue<impl ruststream_zeromq::EndpointRole>, n: u64) {
    let publisher = ZmqQueuePublish.pair(connected).await.expect("pairs");
    publish(&publisher, "jobs", n, 16).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publishers_made_for_each_message_share_one_socket_while_nobody_listens() {
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
        .connect()
        .await
        .expect("connects");
    for n in 0..ONE_MESSAGE_EACH {
        publish_once(&connected, n).await;
    }
    let peer = Zmq::current().socket(SocketType::Pull, Options::default());
    let mut events = peer.monitor();
    peer.bind(at.as_str()).await.expect("binds");
    for _ in 0..ONE_MESSAGE_EACH {
        timeout(HUNG, peer.recv())
            .await
            .expect("a message in time")
            .expect("a message");
    }
    // Every connection that delivered a message has its handshake reported by now.
    let mut handshakes = 0;
    while let Ok(event) = events.try_recv() {
        if matches!(event, MonitorEvent::HandshakeSucceeded { .. }) {
            handshakes += 1;
        }
    }
    assert_eq!(handshakes, 1);
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test]
async fn a_stop_waits_one_limit_and_warns_once_for_publishers_made_for_each_message() {
    let (log, _capturing) = Warnings::capture();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(address()))
        .connect()
        .await
        .expect("connects");
    for n in 0..ONE_MESSAGE_EACH {
        publish_once(&connected, n).await;
    }
    let stopping = Instant::now();
    connected.shutdown().await.expect("shuts down");
    // Nobody takes what is queued, so the stop waits to its limit and no further.
    let stopped = stopping.elapsed();
    assert!(stopped >= LIMIT && stopped < LIMIT + AT_ONCE, "{stopped:?}");
    let warnings = log.lines();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publisher_dropped_while_its_peer_is_connected_leaves_no_task_behind() {
    let at = address();
    let peer = Zmq::current().socket(SocketType::Pull, Options::default());
    peer.bind(at.as_str()).await.expect("binds");
    let connected = ZmqQueue::new(ZmqEndpoint::connect(at))
        .connect()
        .await
        .expect("connects");
    let before = Handle::current().metrics().num_alive_tasks();
    let publisher = connected.publisher();
    publish(&publisher, "jobs", 0, 16).await;
    // The peer has it, so the publisher's socket is connected when the publisher goes.
    timeout(HUNG, peer.recv())
        .await
        .expect("a message in time")
        .expect("a message");
    drop(publisher);
    tasks_settle(before).await;
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_peer_takes_what_publishers_made_for_each_message_in_order() {
    let at = address();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
        .connect()
        .await
        .expect("connects");
    let before = Handle::current().metrics().num_alive_tasks();
    for n in 0..ONE_MESSAGE_EACH {
        publish_once(&connected, n).await;
    }
    let peer = ZmqQueue::new(ZmqEndpoint::bind(at))
        .connect()
        .await
        .expect("connects");
    let mut subscriber = peer.subscribe("jobs").await.expect("subscribes");
    let mut got = Vec::new();
    {
        let mut stream = std::pin::pin!(subscriber.stream());
        while got.len() < usize::try_from(ONE_MESSAGE_EACH).expect("a count") {
            let delivery = timeout(HUNG, stream.next())
                .await
                .expect("a delivery in time")
                .expect("open")
                .expect("a delivery");
            got.push(number(delivery.payload()));
        }
    }
    assert_eq!(got, (0..ONE_MESSAGE_EACH).collect::<Vec<_>>());
    // The peer took everything, so the socket kept aside has closed: what is left of the tasks
    // is the subscription's.
    drop(subscriber);
    peer.shutdown().await.expect("the peer stops");
    tasks_settle(before).await;
    connected.shutdown().await.expect("shuts down");
}

#[test]
fn a_peer_that_comes_during_a_stop_takes_what_publishers_made_for_each_message_left() {
    let at = address();
    let runtime = service_runtime();
    let connected = runtime.block_on(async {
        let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
            .connect()
            .await
            .expect("connects");
        for n in 0..ONE_MESSAGE_EACH {
            publish_once(&connected, n).await;
        }
        connected
    });
    let stop = runtime.spawn(connected.shutdown());
    pause(Duration::from_secs(1));
    assert!(
        !stop.is_finished(),
        "the stop waits for the queued messages"
    );
    let reader = Reader::start(ZmqQueue::new(ZmqEndpoint::bind(at)), "jobs");
    assert_eq!(
        reader.arrived(ONE_MESSAGE_EACH),
        (0..ONE_MESSAGE_EACH).collect::<BTreeSet<_>>()
    );
    runtime
        .block_on(stop)
        .expect("the stop runs")
        .map_err(|_| ())
        .expect("the stop succeeds");
}

#[tokio::test]
async fn a_stop_that_overtakes_a_publisher_taking_the_socket_left_behind_returns_its_message() {
    let (log, _capturing) = Warnings::capture();
    let connected = ZmqQueue::new(ZmqEndpoint::connect(address()))
        .connect()
        .await
        .expect("connects");
    publish_once(&connected, 0).await;
    let publisher = connected.publisher();
    assert_returned_by_an_attach_the_stop_overtook(connected, publisher, "jobs", "queue").await;
    // The message accepted before the stop was still waited for, and is reported.
    let warnings = log.lines();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_broker_does_not_take_the_socket_another_broker_left_behind() {
    let at = address();
    let mut brokers = Vec::new();
    for n in 0..2 {
        let connected = ZmqQueue::new(ZmqEndpoint::connect(at.clone()))
            .connect()
            .await
            .expect("connects");
        publish_once(&connected, n).await;
        brokers.push(connected);
    }
    let peer = Zmq::current().socket(SocketType::Pull, Options::default());
    let mut events = peer.monitor();
    peer.bind(at.as_str()).await.expect("binds");
    // Counted as they come: a socket left behind closes once its message is taken.
    let two_connections = async {
        let mut connections = 0;
        while connections < 2 {
            if let MonitorEvent::HandshakeSucceeded { .. } = events.recv().await.expect("an event")
            {
                connections += 1;
            }
        }
    };
    timeout(Duration::from_secs(10), two_connections)
        .await
        .expect("each broker dials with a socket of its own");
    for connected in brokers {
        connected.shutdown().await.expect("shuts down");
    }
}

/// A PUB with no peer holds no message, so nothing of it is kept.
#[tokio::test]
async fn a_fan_out_publisher_dropped_while_nobody_listens_leaves_no_task_behind() {
    let connected = ZmqFanout::new(ZmqEndpoint::connect(address()))
        .connect()
        .await
        .expect("connects");
    let before = Handle::current().metrics().num_alive_tasks();
    for n in 0..ONE_MESSAGE_EACH {
        let publisher = connected.publisher();
        publish(&publisher, "events", n, 16).await;
    }
    tasks_settle(before).await;
    connected.shutdown().await.expect("shuts down");
}
