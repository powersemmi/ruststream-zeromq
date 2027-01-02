//! A closed subscription frees its address: the next one opens on it, and a stopped broker leaves
//! it to whoever binds next.

use std::hint::spin_loop;
use std::net::TcpListener;
use std::pin::pin;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, poll};
use omq_tokio::{Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, PublishPolicy, Publisher,
    Subscribe, Subscriber, Take,
};
use ruststream_zeromq::{
    ConnectedZmqQueue, ConnectedZmqRpc, ZmqEndpoint, ZmqFanout, ZmqFanoutPublish, ZmqQueue,
    ZmqQueuePublish, ZmqRequest, ZmqRpc, ZmqRpcPublisher, ZmqRpcSubscriber,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Handle};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinHandle, yield_now};
use tokio::time::{sleep, timeout};

use crate::loopback::{address, release};
use crate::lost_copy::Warnings;

/// A guard against a hang, never a synchronisation point.
const GUARD: Duration = Duration::from_secs(10);

/// How long a close may take for a requester that does not read, and a little more.
const BOUND: Duration = Duration::from_secs(8);

/// How long an answer has stood before its requester's queue counts as full. An answer is given
/// five seconds to find room, so it is still waiting when the test goes on.
const STANDING: Duration = Duration::from_secs(1);

/// A large answer.
const LARGE: usize = 8 * 1024 * 1024;

/// Small answers to a requester that reads them as they come.
const SMALL: usize = 500;

async fn bound_rpc(address: &str) -> ConnectedZmqRpc {
    ZmqRpc::new(ZmqEndpoint::bind(address.to_owned()))
        .connect()
        .await
        .expect("connects")
}

fn dealer(address: &str, options: Options) -> impl Future<Output = Socket> {
    let dealer = Zmq::current().socket(SocketType::Dealer, options);
    let address = address.to_owned();
    async move {
        dealer.connect(address.as_str()).await.expect("dials");
        dealer
    }
}

/// A requester's request in the frames the pattern reads.
pub(crate) fn request() -> Message {
    Message::multipart([
        Bytes::from_static(b"echo"),
        Bytes::new(),
        Bytes::from_static(b"ask"),
    ])
}

async fn next<S: Subscriber>(subscriber: &mut S) -> S::Message {
    let mut stream = pin!(subscriber.stream());
    let Some(Ok(delivery)) = timeout(GUARD, stream.next())
        .await
        .expect("a delivery arrives")
    else {
        panic!("a well-formed delivery");
    };
    delivery
}

fn reply_to(request: &ZmqRequest) -> String {
    request.headers().reply_to().expect("addressed").to_owned()
}

async fn answer(publisher: &ZmqRpcPublisher, to: &str, body: Bytes) -> Result<(), String> {
    let message = OutgoingMessage::new(to, &body).with_headers(HeaderMap::new());
    publisher
        .publish(message, None)
        .await
        .map_err(|failed| failed.error().to_string())
}

/// Sends a request and returns the address of the answer to it.
async fn asked(dealer: &Socket, subscriber: &mut ZmqRpcSubscriber) -> String {
    dealer.send(request()).await.expect("sends");
    reply_to(&next(subscriber).await)
}

async fn received(dealer: &Socket) -> Message {
    timeout(GUARD, dealer.recv())
        .await
        .expect("an answer arrives")
        .expect("receives")
}

/// Reads what `dealer` receives, counting it, until it is told to stop.
fn drain(dealer: Socket) -> (watch::Receiver<usize>, JoinHandle<()>) {
    let (count, counted) = watch::channel(0);
    let reading = tokio::spawn(async move {
        while dealer.recv().await.is_ok() {
            count.send_modify(|count| *count += 1);
        }
    });
    (counted, reading)
}

/// How many have arrived once `taken` have, or once it is clear they will not.
async fn arrived(count: &mut watch::Receiver<usize>, taken: usize) -> usize {
    // Running out of the guard is what a lost answer looks like: the count below says so.
    let _ = timeout(GUARD, count.wait_for(|count| *count >= taken)).await;
    *count.borrow()
}

/// The body of the answer a reopened responder sends.
const AFTER: &[u8] = b"after";

/// Reads answers up to [`AFTER`] and counts those before it. A requester reaches the reopened
/// responder only once it has read the closed socket to its end, so no answer of that one can
/// come later.
fn drain_until_after(dealer: Socket) -> JoinHandle<usize> {
    tokio::spawn(async move {
        let mut before = 0;
        while received(&dealer).await.part_slice(2) != Some(AFTER) {
            before += 1;
        }
        before
    })
}

/// Has the reopened responder answer [`AFTER`] to the first request that reaches it.
async fn answers_after(publisher: &ZmqRpcPublisher, subscriber: &mut ZmqRpcSubscriber) {
    let to = reply_to(&next(subscriber).await);
    answer(publisher, &to, Bytes::from_static(AFTER))
        .await
        .expect("taken");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_responder_opens_again_and_keeps_its_requester() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let requester = dealer(&address, Options::default()).await;
    let publisher = connected.publisher();

    for round in 0..3_u8 {
        let to = asked(&requester, &mut subscriber).await;
        answer(&publisher, &to, Bytes::from(vec![round]))
            .await
            .expect("answers");
        let got = received(&requester).await;
        assert_eq!(got.part_slice(2), Some(&[round][..]));
        if round < 2 {
            drop(subscriber);
            subscriber = connected.subscribe("echo").await.expect("opens again");
        }
    }
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_responder_beside_a_live_one_is_refused_at_once() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let requester = dealer(&address, Options::default()).await;
    let to = asked(&requester, &mut subscriber).await;

    let started = Instant::now();
    let refused = connected
        .subscribe("other")
        .await
        .expect_err("one socket, one reader")
        .to_string();
    assert!(started.elapsed() < Duration::from_secs(1), "{refused}");
    assert!(refused.contains("cannot open on the endpoint"), "{refused}");

    let publisher = connected.publisher();
    answer(&publisher, &to, Bytes::from_static(b"late"))
        .await
        .expect("the first still answers");
    assert_eq!(received(&requester).await.part_slice(2), Some(&b"late"[..]));
    let again = asked(&requester, &mut subscriber).await;
    answer(&publisher, &again, Bytes::from_static(b"more"))
        .await
        .expect("and takes more");
    assert_eq!(received(&requester).await.part_slice(2), Some(&b"more"[..]));
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_handler_answers_until_the_next_subscription_opens() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let requester = dealer(&address, Options::default()).await;
    let publisher = connected.publisher();
    let early = asked(&requester, &mut subscriber).await;
    let late = asked(&requester, &mut subscriber).await;
    drop(subscriber);

    answer(&publisher, &early, Bytes::from_static(b"early"))
        .await
        .expect("the closed subscription's handler answers");
    assert_eq!(
        received(&requester).await.part_slice(2),
        Some(&b"early"[..])
    );

    let _second = connected.subscribe("echo").await.expect("opens again");
    let refused = answer(&publisher, &late, Bytes::from_static(b"late"))
        .await
        .expect_err("the socket that read the request is closed");
    assert!(refused.contains("another responder socket"), "{refused}");
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

fn keeps_asking(requester: Socket) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let _ = requester.try_send(request());
            sleep(Duration::from_millis(1)).await;
        }
    })
}

/// Answers `SMALL` small and one large, all `Ok`.
async fn answer_many(publisher: &ZmqRpcPublisher, to: &str) -> usize {
    let mut taken = 0;
    for _ in 0..SMALL {
        answer(publisher, to, Bytes::from_static(b"small"))
            .await
            .expect("taken");
        taken += 1;
    }
    answer(publisher, to, Bytes::from(vec![7; LARGE]))
        .await
        .expect("taken");
    taken + 1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_taken_before_a_reopening_arrive() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let requester = dealer(&address, Options::default()).await;
    let to = asked(&requester, &mut subscriber).await;
    let publisher = connected.publisher();
    // It keeps asking while it reads: what it sends to a closing socket is lost, what it was
    // answered is not.
    let asking = keeps_asking(requester.clone());
    let reading = drain_until_after(requester.clone());

    let taken = answer_many(&publisher, &to).await;
    drop(subscriber);
    let mut second = connected.subscribe("echo").await.expect("opens again");
    answers_after(&publisher, &mut second).await;

    let got = reading.await.expect("reads");
    asking.abort();
    println!("reopening: taken {taken}, arrived {got}");
    assert_eq!(got, taken);
    drop(second);
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

/// The responder runs on a runtime of its own that ends right after `shutdown`, as a process that
/// exits does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_taken_before_a_shutdown_arrive() {
    let address = address();
    let requester = dealer(&address, Options::default()).await;
    // Queued until the responder below binds.
    requester.send(request()).await.expect("sends");
    let sending = keeps_asking(requester.clone());
    let (mut count, reading) = drain(requester.clone());
    let asking = address.clone();
    let responder = thread::spawn(move || {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        let taken = runtime.block_on(async {
            let connected = bound_rpc(&asking).await;
            let mut subscriber = connected.subscribe("echo").await.expect("opens");
            let to = reply_to(&next(&mut subscriber).await);
            let taken = answer_many(&connected.publisher(), &to).await;
            drop(subscriber);
            connected.shutdown().await.expect("shuts down");
            taken
        });
        drop(runtime);
        taken
    });

    let taken = tokio::task::spawn_blocking(move || responder.join().expect("the responder"))
        .await
        .expect("joins");
    let got = arrived(&mut count, taken).await;
    sending.abort();
    reading.abort();
    println!("shutdown: taken {taken}, arrived {got}");
    assert_eq!(got, taken);
    release(requester).await;
}

/// A requester with a queue of one message that reads nothing, with its queue full.
struct Unread {
    requester: Socket,
    /// The answers that left.
    taken: usize,
    /// The answer waiting for room. Room may still appear, as the transport takes more late.
    standing: JoinHandle<Result<(), String>>,
}

/// Answers a requester that reads nothing until an answer stands.
async fn unread(
    address: &str,
    connected: &ConnectedZmqRpc,
    subscriber: &mut ZmqRpcSubscriber,
) -> Unread {
    let requester = dealer(address, Options::default().recv_hwm(1)).await;
    let to = asked(&requester, subscriber).await;
    let publisher = connected.publisher();
    let body = Bytes::from(vec![1; 64 * 1024]);
    let (taken, standing) = timeout(GUARD, async {
        let mut taken = 0;
        loop {
            let (publisher, to, body) = (publisher.clone(), to.clone(), body.clone());
            let mut next = tokio::spawn(async move { answer(&publisher, &to, body).await });
            let Ok(ended) = timeout(STANDING, &mut next).await else {
                break (taken, next);
            };
            ended.expect("joins").expect("there is room");
            taken += 1;
        }
    })
    .await
    .expect("the queue fills");
    Unread {
        requester,
        taken,
        standing,
    }
}

/// The answer that stood, once it has ended: sent after all, or refused.
async fn ended(standing: JoinHandle<Result<(), String>>) -> Result<(), String> {
    timeout(GUARD, standing)
        .await
        .expect("the waiting answer ends")
        .expect("joins")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_waiting_for_a_slow_requester_is_sent_or_refused() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let Unread {
        requester,
        mut taken,
        standing,
    } = unread(&address, &connected, &mut subscriber).await;

    drop(subscriber);
    let reading = drain_until_after(requester.clone());
    let mut second = connected.subscribe("echo").await.expect("opens again");
    let ended = ended(standing).await;
    println!("waiting answer: {ended:?}");
    if ended.is_ok() {
        taken += 1;
    }
    let asking = keeps_asking(requester.clone());
    answers_after(&connected.publisher(), &mut second).await;
    let got = reading.await.expect("reads");
    asking.abort();
    println!("slow: taken {taken}, arrived {got}");
    assert_eq!(got, taken);
    drop(second);
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_never_reads_holds_neither_a_reopening_nor_a_stop_for_long() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let first = unread(&address, &connected, &mut subscriber).await;
    drop(subscriber);

    let started = Instant::now();
    let mut second = timeout(GUARD, connected.subscribe("echo"))
        .await
        .expect("the reopening is bounded")
        .expect("opens again");
    assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
    // Whether it left while the socket closed is the other test's subject.
    let _sent_or_refused = ended(first.standing).await;

    let other = unread(&address, &connected, &mut second).await;
    let started = Instant::now();
    timeout(GUARD, connected.shutdown())
        .await
        .expect("the stop is bounded")
        .expect("shuts down");
    assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
    let _sent_or_refused = ended(other.standing).await;
    drop(second);
    drop((first.requester, other.requester));
}

/// An answer that finds no ROUTER, because the closed one is still delivering and the next has not
/// bound yet, comes back to its handler as one refused after the reopening does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_refused_during_a_reopening_comes_back() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let unread = unread(&address, &connected, &mut subscriber).await;
    let other = dealer(&address, Options::default()).await;
    let to = asked(&other, &mut subscriber).await;
    drop(subscriber);
    timeout(Duration::from_millis(500), connected.subscribe("echo"))
        .await
        .expect_err("the closed socket still holds the address");

    let late = OutgoingMessage::new(&to, b"late").with_headers(HeaderMap::new());
    let refused = connected
        .publisher()
        .publish(late, None)
        .await
        .expect_err("its ROUTER is closing");
    let reason = refused.error().to_string();
    assert!(reason.contains("no responder"), "{reason}");
    let message = refused.into_message().expect("the answer comes back");
    assert_eq!(message.payload(), b"late");

    connected.shutdown().await.expect("shuts down");
    let _sent_or_refused = ended(unread.standing).await;
    drop((unread.requester, other));
}

/// A raw sending socket that dials `address` and sends `message` until it is told to stop.
pub(crate) async fn sending(kind: SocketType, address: &str, message: Message) -> JoinHandle<()> {
    let socket = Zmq::current().socket(kind, Options::default().linger(Duration::ZERO));
    socket.connect(address).await.expect("dials");
    tokio::spawn(async move {
        loop {
            let _ = socket.try_send(message.clone());
            sleep(Duration::from_millis(1)).await;
        }
    })
}

pub(crate) fn pushed() -> Message {
    Message::multipart([
        Bytes::from_static(b"echo"),
        Bytes::new(),
        Bytes::from_static(b"job"),
    ])
}

const ROUNDS: usize = 10;

macro_rules! opens_again_and_stops {
    ($name:ident, $again:ident, $broker:ty, $kind:expr, $message:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let address = address();
            let sender = sending($kind, &address, $message).await;
            for _ in 0..ROUNDS {
                let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                    .connect()
                    .await
                    .expect("connects");
                let mut subscriber = connected.subscribe("echo").await.expect("binds at once");
                drop(next(&mut subscriber).await);
                drop(subscriber);
                connected.shutdown().await.expect("shuts down");
            }
            sender.abort();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $again() {
            let address = address();
            let sender = sending($kind, &address, $message).await;
            let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                .connect()
                .await
                .expect("connects");
            for _ in 0..ROUNDS {
                let mut subscriber = connected.subscribe("echo").await.expect("binds at once");
                drop(next(&mut subscriber).await);
                drop(subscriber);
            }
            connected.shutdown().await.expect("shuts down");
            sender.abort();
        }
    };
}

opens_again_and_stops!(
    a_queue_address_is_free_after_a_stop,
    a_queue_opens_again_at_once,
    ZmqQueue,
    SocketType::Push,
    pushed()
);
opens_again_and_stops!(
    a_fanout_address_is_free_after_a_stop,
    a_fanout_opens_again_at_once,
    ZmqFanout,
    SocketType::Pub,
    pushed()
);
opens_again_and_stops!(
    a_responder_address_is_free_after_a_stop,
    a_responder_reopens_under_traffic,
    ZmqRpc,
    SocketType::Dealer,
    request()
);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ipc_address_opens_again() {
    let path = format!("ipc:///tmp/ruststream-zmq-reopen-{}", std::process::id());
    let rpc = bound_rpc(&format!("{path}-rpc")).await;
    let queue = ZmqQueue::new(ZmqEndpoint::bind(format!("{path}-queue")))
        .connect()
        .await
        .expect("connects");
    for _ in 0..3 {
        drop(rpc.subscribe("echo").await.expect("opens"));
        drop(queue.subscribe("jobs").await.expect("opens"));
    }
    rpc.shutdown().await.expect("shuts down");
    queue.shutdown().await.expect("shuts down");
}

#[test]
fn a_subscription_dropped_outside_the_runtime_frees_its_address() {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let address = address();
    let (connected, subscriber) = runtime.block_on(async {
        let connected = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
            .connect()
            .await
            .expect("connects");
        let subscriber = connected.subscribe("jobs").await.expect("opens");
        (connected, subscriber)
    });
    drop(subscriber);
    runtime.block_on(async {
        let again = connected.subscribe("jobs").await.expect("opens again");
        drop(again);
        connected.shutdown().await.expect("shuts down");
    });
}

#[test]
fn a_subscription_dropped_after_the_runtime_ended_does_not_panic() {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let address = address();
    let held = runtime.block_on(async {
        let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
            .connect()
            .await
            .expect("connects");
        let subscriber = queue.subscribe("jobs").await.expect("opens");
        (queue, subscriber)
    });
    drop(runtime);
    drop(held);
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn the_in_process_responder_opens_again_as_the_sockets_do() {
    use ruststream::testing::InProcess;
    use ruststream_zeromq::ZmqError;

    fn refusal(result: Result<(), ZmqError>) -> String {
        result.expect_err("refused").to_string()
    }

    let connected = ZmqRpc::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .connect_in_process()
        .await
        .expect("connects in process");
    let first = connected.subscribe("echo").await.expect("opens");
    let refused = refusal(connected.subscribe("other").await.map(drop));
    assert!(refused.contains("cannot open on the endpoint"), "{refused}");
    drop(first);
    drop(connected.subscribe("echo").await.expect("opens again"));
    drop(connected.subscribe("echo").await.expect("and again"));
    connected.shutdown().await.expect("shuts down");
}

/// The warning of a close that ran out of its time with something still to deliver.
const LOST: &str = "had not taken by then is lost";

fn lost(log: &Warnings) -> Vec<String> {
    log.lines()
        .into_iter()
        .filter(|line| line.contains(LOST))
        .collect()
}

/// The warnings are logged by the task that closes the socket, so these run on one thread: the
/// one whose log is captured.
#[tokio::test]
async fn answers_dropped_at_the_limit_are_logged() {
    let (log, _capturing) = Warnings::capture();
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    // Some thousand answers wait in the socket's queue, far more than the transport takes late.
    let unread = unread(&address, &connected, &mut subscriber).await;
    drop(subscriber);
    let second = timeout(GUARD, connected.subscribe("echo"))
        .await
        .expect("the reopening is bounded")
        .expect("opens again");
    let _sent_or_refused = ended(unread.standing).await;

    let lines = lost(&log);
    assert_eq!(lines.len(), 1, "{:?}", log.lines());
    assert!(lines[0].contains(&address), "{lines:?}");
    drop(second);
    connected.shutdown().await.expect("shuts down");
    drop(unread.requester);
}

#[tokio::test]
async fn a_close_that_delivers_everything_is_not_logged() {
    let (log, _capturing) = Warnings::capture();
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let requester = dealer(&address, Options::default()).await;
    let to = asked(&requester, &mut subscriber).await;
    let publisher = connected.publisher();
    let (mut count, reading) = drain(requester.clone());
    let taken = answer_many(&publisher, &to).await;
    drop(subscriber);
    drop(connected.subscribe("echo").await.expect("opens again"));
    assert_eq!(arrived(&mut count, taken).await, taken);
    reading.abort();

    // A queue and a fan-out, bound and dialing a peer nobody is at.
    let queue = ZmqQueue::new(ZmqEndpoint::bind(crate::loopback::address()))
        .connect()
        .await
        .expect("connects");
    drop(queue.subscribe("jobs").await.expect("opens"));
    drop(queue.subscribe("jobs").await.expect("opens again"));
    let fanout = ZmqFanout::new(ZmqEndpoint::connect(crate::loopback::address()))
        .connect()
        .await
        .expect("connects");
    drop(fanout.subscribe("jobs").await.expect("opens"));
    let dialing = ZmqQueue::new(ZmqEndpoint::connect(crate::loopback::address()))
        .connect()
        .await
        .expect("connects");
    drop(dialing.subscribe("jobs").await.expect("opens"));

    release(requester).await;
    connected.shutdown().await.expect("shuts down");
    queue.shutdown().await.expect("shuts down");
    fanout.shutdown().await.expect("shuts down");
    dialing.shutdown().await.expect("shuts down");
    assert_eq!(lost(&log), Vec::<String>::new());
}

/// A PUSH or a PUB in raw ZMTP that has sent one message and then neither reads nor closes, as the
/// socket of a host that lost its power.
async fn frozen(kind: &str, address: &str) -> TcpStream {
    let port = address.strip_prefix("tcp://").expect("a TCP address");
    let mut push = TcpStream::connect(port).await.expect("dials");
    // The greeting of the NULL mechanism, version 3.0.
    let mut greeting = [0; 64];
    greeting[..11].copy_from_slice(&[0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, 3]);
    greeting[12..16].copy_from_slice(b"NULL");
    push.write_all(&greeting).await.expect("greets");
    let length = u8::try_from(kind.len()).expect("a short name");
    let mut ready = vec![4, 22 + length];
    ready.extend_from_slice(b"\x05READY\x0bSocket-Type\x00\x00\x00");
    ready.push(length);
    ready.extend_from_slice(kind.as_bytes());
    push.write_all(&ready).await.expect("is ready");
    push.write_all(b"\x01\x04echo\x01\x00\x00\x03job")
        .await
        .expect("sends");
    push
}

/// A queue subscription has nothing to deliver, so a peer that holds its close up loses nothing.
#[tokio::test]
async fn a_frozen_sender_is_not_logged_as_a_loss() {
    let (log, _capturing) = Warnings::capture();
    let address = address();
    let connected = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let push = frozen("PUSH", &address).await;
    drop(next(&mut subscriber).await);
    drop(subscriber);
    drop(connected.subscribe("echo").await.expect("opens again"));
    connected.shutdown().await.expect("shuts down");
    assert_eq!(lost(&log), Vec::<String>::new());
    drop(push);
}

/// The attaching goes on when its caller gives up, and meets a broker that has shut down.
#[tokio::test]
async fn a_responder_abandoned_while_opening_does_not_keep_the_address_of_a_stopped_broker() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let publisher = connected.publisher();
    let tasks = Handle::current().metrics().num_alive_tasks();
    {
        let mut opening = pin!(connected.subscribe("echo"));
        assert!(poll!(opening.as_mut()).is_pending(), "nothing to abandon");
    }
    connected.shutdown().await.expect("shuts down");
    // The abandoned attaching is a task, and so is what a socket it left open runs: both are
    // gone once the count is back. A socket kept open keeps it up, and the bind below says so.
    let _ = timeout(GUARD, async {
        while Handle::current().metrics().num_alive_tasks() > tasks {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await;

    let next = bound_rpc(&address).await;
    drop(next.subscribe("echo").await.expect("the address is free"));
    next.shutdown().await.expect("shuts down");
    drop(publisher);
}

/// A reopening whose caller gave up while the closed socket was still delivering goes on waiting
/// for that socket, as the stop does, and must not take the address the stop leaves free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopening_given_up_while_it_waits_leaves_the_address_to_the_next_broker() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let unread = unread(&address, &connected, &mut subscriber).await;
    drop(subscriber);
    timeout(Duration::from_millis(500), connected.subscribe("echo"))
        .await
        .expect_err("the closed socket still holds the address");
    connected.shutdown().await.expect("shuts down");

    // Asked again and again, since the reopening wakes beside the stop: whoever binds next may
    // come at any moment.
    let port = address.strip_prefix("tcp://").expect("a TCP address");
    for _ in 0..500 {
        drop(TcpListener::bind(port).expect("the address stays free"));
        yield_now().await;
    }
    let _sent_or_refused = ended(unread.standing).await;
    drop(unread.requester);
}

macro_rules! a_publisher_takes_the_address_over {
    ($name:ident, $broker:ty, $kind:expr) => {
        /// A publisher that attaches once the subscription has gone listens on the endpoint
        /// itself, so it waits for the closed socket as the next subscription does.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let address = address();
            let sender = sending($kind, &address, pushed()).await;
            let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                .connect()
                .await
                .expect("connects");
            for _ in 0..ROUNDS {
                let mut subscriber = connected.subscribe("echo").await.expect("binds");
                drop(next(&mut subscriber).await);
                drop(subscriber);
                // Its outcome matters only where the endpoint was refused: nobody reads there.
                let publisher = connected.publisher();
                let message = OutgoingMessage::new("echo", b"job").with_headers(HeaderMap::new());
                if let Ok(Err(refused)) =
                    timeout(Duration::from_millis(100), publisher.publish(message, None)).await
                {
                    panic!("the endpoint is free: {}", refused.error());
                }
                // The subscription of the next round takes the endpoint over from it.
                let again = connected.subscribe("echo").await.expect("takes over");
                drop(again);
            }
            connected.shutdown().await.expect("shuts down");
            sender.abort();
        }
    };
}

a_publisher_takes_the_address_over!(
    a_publisher_listens_where_a_queue_subscription_closed,
    ZmqQueue,
    SocketType::Push
);
a_publisher_takes_the_address_over!(
    a_publisher_listens_where_a_fanout_subscription_closed,
    ZmqFanout,
    SocketType::Pub
);

macro_rules! a_publish_given_up_leaves_the_address {
    ($name:ident, $broker:ty, $kind:expr) => {
        /// A publish whose caller gave up while the closed socket still held the address goes on
        /// attaching, and must not take the address from under the next subscription.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let address = address();
            let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                .connect()
                .await
                .expect("connects");
            let mut subscriber = connected.subscribe("echo").await.expect("binds");
            let frozen = frozen($kind, &address).await;
            drop(next(&mut subscriber).await);
            drop(subscriber);
            let publisher = connected.publisher();
            let message = OutgoingMessage::new("echo", b"job").with_headers(HeaderMap::new());
            timeout(Duration::from_millis(100), publisher.publish(message, None))
                .await
                .expect_err("the closed socket still holds the address");

            let again = timeout(GUARD, connected.subscribe("echo"))
                .await
                .expect("the reopening is bounded")
                .expect("takes the address");
            drop((again, publisher, frozen));
            connected.shutdown().await.expect("shuts down");
        }
    };
}

a_publish_given_up_leaves_the_address!(
    a_queue_publish_given_up_leaves_the_address_to_the_next_subscription,
    ZmqQueue,
    "PUSH"
);
a_publish_given_up_leaves_the_address!(
    a_fanout_publish_given_up_leaves_the_address_to_the_next_subscription,
    ZmqFanout,
    "PUB"
);

macro_rules! a_stop_waits_for_an_abandoned_opening {
    ($name:ident, $broker:ty) => {
        /// A subscribe may be given up at any point of its bind, and the stop waits for it there.
        /// The bind runs on another thread, so a growing delay makes the stop meet each point.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let address = address();
            let port = address.strip_prefix("tcp://").expect("a TCP address");
            for delay in (0..GIVEN_UP).map(Duration::from_micros) {
                let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                    .connect()
                    .await
                    .expect("connects");
                {
                    let mut opening = pin!(connected.subscribe("echo"));
                    let _ = poll!(opening.as_mut());
                    let started = Instant::now();
                    while started.elapsed() < delay {
                        spin_loop();
                    }
                }
                connected.shutdown().await.expect("shuts down");
                let stopped = Instant::now();
                while stopped.elapsed() < Duration::from_millis(1) {
                    if let Err(held) = TcpListener::bind(port) {
                        panic!("given up after {delay:?}, it holds the address: {held}");
                    }
                }
            }
        }
    };
}

/// The longest delay before a subscribe is given up, in microseconds: more than a bind takes.
const GIVEN_UP: u64 = 400;

a_stop_waits_for_an_abandoned_opening!(a_stop_waits_for_an_abandoned_queue_opening, ZmqQueue);
a_stop_waits_for_an_abandoned_opening!(a_stop_waits_for_an_abandoned_fanout_opening, ZmqFanout);
a_stop_waits_for_an_abandoned_opening!(a_stop_waits_for_an_abandoned_responder_opening, ZmqRpc);

/// The body of an answer of the responder that stays open.
const KEPT: &[u8] = b"kept";

/// A bound DEALER with room for one answer, so the rest stay on the ROUTERs until it reads.
async fn peer() -> (Socket, String) {
    let dealer = Zmq::current().socket(SocketType::Dealer, Options::default().recv_hwm(1));
    let address = dealer.bind("tcp://127.0.0.1:0").await.expect("binds");
    (dealer, address.to_string())
}

/// A broker whose responders dial a DEALER, which hands them its requests in turn.
async fn dialing_to() -> (Socket, ConnectedZmqRpc) {
    let (dealer, address) = peer().await;
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("connects");
    (dealer, connected)
}

/// Sends a request to each of the two responders and returns the addresses of their answers.
async fn asked_each(
    dealer: &Socket,
    first: &mut ZmqRpcSubscriber,
    second: &mut ZmqRpcSubscriber,
) -> (String, String) {
    dealer
        .wait_connected(2, GUARD)
        .await
        .expect("both have dialed");
    for _ in 0..2 {
        dealer.send(request()).await.expect("sends");
    }
    (reply_to(&next(first).await), reply_to(&next(second).await))
}

/// Reads `expected` answers, and returns how many of them carry [`KEPT`].
async fn received_of(dealer: &Socket, expected: usize) -> usize {
    let mut kept = 0;
    for _ in 0..expected {
        if received(dealer).await.part_slice(2) == Some(KEPT) {
            kept += 1;
        }
    }
    kept
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialed_responder_opens_again_beside_a_live_one() {
    let (dealer, connected) = dialing_to().await;
    let mut first = connected.subscribe("first").await.expect("opens");
    let mut second = connected.subscribe("second").await.expect("opens");
    let (to_first, to_second) = asked_each(&dealer, &mut first, &mut second).await;
    let publisher = connected.publisher();
    // Nothing reads them yet, so they are still on the first ROUTER when the third opens.
    let taken = answer_many(&publisher, &to_first).await;
    drop(first);
    let started = Instant::now();
    let third = connected.subscribe("third").await.expect("opens");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "no address waits for the closed ROUTER: {:?}",
        started.elapsed()
    );

    let body = Bytes::from_static(KEPT);
    answer(&publisher, &to_second, body.clone())
        .await
        .expect("what the second was asked before is answered");
    for _ in 0..6 {
        dealer.send(request()).await.expect("sends");
    }
    let to_second = reply_to(&next(&mut second).await);
    answer(&publisher, &to_second, body.clone())
        .await
        .expect("the second still answers");

    let late = OutgoingMessage::new(&to_first, b"late").with_headers(HeaderMap::new());
    let refused = publisher
        .publish(late, None)
        .await
        .expect_err("the first ROUTER is closed");
    assert!(refused.into_message().is_some(), "the message comes back");

    // Behind anything the second ROUTER would have sent for the refused one.
    answer(&publisher, &to_second, body)
        .await
        .expect("the second still answers");
    assert_eq!(received_of(&dealer, taken + 3).await, 3);
    drop((second, third));
    connected.shutdown().await.expect("shuts down");
    release(dealer).await;
}

/// What happens between the last answer and the stop.
#[derive(Clone, Copy)]
enum Then {
    /// Both stay open.
    Nothing,
    /// The first, which holds the large answers, is dropped beside the open second.
    FirstDropped,
    /// Both are dropped, the first last, so its ROUTER stays; a third opens and closes it.
    Reopened,
}

/// Two responders take answers and the broker stops, on a runtime of its own that ends right
/// after `shutdown`, as a process that exits does.
async fn a_stop_delivers_what_dialed_responders_took(then: Then) {
    let (dealer, address) = peer().await;
    let (answered, taken) = oneshot::channel();
    let responder = thread::spawn(move || {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let connected = ZmqRpc::new(ZmqEndpoint::connect(address))
                .connect()
                .await
                .expect("connects");
            let mut first = connected.subscribe("first").await.expect("opens");
            let mut second = connected.subscribe("second").await.expect("opens");
            let publisher = connected.publisher();
            let to_first = reply_to(&next(&mut first).await);
            let to_second = reply_to(&next(&mut second).await);
            // The first holds far more than the second, so closing the second alone is over
            // before the answers of the first are out.
            let taken = answer_many(&publisher, &to_first).await + 1;
            answer(&publisher, &to_second, Bytes::from_static(KEPT))
                .await
                .expect("taken");
            let held = match then {
                Then::Nothing => (Some(first), Some(second)),
                Then::FirstDropped => {
                    drop(first);
                    (None, Some(second))
                }
                Then::Reopened => {
                    drop(second);
                    drop(first);
                    (
                        None,
                        Some(connected.subscribe("third").await.expect("opens")),
                    )
                }
            };
            answered.send(taken).expect("the test waits");
            connected.shutdown().await.expect("shuts down");
            drop(held);
        });
        drop(runtime);
    });
    dealer
        .wait_connected(2, GUARD)
        .await
        .expect("both have dialed");
    for _ in 0..2 {
        dealer.send(request()).await.expect("sends");
    }

    let taken = timeout(GUARD, taken)
        .await
        .expect("the answers are taken")
        .expect("the responder answers");
    received_of(&dealer, taken).await;
    tokio::task::spawn_blocking(move || responder.join().expect("the responder"))
        .await
        .expect("joins");
    release(dealer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_delivers_what_every_dialed_responder_took() {
    a_stop_delivers_what_dialed_responders_took(Then::Nothing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_right_after_a_drop_delivers_what_the_dropped_responder_took() {
    a_stop_delivers_what_dialed_responders_took(Then::FirstDropped).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_delivers_what_a_reopened_dialed_responder_took() {
    a_stop_delivers_what_dialed_responders_took(Then::Reopened).await;
}

/// The ROUTER kept for late answers goes when the next responder opens, which does not wait for
/// it: no address is at stake on a dialed endpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dialed_responder_opens_again_without_waiting_for_the_kept_router() {
    let (dealer, connected) = dialing_to().await;
    let mut only = connected.subscribe("first").await.expect("opens");
    dealer
        .wait_connected(1, GUARD)
        .await
        .expect("it has dialed");
    dealer.send(request()).await.expect("sends");
    let to = reply_to(&next(&mut only).await);
    let publisher = connected.publisher();
    // Nothing reads them yet, so they stand on the ROUTER.
    let taken = answer_many(&publisher, &to).await;
    drop(only);

    let started = Instant::now();
    let again = connected.subscribe("again").await.expect("opens");
    let waited = started.elapsed();
    assert!(waited < Duration::from_secs(4), "it waited {waited:?}");
    answer(&publisher, &to, Bytes::from_static(b"late"))
        .await
        .expect_err("its ROUTER is closed");

    received_of(&dealer, taken).await;
    drop(again);
    connected.shutdown().await.expect("shuts down");
    release(dealer).await;
}

/// The connections the DEALER holds now.
async fn connections(dealer: &Socket) -> Vec<u64> {
    let held = dealer.connections().await.expect("open");
    held.iter().map(|peer| peer.connection_id).collect()
}

async fn until_connections(dealer: &Socket, met: impl Fn(&[u64]) -> bool + Send + Sync) {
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
    .expect("the DEALER holds the connections expected");
}

/// A subscribe whose caller gave up leaves a ROUTER that counts as closed, so the next responder
/// takes it away and no request is handed to it. On one thread, so that the opening task cannot
/// finish before its caller gives up.
#[tokio::test]
async fn a_dialed_responder_abandoned_while_opening_counts_as_closed() {
    let (dealer, connected) = dialing_to().await;
    {
        let mut opening = pin!(connected.subscribe("abandoned"));
        assert!(poll!(opening.as_mut()).is_pending(), "it opens on a task");
    }
    until_connections(&dealer, |held| held.len() == 1).await;
    let abandoned = connections(&dealer).await;

    let mut live = connected.subscribe("live").await.expect("opens");
    until_connections(&dealer, |held| held.len() == 1 && held != abandoned).await;
    for _ in 0..4 {
        dealer.send(request()).await.expect("sends");
        next(&mut live).await;
    }
    drop(live);
    connected.shutdown().await.expect("shuts down");
    release(dealer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requesters_that_never_read_hold_a_stop_for_one_bound_not_two() {
    let (dealer, connected) = dialing_to().await;
    let mut first = connected.subscribe("first").await.expect("opens");
    let mut second = connected.subscribe("second").await.expect("opens");
    let (to_first, to_second) = asked_each(&dealer, &mut first, &mut second).await;
    let publisher = connected.publisher();
    let body = Bytes::from(vec![1; 64 * 1024]);
    for to in [&to_first, &to_second] {
        timeout(GUARD, async {
            while timeout(
                Duration::from_millis(300),
                answer(&publisher, to, body.clone()),
            )
            .await
            .is_ok()
            {}
        })
        .await
        .expect("the queue fills");
    }

    let started = Instant::now();
    timeout(GUARD * 2, connected.shutdown())
        .await
        .expect("the stop is bounded")
        .expect("shuts down");
    let held = started.elapsed();
    assert!(held >= Duration::from_secs(4), "answers stood: {held:?}");
    assert!(held < BOUND, "one bound for both: {held:?}");
    drop((first, second, dealer));
}

macro_rules! a_dropped_publisher_frees_the_address {
    ($next:ident, $stop:ident, $unpolled:ident, $broker:ty, $kind:expr) => {
        /// A publisher that listens on the endpoint itself frees it once it is dropped: the next
        /// publisher and the next subscription wait for its socket.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $next() {
            for _ in 0..ROUNDS {
                let address = address();
                let peer = receiving($kind, &address).await;
                let connected = <$broker>::new(ZmqEndpoint::bind(address))
                    .connect()
                    .await
                    .expect("connects");
                published(connected.publisher()).await;
                published(connected.publisher()).await;
                drop(connected.subscribe("echo").await.expect("binds"));
                connected.shutdown().await.expect("shuts down");
                drop(peer);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $stop() {
            for _ in 0..ROUNDS {
                let address = address();
                let peer = receiving($kind, &address).await;
                let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                    .connect()
                    .await
                    .expect("connects");
                published(connected.publisher()).await;
                connected.shutdown().await.expect("shuts down");
                let port = address.strip_prefix("tcp://").expect("a TCP address");
                drop(TcpListener::bind(port).expect("the address is free"));
                drop(peer);
            }
        }

        /// A publish that is still there but no longer polled, as the losing arm of a `select!`,
        /// has nothing left for a stop to wait for once its socket is attached. On one thread, so
        /// that the attach cannot finish before the first poll returns.
        #[tokio::test]
        async fn $unpolled() {
            let address = address();
            let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                .connect()
                .await
                .expect("connects");
            let publisher = connected.publisher();
            let message = OutgoingMessage::new("echo", b"job").with_headers(HeaderMap::new());
            let mut publish = pin!(publisher.publish(message, None));
            assert!(
                poll!(publish.as_mut()).is_pending(),
                "it attaches on a task"
            );
            let started = Instant::now();
            connected.shutdown().await.expect("shuts down");
            assert!(started.elapsed() < STANDING, "{:?}", started.elapsed());
        }
    };
}

/// A raw peer that dials `address` and takes every message.
async fn receiving(kind: SocketType, address: &str) -> Socket {
    let socket = Zmq::current().socket(kind, Options::default());
    if kind == SocketType::Sub {
        socket.subscribe("").await.expect("subscribes");
    }
    socket.connect(address).await.expect("dials");
    socket
}

/// Publishes once and drops the publisher.
async fn published(publisher: impl Publisher<Payload = Take, Options = ()>) {
    let message = OutgoingMessage::new("echo", b"job").with_headers(HeaderMap::new());
    let sent = timeout(GUARD, publisher.publish(message, None))
        .await
        .expect("the publish ends");
    if let Err(refused) = sent {
        panic!("the endpoint is free: {}", refused.error());
    }
}

a_dropped_publisher_frees_the_address!(
    a_dropped_queue_publisher_leaves_the_address_to_whoever_listens_next,
    a_stop_waits_for_a_dropped_queue_publisher,
    a_queue_publish_nobody_polls_holds_no_stop,
    ZmqQueue,
    SocketType::Pull
);
a_dropped_publisher_frees_the_address!(
    a_dropped_fanout_publisher_leaves_the_address_to_whoever_listens_next,
    a_stop_waits_for_a_dropped_fanout_publisher,
    a_fanout_publish_nobody_polls_holds_no_stop,
    ZmqFanout,
    SocketType::Sub
);

/// A queue whose publisher listened on the endpoint and was dropped with its peer's queue full, the
/// peer, and how many messages the publisher's socket took for it.
async fn dropped_with_a_slow_peer() -> (ConnectedZmqQueue, Socket, usize) {
    let address = address();
    let peer = Zmq::current().socket(SocketType::Pull, Options::default().recv_hwm(1));
    peer.connect(address.as_str()).await.expect("dials");
    let connected = ZmqQueue::new(ZmqEndpoint::bind(address))
        .connect()
        .await
        .expect("connects");
    let publisher = connected.publisher();
    let body = vec![1; 64 * 1024];
    let taken = timeout(GUARD, async {
        let mut taken = 0;
        loop {
            let message = OutgoingMessage::new("echo", &body).with_headers(HeaderMap::new());
            // A publish given up while it waits for room sends nothing.
            match timeout(STANDING, publisher.publish(message, None)).await {
                Ok(sent) => assert!(sent.is_ok(), "there is room"),
                Err(_full) => break taken,
            }
            taken += 1;
        }
    })
    .await
    .expect("the queue fills");
    drop(publisher);
    (connected, peer, taken)
}

/// A stop does not wait for ever for a dropped publisher whose peer does not read. What that peer
/// has not taken by the stop's limit is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_publisher_with_a_slow_peer_holds_a_stop_for_a_bound_and_no_longer() {
    let (connected, peer, taken) = dropped_with_a_slow_peer().await;

    let started = Instant::now();
    connected.shutdown().await.expect("shuts down");
    let held = started.elapsed();
    assert!(held < BOUND, "{held:?}");

    let (mut count, reading) = drain(peer);
    let got = arrived(&mut count, taken).await;
    assert!(got < taken, "all {taken} arrived after the stop's limit");
    reading.abort();
}

/// An opening that waits for the same socket ends with the broker, so the stop waits once, not
/// first for the opening and then for the socket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opening_that_waits_for_a_closing_socket_does_not_double_the_bound_of_a_stop() {
    let (connected, peer, _taken) = dropped_with_a_slow_peer().await;
    for _ in 0..2 {
        timeout(Duration::from_millis(200), connected.subscribe("echo"))
            .await
            .expect_err("the publisher's socket still holds the address");
    }

    let started = Instant::now();
    connected.shutdown().await.expect("shuts down");
    let held = started.elapsed();
    assert!(held < BOUND, "{held:?}");
    drop(peer);
}

/// How many steps of 100 nanoseconds a publisher is dropped after: more than an opening takes.
const DROPPED: u64 = 2000;

macro_rules! a_publisher_dropped_beside_whoever_listens_next {
    ($subscription:ident, $publisher:ident, $broker:ty, $policy:expr) => {
        a_publisher_dropped_beside_whoever_listens_next!(
            $subscription,
            $broker,
            $policy,
            async |connected: &<$broker as Broker>::Connected| connected
                .subscribe("echo")
                .await
                .map(drop)
        );
        a_publisher_dropped_beside_whoever_listens_next!(
            $publisher,
            $broker,
            $policy,
            async |connected: &<$broker as Broker>::Connected| $policy
                .pair(connected)
                .await
                .map(drop)
        );
    };
    ($name:ident, $broker:ty, $policy:expr, $next:expr) => {
        /// A publisher that listens on the endpoint may be dropped at any point of the next one's
        /// attach, so a growing delay makes the drop meet each point.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let address = address();
            let mut refused = Vec::new();
            for delay in (0..DROPPED).map(|step| Duration::from_nanos(step * 100)) {
                let connected = <$broker>::new(ZmqEndpoint::bind(address.clone()))
                    .connect()
                    .await
                    .expect("connects");
                let publisher = $policy.pair(&connected).await.expect("listens");
                let start = Arc::new(Barrier::new(2));
                let started = Arc::clone(&start);
                let dropping = thread::spawn(move || {
                    started.wait();
                    let started = Instant::now();
                    while started.elapsed() < delay {
                        spin_loop();
                    }
                    drop(publisher);
                });
                start.wait();
                if let Err(err) = $next(&connected).await {
                    refused.push(format!("{delay:?}: {err}"));
                }
                dropping.join().expect("drops");
                connected.shutdown().await.expect("shuts down");
            }
            assert_eq!(refused, Vec::<String>::new());
        }
    };
}

a_publisher_dropped_beside_whoever_listens_next!(
    a_queue_publisher_dropped_beside_a_subscription_leaves_it_the_address,
    a_queue_publisher_dropped_beside_another_leaves_it_the_address,
    ZmqQueue,
    ZmqQueuePublish
);
a_publisher_dropped_beside_whoever_listens_next!(
    a_fanout_publisher_dropped_beside_a_subscription_leaves_it_the_address,
    a_fanout_publisher_dropped_beside_another_leaves_it_the_address,
    ZmqFanout,
    ZmqFanoutPublish
);
