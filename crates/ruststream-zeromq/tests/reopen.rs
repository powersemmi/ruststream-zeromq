//! A closed subscription frees its address: the next one opens on it, and a stopped broker leaves
//! it to whoever binds next.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt, poll};
use omq_tokio::{Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::{
    Broker, ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Publisher, Subscribe,
    Subscriber,
};
use ruststream_zeromq::{
    ConnectedZmqRpc, ZmqEndpoint, ZmqFanout, ZmqQueue, ZmqRequest, ZmqRpc, ZmqRpcPublisher,
    ZmqRpcSubscriber,
};
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::loopback::{address, release};
use crate::lost_copy::Warnings;

/// A guard against a hang, never a synchronisation point.
const GUARD: Duration = Duration::from_secs(10);

/// How long a close may take for a requester that does not read, and a little more.
const BOUND: Duration = Duration::from_secs(8);

/// How long nothing has to arrive before everything that will has.
const SILENCE: Duration = Duration::from_secs(2);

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
fn request() -> Message {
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

/// Reads until the dealer has been quiet for a while, counting what it got into `count`.
fn drain(dealer: Socket, count: Arc<AtomicUsize>) -> JoinHandle<Socket> {
    tokio::spawn(async move {
        while let Ok(Ok(_)) = timeout(SILENCE, dealer.recv()).await {
            count.fetch_add(1, Ordering::Relaxed);
        }
        dealer
    })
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
    let count = Arc::new(AtomicUsize::new(0));
    // It keeps asking while it reads: what it sends to a closing socket is lost, what it was
    // answered is not.
    let asking = keeps_asking(requester.clone());
    let reading = drain(requester, Arc::clone(&count));

    let taken = answer_many(&publisher, &to).await;
    drop(subscriber);
    let second = connected.subscribe("echo").await.expect("opens again");

    let requester = reading.await.expect("reads");
    asking.abort();
    println!(
        "reopening: taken {taken}, arrived {}",
        count.load(Ordering::Relaxed)
    );
    assert_eq!(count.load(Ordering::Relaxed), taken);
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
    let count = Arc::new(AtomicUsize::new(0));
    let sending = keeps_asking(requester.clone());
    let reading = drain(requester, Arc::clone(&count));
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
    let requester = reading.await.expect("reads");
    sending.abort();
    println!(
        "shutdown: taken {taken}, arrived {}",
        count.load(Ordering::Relaxed)
    );
    assert_eq!(count.load(Ordering::Relaxed), taken);
    release(requester).await;
}

/// A requester with a queue of one message that has read nothing, and the address of its answers.
async fn unread(
    address: &str,
    connected: &ConnectedZmqRpc,
    subscriber: &mut ZmqRpcSubscriber,
) -> (Socket, String, usize) {
    let requester = dealer(address, Options::default().recv_hwm(1)).await;
    let to = asked(&requester, subscriber).await;
    let publisher = connected.publisher();
    let body = Bytes::from(vec![1; 64 * 1024]);
    let mut taken = 0;
    timeout(GUARD, async {
        while timeout(
            Duration::from_millis(300),
            answer(&publisher, &to, body.clone()),
        )
        .await
        .is_ok()
        {
            taken += 1;
        }
    })
    .await
    .expect("the queue fills");
    (requester, to, taken)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_waiting_for_a_slow_requester_is_sent_or_refused() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let (requester, to, mut taken) = unread(&address, &connected, &mut subscriber).await;
    let publisher = connected.publisher();
    let standing =
        tokio::spawn(async move { answer(&publisher, &to, Bytes::from(vec![2; 64 * 1024])).await });
    // The answer is standing on the full queue, not finished.
    sleep(Duration::from_millis(200)).await;
    assert!(!standing.is_finished(), "the queue has room");

    drop(subscriber);
    let count = Arc::new(AtomicUsize::new(0));
    let reading = drain(requester, Arc::clone(&count));
    let second = connected.subscribe("echo").await.expect("opens again");
    let ended = timeout(GUARD, standing)
        .await
        .expect("the waiting answer ends")
        .expect("joins");
    println!("waiting answer: {ended:?}");
    if ended.is_ok() {
        taken += 1;
    }
    let requester = reading.await.expect("reads");
    println!(
        "slow: taken {taken}, arrived {}",
        count.load(Ordering::Relaxed)
    );
    assert_eq!(count.load(Ordering::Relaxed), taken);
    drop(second);
    release(requester).await;
    connected.shutdown().await.expect("shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_never_reads_holds_neither_a_reopening_nor_a_stop_for_long() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let mut subscriber = connected.subscribe("echo").await.expect("opens");
    let (requester, to, _) = unread(&address, &connected, &mut subscriber).await;
    let publisher = connected.publisher();
    let waiting =
        tokio::spawn(async move { answer(&publisher, &to, Bytes::from(vec![2; 64 * 1024])).await });
    // The answer is standing on the full queue, not finished.
    sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished(), "the queue has room");
    drop(subscriber);

    let started = Instant::now();
    let mut second = timeout(GUARD, connected.subscribe("echo"))
        .await
        .expect("the reopening is bounded")
        .expect("opens again");
    assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
    timeout(GUARD, waiting)
        .await
        .expect("the waiting answer ends")
        .expect("joins")
        .expect_err("it was not sent, and it cannot be");

    let (other, _, _) = unread(&address, &connected, &mut second).await;
    let started = Instant::now();
    timeout(GUARD, connected.shutdown())
        .await
        .expect("the stop is bounded")
        .expect("shuts down");
    assert!(started.elapsed() < BOUND, "{:?}", started.elapsed());
    drop(second);
    drop((requester, other));
}

/// A raw sending socket that dials `address` and sends `message` until it is told to stop.
async fn sending(kind: SocketType, address: &str, message: Message) -> JoinHandle<()> {
    let socket = Zmq::current().socket(kind, Options::default().linger(Duration::ZERO));
    socket.connect(address).await.expect("dials");
    tokio::spawn(async move {
        loop {
            let _ = socket.try_send(message.clone());
            sleep(Duration::from_millis(1)).await;
        }
    })
}

fn pushed() -> Message {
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
    let (requester, _, _) = unread(&address, &connected, &mut subscriber).await;
    drop(subscriber);
    let second = connected.subscribe("echo").await.expect("opens again");

    let lines = lost(&log);
    assert_eq!(lines.len(), 1, "{:?}", log.lines());
    assert!(lines[0].contains(&address), "{lines:?}");
    drop(second);
    connected.shutdown().await.expect("shuts down");
    drop(requester);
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
    let count = Arc::new(AtomicUsize::new(0));
    let reading = drain(requester, Arc::clone(&count));
    let taken = answer_many(&publisher, &to).await;
    drop(subscriber);
    drop(connected.subscribe("echo").await.expect("opens again"));
    let requester = reading.await.expect("reads");
    assert_eq!(count.load(Ordering::Relaxed), taken);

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

/// The attaching goes on when its caller gives up, and meets a broker that has shut down.
#[tokio::test]
async fn a_responder_abandoned_while_opening_does_not_keep_the_address_of_a_stopped_broker() {
    let address = address();
    let connected = bound_rpc(&address).await;
    let publisher = connected.publisher();
    {
        let mut opening = pin!(connected.subscribe("echo"));
        assert!(poll!(opening.as_mut()).is_pending(), "nothing to abandon");
    }
    connected.shutdown().await.expect("shuts down");
    // Lets the abandoned task finish before the next broker asks for the address.
    sleep(Duration::from_millis(500)).await;

    let next = bound_rpc(&address).await;
    drop(next.subscribe("echo").await.expect("the address is free"));
    next.shutdown().await.expect("shuts down");
    drop(publisher);
}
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

    assert_eq!(received_of(&dealer, taken + 2).await, 2);
    assert!(
        timeout(SILENCE, dealer.recv()).await.is_err(),
        "nothing else was taken"
    );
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
/// takes it away and no request is handed to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
