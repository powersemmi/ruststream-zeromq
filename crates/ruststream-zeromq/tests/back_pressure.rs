//! A subscription that is not read slows its sender down instead of buffering without bound.
//!
//! The subject is the transport itself, so these run over real sockets on the loopback: a
//! subscription is opened and left unpolled, and a publisher sends until a send stops completing.

use std::net::TcpListener;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures::StreamExt;
use ruststream::{
    Broker, ConnectedBroker, OutgoingMessage, Publisher, Subscribe, Subscriber, nonzero,
};
use ruststream_zeromq::{ZmqEndpoint, ZmqFanout, ZmqQueue};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Bodies large enough that the kernel's socket buffers hold only a handful of them, so what
/// stops the publisher is the subscription's bound and not megabytes of socket memory.
const BODY: usize = 64 * 1024;

/// Far more than the read-ahead plus what the socket buffers hold: a publisher that gets this
/// far unread is being buffered for without bound.
const CEILING: usize = 2_000;

/// How long one send may take before the publisher counts as held back.
const STALL: Duration = Duration::from_secs(2);

/// How long the drained subscription has to hand over its first delivery.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// A loopback address no other call answers. A port the system picks may be picked again before the
/// test binds it, so the ports come from below the range the system picks from, each one once.
fn address() -> String {
    const FIRST: u32 = 20_000;
    const PORTS: u32 = 12_000;
    static TAKEN: AtomicU32 = AtomicU32::new(0);
    // Two runs of the suite at one time have process numbers close together, and start this many
    // ports apart for each number between them.
    let start = std::process::id().wrapping_mul(128);
    (0..PORTS)
        .map(|_| {
            let taken = TAKEN.fetch_add(1, Ordering::Relaxed);
            FIRST + start.wrapping_add(taken) % PORTS
        })
        .map(|port| format!("127.0.0.1:{port}"))
        .find(|at| TcpListener::bind(at).is_ok())
        .map(|at| format!("tcp://{at}"))
        .expect("a free loopback port")
}

/// Publishes until a send does not complete within [`STALL`], and returns how many completed.
/// Reads `subscriber` on a task of its own, answering when the first delivery arrived.
fn read_on<S>(mut subscriber: S) -> (JoinHandle<()>, oneshot::Receiver<()>)
where
    S: Subscriber + Send + 'static,
{
    let (first_tx, first) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut stream = pin!(subscriber.stream());
        let mut first_tx = Some(first_tx);
        while let Some(delivery) = stream.next().await {
            delivery.expect("delivery is ok");
            if let Some(first_tx) = first_tx.take() {
                let _ = first_tx.send(());
            }
        }
    });
    (reader, first)
}

/// Publishes until a send does not complete within [`STALL`], then starts reading `subscriber` and
/// asserts that very send completes once the reader makes room. Answers how many sends completed
/// before the stall.
///
/// The stalled send is kept, not dropped: the claim is that the publisher is held back and then
/// let through, and a send given up on midway proves nothing about that.
async fn stalls_then_resumes<P, S>(publisher: &P, name: &str, subscriber: S) -> usize
where
    P: Publisher<Options = ()>,
    P::Error: std::fmt::Debug,
    S: Subscriber + Send + 'static,
{
    let body = vec![0_u8; BODY];
    for sent in 0..CEILING {
        let mut send = pin!(publisher.publish(OutgoingMessage::new(name, body.as_slice()), None));
        if let Ok(outcome) = tokio::time::timeout(STALL, &mut send).await {
            outcome.expect("publish succeeds");
            continue;
        }
        let (reader, first) = read_on(subscriber);
        tokio::time::timeout(RECV_TIMEOUT, first)
            .await
            .expect("a held delivery arrives once the subscription is read")
            .expect("the reader is running");
        tokio::time::timeout(RECV_TIMEOUT, send)
            .await
            .expect("the held send completes once the subscription makes room")
            .expect("publish succeeds");
        reader.abort();
        return sent;
    }
    CEILING
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_queue_subscription_holds_its_publisher_back() {
    let connected = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .read_ahead(nonzero!(8_usize))
        .connect()
        .await
        .expect("queue connects");
    let subscriber = connected
        .subscribe("jobs")
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();

    let accepted = stalls_then_resumes(&publisher, "jobs", subscriber).await;
    assert!(
        accepted < CEILING,
        "the publisher ran {accepted} messages ahead of a subscription nobody read"
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

/// The fan-out's sender waits for a subscriber that is not reading, the same as the queue's: the
/// `zeromq` implementation writes a PUB message to each matching peer in turn and waits for the
/// write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unread_fanout_subscription_holds_its_publisher_back() {
    let connected = ZmqFanout::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
        .read_ahead(nonzero!(8_usize))
        .connect()
        .await
        .expect("fan-out connects");
    let subscriber = connected
        .subscribe("events")
        .await
        .expect("subscription opens");
    let publisher = connected.publisher();

    let accepted = stalls_then_resumes(&publisher, "events", subscriber).await;
    assert!(
        accepted < CEILING,
        "the publisher ran {accepted} messages ahead of a subscription nobody read"
    );

    connected.shutdown().await.expect("shutdown succeeds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_no_filter_matches_waits_behind_an_unread_subscription() {
    let address = address();
    let publishers = ZmqFanout::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("binds");
    let publisher = publishers.publisher();
    let body = vec![0_u8; BODY];
    let send = async |name: &str| {
        let send = publisher.publish(OutgoingMessage::new(name, body.as_slice()), None);
        tokio::time::timeout(STALL, send).await.is_ok()
    };
    // The first publish binds the address; the subscriber dials after it.
    assert!(send("nobody").await, "nothing is queued yet");
    let reader = ZmqFanout::new(ZmqEndpoint::connect(address))
        .read_ahead(nonzero!(8_usize))
        .connect()
        .await
        .expect("dials");
    let unread = reader.subscribe("quote").await.expect("subscribes");
    // The publisher learns the subscriber's filter a moment after it dials.
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut accepted = 0;
    while accepted < CEILING && send("quote").await {
        accepted += 1;
    }
    assert!(accepted < CEILING, "the publisher was never held back");
    assert!(!send("nobody").await, "the unmatched message did not wait");

    drop(unread);
}

/// One service publishing two streams, each to a fan-out on an address of its own, while the only
/// subscriber of the first address has stopped reading.
mod two_addresses {
    // The helpers await an application's startup, whose futures are not `Send`; each is driven by
    // the `block_on` of the test or of the subscriber's thread.
    #![allow(clippy::future_not_send)]

    use std::collections::BTreeSet;
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    use ruststream::runtime::RunningApp;
    use ruststream_zeromq::fanout::prelude::*;
    use ruststream_zeromq::{ZmqQueue, ZmqQueuePublish};
    use serde::{Deserialize, Serialize};
    use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
    use tokio::sync::watch;
    use tokio::time::{sleep, timeout};

    use super::*;

    /// Jobs of the second stream, each a publish to the second address.
    const JOBS: usize = 1_000;
    /// Jobs for the one handler of both streams: far more than the stuck address takes.
    const JOBS_OF_BOTH: usize = 20_000;
    /// The size of one published event.
    const PAD: usize = 1024;
    /// How long nothing new may arrive before what has not arrived counts as lost.
    const LOST: Duration = Duration::from_secs(30);

    #[derive(Deserialize, Serialize, Outgoing)]
    struct Job {
        n: u64,
    }

    #[derive(Deserialize, Serialize, Outgoing)]
    struct Event {
        n: u64,
        pad: String,
    }

    fn event(n: u64) -> Event {
        Event {
            n,
            pad: "x".repeat(PAD),
        }
    }

    /// Where a service reports the numbers of what it handled.
    #[derive(Clone)]
    struct Seen(UnboundedSender<u64>);

    /// How far the publishing service's handler has come.
    #[derive(Clone, Copy, Default, PartialEq)]
    struct Progress {
        /// The last job it finished.
        finished: u64,
        /// The job whose quote it is publishing now.
        at_quote: Option<u64>,
    }

    /// Which jobs of the alerts were finished, a flag per number.
    #[derive(Clone)]
    struct Finished(Arc<[AtomicBool]>);

    impl Finished {
        fn new() -> Self {
            Self((0..=JOBS_OF_BOTH).map(|_| AtomicBool::new(false)).collect())
        }

        fn flag(&self, n: u64) -> &AtomicBool {
            &self.0[usize::try_from(n).expect("a job number fits usize")]
        }

        fn mark(&self, n: u64) {
            self.flag(n).store(true, Ordering::Relaxed);
        }

        fn has(&self, n: u64) -> bool {
            self.flag(n).load(Ordering::Relaxed)
        }
    }

    #[derive(Clone)]
    struct Market {
        published: UnboundedSender<u64>,
        progress: watch::Sender<Progress>,
        finished: Finished,
    }

    #[derive(OutSlot)]
    #[publishes(Event)]
    struct Quotes;

    #[derive(OutSlot)]
    #[publishes(Event)]
    struct Alerts;

    #[subscriber("jobs")]
    async fn quote(
        job: &Job,
        ctx: &mut Context<'_, (), Market>,
        Out(quotes): Out<impl Publisher, Quotes>,
    ) -> HandlerOutcome {
        match quotes.message(&event(job.n)).to("quote").publish().await {
            Ok(()) => {
                // The test stops listening once it has seen the stream stand.
                let _ = ctx.state().published.send(job.n);
                HandlerOutcome::ack()
            }
            Err(_) => HandlerOutcome::retry(),
        }
    }

    #[subscriber("jobs")]
    async fn alert(
        job: &Job,
        ctx: &mut Context<'_, (), Market>,
        Out(alerts): Out<impl Publisher, Alerts>,
    ) -> HandlerOutcome {
        match alerts.message(&event(job.n)).to("alert").publish().await {
            Ok(()) => {
                ctx.state().finished.mark(job.n);
                ctx.state().progress.send_modify(|p| p.finished = job.n);
                HandlerOutcome::ack()
            }
            Err(_) => HandlerOutcome::retry(),
        }
    }

    #[subscriber("jobs")]
    async fn quote_and_alert(
        job: &Job,
        ctx: &mut Context<'_, (), Market>,
        Out(quotes): Out<impl Publisher, Quotes>,
        Out(alerts): Out<impl Publisher, Alerts>,
    ) -> HandlerOutcome {
        let progress = &ctx.state().progress;
        progress.send_modify(|p| p.at_quote = Some(job.n));
        let quoted = quotes.message(&event(job.n)).to("quote").publish().await;
        progress.send_modify(|p| p.at_quote = None);
        if quoted.is_err()
            || alerts
                .message(&event(job.n))
                .to("alert")
                .publish()
                .await
                .is_err()
        {
            return HandlerOutcome::retry();
        }
        ctx.state().finished.mark(job.n);
        progress.send_modify(|p| p.finished = job.n);
        HandlerOutcome::ack()
    }

    #[subscriber("quote")]
    async fn stuck(_event: &Event) -> HandlerOutcome {
        std::future::pending::<()>().await;
        HandlerOutcome::ack()
    }

    #[subscriber("alert")]
    async fn read_alerts(event: &Event, ctx: &mut Context<'_, (), Seen>) -> HandlerOutcome {
        ctx.state().0.send(event.n).expect("the test listens");
        HandlerOutcome::ack()
    }

    /// The publishing service: one handler a stream, or one handler for both. The handler of the
    /// quotes alone reports each job it has published to `market.published`.
    async fn publishing(at: &Addresses, one_handler: bool, market: Market) -> RunningApp {
        let quotes = ZmqFanout::new(ZmqEndpoint::bind(at.quotes.clone())).bindable();
        let to_quotes = quotes.bind(Publish);
        let alerts = ZmqFanout::new(ZmqEndpoint::bind(at.alerts.clone())).bindable();
        let to_alerts = alerts.bind(Publish);
        let jobs = ZmqQueue::new(ZmqEndpoint::bind(at.quote_jobs.clone()));
        let app = RustStream::new(AppInfo::new("market", "0.0.0"))
            // A handler that never finishes must not keep the test from reporting its job.
            .shutdown_timeout(Duration::from_secs(10))
            .on_startup(async move |()| Ok::<_, Infallible>(market));
        let app = if one_handler {
            app.with_broker(jobs, |b| {
                b.include(quote_and_alert)
                    .out(Quotes, to_quotes)
                    .out(Alerts, to_alerts)
            })
        } else {
            let more_jobs = ZmqQueue::new(ZmqEndpoint::bind(at.alert_jobs.clone()));
            app.with_broker(jobs, |b| b.include(quote).out(Quotes, to_quotes))
                .with_broker(more_jobs, |b| b.include(alert).out(Alerts, to_alerts))
        };
        app.register_broker(quotes)
            .register_broker(alerts)
            .start()
            .await
            .expect("the service starts")
    }

    /// A service that subscribes by dialing `address`.
    macro_rules! subscribing {
        ($address:expr, $handler:ident, $state:expr) => {{
            // A subscription that dials names where its retry copies go.
            let retries = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0")).bindable();
            let copies = retries.bind(ZmqQueuePublish);
            RustStream::new(AppInfo::new("desk", "0.0.0"))
                .on_startup(async move |()| Ok::<_, Infallible>($state))
                .with_broker(ZmqFanout::new(ZmqEndpoint::connect($address)), |b| {
                    b.include($handler).out_retry(copies).to("retries")
                })
                .register_broker(retries)
                .start()
                .await
                .expect("the service starts")
        }};
    }

    struct Addresses {
        quotes: String,
        alerts: String,
        quote_jobs: String,
        alert_jobs: String,
    }

    /// The only subscriber of the first address, in a runtime of its own, so that ending the
    /// runtime is its process going away.
    fn stuck_subscriber(at: String) -> (oneshot::Sender<()>, thread::JoinHandle<()>) {
        let (leave, left) = oneshot::channel::<()>();
        let process = thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().expect("a runtime");
            let app = runtime.block_on(async move { subscribing!(at, stuck, ()) });
            let _ = runtime.block_on(left);
            std::mem::forget(app);
            runtime.shutdown_timeout(Duration::from_secs(1));
        });
        (leave, process)
    }

    /// Sends a job; `false` once the queue has no room for it within [`STALL`].
    async fn feed<P>(jobs: &P, n: u64) -> bool
    where
        P: Publisher<Options = ()>,
        P::Error: std::fmt::Debug,
    {
        let body = serde_json::to_vec(&Job { n }).expect("encodes");
        let send = jobs.publish(OutgoingMessage::new("jobs", body.as_slice()), None);
        timeout(STALL, send)
            .await
            .map(|sent| sent.expect("sends"))
            .is_ok()
    }

    /// How many jobs of the first stream are finished until `wanted` are, or none has been for
    /// [`STALL`]. The warm-up's zeroes do not count.
    async fn finished(published: &mut UnboundedReceiver<u64>, wanted: usize) -> usize {
        let mut count = 0;
        while count < wanted
            && let Ok(Some(n)) = timeout(STALL, published.recv()).await
        {
            count += usize::from(n != 0);
        }
        count
    }

    /// The numbers of the alerts that arrived. The warm-up's zeroes do not count.
    #[derive(Default)]
    struct Arrivals {
        came: BTreeSet<u64>,
        twice: BTreeSet<u64>,
    }

    /// Takes alerts until the numbers up to `wanted` are all there, or nothing has arrived for
    /// [`LOST`]. A handler given in `standing` also ends the wait once it has been publishing one
    /// quote, with no alert arriving, for [`STALL`].
    async fn gather(
        seen: &mut UnboundedReceiver<u64>,
        into: &mut Arrivals,
        wanted: usize,
        standing: Option<&watch::Receiver<Progress>>,
    ) {
        let mut quiet = Duration::ZERO;
        // A job the feeder gave up on may still arrive, with a number past `wanted`.
        while into.came.len() - into.came.range(wanted as u64 + 1..).count() < wanted
            && quiet < LOST
        {
            let before = standing.map(|progress| *progress.borrow());
            if let Ok(n) = timeout(STALL, seen.recv()).await {
                let n = n.expect("the reader of the alerts runs");
                quiet = Duration::ZERO;
                if n != 0 && !into.came.insert(n) {
                    into.twice.insert(n);
                }
            } else {
                quiet += STALL;
                if before.is_some_and(|p| p.at_quote.is_some())
                    && before == standing.map(|progress| *progress.borrow())
                {
                    return;
                }
            }
        }
    }

    /// Numbers as ranges, the first forty of them.
    fn ranges(numbers: &BTreeSet<u64>) -> String {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for &n in numbers {
            match ranges.last_mut() {
                Some((_, last)) if *last + 1 == n => *last = n,
                _ => ranges.push((n, n)),
            }
        }
        let shown: Vec<String> = ranges
            .iter()
            .take(40)
            .map(|(first, last)| format!("{first}..={last}"))
            .collect();
        format!(
            "{} numbers in {} ranges: {}",
            numbers.len(),
            ranges.len(),
            shown.join(" ")
        )
    }

    struct Run {
        /// Jobs of the second stream the service's queue took.
        fed: usize,
        /// Alerts that arrived while the subscriber of the quotes was still there.
        before_leave: BTreeSet<u64>,
        /// Every alert that arrived.
        alerts: Arrivals,
        /// The last job the handler of the alerts finished.
        last_finished: u64,
        /// Every job it had finished before the services stopped.
        finished: BTreeSet<u64>,
    }

    impl Run {
        fn missing(&self) -> BTreeSet<u64> {
            (1..=self.fed as u64)
                .filter(|n| !self.alerts.came.contains(n))
                .collect()
        }

        /// What tells a lost alert (its job was finished) from a lost job.
        fn report(&self) -> String {
            let (lost_alerts, lost_jobs): (BTreeSet<u64>, BTreeSet<u64>) = self
                .missing()
                .into_iter()
                .partition(|n| self.finished.contains(n));
            let after_leave = &self.alerts.came - &self.before_leave;
            format!(
                "job finished, alert never came: {}\njob never finished: {}\ncame before the leave: {}\ncame after the leave: {}\n\
                 came twice: {}\nthe last job the handler finished: {} of {} fed",
                ranges(&lost_alerts),
                ranges(&lost_jobs),
                ranges(&self.before_leave),
                ranges(&after_leave),
                ranges(&self.alerts.twice),
                self.last_finished,
                self.fed
            )
        }
    }

    /// Fills the first stream, whose only subscriber never reads, then publishes the second.
    async fn run(one_handler: bool) -> Run {
        let at = Addresses {
            quotes: address(),
            alerts: address(),
            quote_jobs: address(),
            alert_jobs: address(),
        };
        let (published_tx, mut published) = mpsc::unbounded_channel();
        let (progress_tx, progress) = watch::channel(Progress::default());
        let done = Finished::new();
        let market = Market {
            published: published_tx,
            progress: progress_tx,
            finished: done.clone(),
        };
        let service = publishing(&at, one_handler, market).await;
        let (leave, quotes_process) = stuck_subscriber(at.quotes.clone());
        let (alerts_tx, mut alerts_seen) = mpsc::unbounded_channel();
        let desk = subscribing!(at.alerts.clone(), read_alerts, Seen(alerts_tx));

        let queue = async |at: &str| {
            ZmqQueue::new(ZmqEndpoint::connect(at.to_owned()))
                .connect()
                .await
                .expect("dials")
        };
        let first = queue(&at.quote_jobs).await;
        let second = queue(if one_handler {
            &at.quote_jobs
        } else {
            &at.alert_jobs
        })
        .await;
        let (first_jobs, second_jobs) = (first.publisher(), second.publisher());

        // The reader of the alerts has joined once a warm-up event reaches it. The stuck one
        // reports nothing, so it is given time beyond that.
        loop {
            assert!(feed(&first_jobs, 0).await && feed(&second_jobs, 0).await);
            if timeout(Duration::from_millis(100), alerts_seen.recv())
                .await
                .is_ok()
            {
                break;
            }
        }
        sleep(Duration::from_millis(500)).await;
        while timeout(Duration::from_millis(300), alerts_seen.recv())
            .await
            .is_ok()
        {}

        // With one handler there is one stream of jobs, and every job is both publishes.
        if !one_handler {
            let mut n = 1;
            while n < 100_000 && feed(&first_jobs, n as u64).await {
                n += 1;
            }
            // The stream stands once its handler finishes no more of the jobs sent. The jobs are no
            // sign of it: they are small, and the kernel's buffers alone may hold all of them.
            let sent = n - 1;
            assert!(
                finished(&mut published, sent).await < sent,
                "the first stream never stood"
            );
        }

        let wanted = if one_handler { JOBS_OF_BOTH } else { JOBS };
        let feeding = async {
            for n in 1..=wanted {
                if !feed(&second_jobs, n as u64).await {
                    return n - 1;
                }
            }
            wanted
        };
        let mut alerts = Arrivals::default();
        let standing = one_handler.then_some(&progress);
        let (fed, ()) = tokio::join!(
            feeding,
            gather(&mut alerts_seen, &mut alerts, wanted, standing)
        );
        let before_leave = alerts.came.clone();

        leave.send(()).expect("the subscriber waits");
        quotes_process.join().expect("it left");
        gather(&mut alerts_seen, &mut alerts, fed, None).await;
        // Read before the reader of the alerts stops: that releases a publish waiting for it, and
        // the job that never finished would count as finished.
        let last_finished = progress.borrow().finished;
        let finished = (1..=fed as u64).filter(|&n| done.has(n)).collect();

        desk.shutdown().await.expect("stops");
        service.shutdown().await.expect("stops");
        Run {
            fed,
            before_leave,
            alerts,
            last_finished,
            finished,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stuck_subscriber_of_one_address_does_not_stop_another() {
        let run = run(false).await;
        assert_eq!(run.fed, JOBS);
        // The leave frees nothing this stream may wait for: all of it has to arrive before.
        assert_eq!(run.before_leave.len(), JOBS, "{}", run.report());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_handler_of_both_addresses_stands_at_the_stuck_one() {
        let run = run(true).await;
        assert!(
            run.before_leave.len() < run.fed,
            "all {} alerts passed the stuck address",
            run.fed
        );
        assert!(run.missing().is_empty(), "{}", run.report());
    }
}
