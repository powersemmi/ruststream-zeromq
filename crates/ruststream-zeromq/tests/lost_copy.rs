//! A deferred retry copy whose subscription has closed by the time it is due.
//!
//! A stop waits for the delay, and by then the subscription the copy goes back to is gone.
//! `ZeroMQ` stores nothing, so the copy is lost, and the crate says so in the log.
//!
//! The tests run on one thread, the one their log capture listens on.

#![cfg(feature = "testing")]
// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::fmt::{Debug, Write};
use std::io;
use std::net::TcpListener;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use ruststream::prelude::*;
use ruststream::runtime::{RETRY_COUNT_HEADER, RunningApp};
use ruststream::{Broker, IncomingMessage, Subscribe, Subscriber};
use ruststream_zeromq::{
    Bind, ZmqEndpoint, ZmqFanout, ZmqFanoutPublish, ZmqQueue, ZmqQueuePublish,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::time::{sleep, timeout};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Dispatch, Event, Level, Metadata, Subscriber as LogSubscriber};

/// How long a test waits for something that has to happen.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize, Serialize, Outgoing)]
struct Job {
    id: u64,
}

#[derive(Debug, Clone)]
struct Seen(UnboundedSender<u64>, Duration);

#[subscriber("jobs")]
async fn defer_once(_job: &Job, ctx: &mut Context<'_, (), Seen>) -> HandlerOutcome {
    let attempt = ctx
        .headers()
        .get_str(RETRY_COUNT_HEADER)
        .and_then(|count| count.parse().ok())
        .unwrap_or(0);
    ctx.state()
        .0
        .send(attempt)
        .expect("the test holds the receiver");
    if attempt == 0 {
        HandlerOutcome::retry_after(ctx.state().1)
    } else {
        HandlerOutcome::ack()
    }
}

/// The warnings the framework and this crate logged, one line each with their fields.
#[derive(Debug, Clone, Default)]
pub(crate) struct Warnings(Arc<Mutex<Vec<String>>>);

/// A second subscriber, never the default of any thread. With one alone, `tracing` asks only the
/// thread that first reaches a log line whether anyone listens: a test running beside this one
/// answers no for the whole process, and the line is never captured.
static BESIDE: LazyLock<Dispatch> = LazyLock::new(|| Dispatch::new(Warnings::default()));

impl Warnings {
    /// Captures what this thread logs until the guard is dropped.
    pub(crate) fn capture() -> (Self, DefaultGuard) {
        LazyLock::force(&BESIDE);
        let log = Self::default();
        let capturing = tracing::subscriber::set_default(log.clone());
        (log, capturing)
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        write!(self.0, " {}={value:?}", field.name()).expect("a string takes the field");
    }
}

impl LogSubscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN && metadata.target().starts_with("ruststream")
    }

    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line.0);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

async fn attempt(seen: &mut UnboundedReceiver<u64>) -> u64 {
    timeout(PATIENCE, seen.recv())
        .await
        .expect("a delivery arrives")
        .expect("the handler holds the sender")
}

async fn queue_service(address: &str, state: Seen, jobs: u64) -> RunningApp {
    RustStream::new(AppInfo::new("zmq-lost-queue", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(ZmqQueue::new(ZmqEndpoint::bind(address)), |b| {
            b.after_startup(ZmqQueuePublish, async move |publisher| -> io::Result<()> {
                for id in 0..jobs {
                    publisher
                        .message(&Job { id })
                        .to("jobs")
                        .publish()
                        .await
                        .map_err(io::Error::other)?;
                }
                Ok(())
            })
            .include(defer_once)
            .out_retry(ZmqQueuePublish)
        })
        .start()
        .await
        .expect("the service starts")
}

async fn fanout_service(address: &str, state: Seen, jobs: u64) -> RunningApp {
    RustStream::new(AppInfo::new("zmq-lost-fanout", "0.0.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(ZmqFanout::new(ZmqEndpoint::bind(address)), |b| {
            b.after_startup(ZmqFanoutPublish, async move |publisher| -> io::Result<()> {
                for id in 0..jobs {
                    publisher
                        .message(&Job { id })
                        .to("jobs")
                        .publish()
                        .await
                        .map_err(io::Error::other)?;
                }
                Ok(())
            })
            .include(defer_once)
            .out_retry(ZmqFanoutPublish)
        })
        .start()
        .await
        .expect("the service starts")
}

/// Stops the service while it holds two deferred copies, and returns what was logged.
async fn warnings_of_a_stop(start: impl AsyncFn(&str, Seen, u64) -> RunningApp) -> Vec<String> {
    let (log, _capture) = Warnings::capture();
    let (sender, mut seen) = mpsc::unbounded_channel();
    let running = start(
        "tcp://127.0.0.1:0",
        Seen(sender, Duration::from_millis(500)),
        2,
    )
    .await;
    for _ in 0..2 {
        assert_eq!(attempt(&mut seen).await, 0);
    }
    running.shutdown().await.expect("the service stops");
    log.lines()
}

/// One warning for each lost copy, naming the subscription it was for.
fn assert_one_warning_per_copy(lines: &[String]) {
    assert_eq!(lines.len(), 2, "one warning per lost copy: {lines:?}");
    for line in lines {
        assert!(line.contains("subscription=jobs"), "{line}");
    }
}

#[tokio::test]
async fn a_stop_that_loses_a_copy_to_a_bound_queue_says_so() {
    assert_one_warning_per_copy(&warnings_of_a_stop(queue_service).await);
}

#[tokio::test]
async fn a_stop_that_loses_a_copy_to_a_bound_fan_out_says_so() {
    assert_one_warning_per_copy(&warnings_of_a_stop(fanout_service).await);
}

/// A copy that comes due while the service runs reaches its subscription, and nothing is logged.
#[tokio::test]
async fn a_copy_delivered_before_the_stop_is_not_reported() {
    let (log, _capture) = Warnings::capture();
    let (sender, mut seen) = mpsc::unbounded_channel();
    let running = queue_service(
        "tcp://127.0.0.1:0",
        Seen(sender, Duration::from_millis(50)),
        1,
    )
    .await;

    assert_eq!(attempt(&mut seen).await, 0);
    assert_eq!(attempt(&mut seen).await, 1);
    running.shutdown().await.expect("the service stops");

    assert_eq!(log.lines(), Vec::<String>::new());
}

/// Another process that takes the address while the stop waits receives the copy: a restart.
#[tokio::test]
async fn a_copy_a_successor_on_the_address_receives_is_not_reported() {
    let (log, _capture) = Warnings::capture();
    let port = TcpListener::bind("127.0.0.1:0")
        .expect("a free port")
        .local_addr()
        .expect("its address")
        .port();
    let address = format!("tcp://127.0.0.1:{port}");
    let (sender, mut seen) = mpsc::unbounded_channel();
    let running = queue_service(&address, Seen(sender, Duration::from_secs(2)), 1).await;
    assert_eq!(attempt(&mut seen).await, 0);

    let successor = async {
        let queue = ZmqQueue::<Bind>::new(ZmqEndpoint::bind(address.as_str()))
            .connect()
            .await
            .expect("the successor connects");
        // The address is free once the stopping service has closed its subscription.
        let mut subscriber = timeout(PATIENCE, async {
            loop {
                if let Ok(subscriber) = queue.subscribe("jobs").await {
                    break subscriber;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the address comes free");
        let mut stream = std::pin::pin!(subscriber.stream());
        let copy = timeout(PATIENCE, stream.next())
            .await
            .expect("the copy arrives")
            .expect("the stream is open")
            .expect("the copy decodes");
        assert_eq!(copy.headers().get_str(RETRY_COUNT_HEADER), Some("1"));
    };
    let (stopped, ()) = tokio::join!(running.shutdown(), successor);
    stopped.expect("the service stops");

    assert_eq!(log.lines(), Vec::<String>::new());
}
