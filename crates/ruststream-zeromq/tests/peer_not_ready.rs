//! A queue whose peer is not up when the service talks to it, over real sockets on the loopback.
//!
//! The peer here is another service's broker, so each test runs two connected forms side by
//! side: one that dials and one that binds, started and stopped in the order the test names.

// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::net::TcpListener;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt;
use ruststream::runtime::{AppInfo, RunningApp, RustStream};
use ruststream::{
    Broker, BytesMut, ConnectedBroker, IncomingMessage, Outgoing, OutgoingMessage, Publisher,
    RequestReply, Subscribe, Subscriber, subscriber,
};
use ruststream_zeromq::{ZmqEndpoint, ZmqQueue, ZmqRpc, ZmqRpcPublish, ZmqRpcPublisher};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::time::sleep;

use crate::reply_destinations::ReplyToRequester;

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

/// The limit of a request that nobody answers in time.
const SHORT: Duration = Duration::from_millis(100);

/// How long a test listens for a request that must not arrive, after one that did: the client
/// dials a lost peer again well within it.
const QUIET: Duration = Duration::from_secs(3);

#[derive(Debug, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "greeter")]
struct Question {
    who: String,
}

#[derive(Debug, Deserialize, Serialize, Outgoing)]
struct Greeted {
    who: String,
}

/// Where the responder reports each run of its handler, and how long a run takes.
#[derive(Clone)]
struct Runs {
    seen: UnboundedSender<String>,
    takes: Duration,
}

#[subscriber("greeter", reply("reply"))]
async fn answer_question(question: &Question, ctx: &mut Context<'_, (), Runs>) -> Greeted {
    let runs = ctx.state().clone();
    runs.seen
        .send(question.who.clone())
        .expect("the test holds the receiver");
    // The handler's own work, which is what can outlast the requester's limit.
    sleep(runs.takes).await;
    Greeted {
        who: question.who.clone(),
    }
}

async fn responder(address: &str, takes: Duration) -> (RunningApp, UnboundedReceiver<String>) {
    let (seen, runs) = mpsc::unbounded_channel();
    let state = Runs { seen, takes };
    let running = RustStream::new(AppInfo::new("greeter", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state))
        .with_broker(ZmqRpc::new(ZmqEndpoint::bind(address.to_owned())), |b| {
            b.include(answer_question)
                .out_reply(ZmqRpcPublish)
                .transform(ReplyToRequester)
                .out_retry(ZmqRpcPublish)
                .to("greeter.retry")
        })
        .start()
        .await
        .expect("the responder starts");
    (running, runs)
}

async fn ask(requester: &ZmqRpcPublisher, who: &str, limit: Duration) -> Result<(), String> {
    let body = serde_json::to_vec(&Question {
        who: who.to_owned(),
    })
    .expect("the question encodes");
    requester
        .request(OutgoingMessage::new("greeter", body.as_slice()), limit)
        .await
        .map(drop)
        .map_err(|e| e.to_string())
}

/// Every run the responder reports until it has been quiet for [`QUIET`].
async fn runs_until_quiet(runs: &mut UnboundedReceiver<String>) -> Vec<String> {
    let mut seen = Vec::new();
    while let Ok(Some(who)) = tokio::time::timeout(QUIET, runs.recv()).await {
        seen.push(who);
    }
    seen.sort();
    seen
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_ran_out_of_time_never_reaches_a_responder_that_comes_up_later() {
    let address = fixed_port();
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the requester connects");
    let requester = asking.publisher();
    for who in ["first", "second", "third"] {
        let failed = ask(&requester, who, SHORT).await;
        assert_eq!(failed, Err("zeromq request timed out".to_owned()));
    }

    let (running, mut runs) = responder(&address, Duration::ZERO).await;
    ask(&requester, "control", WAIT)
        .await
        .expect("the control request is answered");

    assert_eq!(runs_until_quiet(&mut runs).await, ["control"]);
    running.shutdown().await.expect("the responder stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_dropped_by_its_caller_never_reaches_a_responder_that_comes_up_later() {
    let address = fixed_port();
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the requester connects");
    let requester = asking.publisher();
    for who in ["first", "second", "third"] {
        tokio::select! {
            ended = ask(&requester, who, WAIT) => panic!("nobody listens, yet: {ended:?}"),
            () = sleep(SHORT) => {}
        }
    }

    let (running, mut runs) = responder(&address, Duration::ZERO).await;
    ask(&requester, "control", WAIT)
        .await
        .expect("the control request is answered");

    assert_eq!(runs_until_quiet(&mut runs).await, ["control"]);
    running.shutdown().await.expect("the responder stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_to_a_responder_that_is_up_runs_its_handler_once() {
    let address = fixed_port();
    let (running, mut runs) = responder(&address, Duration::ZERO).await;
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("the requester connects");

    ask(&asking.publisher(), "only", WAIT)
        .await
        .expect("the request is answered");

    assert_eq!(runs_until_quiet(&mut runs).await, ["only"]);
    running.shutdown().await.expect("the responder stops");
}

/// The responder has the request already when the limit runs out, so its handler runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_a_slow_responder_already_took_runs_its_handler_once() {
    let address = fixed_port();
    let (running, mut runs) = responder(&address, Duration::from_millis(500)).await;
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("the requester connects");
    let requester = asking.publisher();
    ask(&requester, "warm-up", WAIT)
        .await
        .expect("the connection is up");

    let failed = ask(&requester, "slow", SHORT).await;

    assert_eq!(failed, Err("zeromq request timed out".to_owned()));
    assert_eq!(runs_until_quiet(&mut runs).await, ["slow", "warm-up"]);
    running.shutdown().await.expect("the responder stops");
}

/// The limit covers the wait for a peer: a responder that comes up within it takes the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_whose_responder_comes_up_within_the_limit_is_answered() {
    let address = fixed_port();
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address.clone()))
        .connect()
        .await
        .expect("the requester connects");
    let requester = asking.publisher();
    let mut pending = pin!(ask(&requester, "early", WAIT));
    tokio::select! {
        ended = &mut pending => panic!("nobody listens, yet: {ended:?}"),
        () = sleep(SHORT) => {}
    }

    let (running, mut runs) = responder(&address, Duration::ZERO).await;

    assert_eq!(pending.await, Ok(()));
    assert_eq!(runs_until_quiet(&mut runs).await, ["early"]);
    running.shutdown().await.expect("the responder stops");
}

/// A request of several megabytes leaves whole, and so does its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_request_to_a_responder_that_is_up_is_answered() {
    const LARGE: usize = 8 * 1024 * 1024;
    let address = fixed_port();
    let (running, mut runs) = responder(&address, Duration::ZERO).await;
    let asking = ZmqRpc::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("the requester connects");

    let answered = ask(&asking.publisher(), &"x".repeat(LARGE), WAIT).await;

    assert_eq!(answered, Ok(()));
    let run = runs.recv().await.expect("the handler ran");
    assert_eq!(run.len(), LARGE);
    running.shutdown().await.expect("the responder stops");
}
