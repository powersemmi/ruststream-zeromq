//! A queue a service binds on a fixed port, paired as a publisher in one scope and mounted with a
//! subscription in a later one: the order a service with many scopes writes without thinking of
//! it.
//!
//! The scope that publishes into the queue pairs its publisher first, while no subscription holds
//! the endpoint, so that publisher listens there itself. The queue's own scope then pairs the
//! publisher its subscription's retry copies go through, and the subscription binds the endpoint.
//! Each publisher pairs on its own, so the same app runs in process and live, and the two are held
//! to the same answer.

#![cfg(feature = "testing")]
// A test drives the app on its own task; the app's cold path carries no Send.
#![allow(clippy::future_not_send)]

use std::net::TcpListener;

use ruststream::prelude::*;
use ruststream::testing::TestApp;
use ruststream_zeromq::{ZmqEndpoint, ZmqFanout, ZmqFanoutPublish, ZmqQueue, ZmqQueuePublish};
use serde::{Deserialize, Serialize};

/// Where the jobs arrive: an ephemeral loopback port, never reached by another scope.
const LOOPBACK: &str = "tcp://127.0.0.1:0";

/// A loopback address with a port the operating system just handed out and took back, so the
/// fixed-port endpoint does not collide with another test.
fn fixed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    let port = listener.local_addr().expect("the port").port();
    format!("tcp://127.0.0.1:{port}")
}

#[derive(Debug, Deserialize, PartialEq, Serialize, Outgoing)]
struct Job {
    id: u64,
}

#[derive(Debug, Deserialize, PartialEq, Serialize, Outgoing)]
struct Done {
    id: u64,
}

#[subscriber("jobs", reply("results"))]
async fn work(job: &Job) -> Done {
    Done { id: job.id }
}

#[subscriber("results")]
async fn record(done: &Done) -> HandlerOutcome {
    let _ = done.id;
    HandlerOutcome::ack()
}

/// The worker replies into the results queue from the first scope; the results queue, bound on
/// a fixed port, is mounted in the second.
fn queue_app(results_at: &str) -> RustStream {
    let results = ZmqQueue::new(ZmqEndpoint::bind(results_at)).bindable();
    let to_results = results.bind(ZmqQueuePublish);
    RustStream::new(AppInfo::new("worker", "0.1.0"))
        .with_broker_labeled("jobs", ZmqQueue::new(ZmqEndpoint::bind(LOOPBACK)), |b| {
            b.include(work).out_reply(to_results)
        })
        .with_broker_labeled("results", results, |b| b.include(record))
}

async fn a_result_reaches_the_queue_mounted_after_its_publisher(tb: TestApp<()>) {
    tb.broker_named("jobs")
        .message(&Job { id: 7 })
        .to("jobs")
        .publish()
        .await
        .expect("the job drives the reaction to a standstill");

    tb.broker_named("results")
        .subscriber("results")
        .assert_called_once()
        .with(&Done { id: 7 });

    tb.shutdown().await.expect("the app shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_reaches_the_queue_mounted_after_its_publisher_in_process() {
    let tb = TestApp::start(queue_app(&fixed_port()))
        .await
        .expect("the app starts");
    a_result_reaches_the_queue_mounted_after_its_publisher(tb).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_reaches_the_queue_mounted_after_its_publisher_live() {
    let tb = TestApp::start_live(queue_app(&fixed_port()))
        .await
        .expect("the app starts over loopback sockets");
    a_result_reaches_the_queue_mounted_after_its_publisher(tb).await;
}

#[subscriber("jobs", reply("audit"))]
async fn announce(job: &Job) -> Done {
    Done { id: job.id }
}

#[subscriber("audit")]
async fn audit(done: &Done) -> HandlerOutcome {
    let _ = done.id;
    HandlerOutcome::ack()
}

/// The same on the fan-out: the audit fan-out, bound on a fixed port, is published into from the
/// first scope and mounted with its subscription in the second.
fn fanout_app(audit_at: &str) -> RustStream {
    let audits = ZmqFanout::new(ZmqEndpoint::bind(audit_at)).bindable();
    let to_audit = audits.bind(ZmqFanoutPublish);
    RustStream::new(AppInfo::new("announcer", "0.1.0"))
        .with_broker_labeled("jobs", ZmqQueue::new(ZmqEndpoint::bind(LOOPBACK)), |b| {
            b.include(announce).out_reply(to_audit)
        })
        .with_broker_labeled("audit", audits, |b| b.include(audit))
}

async fn an_event_reaches_the_fanout_mounted_after_its_publishers(tb: TestApp<()>) {
    tb.broker_named("jobs")
        .message(&Job { id: 9 })
        .to("jobs")
        .publish()
        .await
        .expect("the job drives the reaction to a standstill");

    tb.broker_named("audit")
        .subscriber("audit")
        .assert_called_once()
        .with(&Done { id: 9 });

    tb.shutdown().await.expect("the app shuts down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_reaches_the_fanout_mounted_after_its_publishers_in_process() {
    let tb = TestApp::start(fanout_app(&fixed_port()))
        .await
        .expect("the app starts");
    an_event_reaches_the_fanout_mounted_after_its_publishers(tb).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_reaches_the_fanout_mounted_after_its_publishers_live() {
    let tb = TestApp::start_live(fanout_app(&fixed_port()))
        .await
        .expect("the app starts over loopback sockets");
    an_event_reaches_the_fanout_mounted_after_its_publishers(tb).await;
}
