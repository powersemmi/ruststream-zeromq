//! A requester that does not read its answers, beside requesters that do.

// Starting an app is not a `Send` future; each test drives it on its own thread.
#![allow(clippy::future_not_send)]

use std::convert::Infallible;
use std::net::TcpListener;
use std::time::Duration;

use omq_tokio::{Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::prelude::*;
use ruststream::runtime::RunningApp;
use ruststream::{Broker, OutgoingMessage, RequestReply};
use ruststream_zeromq::{ZmqEndpoint, ZmqRpc, ZmqRpcPublish, ZmqRpcPublisher};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::time::timeout;

use crate::reply_destinations::ReplyToRequester;

/// How long something is waited for before it is called hung.
const HUNG: Duration = Duration::from_secs(30);

/// How long no handler runs before the handlers count as standing on a full queue. Far below the
/// five seconds an answer waits for room.
const STANDING: Duration = Duration::from_millis(500);

/// Large answers: a few thousand of them are far more than one requester's queue holds.
const LARGE: (usize, usize) = (64 * 1024, 3_000);
/// Small answers go mostly into the kernel's buffers first, so it takes many more: a send buffer
/// that grows to the 4 MiB Linux allows by default holds about 70 000 of them.
const SMALL: (usize, usize) = (16, 100_000);

#[derive(Debug, Deserialize)]
struct Question {
    #[allow(dead_code)]
    who: String,
}

#[derive(Debug, Serialize, Outgoing)]
struct Reply {
    body: String,
}

#[derive(Debug, PartialEq)]
enum Seen {
    Ran,
    /// An answer that did not leave: the error it was reported with.
    Lost(String),
}

#[derive(Clone)]
struct Answers {
    seen: UnboundedSender<Seen>,
    size: usize,
}

fn answer(state: &Answers) -> Reply {
    let _ = state.seen.send(Seen::Ran);
    Reply {
        body: "x".repeat(state.size),
    }
}

/// Reports the lost answer only if the message it was written from came back with the error.
fn report_lost(ctx: &mut Context<'_, (), Answers>) {
    let seen = ctx.state().seen.clone();
    ctx.after(HandlerOutcome::ack())
        .error(async move |failures: Failures| {
            for failed in failures {
                let error = failed.error().to_string();
                let message = failed.into_message();
                if message.destination().starts_with("zmq-reply:")
                    && message.payload().is_some_and(|payload| !payload.is_empty())
                {
                    let _ = seen.send(Seen::Lost(error));
                }
            }
        });
}

#[subscriber("greeter", reply("reply"), workers(4))]
async fn four_workers(_question: &Question, ctx: &mut Context<'_, (), Answers>) -> Reply {
    report_lost(ctx);
    answer(ctx.state())
}

#[subscriber("greeter", reply("reply"))]
async fn one_worker(_question: &Question, ctx: &mut Context<'_, (), Answers>) -> Reply {
    report_lost(ctx);
    answer(ctx.state())
}

/// Answers through a slot, so the handler is the one that sees the publish fail.
#[subscriber("greeter")]
async fn through_a_slot(
    _question: &Question,
    ctx: &mut Context<'_, (), Answers>,
    Out(answers): Out<impl Publisher>,
) -> HandlerOutcome {
    let reply = answer(ctx.state());
    let headers = ctx.headers().clone();
    let Some(to) = headers.get_str("reply-to") else {
        return HandlerOutcome::drop();
    };
    if let Err(err) = answers
        .message(&reply)
        .to(to)
        .with_headers(headers.clone())
        .publish()
        .await
    {
        let _ = ctx.state().seen.send(Seen::Lost(err.to_string()));
    }
    HandlerOutcome::ack()
}

enum Responder {
    FourWorkers,
    OneWorker,
    Slot,
}

async fn responder(kind: Responder, size: usize) -> (RunningApp, String, UnboundedReceiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    let address = format!("tcp://{}", listener.local_addr().expect("the port"));
    drop(listener);
    let (seen, events) = mpsc::unbounded_channel();
    let state = Answers { seen, size };
    let app = RustStream::new(AppInfo::new("greeter", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(state));
    let rpc = ZmqRpc::new(ZmqEndpoint::bind(address.clone()));
    macro_rules! mounted {
        ($handler:expr) => {
            app.with_broker(rpc, |b| {
                b.include($handler)
                    .out_reply(ZmqRpcPublish)
                    .transform(ReplyToRequester)
                    .out_retry(ZmqRpcPublish)
                    .to("greeter.retry")
            })
            .start()
            .await
        };
    }
    let running = match kind {
        Responder::FourWorkers => mounted!(four_workers),
        Responder::OneWorker => mounted!(one_worker),
        Responder::Slot => {
            app.with_broker(rpc, |b| {
                b.include(through_a_slot)
                    .out(DefaultSlot, ZmqRpcPublish)
                    .out_retry(ZmqRpcPublish)
                    .to("greeter.retry")
            })
            .start()
            .await
        }
    }
    .expect("the responder starts");
    (running, address, events)
}

async fn requester(address: &str) -> ZmqRpcPublisher {
    ZmqRpc::new(ZmqEndpoint::connect(address.to_owned()))
        .connect()
        .await
        .expect("the requester connects")
        .publisher()
}

async fn ask(requester: &ZmqRpcPublisher) -> Result<(), String> {
    requester
        .request(
            OutgoingMessage::new("greeter", br#"{"who":"me"}"#.as_slice()),
            HUNG,
        )
        .await
        .map(drop)
        .map_err(|err| err.to_string())
}

/// A raw requester that sends `requests` and reads nothing until the test asks it to. One answer
/// fits in its own queue, so the rest wait at the responder.
async fn silent_requester(address: &str, requests: usize) -> Socket {
    let peer = Zmq::current().socket(
        SocketType::Dealer,
        Options::default().recv_hwm(1).linger(Duration::ZERO),
    );
    peer.connect(address).await.expect("the peer dials");
    ask_again(&peer, requests);
    peer
}

/// Sends `requests` through `peer` without reading an answer.
fn ask_again(peer: &Socket, requests: usize) {
    let sender = peer.clone();
    tokio::spawn(async move {
        for n in 0..requests {
            let frames = Message::multipart([
                "greeter".to_owned(),
                format!("correlation-id: {n}"),
                r#"{"who":"slow"}"#.to_owned(),
            ]);
            if sender.send(frames).await.is_err() {
                break;
            }
        }
    });
}

#[derive(Debug, Default)]
struct Tally {
    ran: usize,
    lost: Vec<String>,
}

impl Tally {
    fn add(&mut self, seen: Seen) {
        match seen {
            Seen::Ran => self.ran += 1,
            Seen::Lost(error) => self.lost.push(error),
        }
    }

    /// Takes events until the handlers stand: none has run for [`STANDING`].
    async fn until_standing(&mut self, events: &mut UnboundedReceiver<Seen>) {
        while let Ok(Some(seen)) = timeout(STANDING, events.recv()).await {
            self.add(seen);
        }
    }

    /// Takes events until `ran` handlers have run, or none has for [`HUNG`].
    async fn until_ran(&mut self, events: &mut UnboundedReceiver<Seen>, ran: usize) {
        while self.ran < ran {
            let Ok(Some(seen)) = timeout(HUNG, events.recv()).await else {
                break;
            };
            self.add(seen);
        }
    }

    fn drain(&mut self, events: &mut UnboundedReceiver<Seen>) {
        while let Ok(seen) = events.try_recv() {
            self.add(seen);
        }
    }
}

/// One requester stops reading; another is answered while it is there and after it has gone, and
/// each answer that could not be queued is reported once, its request run once.
async fn the_others_are_answered(kind: Responder, (size, requests): (usize, usize)) {
    const OTHERS: usize = 20;
    let (running, address, mut events) = responder(kind, size).await;
    let other = requester(&address).await;
    ask(&other).await.expect("answered before the stall");

    let silent = silent_requester(&address, requests).await;
    let mut tally = Tally::default();
    // Each handler waits for this requester once; a wait per answer would take hours.
    timeout(HUNG, tally.until_ran(&mut events, requests + 1))
        .await
        .expect("the requests of the silent requester run");

    let while_there = timeout(HUNG, async {
        for _ in 0..OTHERS {
            ask(&other).await?;
        }
        Ok::<_, String>(())
    })
    .await;
    assert_eq!(
        while_there,
        Ok(Ok(())),
        "another requester is not answered; {} of {requests} requests ran",
        tally.ran
    );
    silent.close().await.expect("the silent requester leaves");
    ask(&other).await.expect("answered after it left");

    tally.drain(&mut events);
    assert_eq!(tally.ran, requests + OTHERS + 2, "each request ran once");
    assert!(!tally.lost.is_empty(), "no lost answer was reported");
    for error in &tally.lost {
        assert!(error.contains("does not read"), "{error}");
    }
    assert!(
        tally.lost.len() < requests,
        "the queued answers are not lost"
    );
    running.shutdown().await.expect("the responder stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_answers_one_silent_requester_leaves_the_others_answered() {
    the_others_are_answered(Responder::FourWorkers, LARGE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_answers_one_silent_requester_leaves_the_others_answered() {
    the_others_are_answered(Responder::FourWorkers, SMALL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_worker_one_silent_requester_leaves_the_others_answered() {
    the_others_are_answered(Responder::OneWorker, LARGE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slot_publish_to_a_silent_requester_fails_in_the_handler() {
    the_others_are_answered(Responder::Slot, LARGE).await;
}

/// Reads answers until `expected` have come or none has for [`HUNG`].
async fn read(peer: &Socket, expected: usize) -> usize {
    let mut read = 0;
    while read < expected && matches!(timeout(HUNG, peer.recv()).await, Ok(Ok(_))) {
        read += 1;
    }
    read
}

/// A requester that reads only after every request has run, with fewer answers than its queue
/// holds, loses none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_reads_late_within_its_queue_loses_nothing() {
    const REQUESTS: usize = 500;
    let (running, address, mut events) = responder(Responder::FourWorkers, 16 * 1024).await;
    let late = silent_requester(&address, REQUESTS).await;
    let mut tally = Tally::default();
    tally.until_ran(&mut events, REQUESTS).await;
    assert_eq!(tally.ran, REQUESTS);

    assert_eq!(
        read(&late, REQUESTS).await,
        REQUESTS,
        "an answer is missing"
    );
    tally.drain(&mut events);
    assert_eq!(tally.lost, Vec::<String>::new());
    running.shutdown().await.expect("the responder stops");
}

/// A requester that reads, but more slowly than the handlers answer, holds them back and loses
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_falls_behind_its_queue_loses_nothing() {
    let (size, requests) = LARGE;
    let (running, address, mut events) = responder(Responder::FourWorkers, size).await;
    let behind = silent_requester(&address, requests).await;
    let mut tally = Tally::default();
    tally.until_standing(&mut events).await;

    assert_eq!(
        read(&behind, requests).await,
        requests,
        "an answer is missing"
    );
    tally.until_ran(&mut events, requests).await;
    tally.drain(&mut events);
    assert_eq!(tally.lost, Vec::<String>::new());
    running.shutdown().await.expect("the responder stops");
}

/// A requester that was given up on and reads again is waited for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_reads_again_is_waited_for_again() {
    let (size, requests) = LARGE;
    let (running, address, mut events) = responder(Responder::FourWorkers, size).await;
    let peer = silent_requester(&address, requests).await;
    let mut tally = Tally::default();
    timeout(HUNG, tally.until_ran(&mut events, requests))
        .await
        .expect("its requests run");
    // Every request ends as an answer it reads or one reported lost, so its queue is empty once
    // the two add up.
    let mut queued = 0;
    timeout(HUNG, async {
        while queued + tally.lost.len() < requests {
            tokio::select! {
                answer = peer.recv() => {
                    answer.expect("the requester reads");
                    queued += 1;
                }
                Some(seen) = events.recv() => tally.add(seen),
            }
        }
    })
    .await
    .expect("every request is accounted for");
    assert!(queued < requests, "no answer was refused");

    ask_again(&peer, requests);
    let mut again = Tally::default();
    again.until_standing(&mut events).await;
    assert_eq!(
        read(&peer, requests).await,
        requests,
        "an answer is missing"
    );
    again.drain(&mut events);
    assert_eq!(again.lost, Vec::<String>::new());
    running.shutdown().await.expect("the responder stops");
}
