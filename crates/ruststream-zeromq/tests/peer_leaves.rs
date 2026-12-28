//! A publish of a binding side that waits for room: what ends it, and what does not.

use std::convert::Infallible;
use std::net::TcpListener;
use std::pin::pin;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use omq_tokio::{Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::prelude::*;
use ruststream::{Broker, ConnectedBroker, OutgoingMessage};
use ruststream_zeromq::{ZmqEndpoint, ZmqFanout, ZmqQueue, ZmqQueuePublish};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

/// How long something is waited for before it is called hung.
const HUNG: Duration = Duration::from_secs(30);
/// How long a publisher makes no progress before it is taken to be waiting for room.
const STALLED: Duration = Duration::from_secs(2);
const BODY: usize = 64 * 1024;

fn fixed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
    let port = listener.local_addr().expect("the port").port();
    format!("tcp://127.0.0.1:{port}")
}

/// A raw consumer that dials `address` and reads only when the test does.
async fn consumer(kind: SocketType, address: &str) -> Socket {
    let socket = Zmq::current().socket(kind, Options::default().recv_hwm(1).linger(Duration::ZERO));
    if kind == SocketType::Sub {
        socket.subscribe(Bytes::new()).await.expect("subscribes");
    }
    socket.connect(address).await.expect("dials");
    socket
}

/// The number a message carries at the head of its payload.
fn number(message: &Message) -> u64 {
    let payload = message.part_slice(2).expect("a payload frame");
    u64::from_be_bytes(payload[..8].try_into().expect("a number"))
}

fn body(number: u64) -> BytesMut {
    let mut body = BytesMut::zeroed(BODY);
    body[..8].copy_from_slice(&number.to_be_bytes());
    body
}

/// What a publish that failed reported, and the message it handed back.
#[derive(Debug)]
struct Refused {
    error: String,
    returned: Option<(String, Option<u64>)>,
}

/// Publishes one numbered message after another until one fails, reporting each.
fn flood<P>(publisher: P) -> (UnboundedReceiver<Result<u64, Refused>>, JoinHandle<()>)
where
    P: Publisher<Payload = ruststream::Take> + Send + Sync + 'static,
{
    let (seen, progress) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        for n in 0..100_000 {
            let mut headers = HeaderMap::new();
            headers.insert("number", n.to_string());
            let message = OutgoingMessage::produced("jobs", body(n)).with_headers(headers);
            let outcome = publisher.publish(message, None).await.map_err(|failed| {
                let error = failed.error().to_string();
                let returned = failed.into_message().map(|message| {
                    let whole = message.headers().get_str("number") == Some(&n.to_string())
                        && message.payload()[..] == body(n)[..];
                    (message.name().to_owned(), whole.then_some(n))
                });
                Refused { error, returned }
            });
            let failed = outcome.is_err();
            let _ = seen.send(outcome.map(|()| n));
            if failed {
                break;
            }
        }
    });
    (progress, task)
}

/// Reads the reports until none has come for [`STALLED`], and returns the number of the publish
/// that now waits.
async fn stalled(progress: &mut UnboundedReceiver<Result<u64, Refused>>) -> u64 {
    let mut waiting = 0;
    while let Ok(Some(report)) = timeout(STALLED, progress.recv()).await {
        waiting = report.expect("no publish fails while the peer is there") + 1;
    }
    assert!(waiting > 0, "nothing was published");
    waiting
}

/// Reads `peer` until the message `wanted` arrives, and returns how many times it did before the
/// message `last`.
async fn copies(peer: &Socket, wanted: u64, last: u64) -> usize {
    let mut copies = 0;
    loop {
        let message = timeout(HUNG, peer.recv())
            .await
            .expect("a message arrives")
            .expect("the peer reads");
        let got = number(&message);
        copies += usize::from(got == wanted);
        if got >= last {
            break copies;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_publish_fails_when_the_last_peer_has_been_gone_for_the_window() {
    let address = fixed_port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let peer = consumer(SocketType::Pull, &address).await;
    let (mut progress, _task) = flood(queue.publisher());
    let waiting = stalled(&mut progress).await;

    peer.close().await.expect("the peer leaves");
    let left = Instant::now();
    // A publish the client still had room for may report first.
    let refused = loop {
        match timeout(HUNG, progress.recv())
            .await
            .expect("the publish ends")
        {
            Some(Ok(_)) => {}
            Some(Err(refused)) => break refused,
            None => panic!("the publisher stopped without a failure"),
        }
    };

    assert!(
        left.elapsed() >= Duration::from_secs(4),
        "failed after {:?}",
        left.elapsed()
    );
    assert!(
        refused.error.contains("no connected peer"),
        "{}",
        refused.error
    );
    let (name, number) = refused.returned.expect("the message comes back");
    assert_eq!(name, "jobs");
    assert!(
        number.is_some_and(|number| number >= waiting),
        "{number:?} of {waiting}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_comes_within_the_window_takes_the_waiting_message() {
    let address = fixed_port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let peer = consumer(SocketType::Pull, &address).await;
    let (mut progress, task) = flood(queue.publisher());
    let waiting = stalled(&mut progress).await;

    peer.close().await.expect("the peer leaves");
    sleep(Duration::from_secs(3)).await;
    let next = consumer(SocketType::Pull, &address).await;

    let report = timeout(HUNG, progress.recv())
        .await
        .expect("the publish ends")
        .expect("a report");
    assert_eq!(report.map_err(|refused| refused.error), Ok(waiting));
    assert_eq!(copies(&next, waiting, waiting + 20).await, 1);
    task.abort();
}

/// Back-pressure: a peer that is connected holds the publish as long as it needs, past the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_connected_peer_that_does_not_read_holds_the_publish_past_the_window() {
    let address = fixed_port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let peer = consumer(SocketType::Pull, &address).await;
    let (mut progress, task) = flood(queue.publisher());
    let waiting = stalled(&mut progress).await;

    let held = timeout(Duration::from_secs(8), progress.recv()).await;
    assert!(held.is_err(), "the publish ended: {held:?}");

    assert_eq!(copies(&peer, waiting, waiting + 20).await, 1);
    task.abort();
}

/// One of two peers leaving is not the last one leaving.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_waits_on_while_another_peer_is_connected() {
    let address = fixed_port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let stays = consumer(SocketType::Pull, &address).await;
    let goes = consumer(SocketType::Pull, &address).await;
    let (mut progress, task) = flood(queue.publisher());
    stalled(&mut progress).await;

    goes.close().await.expect("one peer leaves");
    // Its leaving frees nothing, so what reports now was already under way.
    while let Ok(Some(report)) = timeout(STALLED, progress.recv()).await {
        report.expect("no publish fails");
    }
    let held = timeout(Duration::from_secs(8), progress.recv()).await;
    assert!(held.is_err(), "the publish ended: {held:?}");

    timeout(HUNG, async {
        loop {
            tokio::select! {
                report = progress.recv() => break report,
                message = stays.recv() => drop(message.expect("the peer reads")),
            }
        }
    })
    .await
    .expect("the publish ends")
    .expect("a report")
    .expect("the peer that stayed takes it");
    task.abort();
}

/// A publish dropped while it waits has sent nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_dropped_while_it_waits_sends_nothing() {
    let address = fixed_port();
    let queue = ZmqQueue::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let peer = consumer(SocketType::Pull, &address).await;
    let publisher = queue.publisher();
    let mut n = 0;
    loop {
        let publish = publisher.publish(OutgoingMessage::produced("jobs", body(n)), None);
        match timeout(STALLED, pin!(publish)).await {
            Ok(sent) => {
                sent.expect("published");
                n += 1;
            }
            Err(_) => break,
        }
    }
    let dropped = n;

    let marker = async {
        publisher
            .publish(OutgoingMessage::produced("jobs", body(dropped + 1)), None)
            .await
            .expect("published");
    };
    let (copies, ()) = tokio::join!(copies(&peer, dropped, dropped + 1), marker);
    assert_eq!(copies, 0);
}

/// A fan-out with no subscriber left drops what is published to it, a waiting publish included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_fanout_publish_ends_when_the_last_subscriber_leaves() {
    let address = fixed_port();
    let fanout = ZmqFanout::new(ZmqEndpoint::bind(address.clone()))
        .connect()
        .await
        .expect("connects");
    let subscriber = consumer(SocketType::Sub, &address).await;
    let publisher = fanout.publisher();
    publisher
        .publish(OutgoingMessage::produced("jobs", body(0)), None)
        .await
        .expect("published");
    let (mut progress, task) = flood(publisher);
    stalled(&mut progress).await;

    subscriber.close().await.expect("the subscriber leaves");
    timeout(HUNG, progress.recv())
        .await
        .expect("the publish ends")
        .expect("a report")
        .expect("a message with no subscriber is dropped");
    task.abort();
}

#[derive(Debug, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "go")]
struct Go {
    id: u64,
}

#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "blob")]
struct Blob {
    body: String,
}

#[derive(Clone)]
struct Progress(UnboundedSender<Result<(), String>>);

#[subscriber("go")]
async fn forward(
    _go: &Go,
    ctx: &mut Context<'_, (), Progress>,
    Out(sink): Out<impl Publisher>,
) -> HandlerOutcome {
    let blob = Blob {
        body: "x".repeat(BODY),
    };
    loop {
        let sent = sink.message(&blob).publish().await;
        let failed = sent.is_err();
        let _ = ctx.state().0.send(sent.map_err(|err| err.to_string()));
        if failed {
            return HandlerOutcome::ack();
        }
    }
}

/// A handler waiting in a publish is let go when the peer leaves, and the service then stops with
/// no `shutdown_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_service_stops_after_the_peer_its_handler_waited_on_has_left() {
    let input = fixed_port();
    let output = fixed_port();
    let sink = ZmqQueue::new(ZmqEndpoint::bind(output.clone())).bindable();
    let publish = sink.bind(ZmqQueuePublish);
    let (seen, mut progress) = mpsc::unbounded_channel();
    let running = RustStream::new(AppInfo::new("forwarder", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Progress(seen)))
        .with_broker(ZmqQueue::new(ZmqEndpoint::bind(input.clone())), |b| {
            b.include(forward).out(DefaultSlot, publish)
        })
        .register_broker(sink)
        .start()
        .await
        .expect("starts");
    let peer = consumer(SocketType::Pull, &output).await;
    let feed = ZmqQueue::new(ZmqEndpoint::connect(input))
        .connect()
        .await
        .expect("the feed connects");
    feed.publisher()
        .publish(OutgoingMessage::new("go", br#"{"id":1}"#.as_slice()), None)
        .await
        .expect("the order is pushed");
    while let Ok(Some(report)) = timeout(STALLED, progress.recv()).await {
        report.expect("no publish fails while the peer is there");
    }

    peer.close().await.expect("the peer leaves");
    let error = loop {
        match timeout(HUNG, progress.recv())
            .await
            .expect("the publish ends")
        {
            Some(Ok(())) => {}
            Some(Err(error)) => break error,
            None => panic!("the handler returned without a failure"),
        }
    };
    assert!(error.contains("no connected peer"), "{error}");
    timeout(HUNG, running.shutdown())
        .await
        .expect("the service stops")
        .expect("it stops cleanly");
    feed.shutdown().await.expect("the feed stops");
}
