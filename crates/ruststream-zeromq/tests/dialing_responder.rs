//! A responder that dials its requester, when the connection ends and another follows it.

use std::num::NonZeroUsize;
use std::pin::pin;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use omq_tokio::{ConnectionStatus, Context as Zmq, Message, Options, Socket, SocketType};
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Subscribe, Subscriber,
};
use ruststream_zeromq::rpc::ConnectedZmqRpc;
use ruststream_zeromq::{ZmqEndpoint, ZmqRpc, ZmqRpcSubscriber};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use crate::loopback::{address, release};

const HUNG: Duration = Duration::from_secs(20);

async fn responder(address: &str) -> (ConnectedZmqRpc, ZmqRpcSubscriber) {
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address))
        .connect()
        .await
        .expect("connects");
    let requests = connected.subscribe("greeter").await.expect("subscribes");
    (connected, requests)
}

/// A requester of another stack that binds, where the responder dials.
async fn requester(address: &str) -> Socket {
    requester_named(address, None).await
}

/// As [`requester`], declaring `name`; the responder numbers one that declares none.
async fn requester_named(address: &str, name: Option<&'static str>) -> Socket {
    let mut options = Options::default().linger(Duration::ZERO);
    if let Some(name) = name {
        options = options.identity(Bytes::from_static(name.as_bytes()));
    }
    let socket = Zmq::current().socket(SocketType::Dealer, options);
    socket.bind(address).await.expect("binds");
    socket
}

/// Sends a request and returns the address its answer goes to.
async fn asked(requester: &Socket, requests: &mut ZmqRpcSubscriber) -> String {
    let request = Message::multipart(["greeter", "correlation-id: ask-1", "{}"]);
    timeout(HUNG, requester.send(request))
        .await
        .expect("the responder dials")
        .expect("sends");
    let request = timeout(HUNG, pin!(requests.stream()).next())
        .await
        .expect("the request arrives")
        .expect("the stream is open")
        .expect("a request");
    request.headers().reply_to().expect("an address").to_owned()
}

/// Why the answer `body` to `to` was refused, `None` for one that was accepted.
async fn answered(connected: &ConnectedZmqRpc, to: &str, body: &[u8]) -> Option<String> {
    let message = OutgoingMessage::new(to, body);
    timeout(HUNG, connected.publisher().publish(message, None))
        .await
        .expect("the publish ends")
        .err()
        .map(|refused| refused.error().to_string())
}

async fn got(requester: &Socket) -> Vec<u8> {
    let answer = timeout(HUNG, requester.recv())
        .await
        .expect("an answer arrives")
        .expect("receives");
    answer
        .part_slice(answer.len() - 1)
        .expect("a payload")
        .to_vec()
}

/// Takes `address` for one connection and closes it before any handshake: returns once the
/// responder has dialed, so it knows that whoever was there before has gone.
async fn dialed_and_refused(address: &str) {
    let address = address.strip_prefix("tcp://").expect("a TCP address");
    let listener = TcpListener::bind(address).await.expect("takes the address");
    let _refused = timeout(HUNG, listener.accept())
        .await
        .expect("the responder dials")
        .expect("accepts");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_to_a_requester_that_has_gone_is_refused_and_reaches_nobody_else() {
    let address = address();
    let first = requester(&address).await;
    let (connected, mut requests) = responder(&address).await;
    let to_first = asked(&first, &mut requests).await;
    release(first).await;
    dialed_and_refused(&address).await;

    let refused = answered(&connected, &to_first, b"for the first").await;
    assert!(
        refused.is_some(),
        "the answer for the one that left was accepted"
    );

    // Whoever listens there next gets the answers to its own requests and nothing before them.
    let second = requester(&address).await;
    let to_second = asked(&second, &mut requests).await;
    assert_eq!(
        answered(&connected, &to_second, b"for the second").await,
        None
    );
    assert_eq!(got(&second).await, b"for the second");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_no_requester_that_has_gone() {
    let address = address();
    let first = requester(&address).await;
    let (connected, mut requests) = responder(&address).await;
    let to_first = asked(&first, &mut requests).await;
    release(first).await;
    dialed_and_refused(&address).await;
    let _ = answered(&connected, &to_first, b"for nobody").await;

    drop(requests);
    let stopping = Instant::now();
    timeout(HUNG, connected.shutdown())
        .await
        .expect("the stop ends")
        .expect("stops");
    assert!(
        stopping.elapsed() < Duration::from_secs(2),
        "the stop took {:?}",
        stopping.elapsed()
    );
}

/// Nobody listens at first, then something closes every connection before the handshake, and only
/// then the requester comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_comes_after_failed_dials_is_served() {
    let address = address();
    let (connected, mut requests) = responder(&address).await;
    for _ in 0..3 {
        dialed_and_refused(&address).await;
    }
    let late = requester(&address).await;
    let to = asked(&late, &mut requests).await;
    assert_eq!(answered(&connected, &to, b"served").await, None);
    assert_eq!(got(&late).await, b"served");
}

/// A peer that accepts and says nothing: its handshake is waited for, not cut off by a second
/// dial, and a stop waits for neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_says_nothing_is_dialed_once_and_does_not_hold_a_stop() {
    let address = address();
    let listener = TcpListener::bind(address.strip_prefix("tcp://").expect("a TCP address"))
        .await
        .expect("takes the address");
    let (connected, requests) = responder(&address).await;
    let _silent = timeout(HUNG, listener.accept())
        .await
        .expect("the responder dials")
        .expect("accepts");
    // Many pauses between dials, and well inside the handshake the client still waits for.
    assert!(
        timeout(Duration::from_secs(2), listener.accept())
            .await
            .is_err(),
        "a second dial beside the first"
    );
    drop(requests);
    let stopping = Instant::now();
    timeout(HUNG, connected.shutdown())
        .await
        .expect("the stop ends")
        .expect("stops");
    assert!(stopping.elapsed() < Duration::from_secs(2));
}

/// Passes a connection on to `peer` a second late: a handshake far slower than the pause between
/// dials.
async fn late(mut dialer: TcpStream, peer: String) {
    sleep(Duration::from_secs(1)).await;
    let mut peer = TcpStream::connect(peer.strip_prefix("tcp://").expect("a TCP address"))
        .await
        .expect("reaches the requester");
    let _ = copy_bidirectional(&mut dialer, &mut peer).await;
}

/// Returns once `requester` holds no connection.
async fn cut_noticed(requester: &Socket) {
    timeout(HUNG, async {
        loop {
            let seen = requester.connections_generation();
            if requester.connections().await.expect("lists").is_empty() {
                return;
            }
            requester.connections_changed(seen).await.expect("open");
        }
    })
    .await
    .expect("the requester notices the cut");
}

/// The first dial and the redial that follows a lost connection are both left to finish a slow
/// handshake: each is the only one made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_handshake_is_finished_by_the_dial_that_began_it() {
    let (dialed, behind) = (address(), address());
    let peer = requester(&behind).await;
    let listener = TcpListener::bind(dialed.strip_prefix("tcp://").expect("a TCP address"))
        .await
        .expect("takes the address");
    let (connected, mut requests) = responder(&dialed).await;
    for round in 0..2 {
        let (incoming, _) = timeout(HUNG, listener.accept())
            .await
            .expect("the responder dials")
            .expect("accepts");
        let passing = tokio::spawn(late(incoming, behind.clone()));
        let to = tokio::select! {
            to = asked(&peer, &mut requests) => to,
            _ = listener.accept() => panic!("a second dial beside dial {round}"),
        };
        assert_eq!(answered(&connected, &to, b"slow").await, None);
        assert_eq!(got(&peer).await, b"slow");
        // The connection breaks, and the requester stays.
        passing.abort();
        // Its next request must not go into the connection just cut, so the cut is noticed
        // first. No other connection can take the place before this looks: the way to the
        // requester is through `late`, which the next round starts.
        cut_noticed(&peer).await;
    }
}

/// Sends `count` requests to a responder that reads eight ahead, and leaves.
async fn asked_and_left(address: &str, count: usize) -> (ConnectedZmqRpc, ZmqRpcSubscriber) {
    let first = requester(address).await;
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address))
        .read_ahead(NonZeroUsize::new(8).expect("not zero"))
        .connect()
        .await
        .expect("connects");
    let requests = connected.subscribe("greeter").await.expect("subscribes");
    for _ in 0..count {
        let request = Message::multipart(["greeter", "correlation-id: ask-1", "{}"]);
        timeout(HUNG, first.send(request))
            .await
            .expect("the responder dials")
            .expect("sends");
    }
    release(first).await;
    (connected, requests)
}

/// Requests of a requester that has gone still wait to be read, with the subscription open and
/// after it has closed: an answer to one is refused all the same, and not taken and dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_is_refused_while_requests_of_the_requester_that_has_gone_wait() {
    let address = address();
    let (connected, mut requests) = asked_and_left(&address, 500).await;
    let request = timeout(HUNG, pin!(requests.stream()).next())
        .await
        .expect("the request arrives")
        .expect("the stream is open")
        .expect("a request");
    let to = request.headers().reply_to().expect("an address").to_owned();

    // The end of the connection is noticed a moment after the requester has closed it.
    timeout(HUNG, async {
        while answered(&connected, &to, b"for nobody").await.is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("answers for a requester that has gone are accepted");
    let refused = answered(&connected, &to, b"for nobody").await;
    assert!(refused.is_some_and(|why| why.contains("no route to peer")));

    drop(requests);
    let refused = answered(&connected, &to, b"for nobody").await;
    assert!(refused.is_some(), "accepted after the subscription closed");
}

/// The subscription closes first and the requester leaves after it, with requests nobody reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_is_refused_once_the_requester_has_gone() {
    let address = address();
    let first = requester(&address).await;
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address.as_str()))
        .read_ahead(NonZeroUsize::new(8).expect("not zero"))
        .connect()
        .await
        .expect("connects");
    let mut requests = connected.subscribe("greeter").await.expect("subscribes");
    let to = asked(&first, &mut requests).await;
    drop(requests);
    assert_eq!(answered(&connected, &to, b"late").await, None);
    assert_eq!(got(&first).await, b"late");
    for _ in 0..500 {
        let request = Message::multipart(["greeter", "correlation-id: ask-2", "{}"]);
        timeout(HUNG, first.send(request))
            .await
            .expect("room")
            .expect("sends");
    }
    release(first).await;
    timeout(HUNG, async {
        while answered(&connected, &to, b"for nobody").await.is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("answers for a requester that has gone are accepted");
}

/// A requester sends more than the responder reads ahead and leaves, and the handler works through
/// it for longer than the watch goes between two looks: the redial drops none of those requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_redial_keeps_the_requests_of_a_requester_that_has_gone() {
    const REQUESTS: usize = 500;
    let address = address();
    let (connected, mut requests) = asked_and_left(&address, REQUESTS).await;

    let mut handled = 0;
    {
        let mut stream = pin!(requests.stream());
        while handled < REQUESTS
            && let Ok(Some(request)) = timeout(Duration::from_secs(3), stream.next()).await
        {
            request.expect("a request");
            handled += 1;
            sleep(Duration::from_millis(5)).await;
        }
    }
    assert_eq!(handled, REQUESTS, "requests were lost");

    let second = requester(&address).await;
    let to = asked(&second, &mut requests).await;
    assert_eq!(answered(&connected, &to, b"served").await, None);
    assert_eq!(got(&second).await, b"served");
}

/// The requests of a requester that leaves are read while the next one at its address asks.
async fn served_while_the_last_ones_requests_are_read(name: Option<&'static str>) {
    const REQUESTS: usize = 500;
    let address = address();
    let first = requester_named(&address, name).await;
    let connected = ZmqRpc::new(ZmqEndpoint::connect(address.as_str()))
        .read_ahead(NonZeroUsize::new(8).expect("not zero"))
        .connect()
        .await
        .expect("connects");
    let mut requests = connected.subscribe("greeter").await.expect("subscribes");
    for _ in 0..REQUESTS {
        let request = Message::multipart(["greeter", "correlation-id: ask-1", "{}"]);
        timeout(HUNG, first.send(request))
            .await
            .expect("the responder dials")
            .expect("sends");
    }
    // It leaves as the requests are read: its close is done once they are on their way.
    let leaving = tokio::spawn(release(first));

    let mut second = None;
    let mut handled = 0;
    let mut to_first = None;
    let mut served_after = None;
    let mut stream = Box::pin(requests.stream());
    while handled < REQUESTS || served_after.is_none() {
        let request = timeout(HUNG, stream.next())
            .await
            .expect("a request arrives")
            .expect("the stream is open")
            .expect("a request");
        if request.payload() == b"second" {
            let to = request.headers().reply_to().expect("an address").to_owned();
            let socket: &Socket = second.as_ref().expect("bound");
            // The one that left still has requests here.
            let to_first = to_first.as_deref().expect("read before");
            let late = answered(&connected, to_first, b"for the first").await;
            if name.is_some() {
                // Under its name it is the one that came back.
                assert_eq!(late, None);
                assert_eq!(got(socket).await, b"for the first");
            } else {
                assert!(
                    late.is_some_and(|why| why.contains("no route to peer")),
                    "an answer for the one that left was accepted"
                );
            }
            assert_eq!(answered(&connected, &to, b"served").await, None);
            assert_eq!(got(socket).await, b"served");
            served_after = Some(handled);
            continue;
        }
        handled += 1;
        to_first = Some(request.headers().reply_to().expect("an address").to_owned());
        if second.is_none() && leaving.is_finished() {
            let socket = requester_named(&address, name).await;
            let asking = socket.clone();
            tokio::spawn(async move {
                let request = Message::multipart(["greeter", "correlation-id: ask-2", "second"]);
                asking.send(request).await
            });
            second = Some(socket);
        }
        sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(handled, REQUESTS, "requests were lost");
    let served_after = served_after.expect("served");
    assert!(
        served_after < REQUESTS,
        "served only after all {served_after} requests of the last one"
    );

    drop(stream);
    // The old connection is gone now. The new one is the same, and alone.
    let second = second.expect("bound");
    let connection = |peers: Vec<ConnectionStatus>| -> Vec<u64> {
        peers.iter().map(|peer| peer.connection_id).collect()
    };
    let before = connection(second.connections().await.expect("lists"));
    // Longer than the pause and the handshake of a dial that would follow a wrong "lost".
    sleep(Duration::from_secs(2)).await;
    let after = connection(second.connections().await.expect("lists"));
    assert_eq!(before.len(), 1, "{before:?}");
    assert_eq!(after, before, "the new connection was dialed again");
    let to = asked(&second, &mut requests).await;
    assert_eq!(answered(&connected, &to, b"still").await, None);
    assert_eq!(got(&second).await, b"still");
}

/// While the requests of a requester that has gone are still being read, the next one at its
/// address is served, on a connection that outlives the end of the old one, and an answer to the
/// old one is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_requester_is_served_while_the_requests_of_the_last_are_read() {
    served_while_the_last_ones_requests_are_read(None).await;
}

/// One that comes back under the name it had is answered, to its old requests too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requester_that_comes_back_under_its_name_is_answered() {
    served_while_the_last_ones_requests_are_read(Some("desk")).await;
}

/// A handler still runs when its subscription closes, and the requester it answers reconnects
/// meanwhile: under its name it is dialed again and gets the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_answer_reaches_a_requester_that_comes_back_under_its_name() {
    let address = address();
    let first = requester_named(&address, Some("desk")).await;
    let (connected, mut requests) = responder(&address).await;
    let to = asked(&first, &mut requests).await;
    drop(requests);
    release(first).await;

    let second = requester_named(&address, Some("desk")).await;
    timeout(HUNG, second.wait_connected(1, HUNG))
        .await
        .expect("ends")
        .expect("the responder dials again");
    // The requester may hold the connection a moment before the responder lists it.
    timeout(HUNG, async {
        while answered(&connected, &to, b"late").await.is_some() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the answer is accepted");
    assert_eq!(got(&second).await, b"late");
    connected.shutdown().await.expect("stops");
}
