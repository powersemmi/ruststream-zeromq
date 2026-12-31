//! The answers of a responder to requesters whose queue is full.
//!
//! A ROUTER keeps a queue per requester. A full one is waited on without the lock of the socket,
//! so the answers to the others go on. A requester whose queue has had no room for the whole of
//! that wait is marked, and until its queue has room again an answer to it fails at once: a
//! requester that does not read costs each handler one wait, not one per answer.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::lock::MutexGuard as SocketGuard;
use omq_tokio::{ConnectionStatus, Error, Message, Socket, TrySendError};
use tokio::time::timeout;

use crate::common::{PEER_WINDOW, SendFailure, Unsent};
use crate::dial::Departed;
use crate::rpc::Router;

/// The requesters of one ROUTER marked as not reading.
pub(crate) struct Stalled {
    /// How long an answer waits for room before its requester is marked: the time the crate
    /// gives a peer to show up, long enough for a requester that pauses over a batch.
    limit: Duration,
    /// How many are marked, so that an answer to a queue with room takes no lock for them.
    marked: AtomicUsize,
    peers: Mutex<HashSet<Bytes>>,
}

impl Default for Stalled {
    fn default() -> Self {
        Self::waiting(PEER_WINDOW)
    }
}

impl Stalled {
    fn waiting(limit: Duration) -> Self {
        Self {
            limit,
            marked: AtomicUsize::new(0),
            peers: Mutex::new(HashSet::new()),
        }
    }

    /// Waits for room in the queue of the requester `message` goes to.
    async fn wait(&self, socket: &Socket, name: &str, message: Message) -> Result<(), Unsent> {
        let requester = identity(&message);
        if self.peers().contains(&requester) {
            return Err(SendFailure::Unread(message).into_unsent(name));
        }
        // A send that is dropped takes its message along, so the client gets a copy.
        let failure = match timeout(self.limit, socket.send(message.clone())).await {
            Ok(Ok(())) => {
                self.unmark(&requester);
                return Ok(());
            }
            // A reopening or a stop closed the ROUTER before it took the answer.
            Ok(Err(Error::Closed)) => {
                return Err(Unsent {
                    frames: Some(message),
                    ..SendFailure::Closed.into_unsent(name)
                });
            }
            Ok(Err(err)) => SendFailure::Wire(err.to_string()),
            Err(_elapsed) => {
                self.mark(socket, requester).await;
                SendFailure::Unread(message)
            }
        };
        Err(failure.into_unsent(name))
    }

    /// Marks `requester`, and forgets the marked ones that have no connection any more, so the
    /// marks never outnumber the requesters that have been here since the last one was added.
    async fn mark(&self, socket: &Socket, requester: Bytes) {
        // A closed socket lists nobody and answers nobody.
        let connected = socket.connections().await.unwrap_or_default();
        let mut peers = self.peers();
        peers.retain(|marked| connected.iter().any(|peer| peer.identity == *marked));
        peers.insert(requester);
        self.marked.store(peers.len(), Ordering::Relaxed);
    }

    fn unmark(&self, requester: &Bytes) {
        let mut peers = self.peers();
        peers.remove(requester);
        self.marked.store(peers.len(), Ordering::Relaxed);
    }

    fn peers(&self) -> MutexGuard<'_, HashSet<Bytes>> {
        // Every write leaves the set whole, so one a panic poisoned is still good.
        self.peers.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Hands `message`, an answer behind its requester's identity, to the ROUTER numbered `asked`, or
/// to the one opened last when the address carries no number. An answer whose number is that of no
/// ROUTER in `guard` is refused, and so is one whose requester has gone.
///
/// A queue with room takes it at once. A full one is waited on for the limit, outside the lock,
/// unless its requester is marked already. While an ended connection is still listed, the client
/// is asked about the requester first, outside the lock too.
///
/// # Cancel safety
///
/// Cancel-safe: the client takes a message whole or not at all.
pub(crate) async fn answer(
    guard: SocketGuard<'_, Vec<Router>>,
    asked: Option<u64>,
    name: &str,
    message: Message,
) -> Result<(), Unsent> {
    let Some(last) = guard.last() else {
        // A reopening that waits for the closing ROUTER, or a stop, has emptied the list.
        return Err(SendFailure::NoResponder(message).into_unsent(name));
    };
    let router = asked.map_or(Some(last), |asked| {
        guard.iter().find(|router| router.number == asked)
    });
    let Some(Router {
        socket,
        stalled,
        departed,
        ..
    }) = router
    else {
        return Err(SendFailure::OtherSocket(message).into_unsent(name));
    };
    if departed.as_ref().is_some_and(Departed::has_ended) {
        let (socket, stalled) = (socket.clone(), Arc::clone(stalled));
        drop(guard);
        // Boxed, as the wait for room is: paid only while an ended connection is listed.
        return Box::pin(look_then_offer(&socket, &stalled, name, message)).await;
    }
    match offer(socket, stalled, name, message)? {
        None => Ok(()),
        Some(message) => {
            let (socket, stalled) = (socket.clone(), Arc::clone(stalled));
            drop(guard);
            // Boxed: the client's send future is large, and every publish would carry it.
            // The allocation is paid only when a queue is full.
            Box::pin(stalled.wait(&socket, name, message)).await
        }
    }
}

/// Hands `message` to `socket` without waiting. Gives it back where the queue of its requester is
/// full.
fn offer(
    socket: &Socket,
    stalled: &Stalled,
    name: &str,
    message: Message,
) -> Result<Option<Message>, Unsent> {
    let marked = (stalled.marked.load(Ordering::Relaxed) != 0).then(|| identity(&message));
    let failure = match socket.try_send(message) {
        Ok(()) => {
            if let Some(requester) = marked {
                stalled.unmark(&requester);
            }
            return Ok(None);
        }
        Err(TrySendError::Full(message)) => return Ok(Some(message)),
        Err(TrySendError::Closed) => SendFailure::Closed,
        Err(TrySendError::Error(err)) => SendFailure::Wire(err.to_string()),
    };
    Err(failure.into_unsent(name))
}

/// [`answer`] while an ended connection is listed: refuses the answer of a requester that only an
/// ended connection stands for, and sends any other.
///
/// A living requester is never refused: the client lists a connection before it lets a request of
/// it be received, so the list asked for here holds the connection of whoever is answered.
async fn look_then_offer(
    socket: &Socket,
    stalled: &Stalled,
    name: &str,
    message: Message,
) -> Result<(), Unsent> {
    let Ok(peers) = socket.connections().await else {
        return Err(Unsent {
            frames: Some(message),
            ..SendFailure::Closed.into_unsent(name)
        });
    };
    if gone(&peers, &identity(&message)) {
        return Err(SendFailure::Gone(message).into_unsent(name));
    }
    match offer(socket, stalled, name, message)? {
        None => Ok(()),
        Some(message) => stalled.wait(socket, name, message).await,
    }
}

/// Whether only an ended connection of `peers` stands for the requester known as `identity`: one
/// name may stand for an ended connection and the living one that took its place.
fn gone(peers: &[ConnectionStatus], identity: &Bytes) -> bool {
    let mut named = peers.iter().filter(|peer| peer.identity == *identity);
    named.next().is_some_and(|first| first.ended) && named.all(|peer| peer.ended)
}

/// The identity frame an answer is addressed by.
fn identity(message: &Message) -> Bytes {
    Bytes::copy_from_slice(message.part_slice(0).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::slice;
    use std::task::Poll;
    use std::time::Instant;

    use futures::lock::Mutex as SocketMutex;
    use futures::poll;
    use omq_tokio::{Context, Options, SocketType};
    use tokio::task::yield_now;

    use super::*;
    use crate::common::{DEFAULT_READ_AHEAD, socket};

    const HUNG: Duration = Duration::from_secs(30);
    const LIMIT: Duration = Duration::from_millis(200);

    struct Responder {
        router: SocketMutex<Vec<Router>>,
        stalled: Arc<Stalled>,
        address: String,
    }

    impl Responder {
        async fn bound(limit: Duration) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
            let address = format!("tcp://{}", listener.local_addr().expect("the port"));
            drop(listener);
            let router = socket(&Context::current(), SocketType::Router, DEFAULT_READ_AHEAD);
            router
                .bind(address.as_str())
                .await
                .expect("the ROUTER binds");
            let stalled = Arc::new(Stalled::waiting(limit));
            Self {
                router: SocketMutex::new(vec![Router {
                    socket: router,
                    number: 0,
                    stalled: Arc::clone(&stalled),
                    closed: Arc::default(),
                    departed: None,
                    _redialing: None,
                }]),
                stalled,
                address,
            }
        }

        async fn router(&self) -> Socket {
            self.router.lock().await[0].socket.clone()
        }

        /// A requester that has said hello and reads nothing, and the identity it is known by.
        async fn requester(&self) -> (Socket, Bytes) {
            self.requester_called(Bytes::new()).await
        }

        /// As [`requester`](Self::requester), declaring `name`; the ROUTER numbers one that
        /// declares none.
        async fn requester_called(&self, name: Bytes) -> (Socket, Bytes) {
            let peer = Context::current().socket(
                SocketType::Dealer,
                Options::default()
                    .recv_hwm(1)
                    .linger(Duration::ZERO)
                    .identity(name),
            );
            peer.connect(self.address.as_str()).await.expect("dials");
            peer.send(Message::single("hello")).await.expect("sends");
            let hello = self.router().await.recv().await.expect("hears it");
            let identity = identity(&hello);
            (peer, identity)
        }

        async fn answer(&self, requester: &Bytes) -> Result<(), Unsent> {
            let message = Message::multipart([requester.clone(), vec![0; 64 * 1024].into()]);
            answer(self.router.lock().await, None, "answer", message).await
        }

        /// Answers until one is refused.
        async fn fill(&self, requester: &Bytes) -> Unsent {
            timeout(HUNG, async {
                loop {
                    if let Err(refused) = self.answer(requester).await {
                        break refused;
                    }
                }
            })
            .await
            .expect("the queue fills")
        }

        /// Waits until the socket no longer lists `requester`.
        async fn left(&self, requester: &Bytes) {
            let router = self.router().await;
            timeout(HUNG, async {
                while router
                    .connections()
                    .await
                    .expect("open")
                    .iter()
                    .any(|peer| peer.identity == *requester)
                {
                    yield_now().await;
                }
            })
            .await
            .expect("the requester is gone");
        }
    }

    fn marks(stalled: &Stalled) -> Vec<Bytes> {
        let marks: Vec<_> = stalled.peers().iter().cloned().collect();
        assert_eq!(stalled.marked.load(Ordering::Relaxed), marks.len());
        marks
    }

    /// Marks the ROUTER as one where some connection has ended, as its watch does.
    async fn raise(responder: &Responder) {
        responder.router.lock().await[0].departed = Some(Departed::raised());
    }

    /// The watch of a ROUTER runs behind what it watches: the flag may still be up when the next
    /// requester has connected and asked. The list the answer asks for is what decides.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_to_a_living_requester_passes_with_the_flag_up() {
        let responder = Responder::bound(LIMIT).await;
        let (peer, requester) = responder.requester().await;
        raise(&responder).await;
        responder.answer(&requester).await.expect("accepted");
        timeout(HUNG, peer.recv())
            .await
            .expect("arrives")
            .expect("receives");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_that_cannot_ask_a_closed_router_comes_back() {
        let responder = Responder::bound(LIMIT).await;
        let (_peer, requester) = responder.requester().await;
        raise(&responder).await;
        responder.router().await.close().await.expect("closes");
        let refused = responder.answer(&requester).await.expect_err("refused");
        assert!(refused.error.to_string().contains("closed"));
        assert!(refused.frames.is_some(), "the answer comes back");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn requesters_that_come_and_go_leave_no_marks() {
        let responder = Responder::bound(LIMIT).await;
        for _ in 0..3 {
            let (peer, requester) = responder.requester().await;
            let refused = responder.fill(&requester).await;
            assert!(refused.error.to_string().contains("does not read"));
            assert!(refused.frames.is_some(), "the answer comes back");
            assert_eq!(marks(&responder.stalled), slice::from_ref(&requester));
            peer.close().await.expect("leaves");
            responder.left(&requester).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mark_goes_once_the_queue_has_room() {
        let responder = Responder::bound(LIMIT).await;
        let (peer, requester) = responder.requester().await;
        responder.fill(&requester).await;
        timeout(HUNG, async {
            while !marks(&responder.stalled).is_empty() {
                peer.recv().await.expect("reads");
                // Refused while the queue is still full, taken once it has room.
                let _ = responder.answer(&requester).await;
            }
        })
        .await
        .expect("the mark is cleared");
    }

    /// Two ROUTERs can know their requesters by the same identity, and one that does not read
    /// costs the other ROUTER's requester nothing: its full queue is still waited on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mark_is_of_one_router() {
        let one = Responder::bound(LIMIT).await;
        let two = Responder::bound(LIMIT).await;
        // Of the form a ROUTER numbers with, which is the form an answer names its ROUTER for.
        let number = Bytes::from_static(&[0, 0, 0, 0, 1]);
        let (_first, marked) = one.requester_called(number.clone()).await;
        let (_second, other) = two.requester_called(number).await;
        assert_eq!(marked, other, "both are known alike");
        let added = two.router.lock().await.pop().map(|router| Router {
            number: 1,
            ..router
        });
        // In front, so that an answer without a number goes to the first one's ROUTER.
        one.router.lock().await.splice(0..0, added);

        one.fill(&marked).await;
        assert_eq!(marks(&one.stalled), slice::from_ref(&marked));
        timeout(HUNG, async {
            loop {
                let message = Message::multipart([other.clone(), vec![0; 64 * 1024].into()]);
                let began = Instant::now();
                let taken = answer(one.router.lock().await, Some(1), "answer", message).await;
                if taken.is_err() {
                    assert!(began.elapsed() >= LIMIT, "refused without a wait");
                    break;
                }
            }
        })
        .await
        .expect("the queue fills");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_requester_that_leaves_ends_the_wait_on_it() {
        // Far longer than the test waits: only the departure can end the wait in time.
        let responder = Responder::bound(HUNG * 4).await;
        let (peer, requester) = responder.requester().await;
        // A queue refused once can have room again a moment later, while the kernel still takes
        // what it holds. So answers are made until one does not finish when polled. That one
        // has sent nothing, and it is not polled again before the requester is gone.
        let began = Instant::now();
        let waiting = loop {
            assert!(began.elapsed() < HUNG, "the queue never filled");
            let mut answer = Box::pin(responder.answer(&requester));
            match poll!(&mut answer) {
                Poll::Ready(taken) => assert!(taken.is_ok(), "nothing is refused"),
                Poll::Pending => break answer,
            }
            yield_now().await;
        };
        peer.close().await.expect("leaves");
        responder.left(&requester).await;
        let ended = timeout(HUNG, waiting).await.expect("the wait ends");
        assert!(ended.is_err(), "nobody is there to take the answer");
        assert_eq!(marks(&responder.stalled), Vec::<Bytes>::new());
    }

    /// A reopening and a stop close the ROUTER under an answer that waits for room: refused, it
    /// comes back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_that_waits_comes_back_when_the_router_closes() {
        // Far longer than the test waits: only the close can end the wait in time.
        let responder = Responder::bound(HUNG * 4).await;
        let (_peer, requester) = responder.requester().await;
        let began = Instant::now();
        let waiting = loop {
            assert!(began.elapsed() < HUNG, "the queue never filled");
            let mut answer = Box::pin(responder.answer(&requester));
            match poll!(&mut answer) {
                Poll::Ready(taken) => assert!(taken.is_ok(), "nothing is refused"),
                Poll::Pending => break answer,
            }
            yield_now().await;
        };
        let router = responder.router().await;
        router
            .close_with_linger(Some(LIMIT))
            .await
            .expect("the ROUTER closes");
        let refused = timeout(HUNG, waiting)
            .await
            .expect("the wait ends")
            .expect_err("the ROUTER is closed");
        assert!(refused.frames.is_some(), "the answer comes back");
    }
}
