//! Dialing a peer whose name no resolver knows yet.
//!
//! The client looks a name up when it is asked to connect, and refuses the connect where the
//! lookup finds nothing. A connect it has accepted keeps the name and looks it up again at every
//! reconnect, so only that first lookup is repeated here and nothing is resolved in this crate.

use std::future::Future;
use std::time::Duration;

use omq_tokio::{Error, Socket};
use tokio::sync::{oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout_at};

use crate::error::{ZmqError, box_err};

/// The client's own reconnect interval (libzmq's `ZMQ_RECONNECT_IVL`): how often a caller that
/// waits for a name asks again, and how soon a subscription first does.
pub(crate) const RECONNECT: Duration = Duration::from_millis(100);
/// The longest a subscription waits between two lookups, so a misspelt name keeps showing in the
/// log without filling it.
const LONGEST_RETRY: Duration = Duration::from_secs(10);

/// Whether the client refused a connect for want of an address, which a later lookup may find.
///
/// A connect returns before it dials, so an I/O error is the resolver's answer and a failed
/// handshake the client's own deadline for that answer. An address that is wrong in itself is
/// refused under other kinds, without a resolver being asked.
const fn not_found_yet(err: &Error) -> bool {
    matches!(err, Error::Io(_) | Error::HandshakeFailed(_))
}

/// Runs `attempt` until the client has an address or refuses the endpoint itself, doubling the
/// pause from [`RECONNECT`] up to `longest`. `missed` hears of each lookup that found nothing,
/// with the pause before the next one.
async fn until_found<Attempt, Looked>(
    longest: Duration,
    mut attempt: Attempt,
    mut missed: impl FnMut(&Error, Duration),
) -> Result<(), Error>
where
    Attempt: FnMut() -> Looked,
    Looked: Future<Output = Result<(), Error>>,
{
    let mut pause = RECONNECT;
    loop {
        match attempt().await {
            Err(err) if not_found_yet(&err) => {
                missed(&err, pause);
                sleep(pause).await;
                pause = (pause * 2).min(longest);
            }
            done => return done,
        }
    }
}

/// One connect of `socket` to `address`, in the form [`until_found`] repeats.
fn connect(socket: &Socket, address: &str) -> impl Future<Output = Result<(), Error>> + use<> {
    let (socket, address) = (socket.clone(), address.to_owned());
    async move { socket.connect(address.as_str()).await.map(drop) }
}

/// Resolves once the broker has shut down.
pub(crate) async fn shutdown(mut closing: watch::Receiver<bool>) {
    // An error means the broker's state is gone altogether, which ends the wait as well.
    let _ = closing.wait_for(|closed| *closed).await;
}

/// The task dialing for a subscription. Dropping it, with the subscription, ends the dialing.
#[derive(Debug)]
pub(crate) struct Dialing(AbortHandle);

impl Drop for Dialing {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Dials `address` through `attempt` on a task of its own, until the name is found, the returned
/// [`Dialing`] is dropped or the broker shuts down.
///
/// The receiver answers once the first lookup has: with the refusal of an endpoint that is wrong
/// in itself, and with `None` otherwise.
pub(crate) fn in_background<Attempt, Looked>(
    address: String,
    closing: watch::Receiver<bool>,
    attempt: Attempt,
) -> (Dialing, oneshot::Receiver<Option<Error>>)
where
    Attempt: FnMut() -> Looked + Send + 'static,
    Looked: Future<Output = Result<(), Error>> + Send,
{
    let (answer, first) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut answer = Some(answer);
        let dialing = until_found(LONGEST_RETRY, attempt, |err, pause| {
            tracing::warn!(
                endpoint = %address,
                error = %err,
                retry_in = ?pause,
                "the peer's name was not found; the subscription dials again"
            );
            if let Some(answer) = answer.take() {
                let _ = answer.send(None);
            }
        });
        let outcome = tokio::select! {
            () = shutdown(closing) => return,
            outcome = dialing => outcome,
        };
        match (answer.take(), outcome) {
            (Some(answer), outcome) => {
                let _ = answer.send(outcome.err());
            }
            (None, Err(err)) => tracing::error!(
                endpoint = %address,
                error = %err,
                "the subscription gave up dialing"
            ),
            (None, Ok(())) => {}
        }
    });
    (Dialing(task.abort_handle()), first)
}

/// Dials `address` for a subscription through `socket`: see [`in_background`].
pub(crate) fn subscription(
    socket: &Socket,
    address: &str,
    closing: watch::Receiver<bool>,
) -> (Dialing, oneshot::Receiver<Option<Error>>) {
    let (dialed, to) = (socket.clone(), address.to_owned());
    in_background(address.to_owned(), closing, move || connect(&dialed, &to))
}

/// Why a caller that waits has no connection.
pub(crate) enum Undialed {
    /// The endpoint is wrong in itself.
    Refused(Error),
    /// The deadline ran out before a lookup found the name; what the last one said, if one had
    /// answered.
    Unfound(Option<String>),
    /// The broker shut down during the wait.
    Closed,
}

impl Undialed {
    /// The error of a publish that waited `waited` for `address`. The publisher puts
    /// the message's name on a [`ZmqError::Send`].
    pub(crate) fn into_publish_error(self, address: &str, waited: Duration) -> ZmqError {
        match self {
            Self::Refused(err) => refused(address, err),
            Self::Unfound(last) => ZmqError::Send {
                name: address.to_owned(),
                reason: format!(
                    "no address was found for '{address}' within {waited:?}: {}",
                    last.as_deref().unwrap_or("the lookup is still running")
                ),
            },
            Self::Closed => ZmqError::NotConnected,
        }
    }
}

/// The error of an endpoint the client refuses.
pub(crate) fn refused(address: &str, err: Error) -> ZmqError {
    ZmqError::Endpoint {
        endpoint: address.to_owned(),
        source: box_err(err),
    }
}

/// Dials `address` for a call that waits until `deadline`, or without one of its own where the
/// caller bounds the whole call. Dropping the future ends the dialing; a publisher runs it on the
/// broker's runtime, where a dropped publish leaves it to its deadline.
pub(crate) async fn caller(
    socket: &Socket,
    address: &str,
    deadline: Option<Instant>,
    closing: watch::Receiver<bool>,
) -> Result<(), Undialed> {
    let mut last = None;
    let dialing = async {
        let found = until_found(
            RECONNECT,
            || connect(socket, address),
            |err, _| last = Some(err.to_string()),
        );
        match deadline {
            Some(deadline) => timeout_at(deadline, found).await.ok(),
            None => Some(found.await),
        }
    };
    let outcome = tokio::select! {
        () = shutdown(closing) => return Err(Undialed::Closed),
        outcome = dialing => outcome,
    };
    outcome
        .ok_or(Undialed::Unfound(last))?
        .map_err(Undialed::Refused)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use omq_tokio::{Context, Message, Options, SocketType};
    use tokio::sync::mpsc;
    use tokio::task::yield_now;
    use tokio::time::{advance, timeout};

    use super::*;

    const HUNG: Duration = Duration::from_secs(20);

    fn unknown() -> Error {
        Error::Io(io::Error::other("failed to lookup address information"))
    }

    /// No name can be made to appear without root: the client asks the system resolver and takes
    /// no other. So the address dialed changes under the retry instead: the first lookups are
    /// real ones of a name that does not exist, and the next one is of a peer that does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_name_that_appears_is_dialed_and_delivers() {
        let context = Context::current();
        let peer = context.socket(SocketType::Push, Options::default());
        let bound = peer
            .bind("tcp://127.0.0.1:0")
            .await
            .expect("binds")
            .to_string();
        let subscriber = context.socket(SocketType::Pull, Options::default());
        let lookups = Arc::new(AtomicUsize::new(0));
        let (_closed, closing) = watch::channel(false);

        let dialed = subscriber.clone();
        let counted = Arc::clone(&lookups);
        let (_dialing, first) = in_background("peer".to_owned(), closing, move || {
            let address = if counted.fetch_add(1, Ordering::SeqCst) < 2 {
                "tcp://ruststream-zmq-nobody.invalid:5555"
            } else {
                &bound
            };
            connect(&dialed, address)
        });

        let first = timeout(HUNG, first).await.expect("answers").expect("alive");
        assert!(
            first.is_none(),
            "an unknown name is not a refusal: {first:?}"
        );
        timeout(HUNG, peer.send(Message::from("order")))
            .await
            .expect("the peer takes it")
            .expect("sends");
        let received = timeout(HUNG, subscriber.recv())
            .await
            .expect("delivered")
            .expect("receives");
        assert_eq!(received, Message::from("order"));
        assert_eq!(lookups.load(Ordering::SeqCst), 3);
    }

    /// Dials a name that never appears, reporting each lookup.
    fn never_found() -> (
        Dialing,
        watch::Sender<bool>,
        mpsc::UnboundedReceiver<Instant>,
    ) {
        let (closed, closing) = watch::channel(false);
        let (asked, lookups) = mpsc::unbounded_channel();
        let (dialing, _first) = in_background("peer".to_owned(), closing, move || {
            let _ = asked.send(Instant::now());
            async { Err(unknown()) }
        });
        (dialing, closed, lookups)
    }

    #[tokio::test(start_paused = true)]
    async fn the_pauses_double_up_to_the_longest() {
        let (_dialing, _closed, mut lookups) = never_found();
        let mut last = lookups.recv().await.expect("the first lookup");
        for millis in [100, 200, 400, 800, 1_600, 3_200, 6_400, 10_000, 10_000] {
            let next = lookups.recv().await.expect("dials again");
            let pause = next - last;
            let expected = Duration::from_millis(millis);
            assert!(
                pause >= expected && pause < expected + Duration::from_millis(5),
                "{pause:?} for {expected:?}"
            );
            last = next;
        }
    }

    /// Lets the dialing task act on what has happened, then answers whether it is gone: its
    /// sender of lookups goes with it.
    async fn gone(lookups: &mut mpsc::UnboundedReceiver<Instant>) -> bool {
        for _ in 0..8 {
            yield_now().await;
        }
        advance(LONGEST_RETRY * 2).await;
        while lookups.try_recv().is_ok() {}
        lookups.is_closed()
    }

    #[tokio::test(start_paused = true)]
    async fn the_dialing_ends_with_its_subscription() {
        let (dialing, _closed, mut lookups) = never_found();
        lookups.recv().await.expect("the first lookup");
        assert!(!gone(&mut lookups).await);
        drop(dialing);
        assert!(gone(&mut lookups).await);
    }

    #[tokio::test(start_paused = true)]
    async fn the_dialing_ends_with_the_broker() {
        let (_dialing, closed, mut lookups) = never_found();
        lookups.recv().await.expect("the first lookup");
        closed.send_replace(true);
        assert!(gone(&mut lookups).await);
    }
}
