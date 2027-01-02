//! Machinery shared by the three socket patterns.

use std::collections::BTreeSet;
use std::fmt;
use std::future::{Future, pending};
use std::num::NonZeroUsize;
use std::ops::Deref;
use std::panic;
use std::pin::pin;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, PoisonError, Weak};
use std::time::Duration;

use futures::{Stream, StreamExt};
use omq_tokio::{
    Context, Endpoint as WireEndpoint, Message, MonitorEvent, MonitorRecvError, MonitorStream,
    MonitorTryRecvError, Options, ReconnectPolicy, Socket, SocketType, TrySendError,
};
use ruststream::{Settle, Subscriber, nonzero};
use tokio::runtime::Handle;
use tokio::sync::{Notify, OnceCell, oneshot, watch};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::address::{FREE_WAIT, wait_free};
use crate::dial::{self, Dialing};
use crate::endpoint::{Endpoint, Side};
use crate::error::{ZmqError, box_err};
#[cfg(feature = "testing")]
use crate::in_process::{Bus, Deliveries, Registration};

/// How long a publish on the bind side waits with no peer attached before it fails, and how long
/// a fan-out publisher that dials a subscription of this service waits for its filter.
pub(crate) const PEER_WINDOW: Duration = Duration::from_secs(5);

/// How long a partial batch waits for more deliveries after its first one.
///
/// ZMTP carries one multipart message per receive, so batches are assembled on the client and this
/// deadline is the crate's own choice - the batch size is not, it arrives per subscription. Twenty
/// milliseconds coalesces a burst that is already queued behind the socket while costing an idle
/// subscription far less than the round trip it is waiting on anyway.
pub(crate) const BATCH_MAX_WAIT: Duration = Duration::from_millis(20);

/// How many deliveries a subscription reads off each peer ahead of the handler, unless its broker
/// names another bound: the receive high-water mark `ZeroMQ` itself gives a socket.
pub(crate) const DEFAULT_READ_AHEAD: NonZeroUsize = nonzero!(1000_usize);

/// How long a socket this crate closes keeps delivering what it accepted: what an answer is given
/// to find room in a requester's queue. Loopback and local networks empty their queues in far less,
/// and a peer that does not read holds a reopening or a stop no longer than this.
pub(crate) const CLOSE_LINGER: Duration = PEER_WINDOW;

/// The longest a closing socket is waited for: the linger, then the client stops the tasks of
/// its peers, and then the address the socket listened on comes free. Longer than what each of
/// them is given, so their own limits end first and say what they gave up.
const CLOSE_WAIT: Duration = CLOSE_LINGER
    .saturating_add(Duration::from_secs(1))
    .saturating_add(FREE_WAIT);

/// How long a connection to a closed subscription of this service may take to end. One that is up
/// after that leads to another process that listens at the address now.
const OWN_CONNECTION_ENDS: Duration = Duration::from_millis(500);

/// Closes the sockets of subscriptions and responders on the broker's runtime, tracked until each
/// has let its address go. A publisher's socket is closed by [`close_publisher`].
///
/// One task per closed socket. It outlives whoever asked for the close, and may be asked from a
/// thread without a runtime, as a subscription may be dropped anywhere.
#[derive(Debug, Clone)]
pub(crate) struct Closer {
    tracked: TaskTracker,
    runtime: Handle,
    /// The configured endpoint, for the log.
    endpoint: Arc<str>,
}

impl Closer {
    pub(crate) fn close(&self, socket: Socket) {
        let endpoint = Arc::clone(&self.endpoint);
        // A PULL and a SUB hold nothing for their peers: a peer that never closes its side uses up
        // their time too, and nothing is lost by it.
        let delivers = socket.socket_type() == SocketType::Router;
        // Set only by a bind, and asked before the close, which leaves nothing to ask.
        let listened = socket.last_bound_endpoint();
        self.tracked.spawn_on(
            async move {
                let started = Instant::now();
                if let Err(err) = socket.close_with_linger(Some(CLOSE_LINGER)).await {
                    tracing::warn!(%endpoint, error = %err, "a socket did not close cleanly");
                }
                // The client answers a close that ran out of its linger as it answers one that
                // delivered everything. It ends early once there is nothing left to deliver, so
                // the time tells the two apart.
                if delivers && started.elapsed() >= CLOSE_LINGER {
                    tracing::warn!(
                        %endpoint,
                        "a socket was closed at its time limit: what its peers had not taken by \
                         then is lost"
                    );
                }
                if let Some(address) = listened {
                    wait_free(&address).await;
                }
            },
            &self.runtime,
        );
    }
}

/// A subscription's socket, closed when the subscription is dropped if it has a [`Closer`]. A
/// responder's ROUTER has none: its answers still go through it.
///
/// The socket is not cloned while the subscription is open: the client serializes the receives of a
/// socket that has a second handle.
#[derive(Debug)]
pub(crate) struct Receiving {
    socket: Socket,
    closer: Option<Closer>,
}

impl Receiving {
    pub(crate) const fn new(socket: Socket, closer: Option<Closer>) -> Self {
        Self { socket, closer }
    }
}

impl Deref for Receiving {
    type Target = Socket;

    fn deref(&self) -> &Socket {
        &self.socket
    }
}

impl Drop for Receiving {
    fn drop(&mut self) {
        if let Some(closer) = &self.closer {
            closer.close(self.socket.clone());
        }
    }
}

/// A socket of `kind` with [`socket_options`], for a test that needs no broker.
#[cfg(test)]
pub(crate) fn socket(context: &Context, kind: SocketType, read_ahead: NonZeroUsize) -> Socket {
    context.socket(kind, socket_options(kind, read_ahead))
}

/// The options every socket of this crate takes:
/// a receive queue of `read_ahead` messages per peer, a PUB that waits for a slow subscriber
/// instead of dropping its messages, and a ROUTER that reports an answer to a peer that has gone.
///
/// What a socket still holds when it is dropped depends on its kind. A DEALER carries one request,
/// and dropping it withdraws the request no peer has taken: the caller was told it failed, so a
/// responder that comes up later must not run it. Every other socket delivers what it accepted, as
/// a libzmq socket does: a publish that returned is not lost because its publisher went away.
fn socket_options(kind: SocketType, read_ahead: NonZeroUsize) -> Options {
    let read_ahead = u32::try_from(read_ahead.get()).unwrap_or(u32::MAX);
    let options = Options::default()
        .recv_hwm(read_ahead)
        .router_mandatory(true);
    let options = match kind {
        SocketType::Dealer => options.linger(Duration::ZERO),
        _ => options.linger_forever(),
    };
    Options {
        xpub_nodrop: true,
        ..options
    }
}

/// What a broker connected in the test harness runs over: the ZMTP sockets `connect` attaches,
/// or the in-process transport `connect_in_process` gives it instead.
///
/// It exists only under the `testing` feature: a production lifecycle has no field for it, so it
/// carries no second transport and no branch to one.
#[cfg(feature = "testing")]
#[derive(Debug)]
pub(crate) enum Transport {
    Sockets,
    InProcess(Arc<Bus>),
}

/// The bit of [`Lifecycle::state`] a shutdown sets.
const CLOSED: u8 = 1;
/// The bit set once a subscription bound here has closed, and never cleared: whether a later one
/// took its place is what a socket's own connection says.
const UNSUBSCRIBED: u8 = 2;

/// Shared lifecycle state: the endpoint, the listener a local subscription bound (which is what a
/// same-process publisher dials for the loopback arrangement), the subscription that dialed the
/// endpoint on the other side, and the closed flag aliased handles trip over.
#[derive(Debug)]
pub(crate) struct Lifecycle {
    pub(crate) endpoint: Endpoint,
    /// The port the system picked for an endpoint with port zero, set by the first bind of this
    /// broker, a subscription's or a publisher's, and asked for by every later one. Publishers
    /// kept from before a reopening, and peers in other processes, then find the endpoint where
    /// they left it.
    picked: OnceLock<Picked>,
    #[cfg(feature = "testing")]
    transport: Transport,
    /// The listener of the subscription bound here now; empty again once it has gone, so a later
    /// subscription can bind the endpoint.
    listener: StdMutex<Option<Arc<Listener>>>,
    /// Runs one bind at a time, so two subscriptions opening together cannot both bind, and
    /// orders each publisher attach against them, so a subscription that binds finds every
    /// publisher listening here in [`listening`](Self::listening).
    binding: tokio::sync::Mutex<()>,
    /// The publishers of this service that listen on the endpoint themselves, because no
    /// subscription held it when they attached. A subscription that binds the endpoint later
    /// makes them give it up first and then dial that subscription with the same socket.
    listening: StdMutex<Vec<OwnListener>>,
    /// The first subscription of this service that dialed the endpoint. The peer it reads from is
    /// the sending end of the pattern, which takes nothing, so a publisher of the same broker has
    /// nowhere to send.
    dialer: OnceCell<String>,
    /// The PUSH sockets of dialing publishers that have gone and had no peer to drain them: the
    /// next publisher sends through one instead of dialing once more. A peer, or the stop, takes
    /// its socket back to be closed.
    aside: StdMutex<Vec<Aside>>,
    /// [`CLOSED`] and [`UNSUBSCRIBED`], in one byte so that a publish reads both with one load.
    state: AtomicU8,
    /// Set by a shutdown, for whoever is waiting for a peer's name to be found.
    closing: watch::Sender<bool>,
    /// The sockets being closed. Closed from the start, so that waiting on it ends once it is
    /// empty.
    closing_sockets: TaskTracker,
    /// One task per publisher's socket, from its attach until the socket has closed, which a
    /// shutdown waits for. Closed from the start, as [`closing_sockets`](Self::closing_sockets).
    publishers: TaskTracker,
    /// The attaches running, which go on when their caller gives up, so that a shutdown waits for
    /// one that is binding. Closed from the start, as [`closing_sockets`](Self::closing_sockets).
    attaches: TaskTracker,
    /// The client's context on the runtime the broker connected on, which every socket of this
    /// broker is made in.
    context: Context,
    /// The runtime the broker connected on. Every socket attaches here and the client runs its
    /// tasks here, whichever runtime asked: a handler on a thread of its own publishes from a
    /// runtime that stops before the broker does.
    runtime: Handle,
}

/// An endpoint with port zero as it reads once the system has picked the port.
#[derive(Debug)]
struct Picked {
    port: u16,
    /// The endpoint as configured, with that port.
    address: String,
}

/// Why a bind at a port the system picked was refused: the number is in no configuration, so
/// the error says where it came from.
#[derive(Debug, thiserror::Error)]
#[error(
    "the system picked port {port} when this broker first opened '{configured}', and every later \
     opening asks for it: {source}"
)]
struct PickedPortRefused {
    port: u16,
    configured: String,
    source: omq_tokio::Error,
}

/// A dialing socket whose publishers have gone, kept with what its close task is told.
#[derive(Debug)]
struct Aside {
    socket: Socket,
    publishing: Publishing,
}

/// The socket a subscription in this process bound on the endpoint.
#[derive(Debug)]
pub(crate) struct Listener {
    /// The address the bind resolved to: the port the operating system chose for a `:0`
    /// endpoint.
    pub(crate) address: String,
    /// The subscription that bound it, which is what receives a message sent there.
    pub(crate) subscription: String,
}

/// The subscription of this service a publisher's socket dials.
#[derive(Debug)]
struct OwnDial {
    listener: Arc<Listener>,
    /// The highest connection id among the peers the socket accepted while it listened on the
    /// endpoint itself. `None` when it dialed from the start, or nobody had connected.
    accepted_up_to: Option<u64>,
}

/// Where a sending socket attaches.
#[derive(Debug, Clone)]
pub(crate) enum SendTarget<'a> {
    /// Another process listens on the endpoint, so the socket dials it.
    Dial(&'a str),
    /// Nothing in this process holds the endpoint, so the socket listens there and peers dial it.
    Listen(&'a str),
    /// A subscription in this process bound the endpoint, so the socket dials the address that
    /// bind resolved to.
    Local(Arc<Listener>),
}

impl SendTarget<'_> {
    /// The address the socket attaches to.
    pub(crate) fn address(&self) -> &str {
        match self {
            Self::Dial(address) | Self::Listen(address) => address,
            Self::Local(listener) => &listener.address,
        }
    }
}

impl Lifecycle {
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        let closing_sockets = TaskTracker::new();
        closing_sockets.close();
        let publishers = TaskTracker::new();
        publishers.close();
        let attaches = TaskTracker::new();
        attaches.close();
        Self {
            endpoint,
            picked: OnceLock::new(),
            #[cfg(feature = "testing")]
            transport: Transport::Sockets,
            listener: StdMutex::new(None),
            binding: tokio::sync::Mutex::new(()),
            listening: StdMutex::new(Vec::new()),
            dialer: OnceCell::new(),
            aside: StdMutex::new(Vec::new()),
            state: AtomicU8::new(0),
            closing: watch::Sender::new(false),
            closing_sockets,
            publishers,
            attaches,
            // Built inside `connect`, which the runtime the broker connects on polls.
            context: Context::current(),
            runtime: Handle::current(),
        }
    }

    /// The lifecycle of a broker the test harness connected in process: the same endpoint and
    /// the same bookkeeping, over a transport of its own.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process(endpoint: Endpoint) -> Self {
        Self {
            transport: Transport::InProcess(Arc::new(Bus::default())),
            ..Self::new(endpoint)
        }
    }

    /// The in-process transport, when the test harness connected this broker in process.
    #[cfg(feature = "testing")]
    pub(crate) fn in_process_bus(&self) -> Option<&Arc<Bus>> {
        match &self.transport {
            Transport::Sockets => None,
            Transport::InProcess(bus) => Some(bus),
        }
    }

    /// Where a socket of this broker listens: the endpoint as configured, and on port zero with
    /// the port the system picked once it has.
    fn listen_address(&self) -> &str {
        self.picked
            .get()
            .map_or_else(|| self.endpoint.address(), |picked| &picked.address)
    }

    /// Whether the system has picked this broker's port.
    #[cfg(feature = "testing")]
    pub(crate) fn port_picked(&self) -> bool {
        self.picked.get().is_some()
    }

    /// Keeps the port of the first bind of an endpoint with port zero. The host stays as the
    /// service wrote it, so a wildcard or a name is bound as it was the first time.
    fn remember(&self, resolved: &WireEndpoint) {
        let Ok(WireEndpoint::Tcp { host, port: 0 }) = self.endpoint.address().parse() else {
            return;
        };
        if let WireEndpoint::Tcp { port, .. } = *resolved {
            let address = WireEndpoint::Tcp { host, port }.to_string();
            let _ = self.picked.set(Picked { port, address });
        }
    }

    /// Binds `socket` to [`listen_address`](Self::listen_address). Called under
    /// [`attaching`](Self::attaching).
    async fn bind(&self, socket: &Socket) -> Result<WireEndpoint, ZmqError> {
        let address = self.listen_address();
        match socket.bind(address).await {
            Ok(resolved) => {
                self.remember(&resolved);
                Ok(resolved)
            }
            Err(err) => Err(ZmqError::Endpoint {
                endpoint: address.to_owned(),
                source: match self.picked.get() {
                    Some(picked) => box_err(PickedPortRefused {
                        port: picked.port,
                        configured: self.endpoint.address().to_owned(),
                        source: err,
                    }),
                    None => box_err(err),
                },
            }),
        }
    }

    /// The subscription of this service that dialed the endpoint, or `None` until one has.
    pub(crate) fn dialer(&self) -> Option<&str> {
        self.dialer.get().map(String::as_str)
    }

    /// The address a local subscription resolved by binding, or `None` until one has bound.
    pub(crate) fn bound_address(&self) -> Option<String> {
        self.listener().map(|listener| listener.address.clone())
    }

    fn listener(&self) -> Option<Arc<Listener>> {
        self.listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether a subscription of this service is open at `address`: the one a publisher dialed, or
    /// a later one that took its place there.
    fn subscribed_at(&self, address: &str) -> bool {
        self.listener()
            .is_some_and(|listener| listener.address == address)
    }

    /// Runs `attach` on the runtime the broker connected on and returns its outcome: one spawn
    /// per subscription or publisher attach, never per message.
    ///
    /// The attach goes on when its caller gives up, and [`stopped`](Self::stopped) waits for it.
    pub(crate) async fn on_runtime<Attach, Output>(
        &self,
        attach: Attach,
    ) -> Result<Output, ZmqError>
    where
        Attach: Future<Output = Result<Output, ZmqError>> + Send + 'static,
        Output: Send + 'static,
    {
        let running = self.attaches.token();
        let (answer, outcome) = oneshot::channel();
        let attaching = self.runtime.spawn(async move {
            // An outcome nobody takes is dropped here, so its socket is with the closer by the
            // time the attach counts as over. One whose caller is there but does not poll holds
            // no stop up.
            drop(answer.send(attach.await));
            drop(running);
        });
        if let Ok(outcome) = outcome.await {
            return outcome;
        }
        match attaching.await {
            Err(err) if err.is_panic() => panic::resume_unwind(err.into_panic()),
            // Cancelled only by that runtime shutting down, which takes the broker with it.
            _ => Err(ZmqError::NotConnected),
        }
    }

    /// The runtime the broker connected on, for what has to outlive its caller.
    pub(crate) const fn runtime(&self) -> &Handle {
        &self.runtime
    }

    /// A socket of `kind` on this broker's context, reading `read_ahead` messages ahead per peer.
    pub(crate) fn socket(&self, kind: SocketType, read_ahead: NonZeroUsize) -> Socket {
        let mut options = socket_options(kind, read_ahead);
        // While the connection to a dialed address is down, a ROUTER that redials by itself keeps
        // its answers and gives them to whoever listens there next. So its redial is off, and
        // `dial::responder` dials again with nothing kept.
        if kind == SocketType::Router && self.endpoint.side() == Side::Connect {
            options.reconnect = ReconnectPolicy::Disabled;
        }
        self.context.socket(kind, options)
    }

    /// Refuses a broker that has shut down. Answers whether a subscription of this service has
    /// closed, for [`Attached::unheard`].
    pub(crate) fn ensure_open(&self) -> Result<bool, ZmqError> {
        let state = self.state.load(Ordering::Acquire);
        if state & CLOSED != 0 {
            return Err(ZmqError::NotConnected);
        }
        Ok(state & UNSUBSCRIBED != 0)
    }

    /// Marks the broker shut down, which every handle aliasing it then reports.
    pub(crate) fn close(&self) {
        self.state.fetch_or(CLOSED, Ordering::Release);
        self.closing.send_replace(true);
    }

    /// What closes a socket of this broker and has it waited for.
    pub(crate) fn closer(&self) -> Closer {
        Closer {
            tracked: self.closing_sockets.clone(),
            runtime: self.runtime.clone(),
            endpoint: Arc::from(self.endpoint.address()),
        }
    }

    /// Closes `socket`, delivering what it accepted for [`CLOSE_LINGER`] at most.
    pub(crate) fn close_socket(&self, socket: Socket) {
        self.closer().close(socket);
    }

    /// Waits until the sockets being closed have let their addresses go, [`CLOSE_WAIT`] at most.
    pub(crate) async fn sockets_closed(&self) {
        if !self.closing_sockets.is_empty()
            && timeout(CLOSE_WAIT, self.closing_sockets.wait())
                .await
                .is_err()
        {
            tracing::warn!(
                endpoint = %self.endpoint.address(),
                "a closing socket has not let its address go in time"
            );
        }
    }

    /// What a shutdown waits for once it has marked the broker closed: the attaches still running,
    /// which find it closed or bind and let go again, and then the sockets being closed, those of
    /// the publishers among them.
    pub(crate) async fn stopped(&self) {
        if !self.attaches.is_empty() && timeout(CLOSE_WAIT, self.attaches.wait()).await.is_err() {
            tracing::warn!(
                endpoint = %self.endpoint.address(),
                "a socket was still attaching when the broker stopped"
            );
        }
        tokio::join!(self.sockets_closed(), async {
            if !self.publishers.is_empty()
                && timeout(CLOSE_WAIT, self.publishers.wait()).await.is_err()
            {
                tracing::warn!(
                    endpoint = %self.endpoint.address(),
                    "a publisher's socket has not closed in time"
                );
            }
        });
    }

    /// Waits for the sockets being closed, before a socket of this broker listens on the endpoint.
    /// Refuses a broker that shuts down in the meantime, and ends with it: the stop waits for the
    /// same sockets, and would otherwise wait for this call first and then for them once more.
    ///
    /// Called under [`attaching`](Self::attaching).
    async fn endpoint_free(&self) -> Result<(), ZmqError> {
        // A publisher no longer there to be asked may still be on its way out on another thread:
        // its socket is with the closer once it is gone.
        let leaving: Vec<_> = self
            .listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|publisher| publisher.slot.strong_count() == 0)
            .filter_map(|publisher| publisher.gone.clone())
            .collect();
        for gone in leaving {
            gone.cancelled().await;
        }
        tokio::select! {
            () = self.sockets_closed() => {}
            () = dial::shutdown(self.closing()) => {}
        }
        self.ensure_open().map(drop)
    }

    /// Turns true when the broker shuts down.
    pub(crate) fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }

    /// The sender of [`closing`](Self::closing), for [`send`] to subscribe to only once it has to
    /// wait.
    pub(crate) const fn stops(&self) -> &watch::Sender<bool> {
        &self.closing
    }

    /// The outlet of a publisher's socket that has just attached, and the task that closes it.
    /// `listening` is the address it listens on itself, `local` the subscription of this service
    /// it dials.
    pub(crate) fn outlet(
        self: &Arc<Self>,
        socket: Socket,
        listening: Option<WireEndpoint>,
        local: Option<Arc<Listener>>,
    ) -> Outlet {
        let (released, release) = oneshot::channel();
        // A PUSH that neither listens nor reaches a subscription of this service keeps what it
        // accepted for a process it dials. A PUB with no peer holds nothing, and closes at once.
        let keeps_for_a_peer =
            socket.socket_type() == SocketType::Push && listening.is_none() && local.is_none();
        let shared = Arc::new(Shared {
            listens_on: StdMutex::new(listening),
            put_aside: Notify::new(),
        });
        let own = Arc::new(OnceLock::new());
        if let Some(listener) = local {
            let _ = own.set(OwnDial {
                listener,
                accepted_up_to: None,
            });
        }
        self.publishers.spawn_on(
            close_publisher(
                socket.clone(),
                release,
                self.closing(),
                Arc::clone(&own),
                Arc::downgrade(self),
                Arc::clone(&shared),
                Arc::from(self.endpoint.address()),
            ),
            &self.runtime,
        );
        Outlet {
            socket,
            publishing: Some(Arc::new(Publishing {
                shared,
                own,
                addresses: self.closing_sockets.clone(),
                released,
                aside: if keeps_for_a_peer {
                    Arc::downgrade(self)
                } else {
                    Weak::new()
                },
            })),
            gone: CancellationToken::new(),
        }
    }

    /// Attaches a receiving socket for `subscription` per the endpoint's side, recording the
    /// listener on bind so a same-process publisher can dial it, and the dialing subscription on
    /// connect so a same-process publisher is refused before it dials a peer that only sends.
    ///
    /// The answer is what the subscription holds for as long as it is open: on the bind side the
    /// endpoint, free for the next one once it is dropped, and on the dialing side the task that
    /// dials a name nobody knows yet, which ends with it.
    ///
    /// A dialing subscription opens whether or not the name is known. It waits for the first
    /// lookup for [`PEER_WINDOW`] at most, and fails only on an endpoint that is wrong in itself.
    ///
    /// A bound endpoint is taken only once nothing holds it: `release` then gives up what an
    /// earlier subscription left listening there, and every closing socket is waited for.
    pub(crate) async fn attach_receiver(
        self: &Arc<Self>,
        socket: &Socket,
        subscription: &str,
        release: impl AsyncFnOnce() + Send,
    ) -> Result<Held, ZmqError> {
        match self.endpoint.side() {
            Side::Bind => self
                .hold_listener(subscription, release, async || {
                    self.bind(socket).await.map(|resolved| resolved.to_string())
                })
                .await
                .map(Held::endpoint),
            Side::Connect => {
                let address = self.endpoint.address();
                let (dialing, first, redialing) = if socket.socket_type() == SocketType::Router {
                    let (dialing, first, redialing) =
                        dial::responder(socket, address, self.closing());
                    (dialing, first, Some(redialing))
                } else {
                    let (dialing, first) = dial::subscription(socket, address, self.closing());
                    (dialing, first, None)
                };
                if let Ok(Ok(Some(refused))) = timeout(PEER_WINDOW, first).await {
                    return Err(dial::refused(address, refused));
                }
                let _ = self.dialer.set(subscription.to_owned());
                Ok(Held::dialing(dialing, redialing))
            }
        }
    }

    /// Takes the endpoint for `subscription` on the in-process transport, with the bookkeeping
    /// [`attach_receiver`](Self::attach_receiver) keeps: the first subscription holds a bound
    /// endpoint and a second is refused, and a subscription that dials is recorded so a publisher
    /// of this service is refused in the socket's words. There is no socket, so the listener's
    /// address is the endpoint as configured, and the bound subscription holds its slot as a
    /// socket does, until it closes.
    #[cfg(feature = "testing")]
    pub(crate) async fn attach_in_process(
        self: &Arc<Self>,
        subscription: &str,
    ) -> Result<Held, ZmqError> {
        match self.endpoint.side() {
            Side::Bind => self
                .hold_listener(
                    subscription,
                    async || {},
                    async || {
                        // No port is picked in process, and that one has been is still kept: a
                        // request then waits for the responder as it does over sockets.
                        if let Ok(resolved) = self.endpoint.address().parse() {
                            self.remember(&resolved);
                        }
                        Ok(self.endpoint.address().to_owned())
                    },
                )
                .await
                .map(Held::endpoint),
            Side::Connect => {
                let _ = self.dialer.set(subscription.to_owned());
                Ok(Held::default())
            }
        }
    }

    /// Binds the endpoint for `subscription` through `bind`: the subscription holds the endpoint
    /// until the returned slot is dropped, and one that opens while another holds it is refused.
    async fn hold_listener<Bind, Bound>(
        self: &Arc<Self>,
        subscription: &str,
        release: impl AsyncFnOnce(),
        bind: Bind,
    ) -> Result<BoundSlot, ZmqError>
    where
        Bind: FnOnce() -> Bound,
        Bound: Future<Output = Result<String, ZmqError>>,
    {
        // One bind at a time: a subscription opening while another holds the endpoint finds its
        // listener and is refused. A bind that fails leaves the slot empty.
        let _binding = self.binding.lock().await;
        // Refused at startup rather than by the type: how many subscriptions a scope mounts on
        // one broker is decided by statements the type does not count.
        if let Some(held) = self.listener() {
            return Err(endpoint_taken(subscription, &held.subscription));
        }
        release().await;
        // A publisher that attached while the endpoint was free listens on it itself, and the bind
        // below would find the address taken, on port zero too: it asks for the port that
        // publisher got.
        // Such a publisher gives up its listener and dials the subscription once it has bound;
        // its socket stays the one it publishes through, so a publish never waits for this.
        // Held from before the wait for the closing sockets: one dropped after that wait would
        // still listen when the subscription binds.
        let listening: Vec<_> = self
            .listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(|publisher| publisher.slot.upgrade())
            .collect();
        self.endpoint_free().await?;
        self.listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        // Publishers that paired while the endpoint was free share the one socket that listens
        // there, so the first of them to give it up is the one whose socket dials the subscription.
        let mut dials = Vec::with_capacity(listening.len());
        for slot in &listening {
            let gave_up = match slot.get().and_then(|attached| attached.socket.socket()) {
                Some(outlet) => outlet.unlisten().await,
                None => None,
            };
            dials.push(gave_up);
        }
        // A bind that fails after the publishers gave the endpoint up leaves them dialing nothing:
        // only another process taking the address in between gets here, and the subscription is
        // refused with the reason.
        let address = bind().await?;
        let listener = Arc::new(Listener {
            address,
            subscription: subscription.to_owned(),
        });
        for (slot, dials) in listening.iter().zip(dials) {
            if let Some(attached) = slot.get() {
                attached.rejoin(&listener, dials).await;
            }
        }
        *self.listener.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&listener));
        Ok(BoundSlot {
            lifecycle: Arc::downgrade(self),
            listener,
        })
    }

    /// Where a sending socket attaches: the endpoint itself when dialing out or when nothing in
    /// this process holds it, or the listener a subscription in this process bound (the loopback
    /// arrangement).
    pub(crate) fn send_target(&self) -> SendTarget<'_> {
        match self.endpoint.side() {
            Side::Connect => SendTarget::Dial(self.endpoint.address()),
            Side::Bind => self.listener().map_or_else(
                || SendTarget::Listen(self.listen_address()),
                SendTarget::Local,
            ),
        }
    }

    /// The listener a sending socket of this service would dial, on the in-process transport:
    /// what [`attach_sender`](Self::attach_sender) reports, with no socket to attach.
    #[cfg(feature = "testing")]
    pub(crate) fn local_listener(&self) -> Option<Arc<Listener>> {
        match self.send_target() {
            SendTarget::Local(listener) => Some(listener),
            SendTarget::Dial(_) | SendTarget::Listen(_) => None,
        }
    }

    /// Holds off subscriptions binding the endpoint while a publisher attaches, so the place the
    /// publisher picks stays the place it attaches to, and a publisher that listens is on
    /// [`listens_alongside`](Self::listens_alongside)'s list before a subscription looks.
    ///
    /// Taken by the task that attaches, so an attach whose caller gave up still holds it, and only
    /// on the attach, never on a send.
    pub(crate) async fn attaching(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.binding.lock().await
    }

    /// Whether a sending socket attached on the bind side with no subscription of this service
    /// holding the endpoint, and therefore listens on the endpoint itself.
    pub(crate) fn listens_here(&self, dialed_local: bool) -> bool {
        self.endpoint.side() == Side::Bind && !dialed_local
    }

    /// Whether a publisher attaches its socket when it is paired rather than on its first
    /// publish: on the bind side, so the socket listens from the moment the service starts and a
    /// peer that dials the endpoint finds it before anything is sent. A dialing publisher waits
    /// for its first publish, because the peer it dials may not be up yet.
    pub(crate) fn attaches_on_pairing(&self) -> bool {
        self.endpoint.side() == Side::Bind && self.ensure_open().is_ok()
    }

    /// Records a publisher listening on the endpoint itself, for a subscription that binds the
    /// endpoint later to make it give way. Called under [`attaching`](Self::attaching).
    pub(crate) fn listens_alongside(&self, publisher: OwnListener) {
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        listening.retain(OwnListener::is_here);
        listening.push(publisher);
    }

    /// The socket a publisher of this service already listens on the endpoint through, for
    /// another publisher pairing while no subscription of this service holds the endpoint.
    ///
    /// The endpoint is one address, so a second socket listening there would find it taken: every
    /// publisher that pairs while it is free sends through the first one's socket, and the peers
    /// that dial the endpoint take from all of them. Called under [`attaching`](Self::attaching).
    pub(crate) fn listening_outlet(&self) -> Option<Outlet> {
        if !matches!(self.send_target(), SendTarget::Listen(_)) {
            return None;
        }
        let mut listening = self
            .listening
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        listening.retain(OwnListener::is_here);
        listening.iter().find_map(|publisher| {
            let slot = publisher.slot.upgrade()?;
            slot.get()
                .and_then(|attached| attached.socket.socket())
                .map(Outlet::share)
        })
    }

    /// Keeps `socket` for the next publisher unless the broker has stopped, and has its close
    /// task ask whether a peer is there to drain it.
    fn set_aside(&self, socket: &Socket, publishing: Publishing) -> Result<(), Publishing> {
        let mut aside = self.aside.lock().unwrap_or_else(PoisonError::into_inner);
        if self.ensure_open().is_err() {
            return Err(publishing);
        }
        let shared = Arc::clone(&publishing.shared);
        aside.push(Aside {
            socket: socket.clone(),
            publishing,
        });
        drop(aside);
        shared.put_aside.notify_one();
        Ok(())
    }

    /// A socket a publisher left behind, for the next publisher.
    pub(crate) fn outlet_aside(&self) -> Option<Outlet> {
        let aside = self
            .aside
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()?;
        Some(Outlet {
            socket: aside.socket,
            publishing: Some(Arc::new(aside.publishing)),
            gone: CancellationToken::new(),
        })
    }

    /// Whether the socket of the close task that was given `shared` is kept aside now.
    fn lies_aside(&self, shared: &Arc<Shared>) -> bool {
        let aside = self.aside.lock().unwrap_or_else(PoisonError::into_inner);
        aside
            .iter()
            .any(|aside| Arc::ptr_eq(&aside.publishing.shared, shared))
    }

    /// Takes the socket of the close task that was given `shared` out of those kept aside, if it
    /// is there. Dropping it releases the socket to that task.
    fn take_back(&self, shared: &Arc<Shared>) -> bool {
        let mut aside = self.aside.lock().unwrap_or_else(PoisonError::into_inner);
        let found = aside
            .iter()
            .position(|aside| Arc::ptr_eq(&aside.publishing.shared, shared));
        let taken = found.map(|index| aside.swap_remove(index));
        drop(aside);
        taken.is_some()
    }

    /// Attaches a sending socket to `target`, a place [`send_target`](Self::send_target) named.
    ///
    /// A socket that listens waits for a closed subscription or a dropped publisher to let the
    /// address go, as the next subscription does. A dial to a name nobody knows yet is repeated
    /// until `deadline`, and fails there with a [`ZmqError::Send`] under the address, for the
    /// publisher to put the message's name on.
    pub(crate) async fn attach_to(
        &self,
        socket: &Socket,
        target: SendTarget<'_>,
        deadline: Instant,
    ) -> Result<Attachment, ZmqError> {
        Ok(match &target {
            SendTarget::Listen(_) => {
                self.endpoint_free().await?;
                Attachment {
                    local: None,
                    listening: Some(self.bind(socket).await?),
                }
            }
            SendTarget::Dial(address) => {
                dial::caller(socket, address, Some(deadline), self.closing())
                    .await
                    .map_err(|undialed| undialed.into_publish_error(address, PEER_WINDOW))?;
                Attachment::default()
            }
            SendTarget::Local(listener) => {
                socket
                    .connect(listener.address.as_str())
                    .await
                    .map_err(|e| dial::refused(&listener.address, e))?;
                Attachment {
                    local: Some(Arc::clone(listener)),
                    listening: None,
                }
            }
        })
    }

    /// Attaches a sending socket per [`send_target`](Self::send_target), and returns the local
    /// listener it dialed, if it dialed one. See [`attach_to`](Self::attach_to).
    pub(crate) async fn attach_sender(
        &self,
        socket: &Socket,
        deadline: Instant,
    ) -> Result<Attachment, ZmqError> {
        self.attach_to(socket, self.send_target(), deadline).await
    }
}

/// Where a sending socket attached: the local listener it dialed, if it dialed one, and the
/// address it listens on itself, if it does.
#[derive(Debug, Default)]
pub(crate) struct Attachment {
    pub(crate) local: Option<Arc<Listener>>,
    pub(crate) listening: Option<WireEndpoint>,
}

/// What a socket held when it gave its listener up to a subscription of this service.
#[derive(Debug, Clone, Copy)]
struct GaveUp {
    /// See [`OwnDial::accepted_up_to`].
    accepted_up_to: Option<u64>,
}

/// A sending socket, and what the publishers that send through it share.
#[derive(Debug)]
pub(crate) struct Outlet {
    pub(crate) socket: Socket,
    /// Read and written only when a subscription of this service takes the endpoint over, and when
    /// the publisher goes. Shared by every publisher that sends through the same listening socket,
    /// so the listener is given up once. Empty only once dropped.
    publishing: Option<Arc<Publishing>>,
    /// Cancelled once this publisher has gone and its socket, if it was the last to send through a
    /// listening one, is with the closer.
    gone: CancellationToken,
}

/// What a socket's publishers and its close task both reach.
#[derive(Debug)]
struct Shared {
    /// The address the socket listens on, if it listens, until a subscription takes it over.
    listens_on: StdMutex<Option<WireEndpoint>>,
    /// Rung each time the socket is put aside.
    put_aside: Notify,
}

/// What [`close_publisher`] is told about its socket.
#[derive(Debug)]
struct Publishing {
    shared: Arc<Shared>,
    own: Arc<OnceLock<OwnDial>>,
    /// The tracker of the sockets whose addresses whoever listens next waits for.
    addresses: TaskTracker,
    /// Sent once the last publisher has gone, with the token that holds the address's place in
    /// `addresses` until the socket has closed.
    released: oneshot::Sender<Option<TaskTrackerToken>>,
    /// Where the socket is kept aside once its publishers have gone: the broker, for a PUSH that
    /// dials another process, and nowhere otherwise.
    aside: Weak<Lifecycle>,
}

/// The one way a publisher's socket closes, listening or dialing, whether its publishers went
/// first or the broker's stop did. A dialing PUSH whose publishers have gone is not closed until a
/// peer is connected to it or the broker stops: until then it serves the next publisher.
///
/// In a running service, and once its broker was dropped without a shutdown, the socket delivers
/// what it accepted for as long as that takes. A stop gives it [`CLOSE_LINGER`] more, counted from
/// the stop, and what its peers have not taken by then is lost. A socket with no peer but a
/// subscription of this service has the same time while a subscription is open at that address,
/// and the stop does not wait for it: nobody reads that subscription once the service stops. With
/// none open there, the stop closes such a socket at once: what it has queued could only reach
/// whoever listens on the address next. Another process that listens there by then, and that the
/// socket is connected to, is a peer like any other and is waited for.
///
/// While peers that dialed the socket are connected, a stop waits for them. It cannot tell what is
/// queued for them from what is queued for the subscription, so it may wait out the limit for the
/// latter, unless the publisher is still held and nobody listens at that address: then the socket
/// leaves it first.
async fn close_publisher(
    socket: Socket,
    mut release: oneshot::Receiver<Option<TaskTrackerToken>>,
    closing: watch::Receiver<bool>,
    own: Arc<OnceLock<OwnDial>>,
    lifecycle: Weak<Lifecycle>,
    shared: Arc<Shared>,
    endpoint: Arc<str>,
) {
    // A token sent after the stop stays in the channel, which lives as long as this task.
    let _address = tokio::select! {
        address = &mut release => address.ok().flatten(),
        () = stop(closing.clone()) => None,
        () = peer_for_one_aside(&socket, &lifecycle, &shared) => None,
    };
    // A stop closes it: no publisher may take it from here on.
    if let Some(lifecycle) = lifecycle.upgrade() {
        lifecycle.take_back(&shared);
    }
    let mut only_own = false;
    let mut dialed = None;
    if let Some(own) = own.get() {
        // Asked before the close begins, which leaves nothing to ask.
        only_own = !has_accepted_peer(&socket, own.accepted_up_to).await;
        if !only_own
            && *closing.borrow()
            && !lifecycle
                .upgrade()
                .is_some_and(|lifecycle| lifecycle.subscribed_at(&own.listener.address))
            && !Dialed::of(&socket, own.accepted_up_to).await.stays().await
        {
            // Drops what is queued for the closed subscription, and leaves the accepted peers.
            if let Err(err) = socket.disconnect(own.listener.address.as_str()).await {
                tracing::warn!(%endpoint, error = %err, "a publisher could not leave its subscription");
            }
        }
        if only_own {
            dialed = Some(Dialed::of(&socket, own.accepted_up_to).await);
        }
    }
    if !only_own {
        deliver_and_close(socket, closing, endpoint).await;
        // Empty for a socket that dials, and for one whose listener a subscription took over:
        // a socket that dials a subscription of its own service listens nowhere.
        let listened = shared
            .listens_on
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(address) = listened {
            wait_free(&address).await;
        }
        return;
    }
    let abort = socket.clone();
    let mut close = Box::pin(deliver_and_close(
        socket,
        closing.clone(),
        Arc::clone(&endpoint),
    ));
    tokio::select! {
        // The close is under way before the stop is looked at, so it can be ended.
        biased;
        () = &mut close => return,
        () = stop(closing) => {}
    }
    // No lifecycle, no answer: that takes a shutdown given up half way and every handle dropped,
    // and what is queued is then left to its limit rather than thrown away.
    if own.get().is_some_and(|own| {
        lifecycle
            .upgrade()
            .is_some_and(|lifecycle| !lifecycle.subscribed_at(&own.listener.address))
    }) {
        if let Some(dialed) = dialed {
            let stays = tokio::select! {
                () = &mut close => return,
                stays = dialed.stays() => stays,
            };
            if stays {
                close.await;
                return;
            }
        }
        // The client ends a close that is under way, and drops the order to while the first one is
        // still on its way to the socket's task.
        let under_way = async {
            while abort
                .connections_changed(abort.connections_generation())
                .await
                .is_ok()
            {}
        };
        tokio::select! {
            () = &mut close => return,
            () = under_way => {}
        }
        if let Err(err) = abort.close_with_linger(Some(Duration::ZERO)).await {
            tracing::warn!(%endpoint, error = %err, "a socket did not close cleanly");
        }
        close.await;
    } else {
        // Goes on to its limit in a task of its own, which no stop waits for.
        drop(tokio::spawn(close));
    }
}

/// Resolves once a socket kept aside has a peer to drain it, which takes it back. While a
/// publisher holds the socket, it waits for the next drop.
async fn peer_for_one_aside(socket: &Socket, lifecycle: &Weak<Lifecycle>, shared: &Arc<Shared>) {
    loop {
        // Before the question, so that no change between the two is missed.
        let seen = socket.connections_generation();
        if lifecycle
            .upgrade()
            .is_some_and(|lifecycle| lifecycle.lies_aside(shared))
            // No wait: the answer is who has finished a handshake by now.
            && socket.wait_connected(1, Duration::ZERO).await.is_ok()
            && lifecycle
                .upgrade()
                .is_some_and(|lifecycle| lifecycle.take_back(shared))
        {
            return;
        }
        tokio::select! {
            () = shared.put_aside.notified() => {}
            changed = socket.connections_changed(seen) => {
                // Closed only by the task that waits here, or with the broker's runtime.
                if changed.is_err() {
                    pending::<()>().await;
                }
            }
        }
    }
}

/// Resolves once the broker has been shut down, and never for one that was dropped without a
/// shutdown: no stop limits the delivery of its publishers then.
async fn stop(mut closing: watch::Receiver<bool>) {
    if closing.wait_for(|closed| *closed).await.is_err() {
        pending::<()>().await;
    }
}

/// Closes a publisher's socket once it has delivered what it accepted, [`CLOSE_LINGER`] after the
/// broker's stop at the latest.
async fn deliver_and_close(socket: Socket, closing: watch::Receiver<bool>, endpoint: Arc<str>) {
    let abort = socket.clone();
    let mut close = pin!(socket.close_with_linger(None));
    let ended = tokio::select! {
        ended = &mut close => Some(ended),
        () = stop(closing) => timeout(CLOSE_LINGER, &mut close).await.ok(),
    };
    let ended = if let Some(ended) = ended {
        ended
    } else {
        tracing::warn!(
            %endpoint,
            "a publisher's socket was closed at the stop's time limit: what its peers had not \
             taken by then is lost"
        );
        // Zero linger ends the close that is under way, on any clone.
        if let Err(err) = abort.close_with_linger(Some(Duration::ZERO)).await {
            tracing::warn!(%endpoint, error = %err, "a socket did not close cleanly");
        }
        close.await
    };
    if let Err(err) = ended {
        tracing::warn!(%endpoint, error = %err, "a socket did not close cleanly");
    }
}

/// The peers a socket dialed that are connected, followed while the socket closes, when it answers
/// no question about them.
struct Dialed {
    connected: BTreeSet<u64>,
    events: MonitorStream,
}

impl Dialed {
    /// The peers of `socket` but those it accepted, the ones with an id up to `accepted_up_to`.
    /// Asked before the close begins.
    async fn of(socket: &Socket, accepted_up_to: Option<u64>) -> Self {
        // Before the list, so that no change between the two is missed.
        let events = socket.monitor();
        let connected = socket
            .connections()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|peer| !peer.ended && peer.peer_info.is_some())
            .map(|peer| peer.connection_id)
            .filter(|id| accepted_up_to.is_none_or(|last| *id > last))
            .collect();
        Self { connected, events }
    }

    /// Whether one of them is still connected after [`OWN_CONNECTION_ENDS`]. Answers no as soon as
    /// none is.
    async fn stays(mut self) -> bool {
        let gone = async {
            loop {
                // What has happened by now is counted before the answer.
                let event = match self.events.try_recv() {
                    Ok(event) => Ok(event),
                    Err(MonitorTryRecvError::Empty) if self.connected.is_empty() => return,
                    Err(_) => self.events.recv().await,
                };
                match event {
                    Ok(MonitorEvent::HandshakeSucceeded { peer, .. }) => {
                        self.connected.insert(peer.connection_id);
                    }
                    Ok(MonitorEvent::Disconnected { peer, .. }) => {
                        self.connected.remove(&peer.connection_id);
                    }
                    // A dial repeated for long fills the events with its failures.
                    Ok(_) | Err(MonitorRecvError::Lagged(_)) => {}
                    Err(_) => return,
                }
            }
        };
        timeout(OWN_CONNECTION_ENDS, gone).await.is_err()
    }
}

/// Whether a peer the socket accepted, one with an id up to `accepted_up_to`, is still there.
async fn has_accepted_peer(socket: &Socket, accepted_up_to: Option<u64>) -> bool {
    let Some(last) = accepted_up_to else {
        return false;
    };
    socket.connections().await.is_ok_and(|peers| {
        peers
            .iter()
            .any(|peer| !peer.ended && peer.connection_id <= last)
    })
}

/// The last publisher to go hands its socket to [`close_publisher`], and the address of one that
/// still listens is waited for by whoever listens next.
impl Drop for Outlet {
    fn drop(&mut self) {
        if let Some(publishing) = self.publishing.take().and_then(Arc::into_inner) {
            let publishing = match publishing.aside.upgrade() {
                Some(lifecycle) => match lifecycle.set_aside(&self.socket, publishing) {
                    Ok(()) => return,
                    Err(publishing) => publishing,
                },
                None => publishing,
            };
            let listens = publishing
                .shared
                .listens_on
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some();
            let address = listens.then(|| publishing.addresses.token());
            // Nobody takes it once the broker's runtime has gone, and the socket with it.
            let _ = publishing.released.send(address);
        }
        self.gone.cancel();
    }
}

impl Outlet {
    /// The same socket and listener, for another publisher that sends through them.
    fn share(&self) -> Self {
        Self {
            socket: self.socket.clone(),
            publishing: self.publishing.clone(),
            gone: CancellationToken::new(),
        }
    }

    /// Records that the socket, which listened until now, dials `listener`.
    fn dial_own(&self, listener: &Arc<Listener>, accepted_up_to: Option<u64>) {
        if let Some(publishing) = &self.publishing {
            let _ = publishing.own.set(OwnDial {
                listener: Arc::clone(listener),
                accepted_up_to,
            });
        }
    }

    /// Closes the listener the socket holds and waits until it has let its address go, so a
    /// subscription can bind it next. The socket stays open, with what it queued.
    ///
    /// Answers only the call that gave the listener up: a publisher sharing the socket with one
    /// that already did finds nothing left to close.
    async fn unlisten(&self) -> Option<GaveUp> {
        let listening = self.publishing.as_ref().and_then(|publishing| {
            publishing
                .shared
                .listens_on
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        });
        let listening = listening?;
        if let Err(err) = self.socket.unbind(&listening).await {
            tracing::warn!(error = %err, "a publisher's listener did not close cleanly");
        }
        // The subscription binds it next. The wait is not ended by a stop: the stop waits for
        // this attach, and nothing else would wait for the address.
        wait_free(&listening).await;
        // Every peer the socket accepted is listed now, as the unbind closes those still in their
        // handshake, and ids only grow, so the dial that follows gets a higher one.
        let accepted_up_to = self
            .socket
            .connections()
            .await
            .ok()
            .and_then(|peers| peers.iter().map(|peer| peer.connection_id).max());
        Some(GaveUp { accepted_up_to })
    }
}

/// A publisher's socket, set once when it attaches and never replaced, so a publish reads it
/// without taking a lock.
pub(crate) struct Attached {
    pub(crate) socket: Sender<Outlet>,
    /// The subscription of this service the socket dials, once it dials one: set at the attach,
    /// or when a subscription of this service takes over the endpoint the socket listened on.
    pub(crate) local: OnceLock<String>,
    /// Set when the socket listens on the endpoint itself, where a send with no peer waits for
    /// one only so long.
    listens: Option<PeerWatch>,
    /// The connection set [`unheard`](Self::unheard) last found a peer in.
    heard: PeerWatch,
    /// Whether the socket is a PUB, which drops a message until a new peer's filter arrives.
    filters: bool,
}

impl Attached {
    pub(crate) fn new(
        socket: Sender<Outlet>,
        local: Option<String>,
        listens: bool,
        filters: bool,
    ) -> Self {
        let cell = OnceLock::new();
        if let Some(local) = local {
            let _ = cell.set(local);
        }
        Self {
            socket,
            local: cell,
            listens: listens.then(PeerWatch::default),
            heard: PeerWatch::default(),
            filters,
        }
    }

    /// What a send through this socket waits for when its queue is full.
    pub(crate) fn waits(&self) -> Waits<'_> {
        self.listens.as_ref().map_or(Waits::ForRoom, Waits::ForPeer)
    }

    /// The subscription of this service the socket dials, when it has closed and nothing else
    /// listens at its address: a message sent now finds nobody, which is what becomes of a
    /// deferred retry copy that comes due during a stop. Another process that has taken the
    /// address receives it, and the answer is `None`.
    ///
    /// Asked only once [`Lifecycle::ensure_open`] has answered that a subscription closed, and
    /// before the send: a publish dropped while it asks has sent nothing. The socket's task is
    /// asked again only once the connection set has changed, so a service whose subscription
    /// reopened pays a load per publish.
    pub(crate) async fn unheard(&self) -> Option<&str> {
        let subscription = self.local.get()?;
        let socket = &self.socket.socket()?.socket;
        let generation = socket.connections_generation();
        if self.heard.confirmed(generation) {
            return None;
        }
        if socket.wait_connected(1, Duration::ZERO).await.is_err() {
            return Some(subscription);
        }
        self.heard.confirm(generation);
        None
    }

    /// Logs a message the socket took for `subscription`, which [`unheard`](Self::unheard) found
    /// closed. A PUB drops it; a PUSH keeps it for a peer that may still come.
    pub(crate) fn report_unheard(&self, subscription: &str) {
        if self.filters {
            tracing::warn!(
                subscription = %subscription,
                "the subscription has closed and nothing else listens at its address: the \
                 message sent to it is lost"
            );
        } else {
            tracing::warn!(
                subscription = %subscription,
                "the subscription has closed and nothing else listens at its address: the \
                 message sent to it is lost unless a subscription opens there before this \
                 broker stops"
            );
        }
    }

    /// Dials `listener`, the subscription that took the endpoint over, when the socket `gave_up`
    /// its own, and from then on reaches that subscription. A PUB waits for the subscription's
    /// filter, as at an attach. A publisher sharing its socket with one that dials reaches the
    /// subscription through that dial.
    async fn rejoin(&self, listener: &Arc<Listener>, gave_up: Option<GaveUp>) {
        if let Some(outlet) = self.socket.socket() {
            let gave_listener_up = gave_up.is_some();
            // Before the dial: the publishers that share the socket share this record, and after
            // a dial that failed the next of them, which gave nothing up, would be the one to
            // write it. A stop would then not wait for the peers the listener accepted.
            outlet.dial_own(listener, gave_up.and_then(|gave_up| gave_up.accepted_up_to));
            if gave_listener_up {
                let before = outlet
                    .socket
                    .wait_subscribed(0, PEER_WINDOW)
                    .await
                    .unwrap_or(0);
                if let Err(err) = outlet.socket.connect(listener.address.as_str()).await {
                    tracing::warn!(
                        endpoint = %listener.address,
                        error = %err,
                        "a publisher could not dial the subscription that took over its endpoint"
                    );
                    return;
                }
                if self.filters
                    && let Err(err) = outlet.socket.wait_subscribed(before + 1, PEER_WINDOW).await
                {
                    tracing::warn!(
                        endpoint = %listener.address,
                        error = %err,
                        "the subscription that took over a publisher's endpoint sent no filter"
                    );
                }
            }
        }
        let _ = self.local.set(listener.subscription.clone());
    }
}

/// A publisher slot of this service whose socket listens on the endpoint itself.
pub(crate) type PublisherSlot = Arc<OnceCell<Attached>>;

/// A publisher of this service whose socket listens on the endpoint itself.
pub(crate) struct OwnListener {
    slot: Weak<OnceCell<Attached>>,
    /// [`Outlet::gone`] of its socket; `None` in process, where there is none.
    gone: Option<CancellationToken>,
}

impl fmt::Debug for OwnListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnListener")
    }
}

impl OwnListener {
    /// The publisher whose socket is installed in `slot`.
    pub(crate) fn new(slot: &PublisherSlot) -> Self {
        let outlet = slot.get().and_then(|attached| attached.socket.socket());
        Self {
            slot: Arc::downgrade(slot),
            gone: outlet.map(|outlet| outlet.gone.clone()),
        }
    }

    /// Whether the publisher is there, or still on its way out.
    fn is_here(&self) -> bool {
        self.slot.strong_count() > 0 || self.gone.as_ref().is_some_and(|gone| !gone.is_cancelled())
    }
}

/// The endpoint a bound subscription holds: dropping it, when the subscription is dropped,
/// frees the endpoint for the next subscription, unless another has taken it since.
#[derive(Debug)]
pub(crate) struct BoundSlot {
    lifecycle: Weak<Lifecycle>,
    listener: Arc<Listener>,
}

impl Drop for BoundSlot {
    fn drop(&mut self) {
        let Some(lifecycle) = self.lifecycle.upgrade() else {
            return;
        };
        lifecycle.state.fetch_or(UNSUBSCRIBED, Ordering::Release);
        let mut slot = lifecycle
            .listener
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, &self.listener))
        {
            *slot = None;
        }
    }
}

/// What an open subscription holds, released when it closes.
#[derive(Debug, Default)]
pub(crate) struct Held {
    _endpoint: Option<BoundSlot>,
    _dialing: Option<Dialing>,
    redialing: Option<Dialing>,
}

impl Held {
    fn endpoint(slot: BoundSlot) -> Self {
        Self {
            _endpoint: Some(slot),
            _dialing: None,
            redialing: None,
        }
    }

    fn dialing(dialing: Dialing, redialing: Option<Dialing>) -> Self {
        Self {
            _endpoint: None,
            _dialing: Some(dialing),
            redialing,
        }
    }

    /// Takes the redial of a responder that dials, which goes on after the subscription closes.
    pub(crate) const fn take_redialing(&mut self) -> Option<Dialing> {
        self.redialing.take()
    }
}

/// The refusal of a queue publish that would come back to this service: the subscription that
/// bound the queue receives every message pushed into it, whatever its name, so a message named
/// anything else would arrive there as its next delivery.
pub(crate) fn returns_to_subscription(name: &str, subscription: &str) -> ZmqError {
    ZmqError::Send {
        name: name.to_owned(),
        reason: format!(
            "this service's subscription '{subscription}' binds the queue and receives every \
             message pushed into it; publish '{name}' through a queue on an endpoint of its own"
        ),
    }
}

/// The refusal of a second subscription on an endpoint this service binds: the endpoint is one
/// listening socket, read by the subscription that bound it, and another subscription would find
/// its address taken, on port zero too, where it asks for the port the system picked.
pub(crate) fn endpoint_taken(subscription: &str, holder: &str) -> ZmqError {
    ZmqError::Invalid(format!(
        "subscription '{subscription}' cannot open on the endpoint this broker binds: this \
         service's subscription '{holder}' binds it, and a bound endpoint is one socket read by \
         the subscription that bound it; mount '{subscription}' on a broker with an endpoint of \
         its own"
    ))
}

/// The refusal of a publish on an endpoint a subscription of this service dials: the peer that
/// subscription reads from is the sending end of the pattern (`sender`, a PUSH or a PUB socket),
/// and the handshake refuses a sending socket that dials it.
///
/// The publishers refuse in these words before they dial.
pub(crate) fn dials_the_sender(
    name: &str,
    subscription: &str,
    sender: &str,
    pattern: &str,
) -> ZmqError {
    ZmqError::Send {
        name: name.to_owned(),
        reason: format!(
            "this service's subscription '{subscription}' dials the endpoint, and the {sender} \
             socket it reads from there takes no message; publish '{name}' through a {pattern} \
             on an endpoint of its own"
        ),
    }
}

/// Hands `message` to `socket` under `name`.
///
/// A queue with room takes it at once, without a look at the clock or at the broker. A full one
/// waits for room, as long as a peer is attached. A socket that listens gives the message back
/// once it has had no peer for [`PEER_WINDOW`]; a send on the connect side is queued to the peer
/// before it is up, so it waits only for room. A waiting send ends with the broker's stop, which
/// `closing` announces, and gives the message back.
///
/// # Cancel safety
///
/// Cancel-safe: the client takes a message whole or not at all, so a send dropped while it
/// waits sends nothing and leaves the socket as it was.
pub(crate) async fn send(
    socket: &Socket,
    waits: Waits<'_>,
    closing: &watch::Sender<bool>,
    name: &str,
    message: Message,
) -> Result<(), Unsent> {
    let message = match socket.try_send(message) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Full(message)) => message,
        Err(TrySendError::Closed) => return Err(SendFailure::Stopped(None).into_unsent(name)),
        Err(TrySendError::Error(err)) => {
            return Err(SendFailure::Wire(err.to_string()).into_unsent(name));
        }
    };
    wait_for_room(socket, waits, closing.subscribe(), message)
        .await
        .map_err(|failure| failure.into_unsent(name))
}

/// Waits for `socket` to take `message`, until the broker stops and, on a socket that listens,
/// for as long as it has a peer and for [`PEER_WINDOW`] after the last one has left.
///
/// The message is offered with `try_send`, which takes it or hands it back, rather than left to a
/// send future that could not be abandoned without losing it. Between offers nothing is polled:
/// the client signals room and a change of its connections.
async fn wait_for_room(
    socket: &Socket,
    waits: Waits<'_>,
    mut closing: watch::Receiver<bool>,
    mut message: Message,
) -> Result<(), SendFailure> {
    let mut alone_until = None;
    loop {
        // Asked before the message is offered again: a socket that has closed keeps it.
        if *closing.borrow() {
            return Err(SendFailure::Stopped(Some(message)));
        }
        // Taken before the peers are asked for, so a change after the answer wakes the wait.
        let generation = socket.connections_generation();
        message = match socket.try_send(message) {
            Ok(()) => return Ok(()),
            Err(TrySendError::Full(message)) => message,
            Err(TrySendError::Closed) => return Err(SendFailure::Stopped(None)),
            Err(TrySendError::Error(err)) => return Err(SendFailure::Wire(err.to_string())),
        };
        if let Waits::ForPeer(peers) = waits {
            if peers.confirmed(generation) || socket.wait_connected(1, Duration::ZERO).await.is_ok()
            {
                peers.confirm(generation);
                alone_until = None;
            } else if Instant::now()
                >= *alone_until.get_or_insert_with(|| Instant::now() + PEER_WINDOW)
            {
                return Err(SendFailure::NoPeer(message));
            }
        }
        let changed = async {
            tokio::select! {
                () = socket.wait_send_ready() => {}
                // An error means the socket closed, which the next offer reports.
                _ = socket.connections_changed(generation),
                    if matches!(waits, Waits::ForPeer(_)) => {}
                // The sender is borrowed for as long as this waits.
                _ = closing.changed() => {}
            }
        };
        match alone_until {
            Some(deadline) => drop(timeout_at(deadline, changed).await),
            None => changed.await,
        }
    }
}

/// What a send with a full queue waits for: room alone, where the peer it is queued to exists
/// or will, or first a peer, on a socket that listens.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Waits<'a> {
    ForRoom,
    ForPeer(&'a PeerWatch),
}

/// The connection set a listening socket last had a peer in, so a send held back by a full
/// queue asks the client for its peers only once the set has changed: a socket under back-pressure
/// then pays a load per send, not a round trip to the client's socket task.
#[derive(Debug, Default)]
pub(crate) struct PeerWatch(AtomicU64);

impl PeerWatch {
    /// Whether the socket had a peer when its connection set was at `generation`.
    fn confirmed(&self, generation: u64) -> bool {
        self.0.load(Ordering::Relaxed) == generation.wrapping_add(1)
    }

    fn confirm(&self, generation: u64) {
        self.0.store(generation.wrapping_add(1), Ordering::Relaxed);
    }
}

/// Why an answer addressed by another responder socket's number is refused.
pub(crate) const OTHER_SOCKET: &str = "the request came through another responder socket";

/// Why an answer is refused while no responder socket takes one.
pub(crate) const NO_RESPONDER: &str = "no responder subscription is attached";

/// Why a send did not leave, before it is reported against the name it carried.
#[derive(Debug)]
pub(crate) enum SendFailure {
    /// No peer attached within the window. The client handed the frames back.
    NoPeer(Message),
    /// The queue of the peer an answer goes to stayed full. The client handed the frames back.
    Unread(Message),
    /// The request an answer is for came through another responder socket. The frames were not
    /// sent.
    OtherSocket(Message),
    /// The requester an answer goes to has gone. The frames were not sent.
    Gone(Message),
    /// No responder socket takes answers now. The frames were not sent.
    NoResponder(Message),
    /// The socket is closed.
    Closed,
    /// The broker stopped. The frames come back unless the socket had already closed.
    Stopped(Option<Message>),
    /// The socket refused the message for another reason.
    Wire(String),
}

impl SendFailure {
    pub(crate) fn into_unsent(self, name: &str) -> Unsent {
        let (reason, frames) = match self {
            Self::Stopped(frames) => {
                return Unsent {
                    error: ZmqError::NotConnected,
                    frames,
                };
            }
            Self::NoPeer(frames) => ("no connected peer".to_owned(), Some(frames)),
            Self::Unread(frames) => (
                "the requester does not read its answers: its queue is full".to_owned(),
                Some(frames),
            ),
            Self::OtherSocket(frames) => (OTHER_SOCKET.to_owned(), Some(frames)),
            // In the client's own words for an answer it has no connection for.
            Self::Gone(frames) => ("no route to peer".to_owned(), Some(frames)),
            Self::NoResponder(frames) => (NO_RESPONDER.to_owned(), Some(frames)),
            Self::Closed => ("the socket is closed".to_owned(), None),
            Self::Wire(reason) => (reason, None),
        };
        Unsent {
            error: ZmqError::Send {
                name: name.to_owned(),
                reason,
            },
            frames,
        }
    }
}

/// A send that did not leave: the error it is reported with, and the frames when the client
/// handed them back, for the publisher to return the message they were written from.
#[derive(Debug)]
pub(crate) struct Unsent {
    pub(crate) error: ZmqError,
    pub(crate) frames: Option<Message>,
}

impl From<Unsent> for ZmqError {
    fn from(unsent: Unsent) -> Self {
        unsent.error
    }
}

/// Reads what a subscription's socket received into the delivery its subscriber yields.
pub(crate) trait Read: Send + Sync + 'static {
    /// The delivery.
    type Item: Send + 'static;

    /// The delivery `frames` make, `None` for a message the subscription skips.
    fn read(&self, frames: Message) -> Option<Result<Self::Item, ZmqError>>;
}

/// What keeps a subscription's deliveries coming, and stops them when the subscription goes.
///
/// Over sockets it is the subscription's socket, which its stream reads directly: the client
/// holds the received messages in a queue per peer, `read_ahead` deep, so a handler that falls
/// behind stops the reading of that peer and the peer's send waits. Dropping a queue or a fan-out
/// subscription closes the socket, tracked by the broker; a responder's stays for its answers. In
/// process it is the subscription's place on the transport, which dropping gives up.
///
/// The endpoint a bound subscription took is held beside it, and is free once the subscription is
/// dropped.
pub(crate) enum DeliveryReceiver<Reader: Read> {
    Socket {
        socket: Receiving,
        reader: Reader,
        _held: Held,
    },
    #[cfg(feature = "testing")]
    InProcess {
        rx: Deliveries<Reader::Item>,
        registration: Registration,
        _held: Held,
    },
}

#[cfg(feature = "testing")]
impl<Reader: Read> Drop for DeliveryReceiver<Reader> {
    fn drop(&mut self) {
        if let Self::InProcess { registration, .. } = self {
            registration.give_up();
        }
    }
}

/// A sending socket a publisher attached, or, in process, the transport it sends over and
/// whether its sends reach a subscription of this service (the loopback arrangement) or a peer
/// outside it.
///
/// Without the `testing` feature it is the socket itself: one variant, no tag, no branch.
pub(crate) enum Sender<S> {
    Socket(S),
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

impl<S> Sender<S> {
    /// The socket, when the publisher sends over one.
    // Without the `testing` feature a sender is always a socket; the in-process variant is what
    // makes the answer optional.
    #[cfg_attr(not(feature = "testing"), allow(clippy::unnecessary_wraps))]
    pub(crate) const fn socket(&self) -> Option<&S> {
        match self {
            Self::Socket(socket) => Some(socket),
            #[cfg(feature = "testing")]
            Self::InProcess(_) => None,
        }
    }
}

/// The socket side of any subscription, one delivery at a time, which is all a receive on a ZMTP
/// socket yields.
///
/// The public subscribers wrap it - the batching patterns through the framework's client-side
/// buffer, the request-reply one directly.
pub(crate) struct WireSubscriber<Reader: Read> {
    pub(crate) rx: DeliveryReceiver<Reader>,
}

impl<Reader> Subscriber for WireSubscriber<Reader>
where
    Reader: Read,
    Reader::Item: Settle,
{
    type Message = Reader::Item;
    type Error = ZmqError;

    fn stream(&mut self) -> impl Stream<Item = Result<Reader::Item, ZmqError>> + Send + '_ {
        // Made per call over the socket the subscriber keeps, so `stream` can be called again
        // after the returned stream is dropped (the runtime and the conformance helpers re-enter
        // it per call); a message the client has not yet handed over stays in its queue.
        #[cfg(feature = "testing")]
        {
            match &mut self.rx {
                DeliveryReceiver::Socket { socket, reader, .. } => {
                    futures::future::Either::Left(read_socket(socket, reader))
                }
                DeliveryReceiver::InProcess { rx, .. } => {
                    futures::future::Either::Right(futures::stream::poll_fn(move |cx| {
                        rx.poll_recv(cx)
                    }))
                }
            }
        }
        #[cfg(not(feature = "testing"))]
        {
            let DeliveryReceiver::Socket { socket, reader, .. } = &mut self.rx;
            read_socket(socket, reader)
        }
    }
}

/// The deliveries `socket` receives, each read through `reader`. It ends when the socket closes.
fn read_socket<'a, Reader: Read>(
    socket: &'a Socket,
    reader: &'a Reader,
) -> impl Stream<Item = Result<Reader::Item, ZmqError>> + Send + 'a {
    socket.message().filter_map(move |received| {
        std::future::ready(match received {
            Ok(frames) => reader.read(frames),
            Err(err) => Some(Err(ZmqError::Receive(err.to_string()))),
        })
    })
}

pub(crate) type SharedLifecycle = Arc<Lifecycle>;

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::ZmqEndpoint;

    /// A publisher that listens before any subscription has opened gets the broker's port, and
    /// the subscription that takes the endpoint over binds it. No peer can learn that port, so
    /// the attachment is what shows it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscription_takes_the_port_a_publisher_picked() {
        let endpoint = ZmqEndpoint::bind("tcp://127.0.0.1:0").into_inner();
        let lifecycle = Arc::new(Lifecycle::new(endpoint));
        let publisher = lifecycle.socket(SocketType::Push, DEFAULT_READ_AHEAD);
        let picked = lifecycle
            .attach_sender(&publisher, Instant::now() + PEER_WINDOW)
            .await
            .expect("listens")
            .listening
            .expect("nothing else holds the endpoint");
        publisher.unbind(&picked).await.expect("gives it up");
        wait_free(&picked).await;

        let subscriber = lifecycle.socket(SocketType::Pull, DEFAULT_READ_AHEAD);
        let _held = lifecycle
            .attach_receiver(&subscriber, "jobs", async || {})
            .await
            .expect("binds");
        assert_eq!(lifecycle.bound_address(), Some(picked.to_string()));
    }

    /// A PUSH socket that binds and has no peer holds a message back for the window, then hands
    /// it back whole with the reason.
    #[tokio::test(start_paused = true)]
    async fn a_bound_send_with_no_peer_fails_after_the_window() {
        let socket = socket(&Context::current(), SocketType::Push, DEFAULT_READ_AHEAD);
        socket
            .bind("tcp://127.0.0.1:0")
            .await
            .expect("the socket binds");

        let unsent = send(
            &socket,
            Waits::ForPeer(&PeerWatch::default()),
            &watch::Sender::new(false),
            "jobs",
            Message::single(Bytes::from_static(b"{}")),
        )
        .await
        .expect_err("no peer attaches");

        assert!(
            unsent.error.to_string().contains("no connected peer"),
            "{}",
            unsent.error
        );
        let frames = unsent.frames.expect("the frames come back");
        assert_eq!(frames.part_slice(0), Some(&b"{}"[..]));
    }

    /// A PUSH socket that dials an address no one listens on queues the message for that peer.
    #[tokio::test]
    async fn a_dialing_send_is_queued_for_the_peer() {
        let socket = socket(&Context::current(), SocketType::Push, DEFAULT_READ_AHEAD);
        socket
            .connect("tcp://127.0.0.1:9")
            .await
            .expect("the socket dials");

        send(
            &socket,
            Waits::ForRoom,
            &watch::Sender::new(false),
            "jobs",
            Message::single(Bytes::from_static(b"{}")),
        )
        .await
        .expect("the message is queued for the peer");
    }
}
