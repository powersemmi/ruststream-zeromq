//! [`ZmqFanout`]: the PUB/SUB pattern, broadcast filtered by name prefix.
//!
//! A subscriber that connects after a publisher has started misses what was sent before it
//! arrived, and a message no subscriber matches is dropped without an error: both are the
//! protocol's own rules. A publisher that reaches a subscription of its own service reads that
//! subscription's filter before its first send, so inside one service nothing is lost to a late
//! join.
//!
//! - [ZmqFanout][fanout]: [`ZmqFanout`], connected into [`ConnectedZmqFanout`], with
//!   [`read_ahead`](ZmqFanout::read_ahead) as its one setting beside the endpoint.
//! - [Prefixes][prefixes]: a subscription's name as its prefix filter.
//! - [Publishing][publishing]: [`ZmqFanoutPublish`], offered as [`Publish`] by [`prelude`], and
//!   its live [`ZmqFanoutPublisher`].
//!
//! [fanout]: https://powersemmi.github.io/ruststream-zeromq/latest/components/broker/zmq-fanout/
//! [prefixes]: https://powersemmi.github.io/ruststream-zeromq/latest/components/subscriptions/prefixes/
//! [publishing]: https://powersemmi.github.io/ruststream-zeromq/latest/components/publishing/

/// The publish policy of this form, under the name a mount site writes.
pub use self::ZmqFanoutPublish as Publish;

/// The imports a routes file on the PUB/SUB fan-out writes, in one glob: the framework's prelude,
/// the shared [`ZmqEndpoint`], the broker [`ZmqFanout`], and its publish policy as [`Publish`].
///
/// # Examples
///
/// ```
/// use ruststream_zeromq::fanout::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Event {
///     id: u64,
/// }
///
/// #[subscriber("events")]
/// async fn handle(event: &Event) -> HandlerOutcome {
///     tracing::info!(event.id, "event");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     // The watcher binds and the publishers dial it, so a retry copy returns to its listener.
///     RustStream::new(AppInfo::new("watcher", "0.1.0")).with_broker(
///         ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")),
///         |b| b.include(handle),
///     )
/// }
/// ```
pub mod prelude {
    pub use ruststream::prelude::*;

    pub use crate::endpoint::ZmqEndpoint;

    // `Publish` is the mount-site vocabulary, and it is why this glob belongs in a routes file
    // rather than a handler one: a handler imports the framework prelude alone and bounds its
    // injected publisher with a broker capability trait, so the two names never meet.
    pub use super::{Publish, ZmqFanout};
}

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;

use omq_tokio::SocketType;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    AddressedCopies, Broker, BytesMut, ConnectedBroker, DefaultPublish, DescribeServer,
    FromFramework, NamedCopies, OutgoingMessage, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher, ServerSpec, Subscribe, Take,
};
use tokio::sync::OnceCell;
use tokio::time::Instant;

#[cfg(feature = "asyncapi")]
use crate::bindings::{self, SocketPair};
#[cfg(not(feature = "testing"))]
use crate::common::Outlet;
use crate::common::{
    Attached, DEFAULT_READ_AHEAD, DeliveryReceiver, Lifecycle, OwnListener, PEER_WINDOW,
    PublisherSlot, Receiving, Sender, SharedLifecycle, dials_the_sender, send,
};
use crate::endpoint::{Bind, Connect, Endpoint, EndpointRole, ZmqEndpoint};
use crate::envelope::{self, Envelope, Enveloped, Frames, Opens, Pattern};
use crate::error::{ZmqError, box_err};
#[cfg(feature = "testing")]
use crate::in_process::Pick;
use crate::queue::ZmqSubscriber;

// A production publisher holds the socket it attached and nothing beside it.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Sender<Outlet>>() == size_of::<Outlet>());

/// The PUB/SUB fan-out: each message reaches every subscriber whose name prefix matches.
///
/// `Role` is the side of the endpoint this process takes, fixed by the endpoint's constructor:
/// [`Bind`] for `ZmqEndpoint::bind`, [`Connect`] for `ZmqEndpoint::connect`. It decides where a
/// retry copy goes. A subscription that binds takes a copy this service publishes to its own
/// listener, so a mount site names no destination; one that dials reads from a PUB peer that
/// takes nothing, so a mount site names where its copies go.
///
/// # Examples
///
/// A watcher that the order services dial, taking every message under `orders`, `orders.created`
/// and `orders.cancelled` included:
///
/// ```
/// use ruststream_zeromq::fanout::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct OrderEvent {
///     id: u64,
/// }
///
/// #[subscriber("orders")]
/// async fn watch(event: &OrderEvent, ctx: &mut Context<'_>) -> HandlerOutcome {
///     tracing::info!(name = ctx.name(), order = event.id, "order event");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("watcher", "0.1.0")).with_broker(
///         ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")),
///         |b| b.include(watch),
///     )
/// }
/// ```
#[must_use]
pub struct ZmqFanout<Role = Bind, Env = Frames> {
    endpoint: Endpoint,
    read_ahead: NonZeroUsize,
    envelope: Env,
    cell: Arc<OnceCell<SharedLifecycle>>,
    role: PhantomData<fn() -> Role>,
}

impl<Role: EndpointRole> ZmqFanout<Role> {
    /// Records the endpoint. No I/O.
    ///
    /// # Examples
    ///
    /// A price feed that broadcasts a tick for each trade to every watcher that dials it:
    ///
    /// ```
    /// use ruststream_zeromq::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Trade {
    ///     price: f64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "prices")]
    /// struct Tick {
    ///     price: f64,
    /// }
    ///
    /// #[subscriber("trades", reply)]
    /// async fn tick(trade: &Trade) -> Tick {
    ///     Tick { price: trade.price }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let prices = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")).bindable();
    ///     let to_prices = prices.bind(ZmqFanoutPublish);
    ///     RustStream::new(AppInfo::new("prices", "0.1.0"))
    ///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
    ///             b.include(tick).out_reply(to_prices)
    ///         })
    ///         .register_broker(prices)
    /// }
    /// ```
    pub fn new(endpoint: ZmqEndpoint<Role>) -> Self {
        Self {
            endpoint: endpoint.into_inner(),
            read_ahead: DEFAULT_READ_AHEAD,
            envelope: Frames,
            cell: Arc::new(OnceCell::new()),
            role: PhantomData,
        }
    }
}

impl<Role, Env: Envelope> ZmqFanout<Role, Env> {
    /// The layout this fan-out's subscriptions read and its publishers write, [`Frames`] unless
    /// set. A publish policy may name another for its own publishes.
    ///
    /// # Examples
    ///
    /// A recorder takes the ticks of a plain PUB peer that dials it and sends each tick as one
    /// frame, which its subscriptions match their prefix against:
    ///
    /// ```
    /// use ruststream_zeromq::envelope::NoOp;
    /// use ruststream_zeromq::fanout::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Tick {
    ///     price: u64,
    /// }
    ///
    /// #[subscriber("ticks")]
    /// async fn record(tick: &Tick) -> HandlerOutcome {
    ///     tracing::info!(tick.price, "recorded");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let ticks = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")).envelope(NoOp);
    ///     RustStream::new(AppInfo::new("recorder", "0.1.0")).with_broker(ticks, |b| {
    ///         b.include(record)
    ///     })
    /// }
    /// ```
    pub fn envelope<Other: Envelope>(self, envelope: Other) -> ZmqFanout<Role, Other> {
        ZmqFanout {
            endpoint: self.endpoint,
            read_ahead: self.read_ahead,
            envelope,
            cell: self.cell,
            role: PhantomData,
        }
    }

    /// How many deliveries a subscription reads off its socket ahead of the handler; 1000 unless
    /// set, the receive high-water mark `ZeroMQ` itself gives a socket.
    ///
    /// Past this bound the subscription stops reading, the socket's buffers fill, and the sender
    /// waits: a handler slower than the wire slows the sender down rather than growing this
    /// process's memory.
    ///
    /// On PUB/SUB the sender that is held back is the PUB socket, and it waits for the slowest
    /// subscriber of its address, whatever that subscriber's topic. A subscriber that stops reading
    /// stops the publishes of every topic on the address until it leaves; a message no filter
    /// matches is dropped, after waiting its turn. Streams that must not stand behind one another
    /// take an address, and so a `ZmqFanout`, each.
    ///
    /// # Examples
    ///
    /// An archiver that the event publishers dial, and that writes every event to slow storage,
    /// holds 64 events ahead, and the publishers wait beyond that:
    ///
    /// ```
    /// use ruststream_zeromq::fanout::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Event {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("events")]
    /// async fn archive(event: &Event) -> HandlerOutcome {
    ///     tracing::info!(event.id, "archiving the event");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let events = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556"))
    ///         .read_ahead(nonzero!(64_usize));
    ///     RustStream::new(AppInfo::new("archiver", "0.1.0")).with_broker(events, |b| {
    ///         b.include(archive)
    ///     })
    /// }
    /// ```
    pub const fn read_ahead(mut self, read_ahead: NonZeroUsize) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    /// A publisher sharing this fan-out's state; buildable before `connect`.
    #[must_use]
    pub fn publisher(&self) -> ZmqFanoutPublisher<Env> {
        ZmqFanoutPublisher::new(&self.cell, self.envelope.clone())
    }
}

// Written out rather than derived: `Role` is a type-level tag, and a derive would demand of it
// what is only asked of the fields.
impl<Role, Env: Clone> Clone for ZmqFanout<Role, Env> {
    fn clone(&self) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            read_ahead: self.read_ahead,
            envelope: self.envelope.clone(),
            cell: Arc::clone(&self.cell),
            role: PhantomData,
        }
    }
}

impl<Role, Env: Envelope> fmt::Debug for ZmqFanout<Role, Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqFanout")
            .field("endpoint", &self.endpoint)
            .field("envelope", &Env::NAME)
            .finish_non_exhaustive()
    }
}

impl<Role: EndpointRole, Env: Envelope> Broker for ZmqFanout<Role, Env> {
    type Error = ZmqError;
    type Connected = ConnectedZmqFanout<Role, Env>;

    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        self.connect_with(Lifecycle::new).await
    }
}

impl<Role: EndpointRole, Env: Envelope> ZmqFanout<Role, Env> {
    /// The connect transition over the transport `lifecycle` builds: the sockets, or the
    /// in-process transport the test harness connects instead.
    pub(crate) async fn connect_with(
        self,
        lifecycle: fn(Endpoint) -> Lifecycle,
    ) -> Result<ConnectedZmqFanout<Role, Env>, ZmqError> {
        let lifecycle = self
            .cell
            .get_or_try_init(async || {
                self.endpoint.validate()?;
                Ok::<_, ZmqError>(Arc::new(lifecycle(self.endpoint.clone())))
            })
            .await?
            .clone();
        Ok(ConnectedZmqFanout {
            lifecycle,
            read_ahead: self.read_ahead,
            envelope: self.envelope,
            cell: self.cell,
            role: PhantomData,
        })
    }
}

impl<Role: EndpointRole, Env: Envelope> DescribeServer for ZmqFanout<Role, Env> {
    fn describe_server(&self) -> ServerSpec {
        self.endpoint.server_spec::<Env>()
    }
}

/// The connected form of [`ZmqFanout`].
pub struct ConnectedZmqFanout<Role = Bind, Env = Frames> {
    lifecycle: SharedLifecycle,
    envelope: Env,
    /// How far this subscription reads ahead, from the broker this form was connected from.
    read_ahead: NonZeroUsize,
    cell: Arc<OnceCell<SharedLifecycle>>,
    role: PhantomData<fn() -> Role>,
}

impl<Role, Env> fmt::Debug for ConnectedZmqFanout<Role, Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectedZmqFanout")
            .field("lifecycle", &self.lifecycle)
            .finish_non_exhaustive()
    }
}

impl<Role, Env: Envelope> ConnectedZmqFanout<Role, Env> {
    #[cfg(feature = "testing")]
    pub(crate) fn lifecycle(&self) -> &Lifecycle {
        &self.lifecycle
    }

    #[cfg(feature = "testing")]
    pub(crate) const fn envelope(&self) -> &Env {
        &self.envelope
    }

    /// The address a local subscription resolved by binding (useful with an ephemeral
    /// `tcp://...:0` endpoint); `None` until a subscription has bound.
    #[must_use]
    pub fn bound_address(&self) -> Option<String> {
        self.lifecycle.bound_address()
    }

    /// A publisher from the connected form.
    #[must_use]
    pub fn publisher(&self) -> ZmqFanoutPublisher<Env> {
        ZmqFanoutPublisher::new(&self.cell, self.envelope.clone())
    }

    /// The publisher a publish policy pairs: one whose side binds attaches its socket now, rather
    /// than on its first publish, so a peer that dials the endpoint connects before anything is
    /// sent. Startup work, once per pairing: the publish path itself is unchanged.
    async fn paired<Written: Envelope>(
        &self,
        envelope: Written,
    ) -> Result<ZmqFanoutPublisher<Written>, PairError> {
        let publisher = ZmqFanoutPublisher::new(&self.cell, envelope);
        if self.lifecycle.attaches_on_pairing() {
            publisher
                .attach(&self.lifecycle)
                .await
                .map_err(PairError::new)?;
        }
        Ok(publisher)
    }

    /// Opens a SUB subscription on the endpoint, bound or dialed per the side, filtering on the
    /// name as a prefix.
    async fn open(&self, name: &str) -> Result<ZmqSubscriber<Env>, ZmqError> {
        self.lifecycle.ensure_open()?;
        // The prefix filter is the transport's in process: it picks the subscriptions whose name
        // prefixes a message's name frame, as a SUB socket's filter does.
        #[cfg(feature = "testing")]
        if let Some(bus) = self.lifecycle.in_process_bus() {
            let held = self.lifecycle.attach_in_process(name).await?;
            let envelope = self.envelope.clone();
            let (rx, registration) = bus.subscribe(name, move |message| {
                envelope::read(&envelope, Pattern::PubSub, message)
            });
            return Ok(ZmqSubscriber::from_parts(
                name.to_owned(),
                DeliveryReceiver::InProcess {
                    rx,
                    registration,
                    _held: held,
                },
            ));
        }
        let lifecycle = Arc::clone(&self.lifecycle);
        let subscription = name.to_owned();
        let read_ahead = self.read_ahead;
        let (socket, held) = self
            .lifecycle
            .on_runtime(async move {
                let socket = Receiving::new(
                    lifecycle.socket(SocketType::Sub, read_ahead),
                    Some(lifecycle.closer()),
                );
                // The name frame doubles as the subscription prefix; filtering happens on the
                // publisher side, per the protocol. Subscribed before the socket attaches, so the
                // first peer receives the filter in its handshake.
                socket
                    .subscribe(subscription.clone().into_bytes())
                    .await
                    .map_err(|e| ZmqError::Receive(e.to_string()))?;
                let held = lifecycle
                    .attach_receiver(&socket, &subscription, async || {})
                    .await?;
                Ok((socket, held))
            })
            .await?;
        Ok(ZmqSubscriber::from_parts(
            name.to_owned(),
            DeliveryReceiver::Socket {
                socket,
                reader: Opens {
                    envelope: self.envelope.clone(),
                    pattern: Pattern::PubSub,
                },
                _held: held,
            },
        ))
    }
}

impl<Role: EndpointRole, Env: Envelope> ConnectedBroker for ConnectedZmqFanout<Role, Env> {
    type Error = ZmqError;
    type Closed = ();

    /// Closes the connection, delivers what the publishers accepted, held or dropped, and returns
    /// once the closing sockets have let their addresses go.
    ///
    /// The delivery has five seconds from the call for all sockets of the broker, and what a peer
    /// has not taken by then is lost and logged. A publisher that reaches a subscription of the
    /// same service is not waited for. A publish waiting for room is refused with
    /// [`ZmqError::NotConnected`] and its message. A fan-out subscription still open keeps its
    /// address until it is dropped.
    async fn shutdown(self) -> Result<(), Self::Error> {
        self.lifecycle.close();
        self.lifecycle.stopped().await;
        Ok(())
    }
}

impl<Env: Envelope> Subscribe for ConnectedZmqFanout<Bind, Env> {
    type Subscriber = ZmqSubscriber<Env>;

    /// The subscribe name is the address, because the two ends of this pattern are the same
    /// broker: the subscription binds the endpoint, the PUB socket a registration publishes
    /// through dials that listener, and a name is a prefix of itself, so a publish by this
    /// process reaches its own subscriber. That is what a retry copy needs.
    ///
    /// The pattern's own scope applies to the copy as it does to any other message: every
    /// subscription whose prefix matches receives it. The publisher reads the subscription's
    /// filter before its first send, so the first copy it publishes is not dropped.
    type Copies = AddressedCopies;

    /// Opens the subscription. Dropping it closes its socket, and the next one on the endpoint
    /// binds as soon as that socket has let the address go.
    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.open(name).await
    }
}

impl<Env: Envelope> Subscribe for ConnectedZmqFanout<Connect, Env> {
    type Subscriber = ZmqSubscriber<Env>;

    /// A subscription that dials reads from the PUB peer at the endpoint, which publishes and
    /// takes nothing, so a copy published back to it is refused by the handshake. The
    /// subscription therefore addresses no copy, and every registration names where its copies
    /// go: `.out_retry(policy).to("name")` over a broker that reaches a consumer, or a transform
    /// that names one per delivery. A mount that binds `.out_retry(policy)` and names no
    /// destination does not compile; one that binds no retry slot is refused before the
    /// subscription opens.
    type Copies = NamedCopies;

    /// Opens the subscription. Dropping it closes its socket.
    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.open(name).await
    }
}

/// Publishes to the fan-out over a PUB socket of its own.
///
/// Paired by the runtime on the bind side, the socket listens from the moment the service starts,
/// so a SUB peer that dials the endpoint connects before the first announcement. A publisher that
/// dials, or one taken from a `publisher()` constructor, attaches on its first publish.
///
/// A message with no matching subscriber is dropped silently - that is the pattern's
/// contract, not an error. On an endpoint a subscription of this service dials, the peer there
/// only publishes, so every publish returns [`ZmqError::Send`] naming that subscription.
///
/// A publisher that sends before any subscription of its service binds the endpoint listens on
/// the endpoint itself, for peers to dial. When a subscription of the same broker binds the
/// endpoint later, the publisher gives the endpoint up first, and then dials that subscription
/// with the same socket and waits for its filter. Every publisher of the broker paired while the
/// endpoint is free, in any scope, sends through that one listening socket.
#[derive(Clone)]
pub struct ZmqFanoutPublisher<Env = Frames> {
    cell: Arc<OnceCell<SharedLifecycle>>,
    envelope: Env,
    socket: PublisherSlot,
}

impl<Env: Envelope> ZmqFanoutPublisher<Env> {
    fn new(cell: &Arc<OnceCell<SharedLifecycle>>, envelope: Env) -> Self {
        Self {
            cell: Arc::clone(cell),
            envelope,
            socket: PublisherSlot::default(),
        }
    }

    /// Attaches the socket under the lifecycle's attach lock. One that listens on the endpoint
    /// itself is recorded there, for a subscription of this service that binds it later to make it
    /// give way.
    ///
    /// The clock of a dial starts before the lock: publishes that wait their turn here share the
    /// window, and none waits it in full once more.
    async fn attach(&self, lifecycle: &SharedLifecycle) -> Result<(), ZmqError> {
        let deadline = Instant::now() + PEER_WINDOW;
        let attaching = install(Arc::clone(lifecycle), Arc::clone(&self.socket), deadline);
        #[cfg(feature = "testing")]
        if lifecycle.in_process_bus().is_some() {
            return attaching.await;
        }
        // One task to the end, so a publish given up on the way neither frees the lock early nor
        // leaves a listener no subscription knows of.
        lifecycle.on_runtime(attaching).await
    }
}

impl<Env> fmt::Debug for ZmqFanoutPublisher<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqFanoutPublisher").finish_non_exhaustive()
    }
}

impl<Env: Envelope> Publisher for ZmqFanoutPublisher<Env> {
    /// A frame owns its bytes: the payload becomes the message's third frame and the socket
    /// keeps it until the send completes.
    type Payload = Take;

    type Error = ZmqError;

    /// ZMTP carries no per-message setting: a send takes the frames and nothing else, so there is
    /// nothing for a call site to adjust. The
    /// [Publishing](https://powersemmi.github.io/ruststream-zeromq/latest/components/publishing/)
    /// page shows what a publish carries.
    type Options = ();

    /// # Cancel safety
    ///
    /// Cancel-safe. The socket takes a message whole or not at all, so a publish dropped while it
    /// waits for a slow subscriber sends nothing and leaves the publisher as it was.
    ///
    /// # Errors
    ///
    /// [`ZmqError::NotConnected`] once the broker has shut down, a publish waiting for room
    /// included, with the message. Only a publish that meets its socket already closing comes
    /// back without the message, which was not sent.
    // The slot guard intentionally spans the lazy attach and the send, so a subscription that
    // takes the endpoint back waits for the send in flight.
    #[allow(clippy::significant_drop_tightening)]
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, ZmqError, Take> {
        let Some(lifecycle) = self.cell.get() else {
            return Err(PublishMessageError::with_message(
                ZmqError::NotConnected,
                msg,
            ));
        };
        let unsubscribed = match lifecycle.ensure_open() {
            Ok(unsubscribed) => unsubscribed,
            Err(closed) => return Err(PublishMessageError::with_message(closed, msg)),
        };
        // Checked here rather than by the type: whether one broker both subscribes and publishes is
        // decided by the scopes a service mounts, and the peer at the far end is the deployment's,
        // so the refusal comes before the handshake would give it. Checked on every publish, not
        // only on the attach: a subscription that dials after the socket attached turns the
        // publisher's peer into its own. One load of a set-once cell.
        if let Some(subscription) = lifecycle.dialer() {
            let refused = dials_the_sender(msg.name(), subscription, "PUB", "fan-out");
            return Err(PublishMessageError::with_message(refused, msg));
        }
        // Attached once and never replaced: a publish reads the socket without a lock.
        let attached = if let Some(attached) = self.socket.get() {
            attached
        } else {
            if let Err(refused) = self.attach(lifecycle).await {
                return Err(PublishMessageError::with_message(
                    refused.addressed_to(msg.name()),
                    msg,
                ));
            }
            // A stop that came while the socket attached has closed it, or never will: asked
            // again while the message is still whole.
            if let Err(closed) = lifecycle.ensure_open() {
                return Err(PublishMessageError::with_message(closed, msg));
            }
            self.socket.get().expect("the attach installs the socket")
        };
        // Framed only once every refusal is behind it: the frames take the payload, and a refusal
        // before them hands the message back whole.
        let (name, payload, headers) = msg.into_parts();
        let frames = envelope::write(
            &self.envelope,
            Pattern::PubSub,
            name,
            None,
            (name, &headers, payload.freeze()),
        )?;
        // Asked before the send, so a publish dropped here has sent nothing.
        let unheard = if unsubscribed {
            attached.unheard().await
        } else {
            None
        };
        let sent = match &attached.socket {
            // A PUB socket drops a message no subscriber matches, as the pattern does. A send
            // waits while any subscriber's queue is full, a message nobody matches included.
            Sender::Socket(outlet) => send(
                &outlet.socket,
                attached.waits(),
                lifecycle.stops(),
                name,
                frames,
            )
            .await
            .map_err(|unsent| {
                envelope::hand_back(&self.envelope, Pattern::PubSub, name, headers, unsent)
            }),
            #[cfg(feature = "testing")]
            Sender::InProcess(bus) => {
                let pick = if attached.local.get().is_some() {
                    Pick::FirstFrame
                } else {
                    Pick::Nobody
                };
                bus.send((&self.envelope, Pattern::PubSub), name, frames, None, pick);
                Ok(())
            }
        };
        if let Some(subscription) = unheard
            && sent.is_ok()
        {
            attached.report_unheard(subscription);
        }
        sent
    }
}

/// Attaches a socket and installs it in `slot`, under the lifecycle's attach lock.
async fn install(
    lifecycle: SharedLifecycle,
    slot: PublisherSlot,
    deadline: Instant,
) -> Result<(), ZmqError> {
    // Attaches run one at a time under this lock, so the slot found empty stays empty until the
    // socket is installed, without holding the slot across the attach.
    let _attaching = lifecycle.attaching().await;
    if slot.initialized() {
        return Ok(());
    }
    let attached = attach(&lifecycle, deadline).await?;
    let listens = lifecycle.listens_here(attached.local.get().is_some());
    let _ = slot.set(attached);
    if listens {
        lifecycle.listens_alongside(OwnListener::new(&slot));
    }
    Ok(())
}

/// Attaches a PUB socket per the endpoint's side, or its in-process counterpart, and reports
/// whether it dialed a subscription of this service. Runs on the broker's runtime.
///
/// On the listener a subscription of this service bound, the attach waits for the
/// subscription's filter: a PUB socket drops a message until the filter of the peer it dialed has
/// arrived, and on the loopback that peer is the subscription a retry copy is published to. The
/// wait is paid once per publisher, at the attach.
async fn attach(lifecycle: &SharedLifecycle, deadline: Instant) -> Result<Attached, ZmqError> {
    #[cfg(feature = "testing")]
    if let Some(bus) = lifecycle.in_process_bus() {
        let local = lifecycle
            .local_listener()
            .map(|listener| listener.subscription.clone());
        return Ok(Attached::new(
            Sender::InProcess(Arc::clone(bus)),
            local,
            false,
            true,
        ));
    }
    if let Some(outlet) = lifecycle.listening_outlet() {
        return Ok(Attached::new(Sender::Socket(outlet), None, true, true));
    }
    let socket = lifecycle.socket(SocketType::Pub, DEFAULT_READ_AHEAD);
    let target = lifecycle.send_target();
    let address = target.address().to_owned();
    let attachment = lifecycle.attach_to(&socket, target, deadline).await?;
    if attachment.local.is_some() {
        socket
            .wait_subscribed(1, PEER_WINDOW)
            .await
            .map_err(|err| ZmqError::Endpoint {
                endpoint: address,
                source: box_err(err),
            })?;
    }
    let dialed = attachment.local;
    let local = dialed
        .as_ref()
        .map(|listener| listener.subscription.clone());
    let listens = attachment.listening.is_some();
    let outlet = lifecycle.outlet(socket, attachment.listening, dialed);
    Ok(Attached::new(Sender::Socket(outlet), local, listens, true))
}

/// The publish policy for [`ZmqFanoutPublisher`].
///
/// # Examples
///
/// An auditor that the order services dial, broadcasting an audit record for each order event on
/// a fan-out of its own:
///
/// ```
/// use ruststream_zeromq::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct OrderEvent {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "audit.orders")]
/// struct AuditRecord {
///     order: u64,
/// }
///
/// #[subscriber("orders", reply)]
/// async fn audit(event: &OrderEvent) -> AuditRecord {
///     AuditRecord { order: event.id }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let records = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).bindable();
///     let to_records = records.bind(ZmqFanoutPublish);
///     RustStream::new(AppInfo::new("auditor", "0.1.0"))
///         .with_broker(ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")), |b| {
///             b.include(audit).out_reply(to_records)
///         })
///         .register_broker(records)
/// }
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct ZmqFanoutPublish;

impl ZmqFanoutPublish {
    /// This policy writing through `envelope` rather than through its broker's.
    ///
    /// # Examples
    ///
    /// A service reads its orders in the default layout and broadcasts each one placed as a JSON
    /// document to subscribers in other languages:
    ///
    /// ```
    /// use ruststream::codec::JsonCodec;
    /// use ruststream_zeromq::envelope::Framed;
    /// use ruststream_zeromq::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Order {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "orders.placed")]
    /// struct Placed {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("orders", reply)]
    /// async fn place(order: &Order) -> Placed {
    ///     Placed { id: order.id }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let events = ZmqFanout::new(ZmqEndpoint::bind("tcp://0.0.0.0:5556")).bindable();
    ///     let to_events = events.bind(ZmqFanoutPublish.envelope(Framed::new(JsonCodec)));
    ///     RustStream::new(AppInfo::new("orders", "0.1.0"))
    ///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
    ///             b.include(place).out_reply(to_events)
    ///         })
    ///         .with_broker(events, |b| b)
    /// }
    /// ```
    pub const fn envelope<Env: Envelope>(self, envelope: Env) -> Enveloped<Self, Env> {
        Enveloped {
            policy: self,
            envelope,
        }
    }
}

impl<Role: EndpointRole, Env: Envelope> PublishPolicy<ConnectedZmqFanout<Role, Env>>
    for ZmqFanoutPublish
{
    type Live = ZmqFanoutPublisher<Env>;

    /// On the bind side the publisher's socket attaches here, so it listens once the service has
    /// started; a dialing publisher attaches on its first publish.
    ///
    /// # Errors
    ///
    /// Returns [`PairError`] when the socket of a binding publisher cannot take the endpoint.
    fn pair(
        self,
        connected: &ConnectedZmqFanout<Role, Env>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        connected.paired(connected.envelope.clone())
    }

    /// The destination reaches the binding, because on this pattern it is both frame 0 of every
    /// message on the channel and the prefix a SUB peer subscribes with to receive it.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::PubSub, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }
}

/// The fan-out's policy writing through an envelope of its own, whatever its broker reads.
impl<Role, BrokerEnv, Env> PublishPolicy<ConnectedZmqFanout<Role, BrokerEnv>>
    for Enveloped<ZmqFanoutPublish, Env>
where
    Role: EndpointRole,
    BrokerEnv: Envelope,
    Env: Envelope,
{
    type Live = ZmqFanoutPublisher<Env>;

    /// # Errors
    ///
    /// Returns [`PairError`] when the socket of a binding publisher cannot take the endpoint.
    fn pair(
        self,
        connected: &ConnectedZmqFanout<Role, BrokerEnv>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        connected.paired(self.envelope)
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::PubSub, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }
}

impl<Role: EndpointRole, Env: Envelope> DefaultPublish for ConnectedZmqFanout<Role, Env> {
    type Policy = ZmqFanoutPublish;
}
