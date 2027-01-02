//! [`ZmqQueue`]: the PUSH/PULL pattern, competing consumers served in turn.
//!
//! - [ZmqQueue][queue]: [`ZmqQueue`], connected into [`ConnectedZmqQueue`], with
//!   [`read_ahead`](ZmqQueue::read_ahead) as its one setting beside the endpoint.
//! - [Batches][batches]: [`ZmqSubscriber`], the subscription of both one-way patterns, singly or
//!   in batches.
//! - [Publishing][publishing]: [`ZmqQueuePublish`], offered as [`Publish`] by [`prelude`], and its
//!   live [`ZmqQueuePublisher`].
//! - [Replies][replies]: results and replies through a queue on an endpoint of its own.
//! - [out_retry][out-retry]: retry copies, back into a bound queue or to a place the mount names.
//!
//! [queue]: https://powersemmi.github.io/ruststream-zeromq/latest/components/broker/zmq-queue/
//! [batches]: https://powersemmi.github.io/ruststream-zeromq/latest/components/subscriptions/batches/
//! [publishing]: https://powersemmi.github.io/ruststream-zeromq/latest/components/publishing/
//! [replies]: https://powersemmi.github.io/ruststream-zeromq/latest/components/publishing/replies/
//! [out-retry]: https://powersemmi.github.io/ruststream-zeromq/latest/components/settlement/out-retry/

/// The publish policy of this form, under the name a mount site writes.
pub use self::ZmqQueuePublish as Publish;

/// The imports a routes file on the PUSH/PULL queue writes, in one glob: the framework's prelude,
/// the shared [`ZmqEndpoint`], the broker [`ZmqQueue`], and its publish policy as [`Publish`].
///
/// # Examples
///
/// ```
/// use ruststream_zeromq::queue::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// // The result queue belongs to the message, so the type names it and the clause stays bare.
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "results")]
/// struct Done {
///     id: u64,
/// }
///
/// #[subscriber("jobs", reply)]
/// async fn handle(job: &Job) -> Done {
///     Done { id: job.id }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     // The results travel on a queue of their own: the one the jobs arrive on would hand a
///     // result back to `handle` as its next job.
///     let results = ZmqQueue::new(ZmqEndpoint::connect("tcp://sink:5556")).bindable();
///     let to_results = results.bind(Publish);
///     RustStream::new(AppInfo::new("worker", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
///             b.include(handle).out_reply(to_results)
///         })
///         .with_broker(results, |b| b)
/// }
/// ```
pub mod prelude {
    pub use ruststream::prelude::*;

    pub use crate::endpoint::ZmqEndpoint;

    // `Publish` is the mount-site vocabulary, and it is why this glob belongs in a routes file
    // rather than a handler one: a handler imports the framework prelude alone and bounds its
    // injected publisher with a broker capability trait, so the two names never meet.
    pub use super::{Publish, ZmqQueue};
}

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::sync::Arc;

use futures::Stream;
use omq_tokio::{Message, SocketType};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    AddressedCopies, BatchStream, BatchSubscriber, Broker, BufferedSubscriber, BytesMut,
    ConnectedBroker, DefaultPublish, DescribeServer, FromFramework, NamedCopies, OutgoingMessage,
    PairError, PublishMessageError, PublishOutcome, PublishPolicy, Publisher, ServerSpec,
    Subscribe, Subscriber, Take,
};
use tokio::sync::OnceCell;
use tokio::time::Instant;

#[cfg(feature = "asyncapi")]
use crate::bindings::{self, SocketPair};
#[cfg(not(feature = "testing"))]
use crate::common::Outlet;
use crate::common::{
    Attached, BATCH_MAX_WAIT, DEFAULT_READ_AHEAD, DeliveryReceiver, Lifecycle, OwnListener,
    PEER_WINDOW, PublisherSlot, Receiving, Sender, SharedLifecycle, Unsent, WireSubscriber,
    dials_the_sender, returns_to_subscription, send,
};
use crate::endpoint::{Bind, Connect, Endpoint, EndpointRole, ZmqEndpoint};
use crate::envelope::{self, Envelope, Enveloped, Frames, Opens, Pattern};
use crate::error::ZmqError;
#[cfg(feature = "testing")]
use crate::in_process::Pick;
use crate::message::ZmqMessage;

// A production publisher holds the socket it attached and nothing beside it.
#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<Sender<Outlet>>() == size_of::<Outlet>());

/// The PUSH/PULL queue: each message reaches one of the competing consumers.
///
/// `Role` is the side of the endpoint this process takes, fixed by the endpoint's constructor:
/// [`Bind`] for `ZmqEndpoint::bind`, [`Connect`] for `ZmqEndpoint::connect`. It decides where a
/// retry copy goes. A subscription that binds takes a copy published to its own listener, so a
/// mount site names no destination; one that dials reads from a PUSH peer that takes nothing, so
/// a mount site names where its copies go.
///
/// # Examples
///
/// A worker that binds its queue retries on it. The copy goes back into the queue, whichever
/// worker is free takes it, and the framework's retry-count header caps the deliveries at five:
///
/// ```
/// use std::time::Duration;
///
/// use ruststream_zeromq::queue::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// #[subscriber("jobs")]
/// async fn handle(job: &Job) -> HandlerOutcome {
///     if job.id == 0 {
///         return HandlerOutcome::retry_after(Duration::from_secs(30));
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("worker", "0.1.0")).with_broker(
///         ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
///         |b| {
///             b.include(handle)
///                 .max_attempts(nonzero!(5u32))
///                 .out_retry(Publish)
///         },
///     )
/// }
/// ```
///
/// One of several workers that dial the same ventilator and compete for its jobs. The ventilator
/// takes nothing back, so the retry copies go to a queue the worker binds itself, where the same
/// handler takes them. The copies carry the framework's counter, so the cap holds across both
/// subscriptions:
///
/// ```
/// use std::time::Duration;
///
/// use ruststream_zeromq::queue::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// #[subscriber("jobs")]
/// async fn work(job: &Job) -> HandlerOutcome {
///     if job.id == 0 {
///         return HandlerOutcome::retry_after(Duration::from_secs(30));
///     }
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let retries = ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5560")).bindable();
///     let copies = retries.bind(Publish);
///     RustStream::new(AppInfo::new("worker", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::connect("tcp://ventilator:5555")), |b| {
///             b.include(work)
///                 .max_attempts(nonzero!(5u32))
///                 .out_retry(copies)
///                 .to("jobs")
///         })
///         .with_broker(retries, |b| b.include(work).max_attempts(nonzero!(5u32)))
/// }
/// ```
#[must_use]
pub struct ZmqQueue<Role = Bind, Env = Frames> {
    endpoint: Endpoint,
    read_ahead: NonZeroUsize,
    envelope: Env,
    cell: Arc<OnceCell<SharedLifecycle>>,
    role: PhantomData<fn() -> Role>,
}

impl<Role: EndpointRole> ZmqQueue<Role> {
    /// Records the endpoint. No I/O.
    ///
    /// # Examples
    ///
    /// A worker that listens for the jobs its producers push:
    ///
    /// ```
    /// use ruststream_zeromq::queue::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs")]
    /// async fn work(job: &Job) -> HandlerOutcome {
    ///     tracing::info!(job.id, "working on the job");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("worker", "0.1.0")).with_broker(
    ///         ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
    ///         |b| b.include(work),
    ///     )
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

impl<Role, Env: Envelope> ZmqQueue<Role, Env> {
    /// The layout this queue's subscriptions read and its publishers write, [`Frames`] unless
    /// set. A publish policy may name another for its own publishes.
    ///
    /// # Examples
    ///
    /// A worker takes the jobs a plain PUSH peer sends, one frame each:
    ///
    /// ```
    /// use ruststream_zeromq::envelope::NoOp;
    /// use ruststream_zeromq::queue::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs")]
    /// async fn work(job: &Job) -> HandlerOutcome {
    ///     tracing::info!(job.id, "working on the job");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let jobs = ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")).envelope(NoOp);
    ///     RustStream::new(AppInfo::new("worker", "0.1.0")).with_broker(jobs, |b| b.include(work))
    /// }
    /// ```
    pub fn envelope<Other: Envelope>(self, envelope: Other) -> ZmqQueue<Role, Other> {
        ZmqQueue {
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
    /// # Examples
    ///
    /// A worker whose renders take seconds holds 64 jobs ahead, and the producers wait beyond
    /// that:
    ///
    /// ```
    /// use ruststream_zeromq::queue::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Render {
    ///     scene: String,
    /// }
    ///
    /// #[subscriber("renders")]
    /// async fn render(job: &Render) -> HandlerOutcome {
    ///     tracing::info!(scene = %job.scene, "rendering");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let renders = ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555"))
    ///         .read_ahead(nonzero!(64_usize));
    ///     RustStream::new(AppInfo::new("renderer", "0.1.0")).with_broker(renders, |b| {
    ///         b.include(render)
    ///     })
    /// }
    /// ```
    pub const fn read_ahead(mut self, read_ahead: NonZeroUsize) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    /// A publisher sharing this queue's state; buildable before `connect`.
    #[must_use]
    pub fn publisher(&self) -> ZmqQueuePublisher<Env> {
        ZmqQueuePublisher::new(&self.cell, self.envelope.clone())
    }
}

// Written out rather than derived: `Role` is a type-level tag, and a derive would demand of it
// what is only asked of the fields.
impl<Role, Env: Clone> Clone for ZmqQueue<Role, Env> {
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

impl<Role, Env: Envelope> fmt::Debug for ZmqQueue<Role, Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqQueue")
            .field("endpoint", &self.endpoint)
            .field("envelope", &Env::NAME)
            .finish_non_exhaustive()
    }
}

impl<Role: EndpointRole, Env: Envelope> Broker for ZmqQueue<Role, Env> {
    type Error = ZmqError;
    type Connected = ConnectedZmqQueue<Role, Env>;

    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        self.connect_with(Lifecycle::new).await
    }
}

impl<Role: EndpointRole, Env: Envelope> ZmqQueue<Role, Env> {
    /// The connect transition over the transport `lifecycle` builds: the sockets, or the
    /// in-process transport the test harness connects instead.
    pub(crate) async fn connect_with(
        self,
        lifecycle: fn(Endpoint) -> Lifecycle,
    ) -> Result<ConnectedZmqQueue<Role, Env>, ZmqError> {
        let lifecycle = self
            .cell
            .get_or_try_init(async || {
                self.endpoint.validate()?;
                Ok::<_, ZmqError>(Arc::new(lifecycle(self.endpoint.clone())))
            })
            .await?
            .clone();
        Ok(ConnectedZmqQueue {
            lifecycle,
            read_ahead: self.read_ahead,
            envelope: self.envelope,
            cell: self.cell,
            role: PhantomData,
        })
    }
}

impl<Role: EndpointRole, Env: Envelope> DescribeServer for ZmqQueue<Role, Env> {
    fn describe_server(&self) -> ServerSpec {
        self.endpoint.server_spec::<Env>()
    }
}

/// The connected form of [`ZmqQueue`]; sockets attach per subscription and per publisher.
pub struct ConnectedZmqQueue<Role = Bind, Env = Frames> {
    lifecycle: SharedLifecycle,
    /// How far this subscription reads ahead, from the broker this form was connected from.
    read_ahead: NonZeroUsize,
    envelope: Env,
    cell: Arc<OnceCell<SharedLifecycle>>,
    role: PhantomData<fn() -> Role>,
}

impl<Role, Env> fmt::Debug for ConnectedZmqQueue<Role, Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectedZmqQueue")
            .field("lifecycle", &self.lifecycle)
            .finish_non_exhaustive()
    }
}

impl<Role, Env: Envelope> ConnectedZmqQueue<Role, Env> {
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
    pub fn publisher(&self) -> ZmqQueuePublisher<Env> {
        ZmqQueuePublisher::new(&self.cell, self.envelope.clone())
    }

    /// The publisher a publish policy pairs, writing through `envelope`: one whose side binds
    /// attaches its socket now, rather than on its first publish, so a peer that dials the
    /// endpoint connects before anything is sent. Startup work, once per pairing: the publish
    /// path itself is unchanged.
    async fn paired<Written: Envelope>(
        &self,
        envelope: Written,
    ) -> Result<ZmqQueuePublisher<Written>, PairError> {
        let publisher = ZmqQueuePublisher::new(&self.cell, envelope);
        if self.lifecycle.attaches_on_pairing() {
            publisher
                .attach(&self.lifecycle)
                .await
                .map_err(PairError::new)?;
        }
        Ok(publisher)
    }

    /// Opens a PULL subscription on the endpoint, bound or dialed per the side.
    async fn open(&self, name: &str) -> Result<ZmqSubscriber<Env>, ZmqError> {
        self.lifecycle.ensure_open()?;
        #[cfg(feature = "testing")]
        if let Some(bus) = self.lifecycle.in_process_bus() {
            let held = self.lifecycle.attach_in_process(name).await?;
            let envelope = self.envelope.clone();
            let (rx, registration) = bus.subscribe(name, move |message| {
                envelope::read(&envelope, Pattern::PushPull, message)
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
                    lifecycle.socket(SocketType::Pull, read_ahead),
                    Some(lifecycle.closer()),
                );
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
                    pattern: Pattern::PushPull,
                },
                _held: held,
            },
        ))
    }
}

impl<Role: EndpointRole, Env: Envelope> ConnectedBroker for ConnectedZmqQueue<Role, Env> {
    type Error = ZmqError;
    type Closed = ();

    /// Closes the connection, delivers what the publishers accepted, held or dropped, and returns
    /// once the closing sockets have let their addresses go.
    ///
    /// The delivery has five seconds from the call for all sockets of the broker, and what a peer
    /// has not taken by then is lost and logged. A publisher that reaches a subscription of the
    /// same service is not waited for. A publish waiting for room is refused with
    /// [`ZmqError::NotConnected`] and its message. A queue subscription still open keeps its
    /// address until it is dropped.
    async fn shutdown(self) -> Result<(), Self::Error> {
        self.lifecycle.close();
        self.lifecycle.stopped().await;
        Ok(())
    }
}

impl<Env: Envelope> Subscribe for ConnectedZmqQueue<Bind, Env> {
    type Subscriber = ZmqSubscriber<Env>;

    /// The subscribe name is the address: the subscription binds the endpoint, a PUSH socket of
    /// this service dials that listener, and a publish under the subscription's name reaches it.
    /// The runtime publishes a retry copy there, and nothing has to be written at the mount site.
    ///
    /// This is the whole retry path on `ZeroMQ`. Nothing settles a delivery, so a handler asking
    /// for `retry_after` is served only by the deferred copy the runtime publishes here.
    /// Competing consumers still compete for that copy, so the worker that retries is not
    /// necessarily the one that asked.
    type Copies = AddressedCopies;

    /// Opens the subscription. Dropping it closes its socket, and the next one on the endpoint
    /// binds as soon as that socket has let the address go.
    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.open(name).await
    }
}

impl<Env: Envelope> Subscribe for ConnectedZmqQueue<Connect, Env> {
    type Subscriber = ZmqSubscriber<Env>;

    /// A subscription that dials reads from the PUSH peer at the endpoint, a ventilator that
    /// sends and takes nothing, so a copy published back to it is refused by the handshake. The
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

/// A subscription on one of the one-way patterns - PUSH/PULL or PUB/SUB - yielding
/// [`ZmqMessage`]s singly or in batches.
///
/// A receive on a socket yields one multipart message, so a batch is collected on this side: it
/// closes once it holds the size the mount named, or 20 ms after its first delivery, whichever
/// comes first. The 20 ms is a constant of this crate.
///
/// # Examples
///
/// A handler that takes a slice receives a whole batch, and the mount site caps its size:
///
/// ```
/// use ruststream_zeromq::queue::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// #[subscriber("jobs")]
/// async fn drain(jobs: &[Job]) -> HandlerOutcome {
///     tracing::info!(size = jobs.len(), "working on a batch");
///     HandlerOutcome::ack()
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("worker", "0.1.0")).with_broker(
///         ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
///         |b| b.include(drain.batch(nonzero!(32))),
///     )
/// }
/// ```
pub struct ZmqSubscriber<Env: Envelope = Frames> {
    name: String,
    inner: BufferedSubscriber<WireSubscriber<Opens<Env>>>,
}

impl<Env: Envelope> fmt::Debug for ZmqSubscriber<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqSubscriber")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> ZmqSubscriber<Env> {
    pub(crate) fn from_parts(name: String, rx: DeliveryReceiver<Opens<Env>>) -> Self {
        Self {
            name,
            inner: BufferedSubscriber::new(WireSubscriber { rx }).max_wait(BATCH_MAX_WAIT),
        }
    }
}

impl<Env: Envelope> Subscriber for ZmqSubscriber<Env> {
    type Message = ZmqMessage<Env>;
    type Error = ZmqError;

    fn stream(&mut self) -> impl Stream<Item = Result<ZmqMessage<Env>, ZmqError>> + Send + '_ {
        self.inner.stream()
    }
}

/// The transport has no batches of its own - a receive yields one multipart message - so they are
/// assembled on the client, to the size the registration named. The deadline that closes a partial
/// batch is the crate's own (20 ms); the size is not, it arrives per subscription.
impl<Env: Envelope> BatchSubscriber for ZmqSubscriber<Env> {
    type Batch = Vec<ZmqMessage<Env>>;

    fn batches(
        &mut self,
        size: NonZeroUsize,
    ) -> impl BatchStream<Self::Batch, Error = ZmqError> + Send + '_ {
        self.inner.batches(size)
    }
}

/// Publishes into the queue over a PUSH socket of its own.
///
/// Paired by the runtime on the bind side, the socket listens from the moment the service starts,
/// so a PULL peer that dials the endpoint connects before the first push. A publisher that dials,
/// or one taken from a `publisher()` constructor, attaches on its first publish. Make it once and
/// keep it: publishers made one after another while nobody listens at the dialed address send
/// through one socket and share its queue.
///
/// On an endpoint a subscription of this service bound, the socket dials that subscription, so a
/// publish reaches it and nothing else: one under the subscription's own name (a retry copy, a
/// job the service feeds itself) is sent, and one under any other name returns
/// [`ZmqError::Send`] rather than arriving at the subscription as its next delivery. On an
/// endpoint a subscription of this service dials, the peer there only pushes, so every publish
/// returns [`ZmqError::Send`] naming that subscription.
///
/// A publisher that sends before any subscription of its service binds the endpoint listens on
/// the endpoint itself, for peers to dial. When a subscription of the same broker binds the
/// endpoint later, the publisher gives the endpoint up first, on a fixed port and on port zero
/// alike, and then dials that subscription with the same socket, so a publish never waits on it.
/// Every publisher of the broker paired while the endpoint is free, in any scope, sends through
/// that one listening socket.
///
/// # Examples
///
/// A worker's results leave through a queue on an endpoint of their own, here one a sink binds.
/// The jobs arrive on the socket the `jobs` subscription binds, and that socket takes every
/// message pushed into it: a result published there would come back as the next job, so the
/// worker's own publisher refuses it, and the mount binds the reply to the second broker:
///
/// ```
/// use ruststream_zeromq::queue::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u64,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "results")]
/// struct Done {
///     id: u64,
/// }
///
/// #[subscriber("jobs", reply)]
/// async fn work(job: &Job) -> Done {
///     Done { id: job.id }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let results = ZmqQueue::new(ZmqEndpoint::connect("tcp://sink:5556")).bindable();
///     let to_results = results.bind(Publish);
///     RustStream::new(AppInfo::new("worker", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
///             b.include(work).out_reply(to_results)
///         })
///         .with_broker(results, |b| b)
/// }
/// ```
#[derive(Clone)]
pub struct ZmqQueuePublisher<Env = Frames> {
    cell: Arc<OnceCell<SharedLifecycle>>,
    push: PublisherSlot,
    envelope: Env,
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

/// Attaches a PUSH socket per the endpoint's side, or its in-process counterpart. Runs on the
/// broker's runtime.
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
            false,
        ));
    }
    if let Some(outlet) = lifecycle.outlet_aside() {
        return Ok(Attached::new(Sender::Socket(outlet), None, false, false));
    }
    if let Some(outlet) = lifecycle.listening_outlet() {
        return Ok(Attached::new(Sender::Socket(outlet), None, true, false));
    }
    let socket = lifecycle.socket(SocketType::Push, DEFAULT_READ_AHEAD);
    let attachment = lifecycle.attach_sender(&socket, deadline).await?;
    let dialed = attachment.local;
    let local = dialed
        .as_ref()
        .map(|listener| listener.subscription.clone());
    let listens = attachment.listening.is_some();
    let outlet = lifecycle.outlet(socket, attachment.listening, dialed);
    Ok(Attached::new(Sender::Socket(outlet), local, listens, false))
}

/// Sends `frames`, written through `envelope`, which the in-process transport reads them back
/// with for its log.
// The envelope is read only in process.
#[cfg_attr(
    not(feature = "testing"),
    allow(clippy::unused_async, unused_variables)
)]
async fn send_through<Env: Envelope>(
    lifecycle: &Lifecycle,
    attached: &Attached,
    envelope: &Env,
    name: &str,
    frames: Message,
) -> Result<(), Unsent> {
    match &attached.socket {
        Sender::Socket(outlet) => {
            send(
                &outlet.socket,
                attached.waits(),
                lifecycle.stops(),
                name,
                frames,
            )
            .await
        }
        // The subscription that bound the endpoint takes whatever is pushed into it.
        #[cfg(feature = "testing")]
        Sender::InProcess(bus) => {
            let pick = if attached.local.get().is_some() {
                Pick::All
            } else {
                Pick::Nobody
            };
            bus.send((envelope, Pattern::PushPull), name, frames, None, pick);
            Ok(())
        }
    }
}

impl<Env: Envelope> ZmqQueuePublisher<Env> {
    fn new(cell: &Arc<OnceCell<SharedLifecycle>>, envelope: Env) -> Self {
        Self {
            cell: Arc::clone(cell),
            push: PublisherSlot::default(),
            envelope,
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
        let attaching = install(Arc::clone(lifecycle), Arc::clone(&self.push), deadline);
        #[cfg(feature = "testing")]
        if lifecycle.in_process_bus().is_some() {
            return attaching.await;
        }
        // One task to the end, so a publish given up on the way neither frees the lock early nor
        // leaves a listener no subscription knows of.
        lifecycle.on_runtime(attaching).await
    }
}

impl<Env> fmt::Debug for ZmqQueuePublisher<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqQueuePublisher").finish_non_exhaustive()
    }
}

impl<Env: Envelope> Publisher for ZmqQueuePublisher<Env> {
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
    /// Cancel-safe. The socket takes a message whole or not at all, so a publish dropped while the
    /// peer applies back-pressure sends nothing and leaves the publisher as it was.
    ///
    /// # Errors
    ///
    /// [`ZmqError::NotConnected`] once the broker has shut down, a publish waiting for room
    /// included, with the message. Only a publish that meets its socket already closing comes
    /// back without the message, which was not sent.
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
            let refused = dials_the_sender(msg.name(), subscription, "PUSH", "queue");
            return Err(PublishMessageError::with_message(refused, msg));
        }
        // Attached once and never replaced: a publish reads the socket without a lock.
        let attached = if let Some(attached) = self.push.get() {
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
            self.push.get().expect("the attach installs the socket")
        };
        // Checked per message because the name is per message: a slot names it at the call site
        // and a transform may rewrite it per delivery, while whether a subscription of this
        // service holds the endpoint is deployment configuration read once one has bound. Nothing
        // before the first publish sees both. A socket that dials out or listens carries no name
        // and skips it.
        if let Some(subscription) = attached.local.get().map(String::as_str)
            && subscription != msg.name()
        {
            let refused = returns_to_subscription(msg.name(), subscription);
            return Err(PublishMessageError::with_message(refused, msg));
        }
        // Framed only once every refusal is behind it: the frames take the payload, and a refusal
        // before them hands the message back whole.
        let (name, payload, headers) = msg.into_parts();
        let frames = envelope::write(
            &self.envelope,
            Pattern::PushPull,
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
        let sent = send_through(lifecycle, attached, &self.envelope, name, frames).await;
        if let Some(subscription) = unheard
            && sent.is_ok()
        {
            attached.report_unheard(subscription);
        }
        sent.map_err(|unsent| {
            envelope::hand_back(&self.envelope, Pattern::PushPull, name, headers, unsent)
        })
    }
}

/// The publish policy for [`ZmqQueuePublisher`].
///
/// # Examples
///
/// A handler that splits each order into picks and pushes them to the pickers' queue, bound at the
/// mount site:
///
/// ```
/// use std::error::Error;
///
/// use ruststream_zeromq::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     id: u64,
///     lines: Vec<u64>,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "picks")]
/// struct Pick {
///     order: u64,
///     item: u64,
/// }
///
/// #[subscriber("orders")]
/// async fn split(
///     order: &Order,
///     Out(picks): Out<impl Publisher>,
/// ) -> Result<(), Box<dyn Error + Send + Sync>> {
///     for &item in &order.lines {
///         picks.message(&Pick { order: order.id, item }).publish().await?;
///     }
///     Ok(())
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let pickers = ZmqQueue::new(ZmqEndpoint::connect("tcp://pickers:5556")).bindable();
///     let to_pickers = pickers.bind(ZmqQueuePublish);
///     RustStream::new(AppInfo::new("splitter", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
///             b.include(split).out(DefaultSlot, to_pickers)
///         })
///         .register_broker(pickers)
/// }
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct ZmqQueuePublish;

impl ZmqQueuePublish {
    /// This policy writing through `envelope` rather than through its broker's.
    ///
    /// # Examples
    ///
    /// A worker reads its jobs in the default layout and pushes each result to a sink that reads
    /// bare payloads:
    ///
    /// ```
    /// use ruststream_zeromq::envelope::NoOp;
    /// use ruststream_zeromq::queue::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Job {
    ///     id: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "results")]
    /// struct Done {
    ///     id: u64,
    /// }
    ///
    /// #[subscriber("jobs", reply)]
    /// async fn work(job: &Job) -> Done {
    ///     Done { id: job.id }
    /// }
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let results = ZmqQueue::new(ZmqEndpoint::connect("tcp://sink:5556")).bindable();
    ///     let to_results = results.bind(Publish.envelope(NoOp));
    ///     RustStream::new(AppInfo::new("worker", "0.1.0"))
    ///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
    ///             b.include(work).out_reply(to_results)
    ///         })
    ///         .with_broker(results, |b| b)
    /// }
    /// ```
    pub const fn envelope<Env: Envelope>(self, envelope: Env) -> Enveloped<Self, Env> {
        Enveloped {
            policy: self,
            envelope,
        }
    }
}

impl<Role: EndpointRole, Env: Envelope> PublishPolicy<ConnectedZmqQueue<Role, Env>>
    for ZmqQueuePublish
{
    type Live = ZmqQueuePublisher<Env>;

    /// On the bind side the publisher's socket attaches here, so it listens once the service has
    /// started; a dialing publisher attaches on its first publish.
    ///
    /// # Errors
    ///
    /// Returns [`PairError`] when the socket of a binding publisher cannot take the endpoint.
    fn pair(
        self,
        connected: &ConnectedZmqQueue<Role, Env>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        connected.paired(connected.envelope.clone())
    }

    /// The destination reaches the binding, because on this pattern it is also what frame 0 of
    /// every message on the channel holds.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::PushPull, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }
}

/// The queue's policy writing through an envelope of its own, whatever its broker reads.
impl<Role, BrokerEnv, Env> PublishPolicy<ConnectedZmqQueue<Role, BrokerEnv>>
    for Enveloped<ZmqQueuePublish, Env>
where
    Role: EndpointRole,
    BrokerEnv: Envelope,
    Env: Envelope,
{
    type Live = ZmqQueuePublisher<Env>;

    /// # Errors
    ///
    /// Returns [`PairError`] when the socket of a binding publisher cannot take the endpoint.
    fn pair(
        self,
        connected: &ConnectedZmqQueue<Role, BrokerEnv>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        connected.paired(self.envelope)
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::PushPull, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }
}

impl<Role: EndpointRole, Env: Envelope> DefaultPublish for ConnectedZmqQueue<Role, Env> {
    type Policy = ZmqQueuePublish;
}

#[cfg(test)]
mod tests {
    use ruststream::{HeaderMap, nonzero};

    use super::*;

    /// A PUSH socket with no peer hands the message back, and once the retry window is spent the
    /// refusal hands it on to the caller whole: the destination, the payload and the headers it
    /// was published with.
    #[tokio::test(start_paused = true)]
    // The message a refusal hands back is read where the broker returns it, below the builder.
    #[allow(deprecated)]
    async fn a_publish_no_peer_took_comes_back_whole() {
        let connected = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
            .connect()
            .await
            .expect("connects");
        let mut headers = HeaderMap::new();
        headers.insert("trace", "7");

        let refused = connected
            .publisher()
            .publish(
                OutgoingMessage::produced("jobs", BytesMut::from(&b"{\"id\":7}"[..]))
                    .with_headers(headers.clone()),
                None,
            )
            .await
            .expect_err("no peer ever attaches");

        assert!(
            refused.error().to_string().contains("no connected peer"),
            "{}",
            refused.error()
        );
        let unsent = refused.into_message().expect("the message comes back");
        assert_eq!(unsent.name(), "jobs");
        assert_eq!(*unsent.payload(), b"{\"id\":7}"[..]);
        assert_eq!(unsent.headers(), &headers);
    }

    #[tokio::test]
    async fn clones_sharing_a_lifecycle_keep_their_own_read_ahead() {
        let wide = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"));
        let narrow = wide.clone().read_ahead(nonzero!(4_usize));
        let wide = wide.connect().await.expect("connects");
        let narrow = narrow.connect().await.expect("connects");

        assert!(
            Arc::ptr_eq(&wide.lifecycle, &narrow.lifecycle),
            "one lifecycle"
        );
        assert_eq!(wide.read_ahead, DEFAULT_READ_AHEAD);
        assert_eq!(narrow.read_ahead, nonzero!(4_usize));
    }
}
