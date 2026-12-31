//! [`ZmqRpc`]: the DEALER/ROUTER pattern, request and reply.
//!
//! The responder subscribes on a ROUTER socket: each request arrives with a `reply-to` header
//! addressing the requesting peer, and the publisher routes the answer back through the same
//! ROUTER. The requester is a [`Requester`](ruststream::Requester): one DEALER per request, handed
//! over to a connected responder and matched by the `correlation-id` header.
//!
//! - [ZmqRpc][rpc]: [`ZmqRpc`], connected into [`ConnectedZmqRpc`], on either side of its
//!   endpoint.
//! - [Request-reply][request-reply]: [`Request`] pairs a [`ZmqRequester`](crate::ZmqRequester).
//! - [Responders][responders]: [`ZmqRpcSubscriber`], answered at each request's `reply-to`
//!   address through [`ZmqRpcPublish`], offered as [`Publish`] by [`prelude`].
//!
//! [rpc]: https://powersemmi.github.io/ruststream-zeromq/latest/components/broker/zmq-rpc/
//! [request-reply]: https://powersemmi.github.io/ruststream-zeromq/latest/components/request-reply/
//! [responders]: https://powersemmi.github.io/ruststream-zeromq/latest/components/request-reply/responders/

/// The publish policy of this form, under the name a mount site writes.
///
/// It answers requests: [`ZmqRpcPublisher`] routes replies through the responder's ROUTER. Requests
/// are sent through [`Request`].
pub use self::ZmqRpcPublish as Publish;

/// The request policy of this form, under the name a mount site writes.
pub use crate::requester::ZmqRpcRequest as Request;

/// The imports a routes file on the DEALER/ROUTER exchange writes, in one glob.
///
/// The framework's prelude, the shared [`ZmqEndpoint`], the broker [`ZmqRpc`], its publish
/// policy as [`Publish`], the request policy as [`Request`], and the deprecated `RequestReply`
/// capability.
///
/// # Examples
///
/// ```
/// use ruststream_zeromq::rpc::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Greeting {
///     who: String,
/// }
///
/// // An answer has no destination of its own: the ROUTER addresses it per request. The type
/// // derives `Outgoing` without a name, and the clause's literal is the placeholder a publish
/// // transform replaces with the request's `reply-to` address.
/// #[derive(Serialize, Outgoing)]
/// struct Answer {
///     text: String,
/// }
///
/// #[subscriber("greeter", reply("reply"))]
/// async fn greet(request: &Greeting) -> Answer {
///     Answer {
///         text: format!("hello {}", request.who),
///     }
/// }
///
/// // `ToRequester` answers at the `reply-to` address each request carries, under its
/// // `correlation-id`.
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(
///         ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")),
///         |b| {
///             b.include(greet)
///                 .out_reply(Publish)
///                 .transform(ToRequester)
///                 // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
///                 .out_retry(Publish)
///                 .to("greeter.retry")
///         },
///     )
/// }
/// ```
pub mod prelude {
    pub use ruststream::prelude::*;

    pub use crate::endpoint::ZmqEndpoint;

    // Only this form implements it; keep it out of the queue and fan-out preludes.
    // Deprecated by the core and kept for the services that already call `request()`.
    #[allow(deprecated)]
    pub use ruststream::RequestReply;

    // `Publish` is the mount-site vocabulary, and it is why this glob belongs in a routes file
    // rather than a handler one: a handler imports the framework prelude alone and bounds its
    // injected publisher with a broker capability trait, so the two names never meet.
    pub use super::{Publish, Request, ZmqRpc};
}

use std::collections::hash_map::RandomState;
use std::fmt::{self, Write as _};
use std::future::{Future, ready};
use std::hash::BuildHasher;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use bytes::Bytes;
use futures::Stream;
use futures::lock::Mutex;
#[cfg(feature = "testing")]
use omq_tokio::message::generated_identity;
use omq_tokio::message::is_generated_identity;
use omq_tokio::{Message, Socket, SocketType};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
// Deprecated by the core and kept for the services that already call `request()`.
#[allow(deprecated)]
use ruststream::RequestReply;
use ruststream::{
    Broker, BytesMut, ConnectedBroker, DefaultPublish, DescribeServer, FromFramework,
    IncomingMessage, NamedCopies, NoResponse, OutgoingMessage, PairError, PendingResponse,
    PublishMessageError, PublishOutcome, PublishPolicy, Publisher, ServerSpec, Str, Subscribe,
    Subscriber, Take,
};
use tokio::runtime::Handle;
use tokio::sync::OnceCell;

#[cfg(feature = "asyncapi")]
use crate::bindings::{self, SocketPair};
use crate::common::{
    Closer, DEFAULT_READ_AHEAD, DeliveryReceiver, Lifecycle, NO_RESPONDER, OTHER_SOCKET, Read,
    Receiving, SharedLifecycle, WireSubscriber,
};
use crate::dial::{Departed, Dialing};
use crate::endpoint::{Endpoint, EndpointRole, Side, ZmqEndpoint};
use crate::envelope::{self, Envelope, Enveloped, Frame, Frames, Pattern};
use crate::error::ZmqError;
#[cfg(feature = "testing")]
use crate::in_process::Bus;
use crate::message::{ZmqMessage, ZmqRequest};
use crate::stalled::{self, Stalled};

/// The prefix of reply destinations minted by the responder subscription.
pub(crate) const REPLY_PREFIX: &str = "zmq-reply:";

/// The header a request carries the address of its answer in.
pub(crate) const REPLY_TO_HEADER: &str = "reply-to";

/// The header a request and its answer are matched on.
pub(crate) const CORRELATION_ID_HEADER: &str = "correlation-id";

/// Where a client reads that address, as the specification's runtime expression.
///
/// A reply on this pattern is addressed per request, so the generated document reports the reply
/// channel without an address and points here instead.
#[cfg(feature = "asyncapi")]
pub(crate) const REPLY_ADDRESS_LOCATION: &str = "$message.header#/reply-to";

/// Builds the reply destination addressing one requesting peer of the ROUTER numbered `router`.
///
/// The ROUTER derives `identity` from the peer that sent the request, over a socket and in process
/// alike. A peer that named no identity is numbered by the ROUTER, and two ROUTERs may give out
/// the same number, so its address carries the ROUTER's own number too:
/// `zmq-reply:<number>.<identity>`. A named peer is the same peer on every ROUTER:
/// `zmq-reply:<identity>`. Both parts are hex, so the dot tells the two apart whatever a peer calls
/// itself.
pub(crate) fn reply_address(identity: &[u8], router: u64) -> String {
    let mut address = String::with_capacity(REPLY_PREFIX.len() + 17 + identity.len() * 2);
    address.push_str(REPLY_PREFIX);
    if is_generated_identity(identity) {
        let _ = write!(address, "{router:016x}.");
    }
    hex_encode(&mut address, identity);
    address
}

/// The ROUTER number an address carries, if it carries one, and the identity it addresses. `None`
/// for anything else: an address is data from outside, such as a `reply-to` read from a queue.
fn parse_reply_address(address: &str) -> Option<(Option<u64>, Vec<u8>)> {
    let (router, identity) = match address.split_once('.') {
        Some((router, identity)) => (Some(parse_number(router)?), identity),
        None => (None, address),
    };
    Some((router, hex_decode(identity)?))
}

/// The number of sixteen hexadecimal digits in `text`.
fn parse_number(text: &str) -> Option<u64> {
    if text.len() != 16 {
        return None;
    }
    text.bytes().try_fold(0, |number, byte| {
        Some(number << 4 | u64::from(hex_digit(byte)?))
    })
}

/// The value of a hexadecimal digit, in either case.
fn hex_digit(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|value| u8::try_from(value).ok())
}

/// A number no earlier call is likely to have answered, from the keys the standard library seeds
/// its hash maps with.
pub(crate) fn random_number() -> u64 {
    RandomState::new().hash_one(0_u8)
}

/// Mints the correlation id a request carries when the caller supplied none: a random number of
/// the process, then a counter.
pub(crate) fn new_correlation_id() -> String {
    static PROCESS: LazyLock<u64> = LazyLock::new(random_number);
    format!("req-{:016x}-{:016x}", *PROCESS, next_sequence())
}

fn hex_encode(out: &mut String, bytes: &[u8]) {
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
}

/// The bytes of a non-empty run of hexadecimal pairs.
fn hex_decode(text: &str) -> Option<Vec<u8>> {
    let digits = text.as_bytes();
    if digits.is_empty() || !digits.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(digits.len() / 2);
    for &[high, low] in digits.as_chunks::<2>().0 {
        bytes.push(hex_digit(high)? << 4 | hex_digit(low)?);
    }
    Some(bytes)
}

/// The DEALER/ROUTER request-reply pattern.
///
/// The endpoint may take either side, and the pattern answers the same on both: a copy of a
/// request has no address of its own, so every responder registration names where its retry
/// copies go.
///
/// # Examples
///
/// A queue worker that asks a model service for a score before it finishes each job:
///
/// ```
/// use std::time::Duration;
///
/// use ruststream::runtime::RequestError;
/// use ruststream_zeromq::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "score", response = Score)]
/// struct Job {
///     id: u64,
/// }
///
/// #[derive(Deserialize)]
/// struct Score {
///     value: f64,
/// }
///
/// #[subscriber("jobs")]
/// async fn rate(job: &Job, Out(model): Out<impl Requester>) -> HandlerOutcome {
///     match model.message(job).request().response().await {
///         Ok(score) => {
///             tracing::info!(job.id, score = score.value, "scored");
///             HandlerOutcome::ack()
///         }
///         // The response is not a score, and another request brings the same one.
///         Err(error @ RequestError::Decode(_)) => {
///             tracing::error!(job.id, %error, "the score dropped");
///             HandlerOutcome::drop()
///         }
///         Err(error) => {
///             tracing::warn!(job.id, %error, "no score, asking again later");
///             HandlerOutcome::retry_after(Duration::from_secs(5))
///         }
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let model = ZmqRpc::new(ZmqEndpoint::connect("tcp://model:5557")).bindable();
///     let ask = model.bind(ZmqRpcRequest::default());
///     RustStream::new(AppInfo::new("scorer", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
///             b.include(rate)
///                 .max_attempts(nonzero!(3u32))
///                 .out(DefaultSlot, ask)
///         })
///         .register_broker(model)
/// }
/// ```
#[derive(Clone)]
#[must_use]
pub struct ZmqRpc<Env = Frames> {
    endpoint: Endpoint,
    read_ahead: NonZeroUsize,
    envelope: Env,
    cell: Arc<OnceCell<RpcShared>>,
}

impl<Env: Envelope> fmt::Debug for ZmqRpc<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqRpc")
            .field("endpoint", &self.endpoint)
            .field("envelope", &Env::NAME)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(crate) struct RpcShared {
    lifecycle: SharedLifecycle,
    /// What replies route through; set when a subscription attaches.
    router_tx: Arc<OnceCell<ReplyRoute>>,
}

/// What a reply routes through: the send halves of the responders' ROUTERs, or, in process, the
/// transport that routes by the same identities.
///
/// Without the `testing` feature it is the send halves themselves: one variant, no tag, no branch.
#[derive(Clone)]
enum ReplyRoute {
    /// In the order they attached: one on an endpoint this broker binds, one per subscription on
    /// an endpoint it dials.
    Router(Arc<Mutex<Vec<Router>>>),
    #[cfg(feature = "testing")]
    InProcess(Arc<Bus>),
}

#[cfg(not(feature = "testing"))]
const _: () = assert!(size_of::<ReplyRoute>() == size_of::<Arc<Mutex<Vec<Router>>>>());

/// A ROUTER replies go through, with the number the addresses of its anonymous peers carry.
///
/// It outlives its subscription only while no other responder is open, so a handler still running
/// when the last one closes answers through it, until another opens. A closed one left beside an
/// open one would go on being handed requests nobody reads.
pub(crate) struct Router {
    pub(crate) socket: Socket,
    pub(crate) number: u64,
    /// Its requesters that do not read their answers. Another ROUTER gives the same identities to
    /// other peers, so each keeps its own.
    pub(crate) stalled: Arc<Stalled>,
    /// Zero while the subscription that reads the ROUTER is open, then its place in the order in
    /// which the subscriptions closed.
    pub(crate) closed: Arc<AtomicU64>,
    /// On an endpoint this broker dials, whether an ended connection is still listed.
    pub(crate) departed: Option<Departed>,
    /// On an endpoint this broker dials, what dials it again once the requester has gone.
    pub(crate) _redialing: Option<Dialing>,
}

/// Closes the ROUTERs no answer may take any more: every closed one while a responder is open,
/// and otherwise all but the one that closed last. The broker tracks each close before the caller
/// lets the list go, so a shutdown finds a ROUTER in the list or waits for its close.
fn let_go_closed(routers: &mut Vec<Router>, closer: &Closer) {
    // A subscription may close while this looks, so the marks are read until two reads agree: a
    // mark is written once, and a decision over a mix of two moments could let go of them all.
    let read = |routers: &[Router]| {
        let marks = routers
            .iter()
            .map(|router| router.closed.load(Ordering::Acquire));
        marks.collect::<Vec<_>>()
    };
    let mut marks = read(routers);
    loop {
        let again = read(routers);
        if again == marks {
            break;
        }
        marks = again;
    }
    // Zero, the mark of an open one, while there is one.
    let kept = if marks.contains(&0) {
        0
    } else {
        marks.iter().copied().max().unwrap_or_default()
    };
    let mut marks = marks.into_iter();
    let useless = |_: &mut Router| marks.next().is_some_and(|at| at != 0 && at != kept);
    for router in routers.extract_if(.., useless) {
        closer.close(router.socket);
    }
}

/// Closes every ROUTER whose subscription has closed, the one kept for late answers included.
fn close_closed(routers: &mut Vec<Router>, closer: &Closer) {
    let gone = |router: &mut Router| router.closed.load(Ordering::Acquire) != 0;
    for router in routers.extract_if(.., gone) {
        closer.close(router.socket);
    }
}

/// Held by a responder's subscription. Dropping it, when the subscription is dropped, marks its
/// ROUTER closed and lets go of what that leaves without a use.
struct Open {
    routers: Arc<Mutex<Vec<Router>>>,
    closed: Arc<AtomicU64>,
    closer: Closer,
    /// The broker's runtime: a subscription may be dropped where there is none.
    runtime: Handle,
}

impl Drop for Open {
    fn drop(&mut self) {
        // From one, since zero says open.
        self.closed.store(next_sequence() + 1, Ordering::Release);
        let routers = Arc::clone(&self.routers);
        let closer = self.closer.clone();
        // The answers hold this lock across an await, so a drop cannot take it. On a runtime
        // that has ended there is nothing left to deliver through.
        self.runtime
            .spawn(async move { let_go_closed(&mut *routers.lock().await, &closer) });
    }
}

impl fmt::Debug for RpcShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcShared").finish_non_exhaustive()
    }
}

impl ZmqRpc {
    /// Records the endpoint, on either side. No I/O.
    ///
    /// # Examples
    ///
    /// A model service that answers each score request at the peer that sent it:
    ///
    /// ```
    /// use ruststream_zeromq::rpc::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Features {
    ///     values: Vec<f64>,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Score {
    ///     value: f64,
    /// }
    ///
    /// #[subscriber("score", reply("reply"))]
    /// async fn score(request: &Features) -> Score {
    ///     Score {
    ///         value: request.values.iter().sum(),
    ///     }
    /// }
    ///
    /// // `ToRequester` answers at the `reply-to` address each request carries, under its
    /// // `correlation-id`.
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("model", "0.1.0")).with_broker(
    ///         ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")),
    ///         |b| {
    ///             b.include(score)
    ///                 .out_reply(Publish)
    ///                 .transform(ToRequester)
    ///                 // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
    ///                 .out_retry(Publish)
    ///                 .to("score.retry")
    ///         },
    ///     )
    /// }
    /// ```
    pub fn new<Role: EndpointRole>(endpoint: ZmqEndpoint<Role>) -> Self {
        Self {
            endpoint: endpoint.into_inner(),
            read_ahead: DEFAULT_READ_AHEAD,
            envelope: Frames,
            cell: Arc::new(OnceCell::new()),
        }
    }
}

impl<Env: Envelope> ZmqRpc<Env> {
    /// The layout this exchange's requests and answers travel in, [`Frames`] unless set. A
    /// publish policy may name another for the answers it writes.
    ///
    /// # Examples
    ///
    /// A responder answers plain DEALER peers that send each request as one frame and read the
    /// answer the same way:
    ///
    /// ```
    /// use ruststream_zeromq::envelope::NoOp;
    /// use ruststream_zeromq::rpc::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Greeting {
    ///     who: String,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Answer {
    ///     text: String,
    /// }
    ///
    /// #[subscriber("greeter", reply("reply"))]
    /// async fn greet(request: &Greeting) -> Answer {
    ///     Answer {
    ///         text: format!("hello {}", request.who),
    ///     }
    /// }
    ///
    /// // `ToRequester` answers at the `reply-to` address the ROUTER gives each request.
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let greeter = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).envelope(NoOp);
    ///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(greeter, |b| {
    ///         b.include(greet)
    ///             .out_reply(Publish)
    ///             .transform(ToRequester)
    ///             // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
    ///             .out_retry(Publish)
    ///             .to("greeter.retry")
    ///     })
    /// }
    /// ```
    pub fn envelope<Other: Envelope>(self, envelope: Other) -> ZmqRpc<Other> {
        ZmqRpc {
            endpoint: self.endpoint,
            read_ahead: self.read_ahead,
            envelope,
            cell: self.cell,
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
    /// A responder whose answers take a database round trip holds 64 requests ahead, and the
    /// requesters wait beyond that:
    ///
    /// ```
    /// use ruststream_zeromq::rpc::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Lookup {
    ///     customer: u64,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Customer {
    ///     name: String,
    /// }
    ///
    /// #[subscriber("customers", reply("reply"))]
    /// async fn lookup(request: &Lookup) -> Customer {
    ///     Customer {
    ///         name: format!("customer {}", request.customer),
    ///     }
    /// }
    ///
    /// // `ToRequester` answers at the `reply-to` address each request carries, under its
    /// // `correlation-id`.
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     let requests = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557"))
    ///         .read_ahead(nonzero!(64_usize));
    ///     RustStream::new(AppInfo::new("customers", "0.1.0")).with_broker(requests, |b| {
    ///         b.include(lookup)
    ///             .out_reply(Publish)
    ///             .transform(ToRequester)
    ///             // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
    ///             .out_retry(Publish)
    ///             .to("customers.retry")
    ///     })
    /// }
    /// ```
    pub const fn read_ahead(mut self, read_ahead: NonZeroUsize) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    /// A publisher sharing this pattern's state; buildable before `connect`.
    #[must_use]
    pub fn publisher(&self) -> ZmqRpcPublisher<Env> {
        ZmqRpcPublisher::new(&self.cell, self.envelope.clone())
    }
}

impl<Env: Envelope> Broker for ZmqRpc<Env> {
    type Error = ZmqError;
    type Connected = ConnectedZmqRpc<Env>;

    async fn connect(self) -> Result<Self::Connected, Self::Error> {
        self.connect_with(Lifecycle::new).await
    }
}

impl<Env: Envelope> ZmqRpc<Env> {
    /// The connect transition over the transport `lifecycle` builds: the sockets, or the
    /// in-process transport the test harness connects instead.
    pub(crate) async fn connect_with(
        self,
        lifecycle: fn(Endpoint) -> Lifecycle,
    ) -> Result<ConnectedZmqRpc<Env>, ZmqError> {
        let shared = self
            .cell
            .get_or_try_init(async || {
                self.endpoint.validate()?;
                Ok::<_, ZmqError>(RpcShared {
                    lifecycle: Arc::new(lifecycle(self.endpoint.clone())),
                    router_tx: Arc::new(OnceCell::new()),
                })
            })
            .await?
            .clone();
        Ok(ConnectedZmqRpc {
            shared,
            read_ahead: self.read_ahead,
            envelope: self.envelope,
            cell: self.cell,
        })
    }
}

impl<Env: Envelope> DescribeServer for ZmqRpc<Env> {
    fn describe_server(&self) -> ServerSpec {
        self.endpoint.server_spec::<Env>()
    }
}

/// The connected form of [`ZmqRpc`].
pub struct ConnectedZmqRpc<Env = Frames> {
    shared: RpcShared,
    /// How far this subscription reads ahead, from the broker this form was connected from.
    read_ahead: NonZeroUsize,
    envelope: Env,
    cell: Arc<OnceCell<RpcShared>>,
}

impl<Env> fmt::Debug for ConnectedZmqRpc<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectedZmqRpc")
            .field("shared", &self.shared)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> ConnectedZmqRpc<Env> {
    #[cfg(feature = "testing")]
    pub(crate) fn lifecycle(&self) -> &Lifecycle {
        &self.shared.lifecycle
    }

    #[cfg(feature = "testing")]
    pub(crate) const fn envelope(&self) -> &Env {
        &self.envelope
    }

    /// The address the responder resolved by binding (useful with an ephemeral
    /// `tcp://...:0` endpoint); `None` until a subscription has bound.
    #[must_use]
    pub fn bound_address(&self) -> Option<String> {
        self.shared.lifecycle.bound_address()
    }

    /// A publisher writing through `envelope` rather than through the broker's own.
    pub(crate) fn publisher_through<Other>(&self, envelope: Other) -> ZmqRpcPublisher<Other> {
        ZmqRpcPublisher::new(&self.cell, envelope)
    }

    /// A publisher from the connected form.
    #[must_use]
    pub fn publisher(&self) -> ZmqRpcPublisher<Env> {
        ZmqRpcPublisher::new(&self.cell, self.envelope.clone())
    }
}

impl<Env: Envelope> ConnectedBroker for ConnectedZmqRpc<Env> {
    type Error = ZmqError;
    type Closed = ();

    /// Closes the connection and every responder ROUTER, whether or not its subscription is still
    /// open, and returns once the addresses are free. Answers the ROUTERs took are delivered first.
    /// Requesters that do not read them hold the call for five seconds at most in all, and what
    /// they have not taken by then is lost. An answer still waiting for room is refused.
    async fn shutdown(self) -> Result<(), Self::Error> {
        let lifecycle = &self.shared.lifecycle;
        lifecycle.close();
        if let Some(route) = self.shared.router_tx.get() {
            #[cfg(feature = "testing")]
            let ReplyRoute::Router(routers) = route else {
                return Ok(());
            };
            #[cfg(not(feature = "testing"))]
            let ReplyRoute::Router(routers) = route;
            // Each closes in a task of its own, so all of them share the one wait below.
            for router in routers.lock().await.drain(..) {
                lifecycle.close_socket(router.socket);
            }
        }
        lifecycle.stopped().await;
        Ok(())
    }
}

/// A responder subscription on the ROUTER socket, yielding one [`ZmqRequest`] at a time.
///
/// It is the one subscriber of this crate that is no
/// [`BatchSubscriber`](ruststream::BatchSubscriber), so `.batch(..)` on a `ZmqRpc` registration
/// does not compile - deliberately. A responder exists to answer, and the address it answers at
/// travels per request in the `reply-to` header the ROUTER stamps on it; a batch carries one
/// publish context for the whole batch, so a batch's answers could not be addressed to the peers
/// that asked. Keeping the capability off the type turns that into a compile error instead of a
/// run of misrouted replies. Batch the one-way patterns ([`ZmqQueue`](crate::ZmqQueue),
/// [`ZmqFanout`](crate::ZmqFanout)) instead, and answer requests one at a time.
pub struct ZmqRpcSubscriber<Env: Envelope = Frames> {
    name: String,
    inner: WireSubscriber<Requests<Env>>,
}

impl<Env: Envelope> fmt::Debug for ZmqRpcSubscriber<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqRpcSubscriber")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> Subscriber for ZmqRpcSubscriber<Env> {
    type Message = ZmqRequest<Env>;
    type Error = ZmqError;

    fn stream(&mut self) -> impl Stream<Item = Result<ZmqRequest<Env>, ZmqError>> + Send + '_ {
        self.inner.stream()
    }
}

impl<Env: Envelope> Subscribe for ConnectedZmqRpc<Env> {
    type Subscriber = ZmqRpcSubscriber<Env>;

    /// A copy of a request has no address of its own, so the mount site names where one goes.
    ///
    /// The name a responder subscribes under is not a publish destination on this pattern:
    /// [`ZmqRpcPublisher`] routes to the peer identity a request carried and refuses a plain
    /// name, so it carries no retry copy and no dead letter. A registration that binds
    /// `.out_retry(..)` over a responder therefore says where the copies go, with `.to("name")`
    /// or with a transform that names one per delivery, and one that says neither is refused
    /// before the subscription opens. A responder that retries sends its copies to a queue of
    /// its service, `.out_retry(token).to("name")` with the token of a bound
    /// [`ZmqQueue`](crate::ZmqQueue), and the handler on that queue answers through a token of
    /// this broker. A responder that does not retry leaves the request unanswered, and the
    /// requester asks again once its time runs out.
    type Copies = NamedCopies;

    /// Opens a responder. One at a time holds a bound endpoint; on a dialed one several are open
    /// at once, each with a ROUTER of its own.
    ///
    /// A responder dropped beside an open one takes its ROUTER with it. The last one to close
    /// keeps it, so handlers still running answer through it, until the next responder opens.
    /// Either way the answers a ROUTER took are delivered within five seconds or lost, and a
    /// later answer for one of its requests is refused. On a bound endpoint this call waits for
    /// that close and only then binds; on a dialed one it does not wait.
    ///
    /// A request a peer hands to a closed ROUTER is lost, and its requester learns of it by its
    /// timeout. On a dialed endpoint that is every request the peer gives the kept ROUTER in its
    /// turn until the next responder opens. A closing ROUTER takes them while it still delivers
    /// its answers, and a peer that has stopped reading goes on giving them to it until it reads
    /// again, past those five seconds.
    async fn subscribe(&self, name: &str) -> Result<Self::Subscriber, Self::Error> {
        self.shared.lifecycle.ensure_open()?;
        #[cfg(feature = "testing")]
        if let Some(bus) = self.shared.lifecycle.in_process_bus() {
            let held = self.shared.lifecycle.attach_in_process(name).await?;
            let envelope = self.envelope.clone();
            let number = random_number();
            let (rx, registration) = bus.subscribe(name, move |message| {
                read_request(&envelope, number, message)
            });
            bus.answer_through(number, &registration);
            let _ = self
                .shared
                .router_tx
                .set(ReplyRoute::InProcess(Arc::clone(bus)));
            return Ok(ZmqRpcSubscriber {
                name: name.to_owned(),
                inner: WireSubscriber {
                    rx: DeliveryReceiver::InProcess {
                        rx,
                        registration,
                        _held: held,
                    },
                },
            });
        }
        let lifecycle = Arc::clone(&self.shared.lifecycle);
        let router_tx = Arc::clone(&self.shared.router_tx);
        let subscription = name.to_owned();
        let read_ahead = self.read_ahead;
        let number = random_number();
        let (socket, open, held) = self
            .shared
            .lifecycle
            .on_runtime(async move {
                let socket = Receiving::new(lifecycle.socket(SocketType::Router, read_ahead), None);
                // Replies route through the ROUTER that read the request.
                let route = router_tx
                    .get_or_init(async || ReplyRoute::Router(Arc::default()))
                    .await;
                // A socket subscription never opens on a broker connected in process.
                #[cfg(feature = "testing")]
                let ReplyRoute::Router(routers) = route else {
                    return Err(ZmqError::NotConnected);
                };
                #[cfg(not(feature = "testing"))]
                let ReplyRoute::Router(routers) = route;
                // On a bound endpoint the closed ROUTER that stayed for late answers goes before
                // the bind. Every ROUTER here is closed by then: a dropped subscription gives up
                // its socket, then the mark in its reader, and the endpoint last, so a free
                // endpoint leaves no open one.
                let closer = lifecycle.closer();
                let release = async || close_closed(&mut *routers.lock().await, &closer);
                let mut held = lifecycle
                    .attach_receiver(&socket, &subscription, release)
                    .await?;
                // Under the lock a shutdown empties the list with, after it has marked the broker
                // closed: either it finds this ROUTER, or this task finds the broker closed. The
                // second happens to a subscribe whose caller gave up on it.
                let mut list = routers.lock().await;
                if lifecycle.ensure_open().is_err() {
                    lifecycle.close_socket(Socket::clone(&socket));
                    return Err(ZmqError::NotConnected);
                }
                // Made here and handed out with the socket, so a result nobody takes counts as
                // closed.
                let open = Open {
                    routers: Arc::clone(routers),
                    closed: Arc::default(),
                    closer: closer.clone(),
                    runtime: lifecycle.runtime().clone(),
                };
                list.push(Router {
                    socket: Socket::clone(&socket),
                    number,
                    stalled: Arc::default(),
                    closed: Arc::clone(&open.closed),
                    departed: (lifecycle.endpoint.side() == Side::Connect)
                        .then(|| Departed::watch(Socket::clone(&socket))),
                    _redialing: held.take_redialing(),
                });
                // On a dialed endpoint the closed ROUTER is still here. No address waits for its
                // close, so neither does this call.
                let_go_closed(&mut list, &closer);
                drop(list);
                // In the order a subscription drops them: the mark before the endpoint.
                Ok((socket, open, held))
            })
            .await?;
        Ok(ZmqRpcSubscriber {
            name: name.to_owned(),
            inner: WireSubscriber {
                rx: DeliveryReceiver::Socket {
                    socket,
                    reader: Requests {
                        envelope: self.envelope.clone(),
                        router: number,
                        _open: open,
                    },
                    _held: held,
                },
            },
        })
    }
}

/// The reader of a responder's ROUTER: each message is a request behind its peer's identity.
pub(crate) struct Requests<Env> {
    envelope: Env,
    /// The number of the ROUTER read here.
    router: u64,
    /// Says to [`Router::closed`] when this subscription closes.
    _open: Open,
}

impl<Env: Envelope> Read for Requests<Env> {
    type Item = ZmqRequest<Env>;

    fn read(&self, frames: Message) -> Option<Result<ZmqRequest<Env>, ZmqError>> {
        read_request(&self.envelope, self.router, frames)
    }
}

/// A request as the ROUTER's driver reads it: the identity frame the ROUTER put in front becomes
/// the `reply-to` address the answer goes to, and the rest is the documented layout. A message
/// with no identity frame is skipped.
pub(crate) fn read_request<Env: Envelope>(
    envelope: &Env,
    router: u64,
    mut frames: Message,
) -> Option<Result<ZmqRequest<Env>, ZmqError>> {
    let identity = Frame::from(frames.pop_front_payload()?);
    if frames.is_empty() {
        return Some(Err(ZmqError::Wire(
            "a request needs a frame behind the peer identity".into(),
        )));
    }
    Some(
        envelope::read(envelope, Pattern::DealerRouter, frames)
            .map(|message| ZmqRequest::new(message, identity, router)),
    )
}

/// Publishes replies back through the responder's ROUTER.
///
/// A reply goes to the peer whose request it answers. The ROUTER stamps a `reply-to` header on each
/// request, and the [`ToRequester`](ruststream::runtime::ToRequester) transform sets the answer's
/// destination to that address, under the request's `correlation-id`. The answer type therefore
/// declares no destination of its own, and the name in the `reply("..")` clause is the fallback:
/// what the generated document reports, and where a delivery the transform left alone is answered.
/// The address travels from the request's own buffer:
/// [`HeaderMap::get_shared`](ruststream::HeaderMap::get_shared) hands the header over as a counted
/// handle and [`Str`] checks it is text, so answering costs a reference count rather than a copy.
/// An answer whose requester has gone is refused with [`ZmqError::Send`], naming the reply address:
/// the ROUTER holds no peer under that identity.
///
/// A requester that named no identity, as this crate's own does, is addressed by the number the
/// ROUTER gave it, so its address also carries a number of that ROUTER, and the answer goes through
/// that ROUTER. The ROUTER of a closed responder answers late only while no other responder of the
/// broker is open: the last one to close keeps it until another opens, and one that closes beside an
/// open responder takes it along, so that no request is handed to a socket nobody reads. Without
/// that ROUTER, after a restart and in another replica the answer is refused with
/// [`ZmqError::Send`] and comes back with the error. A requester that named its connection is
/// addressed by its name, on any ROUTER it has connected to.
///
/// A service sends requests through [`ZmqRpcRequest`](crate::ZmqRpcRequest). This publisher also
/// carries the deprecated [`RequestReply`]: a request goes out over a DEALER socket of its own and
/// returns the answer matched by the `correlation-id` header. A correlation id set on the request
/// is kept, so an upper layer can match on its own identifier, and no answer within the timeout
/// returns [`ZmqError::RequestTimeout`].
///
/// # Examples
///
/// A greeter that answers each request at the peer that sent it, and asks itself once it has
/// started:
///
/// ```
/// use std::io;
///
/// use ruststream_zeromq::rpc::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, Serialize, Outgoing)]
/// #[outgoing(name = "greeter", response = Answer)]
/// struct Greeting {
///     who: String,
/// }
///
/// // No destination of its own: the ROUTER addresses each answer per request.
/// #[derive(Deserialize, Serialize, Outgoing)]
/// struct Answer {
///     text: String,
/// }
///
/// // The literal destination is the fallback the transform replaces per delivery.
/// #[subscriber("greeter", reply("reply"))]
/// async fn greet(request: &Greeting) -> Answer {
///     Answer {
///         text: format!("hello {}", request.who),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     // Port zero binds an ephemeral port; the requester dials whatever it resolved to.
///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(
///         ZmqRpc::new(ZmqEndpoint::bind("tcp://127.0.0.1:0")),
///         |b| {
///             b.after_startup(Request::default(), async move |greeter| -> io::Result<()> {
///                 let answer = greeter
///                     .message(&Greeting {
///                         who: "world".to_owned(),
///                     })
///                     .request()
///                     .response()
///                     .await
///                     .map_err(io::Error::other)?;
///                 tracing::info!(text = %answer.text, "reply");
///                 Ok(())
///             })
///             // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
///             .include(greet)
///             .out_reply(Publish)
///             .transform(ToRequester)
///             .out_retry(Publish)
///             .to("greeter.retry")
///         },
///     )
/// }
/// ```
#[derive(Clone)]
pub struct ZmqRpcPublisher<Env = Frames> {
    cell: Arc<OnceCell<RpcShared>>,
    envelope: Env,
}

impl<Env> fmt::Debug for ZmqRpcPublisher<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqRpcPublisher").finish_non_exhaustive()
    }
}

impl<Env> ZmqRpcPublisher<Env> {
    fn new(cell: &Arc<OnceCell<RpcShared>>, envelope: Env) -> Self {
        Self {
            cell: Arc::clone(cell),
            envelope,
        }
    }

    /// The lifecycle of the connected broker, or the refusal of one that is not.
    pub(crate) fn lifecycle(&self) -> Result<&Lifecycle, ZmqError> {
        Ok(&self.shared()?.lifecycle)
    }

    pub(crate) const fn envelope(&self) -> &Env {
        &self.envelope
    }

    fn shared(&self) -> Result<&RpcShared, ZmqError> {
        let shared = self.cell.get().ok_or(ZmqError::NotConnected)?;
        shared.lifecycle.ensure_open()?;
        Ok(shared)
    }
}

impl<Env: Envelope> Publisher for ZmqRpcPublisher<Env> {
    /// A frame owns its bytes: the payload becomes the message's third frame and the ROUTER
    /// keeps it until the send completes.
    type Payload = Take;

    type Error = ZmqError;

    /// ZMTP carries no per-message setting: a send takes the frames and nothing else, so there is
    /// nothing for a call site to adjust. Which peer a reply reaches is a destination, not a
    /// setting, and a naming publish transform supplies it. The
    /// [Publishing](https://powersemmi.github.io/ruststream-zeromq/latest/components/publishing/)
    /// page shows what a publish carries.
    type Options = ();

    /// # Errors
    ///
    /// Returns [`ZmqError::Send`] when the requester has gone, when it does not read its
    /// answers, or when its address is that of another responder socket. An answer to a full
    /// queue waits up to five seconds for room. A requester whose queue had none for that long is
    /// marked, and until it has room again further answers to it fail at once. An answer to a
    /// requester that does not read comes back with the error, and so does one whose ROUTER has
    /// closed or closes while it waits; one whose requester has gone does not.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe. The ROUTER takes an answer whole or not at all, so a publish dropped while
    /// it waits for room sends nothing, and the requester waits out its timeout.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        _options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, ZmqError, Take> {
        let shared = match self.shared() {
            Ok(shared) => shared,
            Err(refused) => return Err(PublishMessageError::with_message(refused, msg)),
        };
        let Some(identity_hex) = msg.name().strip_prefix(REPLY_PREFIX) else {
            let refused = ZmqError::Send {
                name: msg.name().to_owned(),
                reason: format!(
                    "the rpc publisher routes '{REPLY_PREFIX}...' replies; use request() for outbound requests"
                ),
            };
            return Err(PublishMessageError::with_message(refused, msg));
        };
        let Some((asked, identity)) = parse_reply_address(identity_hex) else {
            let refused = ZmqError::Send {
                name: msg.name().to_owned(),
                reason: "malformed reply address".to_owned(),
            };
            return Err(PublishMessageError::with_message(refused, msg));
        };
        // An anonymous peer is named only by its ROUTER's number: without one, the address could
        // be anyone's.
        if asked.is_none() && is_generated_identity(&identity) {
            let refused = ZmqError::Send {
                name: msg.name().to_owned(),
                reason: OTHER_SOCKET.to_owned(),
            };
            return Err(PublishMessageError::with_message(refused, msg));
        }
        let Some(router) = shared.router_tx.get() else {
            let refused = ZmqError::Send {
                name: msg.name().to_owned(),
                reason: NO_RESPONDER.to_owned(),
            };
            return Err(PublishMessageError::with_message(refused, msg));
        };

        // Frame 0 of a reply is the literal "reply". The ROUTER identity frame pushed in front of
        // it is what addresses the requester, so the name position carries nothing to route on.
        let (name, payload, headers) = msg.into_parts();
        let message = envelope::write(
            &self.envelope,
            Pattern::DealerRouter,
            name,
            Some(Bytes::from(identity)),
            ("reply", &headers, payload.freeze()),
        )?;
        let sent = match router {
            // The ROUTER keeps a queue per requester; a full one is waited on outside the lock,
            // for a limited time.
            ReplyRoute::Router(routers) => {
                stalled::answer(routers.lock().await, asked, name, message).await
            }
            #[cfg(feature = "testing")]
            ReplyRoute::InProcess(bus) => bus.reply(&self.envelope, asked, name, message),
        };
        sent.map_err(|mut unsent| {
            // The identity frame addresses the peer and is no part of the envelope.
            if let Some(frames) = &mut unsent.frames {
                frames.pop_front_payload();
            }
            envelope::hand_back(&self.envelope, Pattern::DealerRouter, name, headers, unsent)
        })
    }
}

// The deprecated capability stays for the services that already call `request()`.
#[allow(deprecated)]
impl<Env: Envelope> RequestReply for ZmqRpcPublisher<Env> {
    type Reply = ZmqMessage<Env>;

    /// The request waits for its peer within `timeout`, so a responder that comes up in that time
    /// takes it. The end of the call, by `timeout` or by a dropped future, withdraws a request no
    /// peer has taken: it never runs. Once the request is on the wire the responder's handler may
    /// run, and an answer that comes after the end of the call reaches no one. A request sent
    /// again can therefore run twice.
    ///
    /// A shutdown of the broker ends the call at once with [`ZmqError::NotConnected`].
    ///
    /// The lookup of a peer's name is inside `timeout` too: a name nobody knows yet is looked up
    /// again until the time is out, and nothing is sent. A lookup the system resolver is still
    /// making when the call ends cannot be interrupted: it runs out on one of the client's
    /// resolver threads, four per process, and its answer is dropped.
    ///
    /// # Cancel safety
    ///
    /// Cancel-safe in that nothing outlives it: dropping the future closes the DEALER this request
    /// was issued on. Bound a request with `timeout` rather than by cancelling, so the call ends
    /// with [`ZmqError::RequestTimeout`].
    async fn request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        timeout: Duration,
    ) -> Result<Self::Reply, Self::Error> {
        let pending = self.start_request(msg, timeout).await?;
        pending.wait().await.map_err(|unanswered| match unanswered {
            NoResponse::Failed(error) => error,
            _ => ZmqError::RequestTimeout,
        })
    }
}

/// Frames a request through `envelope`, stamped with a `correlation-id` where the envelope
/// carries headers: the caller's own when it set one, since an upper layer may match on it too.
pub(crate) fn stamped<'a, Env: Envelope>(
    envelope: &Env,
    msg: OutgoingMessage<'a, BytesMut>,
) -> Result<(&'a str, Message, Option<String>), ZmqError> {
    let correlation = Env::CARRIES_HEADERS.then(|| {
        msg.headers()
            .correlation_id()
            .map_or_else(new_correlation_id, str::to_owned)
    });
    let (name, payload, mut headers) = msg.into_parts();
    if let Some(correlation) = &correlation {
        headers.insert(Str::from_static(CORRELATION_ID_HEADER), correlation.clone());
    }
    let request = envelope::write(
        envelope,
        Pattern::DealerRouter,
        name,
        None,
        (name, &headers, payload.freeze()),
    )?;
    Ok((name, request, correlation))
}

/// Whether `reply` answers the request stamped with `correlation`. A request through an envelope
/// without headers carries none, and its DEALER is its own, so the first answer on it is the one.
pub(crate) fn answers<Env: Envelope>(reply: &ZmqMessage<Env>, correlation: Option<&str>) -> bool {
    correlation.is_none_or(|correlation| reply.headers().correlation_id() == Some(correlation))
}

/// A peer identity no other peer of this process carries, standing in for the one a ROUTER makes
/// up for a DEALER that names none, in the client's own form.
#[cfg(feature = "testing")]
pub(crate) fn peer_identity() -> Bytes {
    generated_identity(next_sequence())
}

/// The next value of a counter this process shares.
fn next_sequence() -> u64 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    SEQ.fetch_add(1, Ordering::Relaxed)
}

/// The publish policy for [`ZmqRpcPublisher`].
///
/// # Examples
///
/// A greeter whose answers go through this policy to the peer that asked:
///
/// ```
/// use ruststream_zeromq::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Greeting {
///     who: String,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// struct Answer {
///     text: String,
/// }
///
/// #[subscriber("greeter", reply("reply"))]
/// async fn greet(request: &Greeting) -> Answer {
///     Answer {
///         text: format!("hello {}", request.who),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(
///         ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")),
///         |b| {
///             b.include(greet)
///                 .out_reply(ZmqRpcPublish)
///                 .transform(ToRequester)
///                 // A mount has to fill the retry slot. `ZmqRpcPublish` carries no copy: it answers only.
///                 .out_retry(ZmqRpcPublish)
///                 .to("greeter.retry")
///         },
///     )
/// }
/// ```
#[derive(Debug, Clone, Copy, Default)]
#[must_use]
pub struct ZmqRpcPublish;

impl ZmqRpcPublish {
    /// This policy writing through `envelope` rather than through its broker's.
    ///
    /// # Examples
    ///
    /// A responder reads requests in the default layout and answers each one as a bare payload:
    ///
    /// ```
    /// use ruststream_zeromq::envelope::NoOp;
    /// use ruststream_zeromq::rpc::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Greeting {
    ///     who: String,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// struct Answer {
    ///     text: String,
    /// }
    ///
    /// #[subscriber("greeter", reply("reply"))]
    /// async fn greet(request: &Greeting) -> Answer {
    ///     Answer {
    ///         text: format!("hello {}", request.who),
    ///     }
    /// }
    ///
    /// // `ToRequester` answers at the `reply-to` address each request carries. A bare answer has no
    /// // place for a `correlation-id`, so a request that carries one gets no answer.
    ///
    /// #[ruststream::app]
    /// fn app() -> impl App {
    ///     RustStream::new(AppInfo::new("greeter", "0.1.0")).with_broker(
    ///         ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")),
    ///         |b| {
    ///             b.include(greet)
    ///                 .out_reply(Publish.envelope(NoOp))
    ///                 .transform(ToRequester)
    ///                 // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
    ///                 .out_retry(Publish)
    ///                 .to("greeter.retry")
    ///         },
    ///     )
    /// }
    /// ```
    pub const fn envelope<Env: Envelope>(self, envelope: Env) -> Enveloped<Self, Env> {
        Enveloped {
            policy: self,
            envelope,
        }
    }
}

impl<Env: Envelope> PublishPolicy<ConnectedZmqRpc<Env>> for ZmqRpcPublish {
    type Live = ZmqRpcPublisher<Env>;

    fn pair(
        self,
        connected: &ConnectedZmqRpc<Env>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(connected.publisher()))
    }

    /// The destination reaches the binding and stays out of it: a reply travels to the identity
    /// the ROUTER supplies, so no name on this channel is an address a peer can send to.
    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::DealerRouter, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }

    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(REPLY_ADDRESS_LOCATION)
    }
}

/// The exchange's policy writing its answers through an envelope of its own, whatever its broker
/// reads.
impl<BrokerEnv, Env> PublishPolicy<ConnectedZmqRpc<BrokerEnv>> for Enveloped<ZmqRpcPublish, Env>
where
    BrokerEnv: Envelope,
    Env: Envelope,
{
    type Live = ZmqRpcPublisher<Env>;

    fn pair(
        self,
        connected: &ConnectedZmqRpc<BrokerEnv>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ZmqRpcPublisher::new(&connected.cell, self.envelope)))
    }

    #[cfg(feature = "asyncapi")]
    fn channel_bindings(&self, channel: &str) -> Bindings {
        bindings::channel(SocketPair::DealerRouter, channel)
    }

    #[cfg(feature = "asyncapi")]
    fn message_bindings(&self, _channel: &str) -> Bindings {
        bindings::message::<Env>()
    }

    #[cfg(feature = "asyncapi")]
    fn reply_address_location(&self) -> Option<&'static str> {
        Some(REPLY_ADDRESS_LOCATION)
    }
}

impl<Env: Envelope> DefaultPublish for ConnectedZmqRpc<Env> {
    type Policy = ZmqRpcPublish;
}

#[cfg(test)]
mod tests {
    //! Where the batching capability sits, pinned as bounds.
    //!
    //! The one-way patterns batch; the responder only delivers, so a `.batch(..)` registration on
    //! [`ZmqRpc`] fails to compile rather than answering a batch of requests at one address. The
    //! absence cannot be written as a bound, so it lives in [`ZmqRpcSubscriber`]'s own docs; what
    //! is checkable is that the split has not quietly collapsed.

    use ruststream::{BatchSubscriber, Subscriber};

    use super::{ZmqRpcSubscriber, new_correlation_id};
    use crate::ZmqSubscriber;

    fn batches<S: BatchSubscriber>() {}

    fn delivers<S: Subscriber>() {}

    // The instantiations are the assertion, so the body has nothing to run; a test rather than an
    // uncalled function because a chain of uncalled helpers is dead code on one compiler and live
    // on another, and the floor toolchain disagrees with stable about which.
    #[test]
    fn the_one_way_patterns_batch_and_the_responder_only_delivers() {
        batches::<ZmqSubscriber>();
        delivers::<ZmqRpcSubscriber>();
    }

    /// Every container runs its service as process 1, so a process number tells two clients
    /// apart no better than a counter from zero does: the part before the counter is random,
    /// one per process.
    #[test]
    fn a_correlation_id_starts_with_a_random_part_of_the_process() {
        let ids = [new_correlation_id(), new_correlation_id()];
        let parts: Vec<_> = ids
            .iter()
            .map(|id| id.split('-').collect::<Vec<_>>())
            .collect();
        for part in &parts {
            assert_eq!(part.len(), 3, "{ids:?}");
            assert_eq!(part[0], "req");
            assert_eq!(part[1].len(), 16, "no process number: {ids:?}");
        }
        assert_eq!(parts[0][1], parts[1][1]);
        assert_ne!(parts[0][2], parts[1][2]);
    }
}
