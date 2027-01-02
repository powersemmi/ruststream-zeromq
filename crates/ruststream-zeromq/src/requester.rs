//! Requests on the DEALER/ROUTER exchange: one DEALER per request, handed over only to a peer
//! that is connected.

use std::fmt;
use std::future::{Future, ready};
use std::time::Duration;

#[cfg(feature = "testing")]
use omq_tokio::endpoint::{Endpoint as WireEndpoint, Host};
use omq_tokio::{Message, Socket, SocketType};
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    BytesMut, FromFramework, IncomingMessage, NoResponse, OutgoingMessage, PairError,
    PendingResponse, PublishOutcome, PublishPolicy, Publisher, Requester, Take,
};
use tokio::sync::watch;
use tokio::task::unconstrained;
use tokio::time::{Instant, Timeout, sleep, timeout};

#[cfg(feature = "asyncapi")]
use crate::bindings::{self, SocketPair};
use crate::common::{DEFAULT_READ_AHEAD, Lifecycle, Waits, send};
use crate::dial;
#[cfg(feature = "testing")]
use crate::endpoint::Side;
use crate::envelope::{self, Envelope, Enveloped, Frames, Pattern};
use crate::error::ZmqError;
#[cfg(feature = "testing")]
use crate::in_process::{Bus, Dealer};
use crate::message::ZmqMessage;
#[cfg(feature = "asyncapi")]
use crate::rpc::REPLY_ADDRESS_LOCATION;
use crate::rpc::{ConnectedZmqRpc, ZmqRpcPublisher, answers, stamped};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// How many messages a wait reads before it looks at the time and the broker: a responder that keeps
/// sending answers to other requests would otherwise hold it for as long as it sends.
const READ_FIRST: usize = 128;

const NOT_SENT: &str = "the request was not sent in time";
const NO_RESPONSE: &str = "no response to the request came in time";

/// The policy of a publisher that sends requests: [`ZmqRequester`] once paired.
///
/// A request waits for a responder to be connected before it is handed over, so an error of the
/// sending (`RequestError::NotSent` from the builder) says that no peer got the request. A name
/// nobody knows, a refused endpoint, no responder within the time and a shutdown during that wait
/// are such errors; running out of time there is [`ZmqError::RequestTimeout`]. Once the request is
/// handed over it is sent: the wait for its response ends in `TimedOut` or `Failed`.
///
/// # Examples
///
/// A job handler that asks a model for a score before it finishes each job:
///
/// ```
/// use std::time::Duration;
///
/// use ruststream::runtime::RequestError;
/// use ruststream_zeromq::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Job {
///     id: u32,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(response = Score)]
/// struct Ask {
///     id: u32,
/// }
///
/// #[derive(Deserialize)]
/// struct Score {
///     value: u32,
/// }
///
/// #[derive(OutSlot)]
/// #[publishes(Ask)]
/// struct Model;
///
/// #[subscriber("jobs")]
/// async fn work(job: &Job, Out(model): Out<impl Requester, Model>) -> HandlerOutcome {
///     match model.message(&Ask { id: job.id }).to("score").request().response().await {
///         Ok(score) if score.value > 0 => HandlerOutcome::ack(),
///         Ok(_) => HandlerOutcome::drop(),
///         // The response is not a score, and another request brings the same one.
///         Err(RequestError::Decode(_)) => HandlerOutcome::drop(),
///         Err(_) => HandlerOutcome::retry_after(Duration::from_secs(1)),
///     }
/// }
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     let model = ZmqRpc::new(ZmqEndpoint::connect("tcp://model:5557")).bindable();
///     let ask = model.bind(ZmqRpcRequest::default().timeout(Duration::from_secs(2)));
///     // The jobs come from a queue: a retry copy goes back to it, and `ZmqRpc` has no place for one.
///     RustStream::new(AppInfo::new("worker", "0.1.0"))
///         .with_broker(ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")), |b| {
///             b.include(work).max_attempts(nonzero!(3u32)).out(Model, ask)
///         })
///         .register_broker(model)
/// }
/// ```
///
/// A service that does not start until the model it depends on answers a request:
///
/// ```
/// use std::io;
/// use std::time::Duration;
///
/// use ruststream_zeromq::rpc::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "health", response = Healthy)]
/// struct Health {}
///
/// #[derive(Deserialize)]
/// struct Healthy {}
///
/// #[ruststream::app]
/// fn app() -> impl App {
///     RustStream::new(AppInfo::new("scorer", "0.1.0")).with_broker(
///         ZmqRpc::new(ZmqEndpoint::connect("tcp://model:5557")),
///         |b| {
///             let health = Request::default().timeout(Duration::from_secs(5));
///             b.after_startup(health, async move |model| -> io::Result<()> {
///                 model
///                     .message(&Health {})
///                     .request()
///                     .response()
///                     .await
///                     .map_err(io::Error::other)?;
///                 Ok(())
///             })
///         },
///     )
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub struct ZmqRpcRequest {
    timeout: Duration,
}

impl ZmqRpcRequest {
    /// The policy at its defaults: requests that wait 10 seconds.
    pub const fn new() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// How long a request waits, from the call, when the call site names no time of its own: 10
    /// seconds unless set. It covers the lookup of the peer's name, the wait for the peer and the
    /// wait for the response.
    ///
    /// # Examples
    ///
    /// See [`ZmqRpcRequest`].
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// This policy writing through `envelope` rather than through its broker's.
    ///
    /// # Examples
    ///
    /// See [`ZmqRpcPublish::envelope`](crate::ZmqRpcPublish::envelope), whose envelope this is.
    pub const fn envelope<Env: Envelope>(self, envelope: Env) -> Enveloped<Self, Env> {
        Enveloped {
            policy: self,
            envelope,
        }
    }
}

impl Default for ZmqRpcRequest {
    fn default() -> Self {
        Self::new()
    }
}

impl<Env: Envelope> PublishPolicy<ConnectedZmqRpc<Env>> for ZmqRpcRequest {
    type Live = ZmqRequester<Env>;

    fn pair(
        self,
        connected: &ConnectedZmqRpc<Env>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ZmqRequester {
            publisher: connected.publisher(),
            timeout: self.timeout,
        }))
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

impl<BrokerEnv, Env> PublishPolicy<ConnectedZmqRpc<BrokerEnv>> for Enveloped<ZmqRpcRequest, Env>
where
    BrokerEnv: Envelope,
    Env: Envelope,
{
    type Live = ZmqRequester<Env>;

    fn pair(
        self,
        connected: &ConnectedZmqRpc<BrokerEnv>,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(ZmqRequester {
            publisher: connected.publisher_through(self.envelope),
            timeout: self.policy.timeout,
        }))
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

/// The live form of [`ZmqRpcRequest`]: a [`Requester`] on the DEALER/ROUTER exchange.
///
/// As a plain publisher it behaves as [`ZmqRpcPublisher`] does.
///
/// # Examples
///
/// See [`ZmqRpcRequest`].
#[derive(Clone)]
pub struct ZmqRequester<Env: Envelope = Frames> {
    publisher: ZmqRpcPublisher<Env>,
    timeout: Duration,
}

impl<Env: Envelope> fmt::Debug for ZmqRequester<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqRequester")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl<Env: Envelope> Publisher for ZmqRequester<Env> {
    type Payload = Take;
    type Error = ZmqError;
    type Options = ();

    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg, BytesMut>,
        options: Option<&Self::Options>,
        by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Take> {
        self.publisher.send(msg, options, by).await
    }
}

impl<Env: Envelope> Requester for ZmqRequester<Env> {
    type Pending = ZmqPendingResponse<Env>;

    /// Returns once a connected responder has been handed the request.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future closes the request's socket: a request not on the wire by then is
    /// withdrawn.
    async fn send_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        _options: Option<&Self::Options>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> Result<Self::Pending, Self::Error> {
        self.publisher
            .start_request(msg, timeout.unwrap_or(self.timeout))
            .await
    }
}

/// A request that is sent: its own DEALER, and the time its response has.
///
/// Dropping it closes the DEALER: a request not on the wire by then is withdrawn, and a response
/// that comes later reaches no one.
///
/// # Examples
///
/// See [`ZmqRpcRequest`].
pub struct ZmqPendingResponse<Env: Envelope = Frames> {
    awaited: Awaited,
    envelope: Env,
    correlation: Option<String>,
    closing: watch::Receiver<bool>,
    address: String,
    name: String,
    limit: Limit,
}

impl<Env: Envelope> fmt::Debug for ZmqPendingResponse<Env> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZmqPendingResponse")
            .field("name", &self.name)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// The time of one request, counted from the call. `until` is absent for a time no clock reaches.
#[derive(Debug, Clone, Copy)]
struct Limit {
    timeout: Duration,
    until: Option<Instant>,
}

impl Limit {
    fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            until: Instant::now().checked_add(timeout),
        }
    }

    fn passed(&self) -> bool {
        self.until.is_some_and(|until| until <= Instant::now())
    }

    // A plain function: an `async fn` would hold the future it is given twice over.
    fn run<F: Future>(&self, future: F) -> Timeout<F> {
        timeout(self.left(), future)
    }

    fn left(&self) -> Duration {
        self.until.map_or(Duration::MAX, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }

    fn report(&self, what: &str, address: &str, name: &str) {
        tracing::warn!(
            target: "ruststream_zeromq",
            address,
            name,
            timeout = ?self.timeout,
            "{what}"
        );
    }
}

/// What the response comes to.
enum Awaited {
    Socket(Socket),
    #[cfg(feature = "testing")]
    InProcess(Dealer),
}

impl Awaited {
    /// The next message that is here already.
    fn arrived(&mut self) -> Option<Result<Message, ZmqError>> {
        match self {
            Self::Socket(dealer) => match dealer.try_recv() {
                Ok(message) => Some(Ok(message)),
                Err(omq_tokio::Error::WouldBlock) => None,
                Err(error) => Some(Err(ZmqError::Receive(error.to_string()))),
            },
            #[cfg(feature = "testing")]
            Self::InProcess(dealer) => dealer.arrived().map(Ok),
        }
    }

    async fn next(&mut self) -> Result<Message, ZmqError> {
        match self {
            Self::Socket(dealer) => dealer
                .recv()
                .await
                .map_err(|e| ZmqError::Receive(e.to_string())),
            #[cfg(feature = "testing")]
            Self::InProcess(dealer) => dealer.next().await.ok_or(ZmqError::NotConnected),
        }
    }
}

impl<Env: Envelope> ZmqPendingResponse<Env> {
    /// The response in `received`, or `None` for an answer to another request.
    fn read(
        &self,
        received: Result<Message, ZmqError>,
    ) -> Option<Result<ZmqMessage<Env>, ZmqError>> {
        match received.and_then(|m| envelope::read(&self.envelope, Pattern::DealerRouter, m)) {
            Ok(reply) => answers(&reply, self.correlation.as_deref()).then_some(Ok(reply)),
            Err(error) => Some(Err(error)),
        }
    }
}

impl<Env: Envelope> PendingResponse for ZmqPendingResponse<Env>
where
    ZmqMessage<Env>: IncomingMessage,
{
    type Response = ZmqMessage<Env>;
    type Error = ZmqError;

    async fn wait(mut self) -> Result<Self::Response, NoResponse<Self::Error>> {
        // A response that is here is given, whatever has happened to the time or the broker, unless
        // more than `READ_FIRST` other answers are in front of it.
        for _ in 0..READ_FIRST {
            let Some(received) = self.awaited.arrived() else {
                break;
            };
            if let Some(response) = self.read(received) {
                return response.map_err(NoResponse::Failed);
            }
        }
        let closing = self.closing.clone();
        let limit = self.limit;
        let responding = async {
            loop {
                let received = self.awaited.next().await;
                if let Some(response) = self.read(received) {
                    return response;
                }
            }
        };
        let outcome = tokio::select! {
            // A response that is here goes first, and a shutdown is never reported as the time.
            biased;
            response = responding => Some(response),
            // Both outside tokio's budget, so answers to other requests cannot hold them back.
            () = unconstrained(dial::shutdown(closing)) => Some(Err(ZmqError::NotConnected)),
            () = unconstrained(sleep(limit.left())) => None,
        };
        if let Some(response) = outcome {
            response.map_err(NoResponse::Failed)
        } else {
            limit.report(NO_RESPONSE, &self.address, &self.name);
            Err(NoResponse::TimedOut)
        }
    }

    fn time_left(&self) -> Duration {
        self.limit.left()
    }
}

/// Dials `address` and waits until a peer has completed its handshake: a DEALER takes a message
/// into its queue with nobody at the other end, so this is what lets "not sent" be true.
async fn reach(
    dealer: &Socket,
    address: &str,
    name: &str,
    limit: Limit,
    closing: watch::Receiver<bool>,
) -> Result<(), ZmqError> {
    let connected = async {
        dial::caller(dealer, address, None, closing.clone())
            .await
            .map_err(|undialed| undialed.into_publish_error(address, limit.timeout))?;
        dealer
            .wait_connected(1, limit.left())
            .await
            .map(drop)
            .map_err(|error| match error {
                omq_tokio::Error::Timeout => ZmqError::RequestTimeout,
                error => ZmqError::Send {
                    name: name.to_owned(),
                    reason: error.to_string(),
                },
            })
    };
    tokio::select! {
        biased;
        () = dial::shutdown(closing.clone()) => Err(ZmqError::NotConnected),
        connected = limit.run(connected) => connected.unwrap_or(Err(ZmqError::RequestTimeout)),
    }
}

/// What [`reach`] waits for, on the in-process transport: on an endpoint this service binds, the
/// responder that binds it. On an endpoint it dials, the responder is another process, which is
/// taken to be there.
#[cfg(feature = "testing")]
async fn reach_in_process(
    lifecycle: &Lifecycle,
    bus: &Bus,
    address: &str,
    limit: Limit,
) -> Result<(), ZmqError> {
    let reachable =
        lifecycle.local_listener().is_some() || dialable(address, lifecycle.port_picked())?;
    while !limit.passed() {
        lifecycle.ensure_open()?;
        if reachable
            && (lifecycle.endpoint.side() == Side::Connect
                || (lifecycle.local_listener().is_some() && bus.has_subscription()))
        {
            return Ok(());
        }
        tokio::select! {
            biased;
            () = dial::shutdown(lifecycle.closing()) => return Err(ZmqError::NotConnected),
            // The client dials again as often.
            () = sleep(limit.left().min(dial::RECONNECT)) => {}
        }
    }
    Err(ZmqError::RequestTimeout)
}

/// Whether a DEALER that dials the endpoint as it is configured can meet a responder there. It
/// cannot on port zero until the system has picked the port: a responder that binds it for the
/// first time is on a port nobody knows yet.
///
/// # Errors
///
/// Returns the client's refusal of an address it does not dial.
#[cfg(feature = "testing")]
fn dialable(address: &str, port_picked: bool) -> Result<bool, ZmqError> {
    match address.parse() {
        Ok(WireEndpoint::Tcp {
            host: Host::Wildcard,
            ..
        }) => Err(dial::refused(
            address,
            omq_tokio::Error::InvalidEndpoint("cannot connect to wildcard host".to_owned()),
        )),
        Ok(WireEndpoint::Tcp { port, .. }) => Ok(port != 0 || port_picked),
        Ok(_) => Ok(true),
        Err(error) => Err(dial::refused(address, error)),
    }
}

/// Hands the request to the connected DEALER. This is the one boundary of "sent": an error here
/// means the socket has not taken the message, and after it returns `Ok` nothing says so.
async fn hand_over(
    dealer: &Socket,
    lifecycle: &Lifecycle,
    name: &str,
    request: Message,
    limit: Limit,
) -> Result<(), ZmqError> {
    // Asked again: the time or the broker may have ended just as the peer connected.
    lifecycle.ensure_open()?;
    if limit.passed() {
        return Err(ZmqError::RequestTimeout);
    }
    tokio::select! {
        biased;
        () = dial::shutdown(lifecycle.closing()) => Err(ZmqError::NotConnected),
        sent = limit.run(
            send(dealer, Waits::ForRoom, lifecycle.stops(), name, request),
        ) => match sent {
            Ok(sent) => Ok(sent?),
            Err(_) => Err(ZmqError::RequestTimeout),
        },
    }
}

impl<Env: Envelope> ZmqRpcPublisher<Env> {
    /// Sends `msg` as a request with `timeout` for the whole of it, over a DEALER of its own.
    pub(crate) async fn start_request(
        &self,
        msg: OutgoingMessage<'_, BytesMut>,
        timeout: Duration,
    ) -> Result<ZmqPendingResponse<Env>, ZmqError> {
        let limit = Limit::new(timeout);
        let lifecycle = self.lifecycle()?;
        let envelope = self.envelope().clone();
        let (name, request, correlation) = stamped(&envelope, msg)?;
        let name = name.to_owned();
        let closing = lifecycle.closing();

        let address = lifecycle.send_target().address().to_owned();

        #[cfg(feature = "testing")]
        if let Some(bus) = lifecycle.in_process_bus() {
            // Boxed, so the harness's wait does not grow the future of every request.
            let reached = Box::pin(reach_in_process(lifecycle, bus, &address, limit)).await;
            if let Err(error) = reached {
                if matches!(error, ZmqError::RequestTimeout) {
                    limit.report(NOT_SENT, &address, &name);
                }
                return Err(error);
            }
            let local = lifecycle.local_listener().is_some();
            let awaited =
                Awaited::InProcess(Dealer::request(bus, &envelope, local, (&name, request)));
            return Ok(ZmqPendingResponse {
                awaited,
                envelope,
                correlation,
                closing,
                address,
                name,
                limit,
            });
        }

        // One DEALER per request: the ROUTER gives each an identity of its own, so the response
        // routes to this request alone.
        let dealer = lifecycle.socket(SocketType::Dealer, DEFAULT_READ_AHEAD);
        let handed = async {
            reach(&dealer, &address, &name, limit, closing.clone()).await?;
            hand_over(&dealer, lifecycle, &name, request, limit).await
        };
        if let Err(error) = handed.await {
            if matches!(error, ZmqError::RequestTimeout) {
                limit.report(NOT_SENT, &address, &name);
            }
            return Err(error);
        }
        Ok(ZmqPendingResponse {
            awaited: Awaited::Socket(dealer),
            envelope,
            correlation,
            closing,
            address,
            name,
            limit,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures::StreamExt;
    use ruststream::{Broker, Subscribe, Subscriber};
    use tokio::time::timeout;

    use super::*;
    use crate::{ZmqEndpoint, ZmqRpc, ZmqRpcSubscriber};

    const GUARD: Duration = Duration::from_secs(10);

    struct Stand {
        _responder: ConnectedZmqRpc,
        requests: ZmqRpcSubscriber,
        asking: ConnectedZmqRpc,
        dealer: Socket,
    }

    /// A DEALER whose peer has just connected, the moment before the hand-over.
    async fn peer_connected() -> Stand {
        let responder = ZmqRpc::new(ZmqEndpoint::bind("tcp://127.0.0.1:0"))
            .connect()
            .await
            .expect("connects");
        let requests = responder.subscribe("echo").await.expect("subscribes");
        let address = responder.bound_address().expect("bound");
        let asking = ZmqRpc::new(ZmqEndpoint::connect(&address))
            .connect()
            .await
            .expect("connects");
        let publisher = asking.publisher();
        let lifecycle = publisher.lifecycle().expect("open");
        let dealer = lifecycle.socket(SocketType::Dealer, DEFAULT_READ_AHEAD);
        reach(
            &dealer,
            &address,
            "echo",
            Limit::new(GUARD),
            lifecycle.closing(),
        )
        .await
        .expect("the peer connects");
        Stand {
            _responder: responder,
            requests,
            asking,
            dealer,
        }
    }

    fn request(body: &'static str) -> Message {
        let msg = OutgoingMessage::produced("echo", BytesMut::from(body));
        stamped(&Frames, msg).expect("frames").1
    }

    async fn first_received(requests: &mut ZmqRpcSubscriber) -> Vec<u8> {
        let mut requests = pin!(requests.stream());
        let request = timeout(GUARD, requests.next())
            .await
            .expect("a request arrives")
            .expect("the stream is open")
            .expect("the request is ok");
        request.payload().to_vec()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_time_that_runs_out_as_the_peer_connects_hands_nothing_over() {
        let mut stand = peer_connected().await;
        let publisher = stand.asking.publisher();
        let lifecycle = publisher.lifecycle().expect("open");
        let passed = Limit {
            timeout: Duration::ZERO,
            until: Some(Instant::now()),
        };

        let late = hand_over(&stand.dealer, lifecycle, "echo", request("late"), passed).await;

        assert!(matches!(late, Err(ZmqError::RequestTimeout)), "{late:?}");
        hand_over(
            &stand.dealer,
            lifecycle,
            "echo",
            request("control"),
            Limit::new(GUARD),
        )
        .await
        .expect("handed over");
        assert_eq!(first_received(&mut stand.requests).await, b"control");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shutdown_as_the_peer_connects_hands_nothing_over() {
        let mut stand = peer_connected().await;
        let publisher = stand.asking.publisher();
        let lifecycle = publisher.lifecycle().expect("open");

        lifecycle.close();
        let late = hand_over(
            &stand.dealer,
            lifecycle,
            "echo",
            request("late"),
            Limit::new(GUARD),
        )
        .await;

        assert!(matches!(late, Err(ZmqError::NotConnected)), "{late:?}");
        stand
            .dealer
            .send(request("control"))
            .await
            .expect("the socket takes it");
        assert_eq!(first_received(&mut stand.requests).await, b"control");
    }
}
