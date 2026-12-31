#![doc = include_str!("README.md")]
#![forbid(unsafe_code)]

mod address;
#[cfg(feature = "asyncapi")]
mod bindings;
mod common;
mod dial;
mod endpoint;
pub mod envelope;
mod error;
#[cfg(feature = "testing")]
mod in_process;
mod message;
pub mod prelude;
mod stalled;

// Public, not just re-export sources: each form carries its own prelude.
pub mod fanout;
pub mod queue;
mod requester;
pub mod rpc;

pub use endpoint::{Bind, Connect, EndpointRole, ZmqEndpoint};
pub use error::ZmqError;
pub use fanout::{ConnectedZmqFanout, ZmqFanout, ZmqFanoutPublish, ZmqFanoutPublisher};
pub use message::{ZmqMessage, ZmqRequest};
pub use queue::{ConnectedZmqQueue, ZmqQueue, ZmqQueuePublish, ZmqQueuePublisher, ZmqSubscriber};
pub use requester::{ZmqPendingResponse, ZmqRequester, ZmqRpcRequest};
pub use rpc::{ConnectedZmqRpc, ZmqRpc, ZmqRpcPublish, ZmqRpcPublisher, ZmqRpcSubscriber};
