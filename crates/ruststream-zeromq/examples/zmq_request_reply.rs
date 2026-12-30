//! Request and reply over DEALER/ROUTER, as one self-contained service.
//!
//! A handler on a queue asks the greeter and waits for its answer. The greeter is an ordinary
//! reply handler on a ROUTER this same service binds; a publish transform sends each answer to
//! the `reply-to` address the ROUTER stamped on the request, so it goes back to the peer that
//! asked.
//!
//! ```text
//! cargo run --example zmq_request_reply --features testing -- run
//! cargo test --example zmq_request_reply --features testing
//! ```

use std::time::Duration;

use ruststream::runtime::RequestError;
use serde::{Deserialize, Serialize};

use ruststream_zeromq::prelude::*;

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "names")]
struct Name {
    who: String,
}

/// Whom to greet, and the `Answer` the request gets.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "greeter", response = Answer)]
struct Greeting {
    who: String,
}

// No destination of its own: the ROUTER addresses each answer per request.
#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
struct Answer {
    text: String,
}

// --8<-- [start:request]
#[subscriber("names")]
async fn ask(name: &Name, Out(greeter): Out<impl Requester>) -> HandlerOutcome {
    let greeting = Greeting {
        who: name.who.clone(),
    };
    match greeter.message(&greeting).request().response().await {
        Ok(answer) => {
            tracing::info!(answer = %answer.text, "greeted");
            HandlerOutcome::ack()
        }
        // The response is not an answer, and another request brings the same one.
        Err(error @ RequestError::Decode(_)) => {
            tracing::error!(subscription = "names", %error, "the greeter's answer dropped");
            HandlerOutcome::drop()
        }
        Err(error) => {
            tracing::warn!(subscription = "names", %error, "no answer, asking again later");
            HandlerOutcome::retry_after(Duration::from_secs(1))
        }
    }
}
// --8<-- [end:request]

// --8<-- [start:responder]
// The answer goes to the peer that asked, so the clause's name is only the fallback.
#[subscriber("greeter", reply("reply"))]
async fn greet(request: &Greeting) -> Answer {
    tracing::info!(who = %request.who, "greeting");
    Answer {
        text: format!("hello {}", request.who),
    }
}
// --8<-- [end:responder]

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).bindable();
    let to_greeter = rpc.bind(ZmqRpcRequest::default().timeout(Duration::from_secs(5)));
    RustStream::new(AppInfo::new("greeter", "0.1.0"))
        .with_broker(rpc, |b| {
            b.include(greet)
                .out_reply(ZmqRpcPublish)
                .transform(ToRequester)
                // A mount has to fill the retry slot. `ZmqRpcPublish` carries no copy: it answers only.
                .out_retry(ZmqRpcPublish)
                .to("greeter.retry")
        })
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| b.include(ask).out(DefaultSlot, to_greeter),
        )
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_zeromq::prelude::*;

    use super::{Greeting, Name, app};

    #[tokio::test]
    async fn a_name_is_greeted_by_the_responder() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker::<ZmqQueue>()
            .message(&Name {
                who: "world".to_owned(),
            })
            .publish()
            .await?;

        tb.broker::<ZmqRpc>()
            .subscriber("greeter")
            .assert_called_once()
            .with(&Greeting {
                who: "world".to_owned(),
            })
            .settled(HandlerOutcome::ack());
        // The asker acknowledges only once the answer came back under its correlation id.
        tb.broker::<ZmqQueue>()
            .subscriber("names")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
