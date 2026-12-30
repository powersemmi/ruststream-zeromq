//! A responder that retries: the copy of a request goes through a queue of the service.
//!
//! The greeter answers the names it has loaded. It gives a request for any other name back with a
//! delay, the copy goes to the queue `greeter.retry` this service binds, and a second handler
//! there loads the name and answers the peer that asked. A handler on another queue, `names`, asks the
//! greeter and waits one second for the answer.
//!
//! ```text
//! cargo run --example zmq_responder_retry --features testing -- run
//! cargo test --example zmq_responder_retry --features testing
//! ```

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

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

/// The names the greeter has loaded.
#[derive(Default)]
struct Directory {
    loaded: Mutex<HashSet<String>>,
}

impl Directory {
    fn has(&self, who: &str) -> bool {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(who)
    }

    fn load(&self, who: &str) {
        self.loaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(who.to_owned());
    }

    /// How long a name takes to load: an archived one takes longer than the asker waits.
    fn load_time(who: &str) -> Duration {
        if who.starts_with("archived ") {
            Duration::from_secs(3)
        } else {
            Duration::from_millis(100)
        }
    }
}

fn hello(who: &str) -> Answer {
    Answer {
        text: format!("hello {who}"),
    }
}

// --8<-- [start:handlers]
#[subscriber("greeter", reply("reply"))]
async fn greet(
    request: &Greeting,
    ctx: &mut Context<'_, (), Directory>,
) -> Result<Answer, HandlerOutcome> {
    if ctx.state().has(&request.who) {
        return Ok(hello(&request.who));
    }
    // ZeroMQ acknowledges nothing, so a plain `retry()` makes no copy: the delay asks for one.
    Err(HandlerOutcome::retry_after(Directory::load_time(
        &request.who,
    )))
}

// Takes the copy once the delay is over. It keeps the request's `reply-to` and `correlation-id`.
#[subscriber("greeter.retry", reply("reply"))]
async fn greet_later(request: &Greeting, ctx: &mut Context<'_, (), Directory>) -> Answer {
    ctx.state().load(&request.who);
    hello(&request.who)
}
// --8<-- [end:handlers]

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
        Err(error) => {
            tracing::warn!(subscription = "names", %error, "no answer, asking again later");
            HandlerOutcome::retry_after(Duration::from_secs(1))
        }
    }
}

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App {
    let rpc = ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")).bindable();
    let to_greeter = rpc.bind(ZmqRpcRequest::default().timeout(Duration::from_secs(1)));
    let answers = rpc.bind(ZmqRpcPublish);
    // A bound endpoint is read by one subscription, so the copies take a queue of their own.
    let retries = ZmqQueue::new(ZmqEndpoint::bind("tcp://127.0.0.1:5556")).bindable();
    let copies = retries.bind(ZmqQueuePublish);
    RustStream::new(AppInfo::new("greeter", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(Directory::default()))
        .with_broker(rpc, |b| {
            // The copies leave through the queue. `ZmqRpcPublish` carries answers only.
            b.include(greet)
                .out_reply(ZmqRpcPublish)
                .transform(ToRequester)
                .out_retry(copies)
                .to("greeter.retry")
        })
        .with_broker_labeled("retries", retries, |b| {
            b.include(greet_later)
                .out_reply(answers)
                .transform(ToRequester)
        })
        .with_broker_labeled(
            "names",
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| b.include(ask).out(DefaultSlot, to_greeter),
        )
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::Duration;

    use ruststream::testing::TestApp;
    use ruststream_zeromq::prelude::*;

    use super::{Greeting, Name, app};

    #[tokio::test(start_paused = true)]
    async fn the_second_handler_answers_the_requester() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker_named("names")
            .message(&Name {
                who: "world".to_owned(),
            })
            .publish()
            .await?;
        tb.advance(Duration::from_millis(100)).await?;

        tb.broker::<ZmqRpc>()
            .subscriber("greeter")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(Duration::from_millis(100)));
        tb.broker_named("retries")
            .subscriber("greeter.retry")
            .assert_called_once()
            .with(&Greeting {
                who: "world".to_owned(),
            })
            .settled(HandlerOutcome::ack());
        // The asker acknowledges only once the answer came back to its request.
        tb.broker_named("names")
            .subscriber("names")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_copy_after_the_timeout_leaves_the_requester_to_ask_again()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        tb.broker_named("names")
            .message(&Name {
                who: "archived world".to_owned(),
            })
            .publish()
            .await?;
        for _ in 0..12 {
            tb.advance(Duration::from_millis(500)).await?;
        }

        // Asked at 0 s and at 2 s, both times before the first copy came. The third request, at
        // 4 s, is answered by the greeter at once.
        tb.broker_named("names")
            .subscriber("names")
            .assert_called(3)
            .settled(HandlerOutcome::ack());
        // Both copies were worked through, although nobody waited for their answers.
        tb.broker_named("retries")
            .subscriber("greeter.retry")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    }
}
