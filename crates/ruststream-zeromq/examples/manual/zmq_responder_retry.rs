//! The service of `examples/zmq_responder_retry.rs` without the macros: the handlers are named
//! types and `main` is written by hand.
//!
//! ```text
//! cargo run --example manual_zmq_responder_retry --features testing -- run
//! cargo test --example manual_zmq_responder_retry --features testing
//! ```

use std::collections::HashSet;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::process::ExitCode;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use ruststream_zeromq::prelude::*;

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Name {
    who: String,
}

// `#[outgoing(name = "names")]` by hand: the type names the subscription it is pushed to.
impl OutgoingDestination for Name {
    type Form = FixedName;
    const DESTINATION: &'static str = "names";
}

impl MessageHeaders for Name {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Greeting {
    who: String,
}

// `#[outgoing(name = "greeter", response = Answer)]` by hand: the type names the responder it is
// sent to, and the type that answers it.
impl OutgoingDestination for Greeting {
    type Form = FixedName;
    const DESTINATION: &'static str = "greeter";
}

impl MessageHeaders for Greeting {
    type Contract = NoHeaders;
}

impl MessageResponse for Greeting {
    type Response = Answer;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Answer {
    text: String,
}

// `#[derive(Outgoing)]` with no name by hand: the ROUTER addresses each answer per request.
impl OutgoingDestination for Answer {
    type Form = CallerName;
}

impl MessageHeaders for Answer {
    type Contract = NoHeaders;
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
struct Greet;

impl Handle<Greeting, Answer, (), (), Directory> for Greet {
    fn handle(
        &self,
        request: &Greeting,
        _outs: &(),
        ctx: &mut Context<'_, (), Directory>,
    ) -> impl Future<Output = Result<Answer, HandlerOutcome>> {
        ready(if ctx.state().has(&request.who) {
            Ok(hello(&request.who))
        } else {
            // ZeroMQ acknowledges nothing, so a plain `retry()` makes no copy: the delay asks
            // for one.
            Err(HandlerOutcome::retry_after(Directory::load_time(
                &request.who,
            )))
        })
    }
}

// Takes the copy once the delay is over. It keeps the request's `reply-to` and `correlation-id`.
struct GreetLater;

impl Handle<Greeting, Answer, (), (), Directory> for GreetLater {
    fn handle(
        &self,
        request: &Greeting,
        _outs: &(),
        ctx: &mut Context<'_, (), Directory>,
    ) -> impl Future<Output = Result<Answer, HandlerOutcome>> {
        ctx.state().load(&request.who);
        ready(Ok(hello(&request.who)))
    }
}
// --8<-- [end:handlers]

struct Ask;

impl<Entry> Handle<Name, (), Outs<(Entry,)>, (), Directory> for Ask
where
    Entry: OutEntry<DefaultSlot, Wire: Requester>,
{
    async fn handle(
        &self,
        name: &Name,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_, (), Directory>,
    ) -> Result<(), HandlerOutcome> {
        let greeting = Greeting {
            who: name.who.clone(),
        };
        match outs
            .get(DefaultSlot)
            .message(&greeting)
            .request()
            .response()
            .await
        {
            Ok(answer) => {
                tracing::info!(answer = %answer.text, "greeted");
                Ok(())
            }
            Err(error) => {
                tracing::warn!(subscription = "names", %error, "no answer, asking again later");
                Err(HandlerOutcome::retry_after(Duration::from_secs(1)))
            }
        }
    }
}

// --8<-- [start:app]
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
            // The answer goes to the peer that asked, so the `to` name is only the fallback.
            // The copies leave through the queue. `ZmqRpcPublish` carries answers only.
            b.include(subscriber("greeter", Greet).reply().to("reply").build())
                .out_reply(ZmqRpcPublish)
                .transform(ToRequester)
                .out_retry(copies)
                .to("greeter.retry")
        })
        .with_broker_labeled("retries", retries, |b| {
            b.include(
                subscriber("greeter.retry", GreetLater)
                    .reply()
                    .to("reply")
                    .build(),
            )
            .out_reply(answers)
            .transform(ToRequester)
        })
        .with_broker_labeled(
            "names",
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| {
                b.include(subscriber("names", Ask).build())
                    .out(DefaultSlot, to_greeter)
            },
        )
}
// --8<-- [end:app]

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(app)
}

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
