//! The responder of the Request and reply guide, written without the macros: the handler is a
//! type with an `impl Handle`, mounted with the `subscriber` constructor, and `main` is written by
//! hand.
//!
//! ```text
//! cargo run --example manual_guide_request_reply --features testing -- run
//! cargo test --example manual_guide_request_reply --features testing
//! ```

use std::future::{Future, ready};
use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;

// --8<-- [start:responder]
use ruststream_zeromq::rpc::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct ScoreRequest {
    customer: u64,
    amount_cents: u64,
}

#[derive(Debug, PartialEq, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Score {
    customer: u64,
    approved: bool,
}

// `#[derive(Outgoing)]` with no name by hand: the ROUTER addresses each answer per request.
impl OutgoingDestination for Score {
    type Form = CallerName;
}

impl MessageHeaders for Score {
    type Contract = NoHeaders;
}

struct ScoreIt;

impl Handle<ScoreRequest, Score> for ScoreIt {
    fn handle(
        &self,
        request: &ScoreRequest,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<Score, HandlerOutcome>> {
        if request.amount_cents == 0 {
            tracing::warn!(request.customer, "a request without an amount, dropped");
            return ready(Err(HandlerOutcome::drop()));
        }
        tracing::info!(request.customer, request.amount_cents, "scoring");
        ready(Ok(Score {
            customer: request.customer,
            approved: request.amount_cents <= 50_000,
        }))
    }
}

fn app() -> impl App {
    // The responder is the stable side: it binds, and every requester dials it.
    RustStream::new(AppInfo::new("scoring", "0.1.0")).with_broker(
        ZmqRpc::new(ZmqEndpoint::bind("tcp://0.0.0.0:5557")),
        |b| {
            // The answer goes to the peer that asked, so the `to` name is only the fallback.
            b.include(subscriber("score", ScoreIt).reply().to("reply").build())
                .out_reply(Publish)
                .transform(ToRequester)
                // A mount has to fill the retry slot. `Publish` carries no copy: it answers only.
                .out_retry(Publish)
                .to("score.retry")
        },
    )
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:responder]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_zeromq::rpc::prelude::*;
    use serde::Serialize;

    use super::{ScoreRequest, app};

    /// A request as the DEALER of a requester sends it.
    #[derive(Serialize)]
    struct Asked {
        customer: u64,
        amount_cents: u64,
    }

    impl OutgoingDestination for Asked {
        type Form = FixedName;
        const DESTINATION: &'static str = "score";
    }

    impl MessageHeaders for Asked {
        type Contract = NoHeaders;
    }

    #[tokio::test]
    async fn a_request_without_an_amount_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<ZmqRpc>()
            .message(&Asked {
                customer: 7,
                amount_cents: 0,
            })
            .publish()
            .await?;

        tb.broker::<ZmqRpc>()
            .subscriber("score")
            .assert_called_once()
            .with(&ScoreRequest {
                customer: 7,
                amount_cents: 0,
            })
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_request_with_an_amount_is_answered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<ZmqRpc>()
            .message(&Asked {
                customer: 8,
                amount_cents: 1250,
            })
            .publish()
            .await?;

        tb.broker::<ZmqRpc>()
            .subscriber("score")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }
}
