//! The requester of the Request and reply guide, written without the macros: the handler is a
//! type with an `impl Handle` over its out slots, mounted with the `subscriber` constructor, and
//! `main` is written by hand.
//!
//! ```text
//! cargo run --example manual_guide_request_reply_client --features testing -- run
//! cargo test --example manual_guide_request_reply_client --features testing
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;

// --8<-- [start:requester]
use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream_zeromq::prelude::*;
use serde::{Deserialize, Serialize};

/// How long one request waits for its answer.
const ASK_TIMEOUT: Duration = Duration::from_secs(2);
/// When the order is asked about again after the scoring service did not answer.
const ASK_AGAIN: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Deserialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Order {
    id: u64,
    customer: u64,
    amount_cents: u64,
}

/// What the scoring service is asked, and the `Score` that answers it.
#[derive(Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct ScoreRequest {
    customer: u64,
    amount_cents: u64,
}

// `#[outgoing(name = "score", response = Score)]` by hand.
impl OutgoingDestination for ScoreRequest {
    type Form = FixedName;
    const DESTINATION: &'static str = "score";
}

impl MessageHeaders for ScoreRequest {
    type Contract = NoHeaders;
}

impl MessageResponse for ScoreRequest {
    type Response = Score;
}

#[derive(Deserialize)]
struct Score {
    approved: bool,
}

struct Check;

impl<Entry> Handle<Order, (), Outs<(Entry,)>> for Check
where
    Entry: OutEntry<DefaultSlot, Wire: Requester>,
{
    async fn handle(
        &self,
        order: &Order,
        outs: &Outs<(Entry,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let request = ScoreRequest {
            customer: order.customer,
            amount_cents: order.amount_cents,
        };
        match outs
            .get(DefaultSlot)
            .message(&request)
            .request()
            .response()
            .await
        {
            Ok(score) => {
                tracing::info!(order.id, score.approved, "order checked");
                Ok(())
            }
            // The response is not a score, and another request brings the same one.
            Err(error @ RequestError::Decode(_)) => {
                tracing::error!(order.id, %error, "the score dropped");
                Err(HandlerOutcome::drop())
            }
            Err(error) => {
                tracing::warn!(order.id, %error, "no score, asking again later");
                // Unless the error is `NotSent`, the scoring service may have this request
                // already, and then it runs twice.
                Err(HandlerOutcome::retry_after(ASK_AGAIN))
            }
        }
    }
}

fn app() -> impl App {
    // The scoring service binds; every requester dials it.
    let scoring = ZmqRpc::new(ZmqEndpoint::connect("tcp://scoring:5557")).bindable();
    let ask = scoring.bind(ZmqRpcRequest::default().timeout(ASK_TIMEOUT));
    RustStream::new(AppInfo::new("checkout", "0.1.0"))
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| {
                b.include(subscriber("orders", Check).build())
                    .max_attempts(nonzero!(3u32))
                    .out(DefaultSlot, ask)
            },
        )
        .with_broker(scoring, |b| b)
}

fn main() -> ExitCode {
    run_main(app)
}
// --8<-- [end:requester]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::runtime::RETRY_COUNT_HEADER;
    use ruststream::testing::TestApp;
    use ruststream_zeromq::prelude::*;
    use serde::Serialize;

    use super::{ASK_AGAIN, app};

    /// An order as the shop pushes it.
    #[derive(Serialize)]
    struct Placed {
        id: u64,
        customer: u64,
        amount_cents: u64,
    }

    impl OutgoingDestination for Placed {
        type Form = FixedName;
        const DESTINATION: &'static str = "orders";
    }

    impl MessageHeaders for Placed {
        type Contract = NoHeaders;
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_nobody_scores_is_asked_about_again_later() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        // No scoring service answers in process, so the request times out.
        tb.broker::<ZmqQueue>()
            .message(&Placed {
                id: 7,
                customer: 3,
                amount_cents: 1250,
            })
            .publish()
            .await?;
        tb.broker::<ZmqQueue>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(ASK_AGAIN));

        tb.advance(ASK_AGAIN).await?;
        tb.broker::<ZmqQueue>()
            .subscriber("orders")
            .assert_called(2);
        tb.broker::<ZmqQueue>()
            .published::<()>("orders")
            .with_header(RETRY_COUNT_HEADER, "1");
        tb.shutdown().await?;
        Ok(())
    }
}
