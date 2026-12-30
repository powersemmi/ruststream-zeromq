//! The requester of the Request and reply guide: a checkout service whose handler asks the scoring
//! service about each order and waits for the answer.
//!
//! ```text
//! cargo run --example guide_request_reply_client --features testing -- run
//! cargo test --example guide_request_reply_client --features testing
//! ```

// --8<-- [start:requester]
use std::time::Duration;

use ruststream::runtime::RequestError;
use ruststream_zeromq::prelude::*;
use serde::{Deserialize, Serialize};

/// How long one request waits for its answer.
const ASK_TIMEOUT: Duration = Duration::from_secs(2);
/// When the order is asked about again after the scoring service did not answer.
const ASK_AGAIN: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Deserialize)]
struct Order {
    id: u64,
    customer: u64,
    amount_cents: u64,
}

/// What the scoring service is asked, and the `Score` that answers it.
#[derive(Serialize, Outgoing)]
#[outgoing(name = "score", response = Score)]
struct ScoreRequest {
    customer: u64,
    amount_cents: u64,
}

#[derive(Deserialize)]
struct Score {
    approved: bool,
}

#[subscriber("orders")]
async fn check(order: &Order, Out(scoring): Out<impl Requester>) -> HandlerOutcome {
    let request = ScoreRequest {
        customer: order.customer,
        amount_cents: order.amount_cents,
    };
    match scoring.message(&request).request().response().await {
        Ok(score) => {
            tracing::info!(order.id, score.approved, "order checked");
            HandlerOutcome::ack()
        }
        // The response is not a score, and another request brings the same one.
        Err(error @ RequestError::Decode(_)) => {
            tracing::error!(order.id, %error, "the score dropped");
            HandlerOutcome::drop()
        }
        Err(error) => {
            tracing::warn!(order.id, %error, "no score, asking again later");
            // Unless the error is `NotSent`, the scoring service may have this request already,
            // and then it runs twice.
            HandlerOutcome::retry_after(ASK_AGAIN)
        }
    }
}

#[ruststream::app]
fn app() -> impl App {
    // The scoring service binds; every requester dials it.
    let scoring = ZmqRpc::new(ZmqEndpoint::connect("tcp://scoring:5557")).bindable();
    let ask = scoring.bind(ZmqRpcRequest::default().timeout(ASK_TIMEOUT));
    RustStream::new(AppInfo::new("checkout", "0.1.0"))
        .with_broker(
            ZmqQueue::new(ZmqEndpoint::bind("tcp://0.0.0.0:5555")),
            |b| {
                b.include(check)
                    .max_attempts(nonzero!(3u32))
                    .out(DefaultSlot, ask)
            },
        )
        .with_broker(scoring, |b| b)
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
    #[derive(Serialize, Outgoing)]
    #[outgoing(name = "orders")]
    struct Placed {
        id: u64,
        customer: u64,
        amount_cents: u64,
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
