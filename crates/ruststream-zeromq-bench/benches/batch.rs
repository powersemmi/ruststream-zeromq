// The harness macros generate the group module, its items and the paths between them, and a
// benchmark function takes its setup value by value because the harness owns the drop; the
// crate's lints are written for the library surface, not for generated benchmark scaffolding.
// The generated measured section holds the harness's perf lock until it ends, on purpose.
#![allow(
    missing_docs,
    unused_qualifications,
    unreachable_pub,
    clippy::must_use_candidate,
    clippy::needless_pass_by_value,
    clippy::significant_drop_tightening
)]
//! Consuming in batches of 64 over PUSH/PULL: the subscription assembles the batch on the client,
//! in the framework's buffer with this crate's deadline, hands the handler a slice, and the runtime
//! settles every delivery in it.

mod common;

use std::hint::black_box;

use common::{Latch, MESSAGES, Order, Pending};
use gungraun::{library_benchmark, library_benchmark_group, main};
use ruststream::prelude::*;

#[subscriber("orders")]
async fn consume(orders: &[Order], ctx: &mut Context<'_, (), Latch>) -> HandlerOutcome {
    for order in orders {
        black_box((order.id, order.quantity));
        ctx.state().arrived();
    }
    HandlerOutcome::ack()
}

fn app(messages: usize) -> Pending {
    common::queue(messages, |b| b.include(consume.batch(nonzero!(64))))
}

// Runs counted 2613 blocks over 2000 deliveries, 576 of them cold: about 1.02 blocks per delivery,
// one of them the client's frame table. The floor is the count plus 0.1 percent, 2616, stated as
// 1.020 blocks per delivery over a cold 576; one more allocation per delivery would exceed it by
// 2000.
#[library_benchmark(config = common::config_every(1_020, 1_000, 576))]
#[bench::first(app(1))]
#[bench::base(app(MESSAGES))]
#[bench::twice(app(2 * MESSAGES))]
fn service(app: Pending) {
    common::start_and_drain(app);
}

library_benchmark_group!(name = batch_group; benchmarks = service);
main!(library_benchmark_groups = batch_group);
