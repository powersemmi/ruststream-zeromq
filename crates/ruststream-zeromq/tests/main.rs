//! The integration suite, one test binary: each file under `tests/` is a module of it.

// The suite drives the publishers at the broker's own surface, `publish` and `request()`, which
// the core deprecates for services: what a broker refuses is read where the broker returns it.
#![allow(deprecated)]

mod asyncapi;
mod back_pressure;
mod binding_publisher;
mod both_modes_zmq;
mod broken_connection;
mod cancel_safety;
mod conformance_zmq;
mod connect_runtime;
mod dialing_responder;
mod endpoint_paired_twice;
mod envelopes;
mod harness_zmq;
mod header_values;
mod in_process_zmq;
mod integration_zmq;
mod late_name;
mod loopback;
mod lost_copy;
mod peer_leaves;
mod peer_not_ready;
mod peer_restart;
mod publish_handover;
mod publisher_before_subscription;
mod publishers_at_stop;
mod redelivery;
mod reopen;
mod reopen_port_zero;
mod reply_address;
mod reply_destinations;
mod requester;
mod settlement;
mod stalled_requester;
mod ui;
