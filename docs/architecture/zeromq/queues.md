---
title: Queues
sidebar_position: 2
description: "The omq.rs client keeps a queue per peer, 1000 messages by default: a full queue makes PUSH and PUB wait, and a message no filter matches is dropped."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "Where a message waits between two omq.rs sockets, for PUSH/PULL and for PUB/SUB",
  "text": "The diagram as text",
  "pushPull": "PUSH/PULL",
  "pubSub": "PUB/SUB",
  "pushsend": ["PUSH send", "takes the peer", "whose turn it is"],
  "pushwrite": ["Puts the message", "into that peer's", "send queue"],
  "pushkernel": ["Socket buffers", "of the kernel,", "at both ends"],
  "pushrecv": ["PULL recv", "reads its peers'", "queues in turn"],
  "pubsend": ["PUB send", "every subscriber", "whose filter matches"],
  "pubwrite": ["Puts it into each", "one's send queue,", "one after another"],
  "pubkernel": ["Socket buffers", "of the kernel,", "at both ends"],
  "pubrecv": ["SUB recv", "reads what its", "filters let through"],
  "client": ["The omq.rs client keeps a queue per peer:", "1000 messages by default (the high-water mark)"],
  "libzmq": ["libzmq keeps the same marks (SNDHWM, RCVHWM),", "and PUB drops at the mark unless told to wait"],
  "inTurn": "in turn"
};

# Queues

The `omq-tokio` client keeps a send queue per peer, bounded by its high-water mark: 1000 messages,
libzmq's default. A send waits while every peer's queue is full, and the kernel's socket buffers
hold what is in flight.

<Diagram name="queues" words={words} />

A PUSH send takes the next peer in turn and puts the message into that peer's send queue. A queue
with room takes it at once. A peer that reads slowly fills its queue, and then the send waits.

A PULL socket reads a message from each connected peer in turn when it is asked for one. The
client keeps up to `read_ahead` received messages per peer, its receive high-water mark. Past
that it stops reading the peer, the frames stay in the kernel's buffers on this side and on the
sender's, and the peer's send waits.

A PUB send puts the message into the queue of every subscriber whose filter matches, one after
another. The crate sets `xpub_nodrop`, so nothing is dropped for a slow one: the PUB waits for the
slowest subscriber of the address, whatever its topic. A message that matches no filter is dropped
without an error, after waiting its turn.

A send on the connect side before the peer is up is queued to the peer, up to the high-water
mark, and delivered when the peer appears. A socket that is dropped still delivers what it
accepted, as a libzmq socket does; a [shutdown](../../components/broker/shutdown.md) of the broker
gives it five seconds more. The DEALER of a request is the exception: it closes with its request and
drops what is not on the wire yet.

What bounds how far a subscription of this crate reads ahead is
[`read_ahead`](../../components/subscriptions/read-ahead.md), and
[Backpressure](../backpressure.md) draws it.

The high-water marks are the
[zguide's](https://zguide.zeromq.org/docs/chapter2/) ("High-Water Marks"). The client's behaviour
is that of [`omq-tokio`](https://docs.rs/omq-tokio).
