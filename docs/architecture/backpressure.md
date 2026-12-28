---
title: Backpressure
sidebar_position: 5
description: "A subscription reads its socket at most read_ahead messages ahead of the handler; past that it stops reading, and the wait reaches back to the peer's send."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "A subscription's read-ahead: the message goes down the left column, and a full queue's wait climbs back up the right one to the peer",
  "text": "The diagram as text",
  "peer": ["Peer", "PUSH or PUB send"],
  "kernel": ["Socket buffers", "of the kernel"],
  "driver": ["Subscription", "hands one message on"],
  "channel": ["Receive queue", "read_ahead per peer"],
  "handler": ["Handler", "or workers(n) lanes"],
  "full": ["The queue is full:", "the client stops", "reading that peer"],
  "fills": ["The buffers fill, and", "the TCP window closes"],
  "waits": ["The peer's send", "waits for room"],
  "pub": ["On PUB/SUB the PUB waits for its slowest subscriber", "of any topic; a message no filter matches is dropped"]
};

# Backpressure

A subscription reads its socket at most `read_ahead` messages ahead of the handler; past that it
stops reading, and the wait reaches back to the peer's send.

<Diagram name="backpressure" words={words} />

A subscription takes one message at a time off its socket. The client keeps up to
[`read_ahead`](../components/subscriptions/read-ahead.md) received messages per peer for it, 1000
by default, the receive high-water mark libzmq gives a socket. The broker carries the setting, so
every subscription of that broker reads that far ahead.

When the handler falls behind, a peer's queue fills and the client stops reading that peer. The
frames then stay in the kernel's buffers until they fill. Then TCP stops the sender, and the
peer's send waits until the handler catches up. A slow handler slows the sender down, and this
process's memory stays bounded.

On PUB/SUB the waiting sender is the PUB socket. Its queue per subscriber is bounded too, and
the PUB waits while any subscriber's queue is full, so one slow subscriber holds back every topic
of that address, and one that stops reading stops them until it leaves. A message no subscriber's
filter matches is still dropped, after waiting its turn, as [Queues](zeromq/queues.md) explains.

The handler takes one message at a time unless the mount site asks for more. `workers(n)` runs
`n` handlers side by side, and a free worker takes the next message the subscription hands on. ZeroMQ
messages carry no key, so `workers(n, by_key)` has nothing to hash, and the messages rotate over
the lanes. A [batch](../components/subscriptions/batches.md) closes at the size the mount site
names, or 20 milliseconds after its first message.

A publish waits the same way when the peer reads slowly. A publish that is cancelled while it
waits sends nothing, as [Cancellation](../components/publishing/cancellation.md) describes.
