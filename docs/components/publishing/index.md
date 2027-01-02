---
title: Publishing
description: "Each pattern's Publish sends the three frames and nothing else; a send waits for room in the peer's queue."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Publishing

Each pattern's `Publish` sends the three frames and nothing else; a send waits for room in the peer's queue.

Each pattern ships one publish policy: [`ZmqQueuePublish`](api:ruststream_zeromq::queue::ZmqQueuePublish), [`ZmqFanoutPublish`](api:ruststream_zeromq::fanout::ZmqFanoutPublish) and [`ZmqRpcPublish`](api:ruststream_zeromq::rpc::ZmqRpcPublish).
The pattern's [prelude](../broker/prelude.md) offers it as `Publish`, and the crate prelude offers all three under their own names.
A mount site names it wherever a registration publishes: `.out_reply(Publish)` for a reply, `.out(Slot, Publish).build()` for a slot, `.out_retry(Publish)` for [retry copies](../settlement/out-retry.md).
The policy holds no connection.
At startup the runtime pairs it with the connected broker into a live publisher, such as [`ZmqQueuePublisher`](api:ruststream_zeromq::queue::ZmqQueuePublisher).
To publish through another broker of the service, the mount site binds the policy to it with `bindable()` and `.bind(Publish)`.
[Pipelines with PUSH/PULL](../../guides/pipelines.md) publishes a worker's results to a sink this way.

A publish sends the message in its [envelope](../wire/envelopes.md), by default the [three frames](../wire/index.md): its name, its headers and the payload the codec wrote.
The payload frame is the buffer the codec wrote, handed to the client without a copy.
A payload the client keeps inside the message itself, up to 62 bytes, is copied there, which is cheaper than a shared buffer.
When it writes to a socket, the client also gathers small messages into one buffer.
A ZMTP send takes the frames and nothing else, so every publisher declares `Options = ()`, and the publish builder carries the core's steps alone.
A handler body therefore imports `ruststream::prelude::*` alone and bounds its publisher with the capability it needs.

A publisher on the bind side attaches its socket when the service starts, so a peer that dials it connects before the first message.
Each peer's send queue is bounded by the client's high-water mark, 1000 messages, and a publish waits while every peer's queue is full.
A publisher that dials attaches on its first publish, and a message sent before its peer is up is queued to the peer and delivered when it appears.
A publisher is made once and kept.
Queue publishers made one after another while nobody listens send through one socket and its one queue, so a publish waits for room there as it does for a kept publisher.
A name nobody knows yet is different: there is no address to queue for, so the publish is not queued.
It waits five seconds for the name and then fails with [`ZmqError::Send`](../broker/errors.md), carrying the message back whole; publishes made meanwhile wait the same five seconds together, and the next one looks the name up again.
On the bind side, a queue's publish with no peer fails after five seconds with [`ZmqError::Send`](../broker/errors.md), "no connected peer", and the error carries the message back whole.
A publish of that queue already waiting for room is held to the same rule: it fails five seconds after the last peer has left, and a peer that arrives within them takes the message.
A connected peer that reads slowly holds the publish as long as it needs.
The window is a constant of the crate, and a publish into a queue with room never looks at the clock.

Who receives the message is the pattern's rule.
On [`ZmqQueue`](../broker/zmq-queue.md) one peer takes it, in turn.
On [`ZmqFanout`](../broker/zmq-fanout.md) every subscriber whose filter is a prefix of the name takes a copy, a PUB waits for its slowest subscriber of any topic, and a message no subscriber matches is dropped without an error.
On [`ZmqRpc`](../broker/zmq-rpc.md) the publisher sends [replies](../request-reply/responders.md) only, and a [request](../request-reply/index.md) goes through the `Request` policy.
A publish is one send of one message, and every publish is safe to cancel, as [Cancellation](./cancellation.md) describes.

## Example

A worker announces each shipped order on a fan-out it binds itself.
A peer that subscribes to `orders.shipped`, or to the prefix `orders`, receives every announcement.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_publishing_publish.rs#handler"
```

```rust reference="examples/zmq_publishing_publish.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_publishing_publish.rs#handler"
```

```rust reference="examples/manual/zmq_publishing_publish.rs#app"
```

</TabItem>
</Tabs>
