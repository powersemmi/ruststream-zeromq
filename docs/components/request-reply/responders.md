---
sidebar_position: 1
title: Responders
description: "A responder answers at the reply-to address the ROUTER stamps on each request, through the ToRequester transform."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Responders

A responder answers at the `reply-to` address the ROUTER stamps on each request, through the `ToRequester` transform.

A responder is an ordinary reply handler on a [`ZmqRpc`](../broker/zmq-rpc.md) subscription.
Its ROUTER socket reads the identity of the peer behind each request and stamps the request with a [`reply-to`](../wire/identity.md) header that addresses that peer.
The reply publisher routes an answer to such an address only.
It refuses any other name with [`ZmqError::Send`](../broker/errors.md), so an answer that misses its address fails where it is sent.

The mount puts [`ToRequester`](api:ruststream::runtime::ToRequester) on the reply position: `.out_reply(Publish).transform(ToRequester)`.
It sends each answer to the request's `reply-to`, with the request's `correlation-id`, so the [requester](./index.md) matches the answer to its request.
The answer type derives `Outgoing` without a name: a position offers the naming right only where the type declares no destination.
The name in `reply("reply")` is the fallback that the [document](../asyncapi/reply-address.md) reports.

Both sides speak the same [envelope](../wire/envelopes.md).
A bare [`NoOp`](api:ruststream_zeromq::envelope::NoOp) answer has no place for the `correlation-id` of a framed request, so it is refused and the request times out.

An answer whose requester has gone is refused with `ZmqError::Send`, naming the reply address: its reason is "no route to peer", because the ROUTER holds no peer under that identity.
The ROUTER keeps a queue for each requester, 1000 messages.
An answer to a full queue waits for room, so a requester that falls behind holds its handlers back.
The queue has room again once about half of it has left.

A queue that has had no room for five seconds marks its requester.
The answer fails with `ZmqError::Send`, whose reason says that the requester does not read.
Until that queue has room again, every further answer to this requester fails the same way at once.
So a requester that stops reading costs each handler one wait of five seconds, and the other requesters are answered meanwhile or right after it.

A requester that has fallen behind by more than its queue has to read about half of that queue within five seconds, or its answers begin to fail.
With the default queue that takes more than 100 answers a second, and more still when they are small.
A requester that keeps fewer than 1000 requests unanswered at once never fills its queue, however slowly it reads.

A responder that needs no retry returns its outcome and leaves the request unanswered.
The [requester](./index.md) has a timeout, so it asks again once its time runs out.
A [retry](../settlement/retries.md) is a copy of the request that the service publishes, and `Publish` of `ZmqRpc` carries no copy and no dead letter: it routes to `zmq-reply:` addresses alone.
A mount still fills the retry slot with [`.out_retry(..).to("..")`](../settlement/out-retry.md), because it does not start without one.
[A responder that retries](#a-responder-that-retries) sends its copies to a queue.

[Request and reply](../../guides/request-reply.md) builds a scoring responder this way.

## Example

The greeter answers each request at the peer that sent it.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_request_reply.rs#responder"
```

</TabItem>
</Tabs>

The mount puts `ToRequester` on the reply position.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_request_reply.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_request_reply.rs#app"
```

</TabItem>
</Tabs>

## A responder that retries

A responder retries through a queue of its own service.
The mount names it with `.out_retry(copies).to("greeter.retry")`, where `copies` is a token of a [bound](../broker/endpoint/bind.md) [`ZmqQueue`](../broker/zmq-queue.md) and `greeter.retry` is a subscription on that queue.
A second handler takes the copy there and answers through a token of the `ZmqRpc`, with `ToRequester`.
The copy keeps the request's `reply-to` and `correlation-id`, so the requester matches the answer to its request.
The copy is answered by the replica that took the request: in another one, or after a restart, publishing the answer returns [`ZmqError::Send`](../broker/errors.md).
A responder that closes while another responder of the broker is open takes its socket with it, so a later answer to one of its requests returns that error too.
The last responder to close keeps its socket for late answers until another opens.

ZeroMQ acknowledges nothing, so a plain `retry()` makes a copy only under `max_attempts`, and `retry_after` makes one either way.
The queue takes an [envelope](../wire/envelopes.md) that carries headers, as the default `Frames` does.
A `NoOp` queue has no place for `reply-to` and `correlation-id`, so it refuses the copy, and the copy is lost.
The envelope of the `ZmqRpc` may be either.
A delayed copy waits in the memory of this service: a crash loses it, and the requester asks again.

The delay and the work fit into the requester's timeout.
A copy that comes later is still handled: the work is done although nobody waits for it.
The requester has probably asked again by then, so the work may be done twice.
The [`ZmqRequester`](api:ruststream_zeromq::ZmqRequester) of this crate closes a request's connection when its time runs out.
The late answer is therefore refused with `ZmqError::Send`, "no route to peer", and logged as lost, whether the requester's service still runs or has gone.
A peer that keeps its DEALER socket open after it gave up receives the late answer unasked.

The greeter below answers the names it has loaded and gives any other back with a delay.
An archived name takes longer to load than its requester waits.
A bound endpoint is read by one subscription, so the copies take a queue apart from the one that feeds the requester.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_responder_retry.rs#handlers"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_responder_retry.rs#handlers"
```

</TabItem>
</Tabs>

The mount sends the copies to the second queue and lets its handler answer through the responder.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_responder_retry.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_responder_retry.rs#app"
```

</TabItem>
</Tabs>
