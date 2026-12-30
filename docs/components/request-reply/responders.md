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
Its ROUTER socket reads the identity of the peer behind each request and stamps the request with a [`reply-to`](../wire/identity.md) header that addresses that peer, `zmq-reply:` and the identity in hex.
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

A responder addresses no retry copies of its own, so every responder mount names where they go with [`.out_retry(Publish).to("..")`](../settlement/out-retry.md).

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
