---
sidebar_position: 4
description: "Answer requests on DEALER/ROUTER with an ordinary reply handler, and ask another service from a handler, with a timeout and a later retry."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request and reply

This guide answers requests on DEALER/ROUTER and asks another service from inside a handler.

The example has two services.
The scoring service answers whether an order amount is approved for a customer.
The checkout service asks it about each order it takes.

## The responder

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

[`ZmqRpc`](../components/broker/zmq-rpc.md) is the DEALER/ROUTER pattern.
The responder is the stable side, so it binds, and every requester dials it.
`score` is an ordinary reply handler: it returns the answer, or drops a request without an amount.

A ROUTER socket knows which peer sent each request.
It stamps that peer on the request as a `reply-to` header, and the answer must go there.
So `Score` declares no destination of its own, and `reply("reply")` names only a fallback.
The mount below replaces it for each request.

A responder names where its [retry copies](../components/settlement/out-retry.md) go: `.out_retry(Publish).to("score.retry")`.
`Publish` of `ZmqRpc` carries no copy, so a [responder that retries](../components/request-reply/responders.md#a-responder-that-retries) sends its copies to a queue of its own.
A copy of a request has no address of its own, so `.out_retry(..)` without `.to(..)` does not compile, and a mount with no retry slot is refused at startup.
A responder also takes no [batches](../components/subscriptions/batches.md): `.batch(..)` on it does not compile, because each answer goes to its own peer.

## The transform

The mount puts [`ToRequester`](api:ruststream::runtime::ToRequester) on the reply: `.out_reply(Publish).transform(ToRequester)`.
It sends each answer to the request's `reply-to` address, with the request's `correlation-id`, which the requester matches the answer by.
It names the destination per delivery, which a transform may do only where the reply type declares none.
So a named reply type and `ToRequester` do not compile together.
[Responders](../components/request-reply/responders.md) says more.

An answer to a peer that has gone is refused with an error naming its address.
The responder learns that its answer arrived nowhere; on a fan-out, an unmatched message is dropped without a word.

## The requester

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/request_reply_client.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply_client.rs#requester"
```

</TabItem>
</Tabs>

`check` takes an `Out<impl Requester>` parameter, and the mount site binds it to the `Request` policy of `ZmqRpc` with `.out(DefaultSlot, ask)`.
The `scoring` broker dials the scoring service and has no subscription; it only asks.
`scoring.message(&request).request().response()` sends a typed [request](../components/request-reply/index.md) over a DEALER socket of its own and reads the answer that carries the same `correlation-id`.
`ScoreRequest` names its address and its response, `Score`, and the codec writes and reads the JSON the scoring service speaks.

## Timeouts

A request that gets no response in `ASK_TIMEOUT` ends in an error, and the error [says whether it was sent](../components/request-reply/index.md#how-a-request-ends).
`check` drops an order only when the answer does not decode.
On every other error it returns [`retry_after(ASK_AGAIN)`](../components/settlement/retries.md), and the order comes back ten seconds later.
`max_attempts` caps the tries at three.
This is the Lazy Pirate pattern of the [ZeroMQ guide](https://zguide.zeromq.org/docs/chapter4/#Client-Side-Reliability-Lazy-Pirate-Pattern), with the framework keeping the count.
A request that was sent may have run, so the repeated request can run twice: a request must be safe to send twice.

A request, a reply and every other publish are safe to cancel ([Cancellation](../components/publishing/cancellation.md)).
A handler bounds a request through its timeout.

## Testing

The scoring service's tests send requests as a requester's DEALER would and check how `score` settled them.
The checkout test runs with no scoring service in process, so its request times out.
It checks that `check` asked for a retry, and that the copy came back after `ASK_AGAIN` with a retry count of one.
The clock is paused, so the timeout and the delay pass at once.
[Testing a ZeroMQ service](testing.md) covers the harness.
