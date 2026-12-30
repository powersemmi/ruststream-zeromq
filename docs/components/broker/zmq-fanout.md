---
sidebar_position: 2
title: ZmqFanout
description: "ZmqFanout is PUB/SUB: every subscription whose name prefixes a message gets a copy, and one that attaches late misses what came before."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# ZmqFanout

[`ZmqFanout`](api:ruststream_zeromq::fanout::ZmqFanout) is PUB/SUB: every subscription whose name prefixes a message gets a copy, and one that attaches late misses what came before.

The subscription's name is its filter, and the filter is a prefix, the protocol's own rule.
`#[subscriber("orders")]` receives `orders.created` and `orders.shipped`, and never `payments.settled`; the [prefixes](../subscriptions/prefixes.md) page covers the rule.
A message that matches no subscription is dropped, and the publisher gets no error.

Nothing is stored.
A subscription that attaches after a publisher has started misses what that publisher sent before it arrived.
This is the slow joiner of ZeroMQ.
A subscription whose connection breaks misses what is published until it is connected again, and the publisher gets no error.
A publisher that reaches a subscription of its own service reads that subscription's filter before its first send, so inside one service nothing is lost to it.

The policy is [`ZmqFanoutPublish`](api:ruststream_zeromq::fanout::ZmqFanoutPublish), offered as `Publish` by [`fanout::prelude`](api:ruststream_zeromq::fanout::prelude).
A PUB socket waits for the slowest subscriber of its address, whatever that subscriber's topic, as [`read_ahead`](../subscriptions/read-ahead.md) describes.
A subscriber that stops reading stops the publishes of every topic on that address until it leaves.
A message that no subscription matches is still dropped, and it waits its turn all the same.

Streams that must not stand behind one another take an address each, and so a `ZmqFanout` each.
A subscriber that stops reading then holds back the publishes to its own address alone.
A handler that publishes to both addresses still stands at the held one, and what it would publish after that waits with it.
A handler that must not stand in a publish gives it up with a timeout of its own, `tokio::time::timeout`: the [dropped publish](../publishing/cancellation.md) has sent nothing.
The other topics of that address stay held.

A [retry copy](../settlement/retries.md) on a fan-out the subscription binds goes back to that subscription's listener and reaches the audience the original had.
A subscription that dials reads from a publisher that takes nothing back, so its mount site names where the copies go, as on [`ZmqQueue`](./zmq-queue.md).

[Broadcast with PUB/SUB](../../guides/broadcast.md) announces finished jobs to watchers that subscribe by prefix.

## Example

An auditor binds a fan-out, and the order services dial it.
Its subscription on `orders` receives every order event, whatever comes after the prefix.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_broker_fanout.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_broker_fanout.rs#app"
```

</TabItem>
</Tabs>
