---
sidebar_position: 2
title: Cancellation
description: "Every publish is cancel-safe: a dropped publish sends nothing and leaves the publisher usable; a request is bounded by its timeout."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Cancellation

Every publish is cancel-safe: a dropped publish sends nothing and leaves the publisher usable, and a request is bounded by its timeout.

A publish waits while the peer applies [back-pressure](../../architecture/backpressure.md), so a caller may drop it before it completes.
The client takes a message whole or not at all, so a publish that is dropped, on [`ZmqQueue`](../broker/zmq-queue.md), on [`ZmqFanout`](../broker/zmq-fanout.md) or as a reply, sends nothing.
The publisher sends the next message as if the dropped one had not been tried.

Dropping a [request](../request-reply/index.md#how-a-request-ends) closes the DEALER socket it goes out on.
So a handler bounds a request through its timeout, which ends the wait and says whether the request was sent.

[Request and reply](../../guides/request-reply.md) gives up on a request through its timeout and asks again later.

## Example

The handler asks the pricing service for a quote and waits at most two seconds.
With no quote in time it settles the order as a retry in thirty seconds, and it drops an order whose quote does not decode.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_publishing_cancellation.rs#handler"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_publishing_cancellation.rs#handler"
```

</TabItem>
</Tabs>
