---
sidebar_position: 2
title: connect
description: "ZmqEndpoint::connect makes this process dial: dialing subscriptions share a broker, and a broker that only publishes sends as usual."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# connect

[`ZmqEndpoint::connect`](api:ruststream_zeromq::ZmqEndpoint::connect) makes this process dial: dialing subscriptions share a broker, and a broker that only publishes sends as usual.

Each subscription that dials is a socket of its own on the peer's endpoint.
So one broker takes several of them: two [`ZmqQueue`](../zmq-queue.md) workers dialing one ventilator split its stream, and two [`ZmqFanout`](../zmq-fanout.md) watchers dialing one publisher each receive their own prefix.

A subscription that dials reads from the sending end of its pattern, a ventilator's PUSH socket or a publisher's PUB socket, and that peer takes nothing.
So once a subscription of this service has dialed the endpoint, a publish through the same `ZmqQueue` or `ZmqFanout` is refused with [`ZmqError::Send`](../errors.md), naming the subscription.
For the same reason a dialing subscription's [retry copies](../../settlement/out-retry.md) go where its mount site names.

The endpoint may name a peer that no resolver knows yet, as a service in Docker Compose or Kubernetes does before it is up.
A subscription opens on it, waiting five seconds at most for the first lookup, and dials again in the background, 100 ms later at first and twice as long each time, up to 10 seconds.
Each lookup that finds nothing is logged as a warning with the endpoint; the dialing ends with the subscription and with the broker.
A publish to such a name is not queued: it waits five seconds for the name and fails with [`ZmqError::Send`](../errors.md), the message inside.
A [request](../../request-reply/index.md) looks the name up within its own timeout.
An address that is wrong in itself, such as `tcp://sink` with no port, fails with [`ZmqError::Endpoint`](../errors.md).
Once a name is found the client keeps it and looks it up again at every reconnect, so a peer that moves is followed.

A broker that only publishes, such as a worker's link to the sink that collects its results, dials and sends as usual.

[Pipelines with PUSH/PULL](../../../guides/pipelines.md) runs workers that dial both the ventilator and the sink.

## Example

A pipeline worker dials both ends: the ventilator it pulls jobs from and the sink it pushes results to.
Every copy of the worker runs the same app, so the service scales by starting more of them.
The results and the retry copies of failed jobs leave for the sink.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_broker_connect.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_broker_connect.rs#app"
```

</TabItem>
</Tabs>
