---
sidebar_position: 8
description: "Run a ZeroMQ service in production: endpoints from the environment, startup order, read-ahead and back-pressure, security and shutdown."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Running in production

ZeroMQ has no server between services, so the deployment decides what a broker would otherwise decide: who listens, in which order services start, and how far a slow consumer buffers.

## Endpoints from the environment

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/production.rs#settings"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/production.rs#settings"
```

</TabItem>
</Tabs>

The [endpoints](../components/broker/endpoint/index.md) and the read-ahead bound are the service's whole ZeroMQ configuration.
`Settings` reads them from the environment the deployment sets, with a default for each.
`from_vars` takes the lookup as a function, so a test passes its own values without touching the process environment.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/production.rs#service"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/production.rs#service"
```

</TabItem>
</Tabs>

The worker binds `JOBS_BIND` and dials the sink at `SINK_ADDR`.
`tcp://0.0.0.0:5555` listens on every interface; `tcp://10.0.0.5:5555` listens on one.
`ipc:///run/jobs.sock` is a Unix socket for services on one host.
The side is part of the broker's type, so the deployment chooses the address and the code chooses the side.

## Startup order

A subscription that binds opens its port at startup, and a port another process holds fails the start with [`ZmqError::Endpoint`](../components/broker/startup.md).
A subscription that dials opens before its peer listens, and the client dials in the background until the peer is up.
So a service that dials may start before the peer it dials.

A peer is often named rather than numbered, and in Docker Compose or Kubernetes the name appears with the peer.
A subscription that dials a name nobody knows yet still opens, after waiting five seconds at most for the first answer.
It looks the name up again in the background until it is there, pausing 100 ms at first and twice as long each time, up to 10 seconds.
Each lookup that finds nothing is logged as a warning naming the endpoint, so a misspelt name keeps showing.
An address that is wrong in itself, such as one with no port, fails the start.

A publisher on the bind side listens from the moment the service starts, so a peer that dials it connects before the first message.
A publisher that dials attaches on its first publish, and a message sent before its peer is up is queued to the peer, up to the high-water mark of 1000 messages, and delivered when the peer appears.
A publish to a name nobody knows yet is not queued: there is no address to queue it for.
It waits for the name for five seconds and then fails with [`ZmqError::Send`](../components/broker/errors.md), which gives the message back.
A send on the bind side with no peer attached fails after five seconds with [`ZmqError::Send`](../components/broker/errors.md), naming the destination.
A queue's send that is already waiting for room fails the same way five seconds after the last peer has left.

## Peer restarts

The client dials a lost peer again by itself, for every socket.
A publisher that dials, a queue or a fan-out, reaches a restarted peer with no failed publish in between.
A subscription that dials, PULL or SUB, receives from a restarted peer again.
A message the dying connection had already taken goes with it.

## Read-ahead and back-pressure

A subscription reads at most [`read_ahead`](../components/subscriptions/read-ahead.md) deliveries ahead of its handler, 1000 by default.
Past that bound the client stops reading that peer, the socket buffers fill, and the sender waits.
So a slow handler slows the sender down instead of growing the memory of the service.
On PUB/SUB the waiting sender is the publisher, held back by the slowest subscriber of the address, whatever its topic.
A subscriber that stops reading stops every topic of that address until it leaves, so a stream that has to stand alone gets [an address of its own](../components/broker/zmq-fanout.md).
The bound is set per broker, here from `ZMQ_READ_AHEAD`.

## Security

The client negotiates the NULL mechanism: peers connect without credentials, and traffic travels as plain bytes.
A service therefore runs inside a network it trusts, or inside a tunnel: a VPN, WireGuard, or an SSH tunnel.
The generated AsyncAPI document reports each endpoint's host and port without credentials ([Server](../components/asyncapi/server.md)).

## Shutdown

On shutdown the service stops its subscriptions and closes its sockets.
It lets the handlers in flight finish first, so a handler that waits in a publish or for the response to a request holds the shutdown.
[`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) bounds it.
A publisher handed out earlier then fails with [`ZmqError::NotConnected`](../components/broker/shutdown.md) instead of sending into nothing.
A socket that is closed still delivers what it accepted, except the socket of a [request](../components/request-reply/index.md), which drops what is not on the wire yet.
The broker's shutdown waits for its publishers five seconds at most, and what their peers have not taken by then is lost.
A request that waits outside a handler ends as its broker shuts down.
The broker's shutdown returns once the closing sockets have let their addresses go; a peer that does not read holds it for five seconds at most.
Brokers stop one after another, each with its own five seconds.
Every publish is safe to cancel ([Cancellation](../components/publishing/cancellation.md)); a request is bounded by its timeout.

## Testing the configuration

The tests build `Settings` with `from_vars`.
One checks the defaults of an empty environment.
The other starts the configured service under `TestApp::start` and checks that a result reaches the sink.
The in-process mode opens no socket, so the addresses need not exist.
