---
sidebar_position: 6
title: Shutdown
description: "shutdown closes the connected form and frees its addresses; a publisher handed out earlier reports ZmqError::NotConnected and never sends."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Shutdown

`shutdown` closes the connected form; a publisher handed out earlier reports [`ZmqError::NotConnected`](./errors.md) and never sends.

The broker's shutdown returns once the sockets of its dropped subscriptions and publishers have let their addresses go, so the next broker binds them at once.
A queue or a fan-out subscription still open at that moment keeps its address until it is dropped, and so does a publisher that listens on the endpoint itself.
A dropped publisher that listened there, and whose peer does not read, holds the shutdown for six seconds at most; its socket goes on delivering and keeps the address until it is done.
Every [responder](../request-reply/responders.md)'s socket is closed by the shutdown itself, which first delivers the answers it took.
Requesters that do not read them hold the shutdown for five seconds at most in all, and what they have not taken by then is lost.
A message a publish handed to a socket is the socket's to deliver: a socket that is closed or dropped keeps sending what it accepted to a peer that takes it, for as long as the process runs, as a libzmq socket lingers.
The DEALER of a [request](../request-reply/index.md) closes with its request, and what is not on the wire yet goes with it.
The broker's shutdown ends a waiting request at once.
A message still queued when the process exits is lost.
The runtime first stops the subscriptions and lets the handlers in flight finish.
A handler that waits in a publish or for the response to a request is in flight, and the stop waits with it.
A request holds it until the response comes or its time runs out.
On the bind side a queue's publish [gives up](../publishing/index.md) five seconds after its last peer has left, and a fan-out's completes when its last subscriber leaves; a connected peer that does not read holds either one.
On the side that dials it waits until the peer takes the message.
[`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) bounds the stop in every case.
Then it shuts each broker down.
On a queue or a fan-out the service binds itself, a stop waits for the delay of a [`retry_after`](../settlement/retries.md), and the copy is then lost with a warning in the log.
A service that must keep such a copy uses a broker that stores messages.

A publisher can outlive the broker: one a startup hook kept, one a sibling task took from [`RunningApp::publisher`](api:ruststream::runtime::RunningApp::publisher), or a clone of either.
After shutdown, a publish through it returns `ZmqError::NotConnected` with the message it did not send.
An answer and a request after shutdown fail the same way.

[Running in production](../../guides/production.md) covers what a service does at shutdown.

## Example

The service announces on a fan-out that it has started.
The hook's publisher lives as long as the hook; a task that kept it past shutdown would get `ZmqError::NotConnected` from its next publish.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_broker_shutdown.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_broker_shutdown.rs#app"
```

</TabItem>
</Tabs>
