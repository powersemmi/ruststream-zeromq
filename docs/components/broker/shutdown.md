---
sidebar_position: 6
title: Shutdown
description: "shutdown closes the connected form and frees its addresses; a publisher handed out earlier reports ZmqError::NotConnected and never sends."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Shutdown

`shutdown` closes the connected form; a publisher handed out earlier reports [`ZmqError::NotConnected`](./errors.md) and never sends.

The broker's shutdown delivers what its queue or fan-out publishers accepted, whether a publisher is still held or already dropped.
It has five seconds for that, counted from the call and shared by all the publishers of the broker.
What a peer has not taken by then is lost, and a warning in the log says so.
This also holds in a process that lives on after the shutdown.
In a running service a dropped publisher goes on delivering with no limit: a slow peer, or one that comes up later, still gets everything.
The brokers of a service stop one after another, each with five seconds of its own, so three brokers whose peers do not take their messages can take fifteen.

The shutdown waits only while something is queued: for a peer that does not read, and, on a queue the service dials, when nobody is at the address.
A publisher that reaches a subscription of the same service is not waited for: nobody reads that subscription once the service stops.
A publisher that listened on the endpoint before the subscription opened still delivers to the peers that dialed it.
One still held at the shutdown drops what it had queued for the subscription once that has closed.
One already dropped keeps it while peers that dialed it are connected, so when only the closed subscription has something queued, the shutdown may wait its five seconds for nothing.
The same holds for either when the code that calls `shutdown` still has the subscription open and does not read it.
With no such peer, what is queued for a closed subscription is dropped by the shutdown, so the next broker on the address gets none of it.
Another process that has taken the address of the closed subscription, and that the publisher is connected to at the shutdown, is a peer like any other: it gets what is queued, within the same five seconds.

The shutdown returns once the sockets of its dropped subscriptions and publishers have let their addresses go, so the next broker binds them at once.
It waits a second at most for an address that its closed socket has not let go.
After that a warning in the log says that the address is still in use, and the shutdown goes on.
A stop of a broker then takes up to six seconds instead of five.
A queue or a fan-out subscription still open at that moment keeps its address until it is dropped.
A publisher that listened on the endpoint lets the address go with the shutdown.
Every [responder](../request-reply/responders.md)'s socket is closed by the shutdown itself, which first delivers the answers it took.
Requesters that do not read them hold the shutdown for five seconds at most in all, and what they have not taken by then is lost.
The DEALER of a [request](../request-reply/index.md) closes with its request, and what is not on the wire yet goes with it.
The broker's shutdown ends a waiting request at once.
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
After shutdown, a publish through it returns `ZmqError::NotConnected` with the message.
A publish that is waiting for room when the broker shuts down ends the same way, at once.
Only a publish that meets the socket already closing returns `ZmqError::NotConnected` without the message; it was not sent.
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
