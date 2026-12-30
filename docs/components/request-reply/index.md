---
title: Request-reply
description: "ZmqRpcRequest, Request in the rpc prelude, gives a handler a requester that sends typed requests over DEALER/ROUTER and reads the correlated response."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request-reply

[`ZmqRpcRequest`](api:ruststream_zeromq::ZmqRpcRequest), `Request` in the [`rpc` prelude](../broker/prelude.md), gives a handler a requester over DEALER/ROUTER.

The handler bounds its slot `Out<impl Requester>` and sends a typed request with `.message(&value).request().response()`.
The request type names its address and its response in `#[outgoing(name = "..", response = ..)]`, and the codec encodes the one and decodes the other.
The mount site gives the slot the `Request` policy, and the runtime pairs it into a [`ZmqRequester`](api:ruststream_zeromq::ZmqRequester) at startup.
A request goes through the slot's transforms and the app's publish layers, as a publish does.
The other side of the exchange is a [responder](./responders.md).

Each request opens a DEALER socket of its own and dials the broker's endpoint, with the frames [Identity frame](../wire/identity.md) shows.
It carries a `correlation-id` header: the one the caller set, or a fresh one.
The response is the first answer on that socket with the same id.

## How a request ends

A request waits 10 seconds unless the policy's [`timeout`](api:ruststream_zeromq::ZmqRpcRequest::timeout) or the `.timeout(..)` step of the call says otherwise.
The time starts with the call and covers the lookup of the responder's name, the wait for the responder and the wait for the response.
The request is sent once a responder is connected.

The error says whether the request may have been carried out.

- [`RequestError::NotSent`](api:ruststream::runtime::RequestError): no peer got the request, so repeating it is safe. A name nobody knows, a refused endpoint, no responder within the time and a shutdown before the sending end this way.
- [`RequestError::TimedOut`](api:ruststream::runtime::RequestError) and [`RequestError::Failed`](api:ruststream::runtime::RequestError): the request may have been carried out, so repeating it may do the work twice.

The broker's shutdown ends a waiting request at once: before the sending as `NotSent`, after it as `Failed`.
A service shuts its brokers down after its handlers have finished, so a request inside a handler [holds the stop](../broker/shutdown.md) until it ends.
A responder that restarts with a request in hand does not answer it, and the request waits out its time.
Running out of time is logged with the address and the name.

Dropping a request before its response withdraws it if it is not on the wire yet.
So a request dropped right after `.request().await` may be lost although the sending gave no error.
A message that expects no response goes through a plain [publish](../publishing/index.md).

[Request and reply](../../guides/request-reply.md) asks a scoring service about each order from inside a handler.

## Example

A handler on a queue asks the greeter for each name it receives, and acknowledges once the answer came back.
It drops the message when the answer does not decode, and retries it on every other error.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/zmq_request_reply.rs#request"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/zmq_request_reply.rs#request"
```

</TabItem>
</Tabs>

The greeter here runs in the same service, on a ROUTER it binds, so the requests dial `tcp://0.0.0.0:5557`.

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
