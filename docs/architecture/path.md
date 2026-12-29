---
title: Path
sidebar_position: 4
description: "The way of one ZeroMQ message through a RustStream service: the socket, the receive queue, the handler, the reply's frames and the send."
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "The path of one ZeroMQ message that is answered, from the peer's frames to the reply's frames",
  "text": "The diagram as text",
  "peer": ["Peer", "sends three frames"],
  "driver": ["Subscription", "reads one message from its socket"],
  "read": ["ZmqMessage", "name, headers, and the payload frame"],
  "channel": ["Receive queue", "read_ahead per peer"],
  "dispatch": ["Dispatch", "one at a time, or a batch"],
  "decode": ["Decode", "read in place from the payload frame"],
  "body": ["Handler", "async fn under #[subscriber]"],
  "encode": ["Reply", "encoded into a buffer it hands over"],
  "frames": ["Frames", "the buffer becomes the payload frame"],
  "publisher": ["Publisher", "sends, queued to the peer"],
  "settle": ["Settlement", "ack answers Unsupported"]
};

# Path

The way of one ZeroMQ message through a RustStream service: the receive queue, the subscription,
the handler, the reply's frames and the send.

<Diagram name="path" words={words} />

A subscription receives one message at a time from its socket. It splits the
[frames](../components/wire/index.md) into a name, the headers and the payload. The payload is the received frame itself, not a copy,
and the handler's input is decoded from it in place.

Until then the message waits in the client's receive queue, up to
[`read_ahead`](../components/subscriptions/read-ahead.md) per peer, and the dispatch loop takes it
from there. A
[batch handler](../components/subscriptions/batches.md) gets the messages already received,
up to the size the mount site names, or what arrived within 20 milliseconds of the first.

The handler's reply is encoded into a buffer the publisher takes over. The buffer becomes the
payload frame, and the name and the headers go in frames of their own in front of it. A payload of
up to 62 bytes is copied into the message, where the client keeps it, which is cheaper than a shared
buffer. When it writes to a socket, the client also gathers small messages into one buffer. A [publisher](../components/publishing/index.md) on the bind side attached its socket at
startup; one that dials attaches it on its first publish. A send that finds no peer connected yet is queued to the peer when the endpoint dials, and
delivered when the peer appears; on the bind side it waits up to five seconds for a peer, and
then fails with an error naming the destination.

The delivery settles after the reply. ZeroMQ has nothing to settle, so the ack answers
`Unsupported` at once, as [Settlement](settlement.md) draws. What a message costs on this path,
in instructions and allocations, is on [Benchmarks](benchmarks/index.md#cost-of-the-code).
