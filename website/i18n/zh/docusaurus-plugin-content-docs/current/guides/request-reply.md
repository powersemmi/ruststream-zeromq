---
title: 请求与回复
sidebar_position: 4
description: "在 DEALER/ROUTER 上用普通的回复处理器应答请求，并在处理器中向另一个服务发出请求，带超时和稍后重试。"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 请求与回复

本指南在 DEALER/ROUTER 上应答请求，并在处理器内部向另一个服务发出请求。

示例包含两个服务。
评分服务回答某个客户的订单金额是否获批。
结账服务为它接收的每个订单向评分服务发出询问。

## 应答方 {/* #the-responder */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply.rs#responder"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply.rs#responder"
```

</TabItem>
</Tabs>

[`ZmqRpc`](../components/broker/zmq-rpc.md) 是 DEALER/ROUTER 模式。
应答方是稳定的一端，所以它绑定，每个请求方都拨号连接它。
`score` 是一个普通的回复处理器：它返回答案，或者丢弃没有金额的请求。

ROUTER 套接字知道每个请求来自哪个对端。
它把这个对端以 `reply-to` 消息头的形式标在请求上，答案必须发往那里。
因此 `Score` 不声明自己的目的地，`reply("reply")` 只指定一个后备目的地。
挂载点为每个请求替换它。

应答方要指定它的[重试副本](../components/settlement/out-retry.md)发往何处：`.out_retry(Publish).to("score.retry")`。
`ZmqRpc` 的 `Publish` 不承载任何副本，因此[需要重试的应答方](../components/request-reply/responders.md#a-responder-that-retries)把副本发到自己的队列。
请求的副本没有自己的地址，因此没有 `.to(..)` 的 `.out_retry(..)` 无法编译，没有重试槽的挂载会在启动时被拒绝。
应答方也不接收批：在它上面调用 `.batch(..)` 无法编译，因为每个答案都发往各自的对端。

## 转换 {/* #the-transform */}

挂载点在回复上放置 [`ToRequester`](api:ruststream::runtime::ToRequester)：`.out_reply(Publish).transform(ToRequester)`。
它把每个答案发往请求的 `reply-to` 地址，并带上请求的 `correlation-id`，请求方依据它匹配答案。
它为每次投递指定目的地，而只有在回复类型没有声明目的地时，转换才能这样做。
因此带名称的回复类型和 `ToRequester` 无法一起编译。
详见[应答方](../components/request-reply/responders.md)。

发给已经离开的对端的答案会被拒绝，错误中写明它的地址。
应答方由此得知它的答案无处可达；而在广播上，不匹配的消息会被悄无声息地丢弃。

## 请求方 {/* #the-requester */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/request_reply_client.rs#requester"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/request_reply_client.rs#requester"
```

</TabItem>
</Tabs>

`check` 接收一个 `Out<impl Requester>` 参数，挂载点用 `.out(DefaultSlot, ask)` 把它绑定到 `ZmqRpc` 的 `Request` 策略。
`scoring` Broker 拨号连接评分服务，没有订阅；它只发出请求。
`scoring.message(&request).request().response()` 通过自己的 DEALER 套接字发送类型化的[请求](../components/request-reply/index.md)，并读取带有相同 `correlation-id` 的答案。
`ScoreRequest` 声明自己的地址和响应类型 `Score`，编解码器读写评分服务所用的 JSON。

## 超时 {/* #timeouts */}

在 `ASK_TIMEOUT` 内没有得到响应的请求以错误结束，错误[表明请求是否已经发出](../components/request-reply/index.md#how-a-request-ends)。
只有当答案无法解码时，`check` 才丢弃订单。
遇到其他任何错误，它返回 [`retry_after(ASK_AGAIN)`](../components/settlement/retries.md)，订单在十秒后回来。
`max_attempts` 把尝试次数限制为三次。
这就是 [ZeroMQ 指南](https://zguide.zeromq.org/docs/chapter4/#Client-Side-Reliability-Lazy-Pirate-Pattern)中的 Lazy Pirate 模式，由框架负责计数。
已经发出的请求可能已被执行，因此重发的请求可能执行两次：请求必须可以安全地发送两次。

请求、回复和其他每一次发布都可以安全地取消（[取消](../components/publishing/cancellation.md)）。
处理器通过请求的超时来限定请求。

## 测试 {/* #testing */}

评分服务的测试像请求方的 DEALER 那样发送请求，并检查 `score` 如何结算它们。
结账服务的测试在进程内运行，没有评分服务，因此它的请求会超时。
测试检查 `check` 要求了重试，并且副本在 `ASK_AGAIN` 之后回来，重试次数为一。
时钟是暂停的，因此超时和延迟瞬间就过去了。
[测试 ZeroMQ 服务](testing.md)讲解了测试套件。
