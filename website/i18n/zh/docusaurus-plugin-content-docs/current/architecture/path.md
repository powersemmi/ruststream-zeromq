---
title: 路径
sidebar_position: 4
description: "一条 ZeroMQ 消息穿过 RustStream 服务的路径：接收队列、订阅、处理器、回复的帧和发送。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "一条得到回复的 ZeroMQ 消息的路径，从对端的帧到回复的帧",
  "text": "以文字阅读本图",
  "peer": ["对端", "发送三帧"],
  "driver": ["订阅", "从自己的套接字读取一条消息"],
  "read": ["ZmqMessage", "名称、消息头和载荷帧"],
  "channel": ["接收队列", "每个对端 read_ahead 条"],
  "dispatch": ["分发", "一次一条，或一批"],
  "decode": ["解码", "直接从载荷帧原地读取"],
  "body": ["订阅者处理器", "#[subscriber] 下的 async fn"],
  "encode": ["回复", "编码进它交出的缓冲区"],
  "frames": ["帧", "缓冲区成为载荷帧"],
  "publisher": ["发布者", "发送，排入发往对端的队列"],
  "settle": ["结算", "ack 回答 Unsupported"]
};

# 路径

一条 ZeroMQ 消息穿过 RustStream 服务的路径：接收队列、订阅、处理器、回复的帧和发送。

<Diagram name="path" words={words} />

订阅一次从套接字接收一条消息。它把[帧](../components/wire/index.md)拆成名称、消息头和载荷。载荷就是收到的那一帧本身，而不是副本，处理器的输入直接从它原地解码。

在此之前，消息在客户端的接收队列里等待，每个对端最多 [`read_ahead`](../components/subscriptions/read-ahead.md) 条，分发循环从那里取出它。[批处理器](../components/subscriptions/batches.md)拿到已经收到的消息，数量最多到挂载点指定的大小，或者是第一条消息之后 20 毫秒内到达的消息。

处理器的回复被编码进一个由发布者接管的缓冲区。这个缓冲区成为载荷帧，名称和消息头各占一帧放在它前面。不超过 62 字节的载荷由客户端直接存放在消息内部，为此复制一次，代价低于共享缓冲区。写入套接字时，客户端还会把小消息合并到一个缓冲区里。绑定一端的[发布者](../components/publishing/index.md)在启动时已接入自己的套接字，拨号连接的发布者在第一次发布时接入。还找不到已连接对端的发送，会在端点拨号时排入发往该对端的队列，对端出现后投递；在绑定一端，发送最多等待对端五秒，之后失败，错误中写明目的地。

投递在回复之后结算。ZeroMQ 没有可结算的东西，因此 ack 立即回答 `Unsupported`，见[结算](settlement.md)一页的图。一条消息在这条路径上的开销（指令数和内存分配）见[基准测试](benchmarks/index.md)。
