---
title: 队列
sidebar_position: 2
description: "omq.rs 客户端为每个对端保存一个队列，默认 1000 条消息：队列满时 PUSH 和 PUB 等待，不匹配任何过滤器的消息被丢弃。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "在两个 omq.rs 套接字之间，消息在哪里等待：PUSH/PULL 与 PUB/SUB",
  "text": "以文字阅读本图",
  "pushPull": "PUSH/PULL",
  "pubSub": "PUB/SUB",
  "pushsend": ["PUSH 发送", "选出轮到的", "那个对端"],
  "pushwrite": ["把消息放进", "该对端的", "发送队列"],
  "pushkernel": ["内核的", "套接字缓冲区，", "两端都有"],
  "pushrecv": ["PULL 接收", "轮流读取各对端", "的队列"],
  "pubsend": ["PUB 发送", "发给过滤器匹配的", "每个订阅者"],
  "pubwrite": ["逐一放进", "每个订阅者的", "发送队列"],
  "pubkernel": ["内核的", "套接字缓冲区，", "两端都有"],
  "pubrecv": ["SUB 接收", "读取过滤器", "放行的消息"],
  "client": ["omq.rs 客户端为每个对端保存一个队列：", "默认 1000 条消息（高水位）"],
  "libzmq": ["libzmq 保存同样的高水位（SNDHWM、RCVHWM），", "除非要求等待，否则到达高水位时 PUB 丢弃"],
  "inTurn": "轮流"
};

# 队列

`omq-tokio` 客户端为每个对端保存一个发送队列，以高水位为界：1000 条消息，与 libzmq 的默认值相同。当每个对端的队列都满时，发送会等待，在途的数据由内核的套接字缓冲区保存。

<Diagram name="queues" words={words} />

PUSH 发送选出下一个轮到的对端，把消息放进该对端的发送队列。队列有空位就立即接收。读得慢的对端会填满自己的队列，此后发送就会等待。

PULL 套接字在被要求取一条消息时，轮流从每个已连接的对端读取一条。客户端为每个对端最多保留 `read_ahead` 条已收到的消息，即它的接收高水位。超过这个数量，它就停止读取该对端，帧留在内核的缓冲区里，本端和发送端都有，对端的发送随之等待。

PUB 发送把消息逐一放进每个过滤器匹配的订阅者的队列。本 crate 设置了 `xpub_nodrop`，因此慢的订阅者不会丢失消息：PUB 会等待该地址上最慢的订阅者，不论它订阅的是哪个主题。不匹配任何过滤器的消息会被丢弃，不报告错误，但丢弃之前同样要排队等待。

在拨号一端，对端出现之前的发送会排入发往该对端的队列，最多到高水位，对端出现后投递。被丢弃的套接字仍会投递它已接收的消息，与 libzmq 套接字一样；[Broker 关闭](../../components/broker/shutdown.md)时它最多再有五秒。请求的 DEALER 是例外：它随请求结束而关闭，并丢弃尚未发到线路上的内容。

限制本 crate 的订阅预读多远的，是 [`read_ahead`](../../components/subscriptions/read-ahead.md)，[背压](../backpressure.md)一页画出了它。

高水位的数字来自 [zguide](https://zguide.zeromq.org/docs/chapter2/)（「High-Water Marks」一节）。客户端的行为是 [`omq-tokio`](https://docs.rs/omq-tokio) 的行为。
