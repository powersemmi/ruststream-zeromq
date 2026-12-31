---
title: 生命周期
sidebar_position: 3
description: "ZmqQueue::new 记录端点，connect 检查它，每个订阅和绑定一端的发布者在启动时接入套接字，拨号连接的发布者在第一次发布时接入。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "Broker 以类型表示的三种状态，以及每次转换在 ZeroMQ 上做什么",
  "text": "以文字阅读本图",
  "states": "Broker",
  "zeromq": "在 ZeroMQ 上",
  "unconnected": ["ZmqQueue::new", "(endpoint)"],
  "connected": ["ConnectedZmqQueue"],
  "closed": ["Closed = ()"],
  "config": ["记录端点，", "不做 I/O"],
  "check": ["检查地址：", "tcp:// 或 ipc://"],
  "subscriptions": ["每个订阅", "绑定或拨号连接", "自己的套接字"],
  "publishers": ["发布者的套接字：", "绑定端在启动时接入，", "拨号端在第一次发布时接入"],
  "flag": ["标记为已关闭"],
  "afterShutdown": ["比连接活得更久的发布者回答", "ZmqError::NotConnected，绝不会静默成功"],
  "dropped": ["被丢弃的订阅关闭它的套接字，", "响应端的套接字则为应答保留"],
  "connect": "connect(self)",
  "shutdown": "shutdown(self)"
};

# 生命周期

[`ZmqQueue::new`](../components/broker/zmq-queue.md) 记录端点，connect 检查它，每个订阅和绑定一端的发布者在启动时接入套接字，拨号连接的发布者在第一次发布时接入。[`ZmqFanout`](../components/broker/zmq-fanout.md) 和 [`ZmqRpc`](../components/broker/zmq-rpc.md) 经历同样的步骤。

<Diagram name="lifecycle" words={words} />

`new` 不做 I/O，因此服务的构建器保持同步。运行时在应用启动时连接 Broker。connect 检查地址是 `tcp://` 还是 `ipc://`，不打开套接字。其他协议方案会让[启动](../components/broker/startup.md)失败，错误中写明这个地址。

每个订阅在打开时接入自己的套接字。在本服务[绑定](../components/broker/endpoint/bind.md)的端点上，订阅在那里监听，系统拒绝绑定就会让启动失败。一个已绑定的端点只归一个订阅：同一个 Broker 上的第二个订阅会被拒绝，错误中写明两者。在本服务[连接](../components/broker/endpoint/connect.md)的端点上，订阅拨号连接它。订阅的对端是该模式的发送端，因此从这时起，通过同一个 Broker 的发布会在拨号之前被拒绝。

只消费的服务不接入发布者套接字。绑定一端的发布者在启动时接入自己的套接字，拨号连接的发布者在第一次发布时接入。对端还没有起来时，发送会排入发往该对端的队列，对端出现后投递。

[关闭](../components/broker/shutdown.md)把连接标记为已关闭，关闭所有响应端的套接字，投递队列与扇出发布者已接收的消息，并在正在关闭的套接字让出地址后返回。投递总共有五秒；对端届时仍未取走的消息会丢失，并记入日志。向本服务自己的订阅发送的发布者不在等待之列。仍在等待空位的发布以 `NotConnected` 结束，并交还消息。关闭后的形态不携带报告。此前交出的发布者从这时起回答 [`ZmqError::NotConnected`](../components/broker/errors.md)。

运行时丢弃订阅时，订阅就停止。丢弃队列订阅或广播订阅会关闭它读取的套接字；该套接字一让出地址，绑定端点上的下一个订阅就完成绑定。响应端订阅关闭时，如果 Broker 上还有另一个响应端订阅打开着，它的套接字随之关闭。最后关闭的响应端订阅保留套接字，供仍在运行的处理器应答，直到下一个响应端订阅打开或 Broker 关闭。
