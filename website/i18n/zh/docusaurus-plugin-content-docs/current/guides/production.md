---
title: 在生产环境中运行
sidebar_position: 8
description: "在生产环境中运行 ZeroMQ 服务：从环境变量读取端点、启动顺序、预读与背压、安全以及关闭。"
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 在生产环境中运行

ZeroMQ 在服务之间没有服务器，因此原本由 Broker 决定的事情改由部署来决定：谁来监听，服务按什么顺序启动，以及慢消费者能缓冲多少。

## 来自环境变量的端点 {/* #endpoints-from-the-environment */}

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/production.rs#settings"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/production.rs#settings"
```

</TabItem>
</Tabs>

端点和预读上限就是服务的全部 ZeroMQ 配置。
`Settings` 从部署设置的环境变量中读取它们，每一项都有默认值。
`from_vars` 以函数形式接收查找操作，因此测试可以传入自己的值，而不触碰进程的环境变量。

<Tabs groupId="api">
<TabItem value="macros" label="宏">

```rust title="src/main.rs" reference="examples/guide/production.rs#service"
```

</TabItem>
<TabItem value="manual" label="手写">

```rust title="src/main.rs" reference="examples/manual/guide/production.rs#service"
```

</TabItem>
</Tabs>

工作者绑定 `JOBS_BIND`，并拨号连接位于 `SINK_ADDR` 的汇集器。
`tcp://0.0.0.0:5555` 在所有网络接口上监听；`tcp://10.0.0.5:5555` 只在一个接口上监听。
`ipc:///run/jobs.sock` 是供同一主机上的服务使用的 Unix 套接字。
连接的哪一端是 Broker 类型的一部分，因此地址由部署选择，这一端由代码选择。

## 启动顺序 {/* #startup-order */}

绑定的订阅在启动时打开它的端口；端口被另一个进程占用时，启动以 [`ZmqError::Endpoint`](../components/broker/startup.md) 失败。
拨号连接的订阅在对端开始监听之前就已打开，客户端在后台持续拨号，直到对端出现。
因此拨号连接的服务可以先于它所连接的对端启动。

对端常常用名称而不是地址来指定，在 Docker Compose 或 Kubernetes 中，名称随对端一起出现。
拨向尚无人知晓的名称的订阅照样打开，它最多等五秒以取得第一次查询的结果。
之后它在后台反复查询该名称，直到名称出现：第一次间隔 100 毫秒，之后每次加倍，最长 10 秒。
每次查不到都记录一条带端点的警告日志，拼错的名称因此一直可见。
本身就有误的地址（例如缺少端口）会让启动失败。

绑定一端的发布者从服务启动时就开始监听，因此拨号连接它的对端能在第一条消息之前连上。
拨号连接的发布者在第一次发布时接入，对端出现之前发送的消息会排入发往该对端的队列，最多到 1000 条消息的高水位，对端出现后投递。
发往尚无人知晓的名称的发布不会排队，因为还没有可以排入的地址。
它等待该名称五秒，然后以 [`ZmqError::Send`](../components/broker/errors.md) 失败，并交还消息。
绑定一端的发送在没有已接入对端时，五秒后以 [`ZmqError::Send`](../components/broker/errors.md) 失败，错误中写明目的地。
队列中已经在等待空位的发送也一样：最后一个对端离开五秒后以同样的错误失败。

## 对端重启 {/* #peer-restarts */}

对于每个套接字，客户端都会自动重新拨号已丢失的对端。
拨号连接的发布者，无论是队列还是广播，都能到达重启后的对端，中间没有失败的发布。
拨号连接的订阅，无论是 PULL 还是 SUB，都能再次从重启后的对端接收。
垂死的连接已经接收的消息会随它一起丢失。

## 预读与背压 {/* #read-ahead-and-back-pressure */}

订阅最多领先处理器 [`read_ahead`](../components/subscriptions/read-ahead.md) 次投递读取，默认 1000。
超出这个上限后客户端停止读取该对端，套接字缓冲区填满，发送方随之等待。
因此慢的处理器会让发送方放慢，而不会让服务的内存增长。
在 PUB/SUB 上，等待的发送方是发布者，它被该地址上最慢的订阅者拖住，不论对方订阅的是哪个主题。
停止读取的订阅者会让该地址上的所有主题停下来，直到它离开，因此需要独立运行的消息流应使用[单独的地址](../components/broker/zmq-fanout.md)。
这个上限按 Broker 设置，这里取自 `ZMQ_READ_AHEAD`。

## 安全 {/* #security */}

客户端协商 NULL 机制：对端无需凭据即可连接，流量以明文字节传输。
因此服务要运行在它信任的网络中，或运行在隧道中：VPN、WireGuard 或 SSH 隧道。
生成的 AsyncAPI 文档报告每个端点的主机和端口，不带凭据（[Server](../components/asyncapi/server.md)）。

## 关闭 {/* #shutdown */}

关闭时，服务停止它的订阅，并关闭它的套接字。
它会先让正在运行的处理器执行完，因此在发布中等待或等待请求响应的处理器会推迟关闭。
[`shutdown_timeout`](api:ruststream::runtime::RustStream::shutdown_timeout) 为这段等待设定上限。
此后，先前交出的发布者以 [`ZmqError::NotConnected`](../components/broker/shutdown.md) 失败，而不是向空无一物的连接发送。
被关闭的套接字仍会投递它已接收的消息；[请求](../components/request-reply/index.md)的套接字是例外，它丢弃尚未发到线路上的内容。
Broker 关闭时最多等待其发布者五秒，对端届时仍未取走的消息会丢失。
在处理器之外等待响应的请求，会在它的 broker 关闭时结束。
Broker 的关闭在正在关闭的套接字让出地址后返回；不读取数据的对端最多让它推迟五秒。
各个 Broker 依次关闭，每个各有自己的五秒。
每一次发布都可以安全地取消（[取消](../components/publishing/cancellation.md)）；请求由它的超时限定。

## 测试配置 {/* #testing-the-configuration */}

测试用 `from_vars` 构建 `Settings`。
一个测试检查空环境下的默认值。
另一个测试在 `TestApp::start` 下启动配置好的服务，并检查结果到达了汇集器。
进程内模式不打开套接字，因此这些地址不必存在。
