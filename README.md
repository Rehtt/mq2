# MQ

`MQ` 是一个使用 Go 实现的消息队列，提供基于 gRPC 的服务接口，并包含一个 Go 客户端 SDK。

项目支持两种运行方式：

- 单机模式：所有 `Topic`、`Subscription` 和消息状态维护在单个进程内，可选持久化到本地磁盘。
- 集群模式：按 `topic` 做一致性哈希分片，每个 `shard` 使用 `hashicorp/raft` 复制状态。

当前实现适合本地开发、功能验证和分布式机制实验。集群能力已具备基本骨架，但仍处于偏实验性质的阶段。

## 特性

- `Topic / Subscription` 模型
- 推模式消费和拉模式消费
- `ACK`、可见性超时、超时重投、续期
- 延时消息
- 按消息 ID 查询消息副本
- 消息持久化、TTL 清理；单机模式重启后恢复 topic、订阅和未 ACK 消息
- 基于消费速率和内存预算的简单流控（仅单机模式）
- 一致性哈希分片
- 基于 `hashicorp/raft` 和 BoltDB 的 shard 内复制

## 消息模型

- 生产者向 `Topic` 发布消息。
- 每个 `Subscription` 拥有独立的消费进度和确认状态。
- 同一 `Topic` 下的多个 `Subscription` 为扇出关系。
- 同一 `Subscription` 下的多个消费者为竞争消费关系。

## 架构概览

### 单机模式

单机模式适合本地开发、功能验证和阅读代码：

- 所有元数据和消费状态都保存在一个进程内
- 可选择仅内存运行，或将消息副本持久化到磁盘
- 启动和调试成本最低

### 集群模式

集群模式的基本流程如下：

- `topic` 先通过一致性哈希映射到目标 `shard`
- 每个 `shard` 对应一个独立的 Raft 组
- 写请求在目标 `shard` 的 leader 上提交并复制
- 非 leader 节点会将请求转发到 leader
- 每个 shard 的 leader 会把自己的 gRPC 地址写入 Raft 日志，其他节点据此转发，不依赖静态 `--join` 列表；被转发过来的请求如果到达的节点仍不是 leader，直接返回 `Unavailable`，不会再次转发
- 推模式 `Subscribe` 在集群下由服务端循环执行 Pull（每批最多 64 条，没有消息时等待约 200ms），投递状态经 Raft 复制，failover 后不丢失

超时重投、延时消息到期和 TTL 淘汰都按 Raft 日志中的时间执行：leader 有到期工作时提交一条 tick 命令（约每 200ms 检查一次），所有副本按同一时间处理，时间不会倒退。

当前集群实现覆盖分片、复制、leader 转发和动态加节点。移除节点、监控、鉴权和运维能力仍需完善，已知问题见 [`TODO.md`](TODO.md)。

Raft 快照保存每个订阅的未完成消息状态（待投递、溢出、延时、未确认及其租约期限）、最近一次 tick 时间和节点地址表，快照恢复后已 ACK 的消息不会重新投递。快照格式与早期版本不兼容，升级时需清空 `--raft-dir`。

## 快速开始

### 环境要求

- Go `1.26+`
- `protoc`
- `protoc-gen-go`
- `protoc-gen-go-grpc`

其中 protobuf 相关工具仅在修改 `proto` 文件时需要。

### 启动单机服务

```bash
go run ./cmd/server/
```

默认监听地址为 `0.0.0.0:9090`。

也可以通过命令行参数或环境变量覆盖：

```bash
go run ./cmd/server/ --host 127.0.0.1 --port 8080

MQ_HOST=127.0.0.1 MQ_PORT=8080 go run ./cmd/server/
```

### 运行示例

启动服务后，在另一个终端执行：

```bash
go run ./cmd/example/
```

示例程序覆盖以下能力：

- 推模式消费
- 拉模式消费
- 延时消息
- 可见性超时续期
- 按消息 ID 查询

## 配置

### 单机模式参数

| 参数 | 环境变量 | 默认值 | 说明 |
|------|----------|--------|------|
| `--host` | `MQ_HOST` | `0.0.0.0` | gRPC 监听地址 |
| `--port` | `MQ_PORT` | `9090` | gRPC 监听端口 |
| `--data-dir` | `MQ_DATA_DIR` | `data` | 消息持久化目录；为空时仅使用内存 |
| `--retention-days` | `MQ_RETENTION_DAYS` | `3` | 消息保留天数 |
| `--max-store-bytes` | `MQ_MAX_STORE_BYTES` | `0` | 消息存储上限，`0` 表示不限 |
| `--max-memory-pct` | `MQ_MAX_MEMORY_PCT` | `50` | 内存队列可使用的系统内存百分比 |
| `--max-memory-bytes` | `MQ_MAX_MEMORY_BYTES` | `0` | 显式指定内存上限，优先级高于百分比配置 |

### 集群模式参数

当 `--node-id` 非空时，服务以集群模式启动。

集群模式下，上一节的 `--data-dir`、`--retention-days`、`--max-store-bytes`、`--max-memory-pct`、`--max-memory-bytes` 不生效：消息保留期固定为默认的 3 天，不限存储大小和队列内存，状态只保存在 `--raft-dir` 中。

| 参数 | 环境变量 | 默认值 | 说明 |
|------|----------|--------|------|
| `--node-id` | `MQ_NODE_ID` | 空 | 节点唯一标识；非空即启用集群模式 |
| `--raft-addr` | `MQ_RAFT_ADDR` | `:7000` | Raft 传输地址 |
| `--raft-dir` | `MQ_RAFT_DIR` | `raft-data` | Raft 数据目录 |
| `--shard-count` | `MQ_SHARD_COUNT` | `8` | 逻辑分片数量 |
| `--bootstrap` | `MQ_BOOTSTRAP` | `false` | 是否引导新集群 |
| `--join` | 无 | 空 | 初始集群的其他节点，格式为 `nodeID@raftAddr@grpcAddr`，多个以逗号分隔。bootstrap 节点用它生成初始成员；其他节点用它作为 gRPC 地址的后备 |
| `--seed` | `MQ_SEED` | 空 | 集群中任一已有节点的 gRPC 地址。非 bootstrap 节点启动后向它发送 `Join`，失败会退避重试 |

每个 shard 的 Raft 端口是 `--raft-addr` 的端口加上 shard 编号，例如 `127.0.0.1:7000` 配合 4 个 shard 会占用 7000–7003。`--host` 要填其他节点能访问到的地址，节点间转发和 `Join` 都使用 `host:port`。

### 本地三节点示例

节点 1：

```bash
go run ./cmd/server/ \
  --host 127.0.0.1 \
  --port 9090 \
  --node-id node-1 \
  --raft-addr 127.0.0.1:7000 \
  --raft-dir ./data/node-1 \
  --shard-count 4 \
  --bootstrap \
  --join "node-2@127.0.0.1:7100@127.0.0.1:9091,node-3@127.0.0.1:7200@127.0.0.1:9092"
```

节点 2：

```bash
go run ./cmd/server/ \
  --host 127.0.0.1 \
  --port 9091 \
  --node-id node-2 \
  --raft-addr 127.0.0.1:7100 \
  --raft-dir ./data/node-2 \
  --shard-count 4 \
  --join "node-1@127.0.0.1:7000@127.0.0.1:9090,node-3@127.0.0.1:7200@127.0.0.1:9092"
```

节点 3：

```bash
go run ./cmd/server/ \
  --host 127.0.0.1 \
  --port 9092 \
  --node-id node-3 \
  --raft-addr 127.0.0.1:7200 \
  --raft-dir ./data/node-3 \
  --shard-count 4 \
  --join "node-1@127.0.0.1:7000@127.0.0.1:9090,node-2@127.0.0.1:7100@127.0.0.1:9091"
```

### 动态加入新节点

集群运行后，新节点不需要 `--bootstrap` 和 `--join`，只要用 `--seed` 指向任一已有节点。`--shard-count` 必须与集群一致：

```bash
go run ./cmd/server/ \
  --host 127.0.0.1 \
  --port 9093 \
  --node-id node-4 \
  --raft-addr 127.0.0.1:7300 \
  --raft-dir ./data/node-4 \
  --shard-count 4 \
  --seed 127.0.0.1:9090
```

收到 `Join` 的节点会在自己是 leader 的 shard 上添加 voter，其余 shard 转发给对应的 leader。

## Go 客户端

客户端 SDK 位于 `pkg/client`，常用入口为 `Client`、`Producer` 和 `Consumer`。

### 建立连接与资源管理

```go
import mqclient "github.com/Rehtt/mq2/pkg/client"

c, err := mqclient.New("localhost:9090")
if err != nil {
    return err
}
defer c.Close()

if _, err := c.CreateTopic(ctx, "orders"); err != nil {
    return err
}

if _, err := c.CreateSubscription(ctx, "order-processor", "orders", 30*time.Second); err != nil {
    return err
}

topics, err := c.ListTopics(ctx)
```

### 发布消息

```go
producer := c.NewProducer("orders")

id, err := producer.Send(
    ctx,
    []byte(`{"id":1}`),
    map[string]string{"type": "new"},
)

ids, err := producer.SendBatch(ctx,
    &mqclient.OutgoingMessage{Payload: []byte("msg-1")},
    &mqclient.OutgoingMessage{
        Payload:    []byte("msg-2"),
        Attributes: map[string]string{"k": "v"},
    },
)
```

发送延时消息：

```go
id, err := producer.SendDelay(ctx, []byte("delayed"), nil, 5*time.Second)
```

### 推模式消费

```go
consumer := c.NewConsumer("order-processor",
    mqclient.WithAutoAck(true),
    mqclient.WithConcurrency(4),
    mqclient.WithReconnect(true),
)

err := consumer.Start(ctx, func(ctx context.Context, msg *mqclient.Message) error {
    fmt.Printf("id=%s payload=%s\n", msg.ID, string(msg.Payload))
    return nil
})
```

### 拉模式消费

```go
consumer := c.NewConsumer("order-processor")

msgs, err := consumer.Pull(ctx, 10, 30*time.Second)
if err != nil {
    return err
}

for _, msg := range msgs {
    if err := process(msg); err != nil {
        continue
    }
    if err := consumer.Ack(ctx, msg.ID); err != nil {
        return err
    }
}
```

### ACK 续期

```go
err := consumer.ExtendAck(ctx, 10*time.Second, messageID)
```

### 按消息 ID 查询

```go
msg, err := c.GetMessage(ctx, messageID)
```

`GetMessage` 查询的是消息存储副本，只要消息尚未被清理，无论是否已消费完成，都可以返回结果。

## 使用 `grpcurl` 调试

服务端启用了 gRPC reflection，可以直接使用 `grpcurl` 调试接口：

```bash
grpcurl -plaintext localhost:9090 list

grpcurl -plaintext -d '{"name":"test"}' \
  localhost:9090 mq.MQService/CreateTopic

grpcurl -plaintext localhost:9090 mq.MQService/ListTopics

grpcurl -plaintext -d '{"topic":"test","messages":[{"payload":"aGVsbG8="}]}' \
  localhost:9090 mq.MQService/Publish
```

消费链路示例：

```bash
grpcurl -plaintext -d '{"name":"sub-1","topic":"test","ack_deadline_seconds":30}' \
  localhost:9090 mq.MQService/CreateSubscription

grpcurl -plaintext -d '{"subscription":"sub-1","max_messages":10}' \
  localhost:9090 mq.MQService/Pull
```

## 语义说明

- 消费语义当前为 `at-least-once`
- 单机模式设置 `--data-dir` 后，`data-dir` 下有三个文件：`messages.log`（消息副本）、`meta.pb`（topic 和订阅）、`acks.log`（各订阅已 ACK 的消息 ID）。进程重启后，每个订阅中尚未 ACK 的消息（包括重启前已拉取但未确认的）会重新进入队列；订阅只会收到它创建之后发布的消息
- 上述持久化保证的是进程重启，不是断电：写入不做逐条 `fsync`。重启后 `DeliverCount` 从 0 开始；只有仍在保留期内的消息会重新投递
- `--data-dir` 为空时只使用内存，重启后所有状态丢失
- 集群模式的 topic、订阅、消息和消费进度都保存在 `--raft-dir` 的 Raft 日志和快照中，由同一 shard 的所有副本复制；节点重启后通过重放日志恢复，不使用 `--data-dir`
- `ACK` 超时后消息会重新投递，消息 ID 不变，`DeliverCount` 会增加
- 延时消息会在到期后进入可消费状态
- 不同 `Subscription` 之间相互独立
- 同一 `Subscription` 下的多个消费者共享同一消费队列

## 项目结构

```text
mq/
├── api/mq/                 # gRPC 生成代码
├── cmd/
│   ├── example/            # 示例程序
│   └── server/             # 服务入口
├── config/                 # 启动配置
├── internal/
│   ├── broker/             # 单机 broker、订阅与消息存储
│   ├── cluster/            # 分片、Raft 与节点转发
│   └── service/            # gRPC 服务实现
├── pkg/client/             # Go 客户端 SDK
└── proto/                  # protobuf 定义
```

初次阅读代码时，建议优先查看以下文件：

- `internal/broker/subscription.go`
- `internal/broker/store.go`
- `internal/cluster/node.go`
- `internal/cluster/shard.go`
- `internal/service/service.go`

## 开发

常用命令：

```bash
make proto
make fmt
make vet
make lint   # gofmt 检查 + golangci-lint（需安装 v2，用 go1.27 编译）
make test
make server
make example
```

### 重新生成 protobuf 代码

修改 `proto` 后可直接执行：

```bash
make proto
```

如果需要手动生成：

```bash
protoc --go_out=. --go_opt=module=github.com/Rehtt/mq2 \
  --go-grpc_out=. --go-grpc_opt=module=github.com/Rehtt/mq2 \
  proto/mq/mq.proto

protoc --go_out=. --go_opt=module=github.com/Rehtt/mq2 \
  proto/internal/persist.proto

protoc --go_out=. --go_opt=module=github.com/Rehtt/mq2 \
  proto/internal/command.proto
```

