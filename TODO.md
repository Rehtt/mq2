# TODO

## 集群缺口（下一轮）
- 推模式 `pickBatch` 修改 unacked 不走 Raft，failover 后在途状态丢失，各副本消费状态可能不一致。
- 非 leader 节点上的 `Subscribe` 不转发到 leader；`cluster.IsForwarded` 没有调用方，leader 切换期间转发可能来回循环。
- README 三节点示例里 node-2、node-3 没有 `--join`，`peerAddrs` 为空，这两个节点无法把请求转发到 leader。
- `Node.AddVoterToAllShards` 没有调用方，也没有 join RPC，无法动态加节点。
- 集群模式 store 的 TTL 清理依赖各节点本机时钟，副本间结果不确定。

## 本轮刻意推迟
- 单机 `acks.log` 只在启动时整理，运行期间持续增长。
- 单机重启后 `DeliverCount` 不保留，从 0 开始。
- 消息、ACK 日志没有逐条 fsync，只保证进程重启，不保证断电。
- 集群快照中，正文已从 store 淘汰的订阅条目在恢复时丢弃。
- 集群快照格式不兼容旧版本。
- golangci-lint 2.2.2 在 go1.27 下 panic，升级后再接入 `make lint`。
- `persister.appendAcks`（`internal/broker/persist.go`）部分写入失败时会关闭 `ackFile`，但不会置空或重新打开，之后的 ACK 会一直报错，直到进程重启。
- `meta.pb`、`acks.log`、`messages.log` 重写后 rename 时没有 fsync 父目录。
