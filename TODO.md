# TODO

## 集群缺口（下一轮）
- README 三节点示例里 node-2、node-3 没有 `--join`，`peerAddrs` 为空，这两个节点无法把请求转发到 leader。
- `Node.AddVoterToAllShards` 没有调用方，也没有 join RPC，无法动态加节点。
- 集群模式 store 的 TTL 清理依赖各节点本机时钟，副本间结果不确定。

## 本轮刻意推迟
- 单机 `acks.log` 运行期整理不过滤已删除订阅的记录，留到重启时清理。
- 单机重启后 `DeliverCount` 不保留，从 0 开始。
- 消息、ACK 日志没有逐条 fsync，只保证进程重启，不保证断电。
- 集群快照中，正文已从 store 淘汰的订阅条目在恢复时丢弃。
- 集群快照格式不兼容旧版本。
