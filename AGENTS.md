# AGENTS.md

本文件给在本仓库写代码的 agent（如 Codex）看。

## 项目
`github.com/Rehtt/mq2`：Go 实现的消息队列，gRPC 接口，支持单机和基于 `hashicorp/raft` 的分片集群。

- `internal/broker/`：单机 broker、订阅（推/拉、ACK、延时、流控）、消息存储与落盘
- `internal/cluster/`：一致性哈希分片、每个 shard 一个 Raft 组、FSM、快照、leader 转发
- `internal/service/`：gRPC 服务实现，单机和集群二选一
- `pkg/client/`：Go 客户端 SDK
- `proto/`：protobuf 定义；`api/mq/`、`internal/broker/persistpb/`、`internal/cluster/clusterpb/` 是生成代码

## 命令
- `make test`：`go test -v -race ./...`
- `make lint`：gofmt 检查 + golangci-lint
- `make proto` / `make proto-internal` / `make proto-cluster`：重新生成 protobuf 代码

沙箱里如果 go 命令写不了默认缓存目录，用 `GOCACHE=$PWD/.cache/go-build` 前缀运行。
沙箱里运行 golangci-lint 或 `make lint` 时，再加上 `GOLANGCI_LINT_CACHE=$PWD/.cache/golangci-lint`。

## 约定
- 注释、日志、错误信息使用中文，和现有代码保持一致。
- 不要手改 `*.pb.go`，改 `.proto` 后用 make 目标重新生成。
- 修 bug 必须附带能复现该问题的测试；新测试必须在 `-race` 下通过且不依赖外部服务（gRPC 测试用 `google.golang.org/grpc/test/bufconn`）。
- 只改任务说明里列出的范围，不做顺手重构，不加没要求的功能。
- 不要 `git commit`，提交由人工审查后完成。
- 改完运行 `gofmt -w` 处理过的文件，确保 `make lint` 和 `make test` 通过。
