package config

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Host string
	Port int

	// 消息存储相关配置。
	DataDir       string // 为空时只放内存，不落盘
	RetentionDays int    // 0 表示默认 3 天
	MaxStoreBytes int64  // 0 表示不限制

	// 队列内存控制。
	MaxMemoryPct   int   // 按机器总内存的百分比来算，默认 50
	MaxMemoryBytes int64 // 显式指定字节数；大于 0 时优先用这个

	// 集群配置（NodeID 非空时启用集群模式）。
	NodeID     string // 节点唯一标识
	RaftAddr   string // Raft 传输地址，如 ":7000"
	RaftDir    string // Raft 数据目录
	ShardCount int    // 分片数，默认 8
	Bootstrap  bool   // 是否引导新集群
	Seed       string
	JoinAddrs  []string // 要加入的已有集群节点 gRPC 地址
}

// ClusterEnabled 返回是否启用了集群模式。
func (c *Config) ClusterEnabled() bool {
	return c.NodeID != ""
}

func (c *Config) Address() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

// RetentionDuration 把保留天数换算成 time.Duration。
func (c *Config) RetentionDuration() time.Duration {
	d := c.RetentionDays
	if d <= 0 {
		d = 3
	}
	return time.Duration(d) * 24 * time.Hour
}

func Load() *Config {
	cfg := &Config{
		Host:           envOrDefault("MQ_HOST", "0.0.0.0"),
		Port:           envIntOrDefault("MQ_PORT", 9090),
		DataDir:        envOrDefault("MQ_DATA_DIR", "data"),
		RetentionDays:  envIntOrDefault("MQ_RETENTION_DAYS", 3),
		MaxStoreBytes:  int64(envIntOrDefault("MQ_MAX_STORE_BYTES", 0)),
		MaxMemoryPct:   envIntOrDefault("MQ_MAX_MEMORY_PCT", 50),
		MaxMemoryBytes: int64(envIntOrDefault("MQ_MAX_MEMORY_BYTES", 0)),
		NodeID:         envOrDefault("MQ_NODE_ID", ""),
		RaftAddr:       envOrDefault("MQ_RAFT_ADDR", ":7000"),
		RaftDir:        envOrDefault("MQ_RAFT_DIR", "raft-data"),
		ShardCount:     envIntOrDefault("MQ_SHARD_COUNT", 8),
		Bootstrap:      envOrDefault("MQ_BOOTSTRAP", "") == "true",
		Seed:           envOrDefault("MQ_SEED", ""),
	}

	flag.StringVar(&cfg.Host, "host", cfg.Host, "server listen host")
	flag.IntVar(&cfg.Port, "port", cfg.Port, "server listen port")
	flag.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "persistence directory (empty = in-memory only)")
	flag.IntVar(&cfg.RetentionDays, "retention-days", cfg.RetentionDays, "message retention in days (default 3)")
	maxStoreBytes := flag.Int64("max-store-bytes", cfg.MaxStoreBytes, "max message store size in bytes (0 = unlimited)")
	flag.IntVar(&cfg.MaxMemoryPct, "max-memory-pct", cfg.MaxMemoryPct, "max %% of system RAM for in-memory queues (default 50)")
	maxMemBytes := flag.Int64("max-memory-bytes", cfg.MaxMemoryBytes, "explicit memory limit in bytes (overrides pct if > 0)")

	flag.StringVar(&cfg.NodeID, "node-id", cfg.NodeID, "cluster node ID (non-empty enables cluster mode)")
	flag.StringVar(&cfg.RaftAddr, "raft-addr", cfg.RaftAddr, "raft transport bind address")
	flag.StringVar(&cfg.RaftDir, "raft-dir", cfg.RaftDir, "raft data directory")
	flag.IntVar(&cfg.ShardCount, "shard-count", cfg.ShardCount, "number of shards (default 8)")
	flag.BoolVar(&cfg.Bootstrap, "bootstrap", cfg.Bootstrap, "bootstrap a new cluster")
	flag.StringVar(&cfg.Seed, "seed", cfg.Seed, "集群中任一已有节点的 gRPC 地址，非 bootstrap 节点启动后向它发送 Join")
	joinAddrs := flag.String("join", "", "comma-separated gRPC addresses of existing cluster nodes to join")
	flag.Parse()

	cfg.MaxStoreBytes = *maxStoreBytes
	cfg.MaxMemoryBytes = *maxMemBytes
	if *joinAddrs != "" {
		cfg.JoinAddrs = strings.Split(*joinAddrs, ",")
	}

	return cfg
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
