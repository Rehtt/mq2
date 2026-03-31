package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/config"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/cluster"
	"github.com/Rehtt/mq2/internal/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg := config.Load()

	var svc *service.Service
	var cleanup func()

	if cfg.ClusterEnabled() {
		svc, cleanup = startCluster(cfg)
	} else {
		svc, cleanup = startStandalone(cfg)
	}
	defer cleanup()

	grpcServer := grpc.NewServer()
	pb.RegisterMQServiceServer(grpcServer, svc)
	reflection.Register(grpcServer)

	lis, err := net.Listen("tcp", cfg.Address())
	if err != nil {
		log.Fatalf("监听 %s 失败: %v", cfg.Address(), err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigCh
		log.Printf("收到信号 %v，开始优雅退出", sig)
		grpcServer.GracefulStop()
	}()

	log.Printf("MQ 服务已启动，监听 %s", cfg.Address())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("gRPC 服务异常退出: %v", err)
	}
	log.Println("服务已退出")
}

func startStandalone(cfg *config.Config) (*service.Service, func()) {
	var memoryLimit int64
	if cfg.MaxMemoryBytes > 0 {
		memoryLimit = cfg.MaxMemoryBytes
	} else {
		sysMem := broker.DetectSystemMemory()
		if sysMem > 0 {
			pct := cfg.MaxMemoryPct
			if pct <= 0 {
				pct = 50
			}
			memoryLimit = sysMem * int64(pct) / 100
			log.Printf("系统内存：%s，队列可用内存：%d%% = %s",
				broker.FormatBytes(sysMem), pct, broker.FormatBytes(memoryLimit))
		}
	}

	b, err := broker.New(broker.StoreConfig{
		RetentionTTL: cfg.RetentionDuration(),
		MaxBytes:     cfg.MaxStoreBytes,
		DataDir:      cfg.DataDir,
	}, memoryLimit)
	if err != nil {
		log.Fatalf("初始化 broker 失败: %v", err)
	}

	log.Printf("单机模式启动：data_dir=%q, retention=%dd, max_bytes=%d",
		cfg.DataDir, cfg.RetentionDays, cfg.MaxStoreBytes)

	return service.New(b), func() { b.Close() }
}

func startCluster(cfg *config.Config) (*service.Service, func()) {
	peers := parsePeers(cfg.JoinAddrs)

	node, err := cluster.NewNode(cluster.NodeConfig{
		NodeID:     cfg.NodeID,
		RaftAddr:   cfg.RaftAddr,
		RaftDir:    cfg.RaftDir,
		GRPCAddr:   cfg.Address(),
		ShardCount: cfg.ShardCount,
		Peers:      peers,
		Bootstrap:  cfg.Bootstrap,
	})
	if err != nil {
		log.Fatalf("初始化集群节点失败: %v", err)
	}

	forwarder := cluster.NewGRPCForwarder()
	node.SetForwarder(forwarder)

	log.Printf("集群模式启动：node_id=%s, raft_addr=%s, shards=%d, bootstrap=%v",
		cfg.NodeID, cfg.RaftAddr, cfg.ShardCount, cfg.Bootstrap)

	return service.NewCluster(node), func() {
		forwarder.Close()
		node.Close()
	}
}

func parsePeers(addrs []string) []cluster.PeerInfo {
	var peers []cluster.PeerInfo
	for _, raw := range addrs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		// 格式: nodeID@raftAddr@grpcAddr
		parts := strings.SplitN(raw, "@", 3)
		if len(parts) == 3 {
			peers = append(peers, cluster.PeerInfo{
				NodeID:   parts[0],
				RaftAddr: parts[1],
				GRPCAddr: parts[2],
			})
		} else {
			log.Printf("忽略无效的 peer 格式: %q（期望 nodeID@raftAddr@grpcAddr）", raw)
		}
	}
	return peers
}
