package main

import (
	"context"
	"log"
	"net"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/config"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/cluster"
	"github.com/Rehtt/mq2/internal/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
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

	// 服务端主动探活客户端，并允许客户端以不低于 10s 的间隔发送 keepalive PING。
	grpcServer := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	pb.RegisterMQServiceServer(grpcServer, svc)
	reflection.Register(grpcServer)

	lis, err := net.Listen("tcp", cfg.Address())
	if err != nil {
		log.Fatalf("监听 %s 失败: %v", cfg.Address(), err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if cfg.ClusterEnabled() && cfg.Seed != "" && !cfg.Bootstrap {
		go joinSeed(ctx, cfg)
	}

	go func() {
		<-ctx.Done()
		log.Println("收到退出信号，开始优雅退出")
		grpcServer.GracefulStop()
	}()

	log.Printf("MQ 服务已启动，监听 %s", cfg.Address())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("gRPC 服务异常退出: %v", err)
	}
	log.Println("服务已退出")
}

func joinSeed(ctx context.Context, cfg *config.Config) {
	req := &pb.JoinRequest{NodeId: cfg.NodeID, RaftAddr: cfg.RaftAddr, GrpcAddr: cfg.Address()}
	for delay := time.Second; ctx.Err() == nil; delay = min(2*delay, 30*time.Second) {
		conn, err := grpc.NewClient(cfg.Seed, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err == nil {
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			_, err = pb.NewMQServiceClient(conn).Join(attempt, req)
			cancel()
			_ = conn.Close()
		}
		if err == nil {
			log.Printf("节点 %s 已通过 %s 加入集群", cfg.NodeID, cfg.Seed)
			return
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("向 %s 发送 Join 失败，%s 后重试: %v", cfg.Seed, delay, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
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
	if cfg.Host == "" || cfg.Host == "0.0.0.0" {
		log.Printf("警告：当前 grpc_addr 为 %s，请通过 --host 配置其他节点可达的地址", cfg.Address())
	}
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
