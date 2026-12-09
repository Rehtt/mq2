package cluster

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"sync"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/hashicorp/raft"
)

// ErrNoLeader 表示当前没有可用的 leader 处理请求。
var ErrNoLeader = errors.New("没有可用的 leader")

// shardRaftAddr 为每个 shard 计算独立的 Raft 传输地址（basePort + shardID）。
func shardRaftAddr(baseAddr string, shardID int) string {
	host, portStr, err := net.SplitHostPort(baseAddr)
	if err != nil {
		return fmt.Sprintf("%s-shard-%d", baseAddr, shardID)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return fmt.Sprintf("%s-shard-%d", baseAddr, shardID)
	}
	return net.JoinHostPort(host, strconv.Itoa(port+shardID))
}

// PeerInfo 描述集群中的一个节点。
type PeerInfo struct {
	NodeID   string
	RaftAddr string // 每个 shard 共享同一地址（端口偏移由外部处理，或使用同一 transport）
	GRPCAddr string
}

// NodeConfig 用于创建集群节点。
type NodeConfig struct {
	NodeID     string
	RaftAddr   string
	RaftDir    string
	GRPCAddr   string
	ShardCount int
	Peers      []PeerInfo
	Bootstrap  bool

	// 测试用：为每个 shard 预分配的 transport（key = shardID）。
	Transports map[int]raft.Transport
}

// Node 是一个集群节点，管理多个 shard 和路由逻辑。
type Node struct {
	id       string
	grpcAddr string
	ring     *HashRing
	shards   map[int]*Shard

	mu         sync.RWMutex
	subToTopic map[string]string // subscription name → topic name（路由索引）

	peerAddrs map[string]string
	forwarder Forwarder
}

// Forwarder 是节点间请求转发接口。
type Forwarder interface {
	ForwardJoin(ctx context.Context, addr string, req *pb.JoinRequest) error
	ForwardPublish(ctx context.Context, addr string, topicName string, msgs []broker.RawMessage) ([]string, error)
	ForwardPull(ctx context.Context, addr string, subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error)
	ForwardCreateTopic(ctx context.Context, addr string, name string) (broker.TopicSnapshot, error)
	ForwardDeleteTopic(ctx context.Context, addr string, name string) error
	ForwardCreateSubscription(ctx context.Context, addr string, name, topic string, ackDeadline time.Duration) (broker.SubscriptionSnapshot, error)
	ForwardDeleteSubscription(ctx context.Context, addr string, name string) error
	ForwardAcknowledge(ctx context.Context, addr string, subscription string, messageIDs []string) error
	ForwardModifyAckDeadline(ctx context.Context, addr string, subscription string, messageIDs []string, newDeadline time.Duration) error
}

func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 8
	}

	ring := NewHashRing(cfg.ShardCount, 128)
	shards := make(map[int]*Shard, cfg.ShardCount)

	for i := 0; i < cfg.ShardCount; i++ {
		scfg := ShardConfig{
			ID:       i,
			NodeID:   cfg.NodeID,
			GRPCAddr: cfg.GRPCAddr,
			RaftAddr: shardRaftAddr(cfg.RaftAddr, i),
			RaftDir:  cfg.RaftDir,
		}
		if cfg.Transports != nil {
			scfg.Transport = cfg.Transports[i]
		}
		s, err := NewShard(scfg)
		if err != nil {
			for _, prev := range shards {
				prev.Close()
			}
			return nil, fmt.Errorf("创建 shard %d 失败: %w", i, err)
		}
		shards[i] = s
	}

	peerAddrs := make(map[string]string, len(cfg.Peers))
	for _, p := range cfg.Peers {
		peerAddrs[p.NodeID] = p.GRPCAddr
	}

	if cfg.Bootstrap {
		for _, s := range shards {
			servers := make([]raft.Server, 0, len(cfg.Peers)+1)
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(cfg.NodeID),
				Address: s.transport.LocalAddr(),
			})
			for _, p := range cfg.Peers {
				var peerAddr string
				if cfg.Transports != nil {
					peerAddr = fmt.Sprintf("%s-shard-%d", p.NodeID, s.id)
				} else {
					peerAddr = shardRaftAddr(p.RaftAddr, s.id)
				}
				servers = append(servers, raft.Server{
					ID:      raft.ServerID(p.NodeID),
					Address: raft.ServerAddress(peerAddr),
				})
			}
			if err := s.Bootstrap(servers); err != nil {
				log.Printf("shard %d bootstrap: %v (可能已经 bootstrap 过了)", s.id, err)
			}
		}
	}

	return &Node{
		id:         cfg.NodeID,
		grpcAddr:   cfg.GRPCAddr,
		ring:       ring,
		shards:     shards,
		subToTopic: make(map[string]string),
		peerAddrs:  peerAddrs,
	}, nil
}

func (n *Node) SetForwarder(f Forwarder) {
	n.forwarder = f
}

// ─── 路由层：topic 相关操作 ──────────────────────────────────────────────────

func (n *Node) getShard(topicName string) *Shard {
	return n.shards[n.ring.GetShard(topicName)]
}

// shardLeaderGRPCAddr 通过 leader ID 查找复制的 gRPC 地址，缺失时使用静态配置。
func (n *Node) shardLeaderGRPCAddr(s *Shard) (string, error) {
	raftAddr, leaderID := s.raft.LeaderWithID()
	if raftAddr == "" {
		return "", fmt.Errorf("shard %d: %w", s.id, ErrNoLeader)
	}
	if grpcAddr, ok := s.fsm.PeerAddr(string(leaderID)); ok {
		return grpcAddr, nil
	}
	if grpcAddr, ok := n.peerAddrs[string(leaderID)]; ok {
		return grpcAddr, nil
	}
	return "", fmt.Errorf("shard %d: 找不到 leader %s 的 gRPC 地址", s.id, leaderID)
}

// route 在本节点是 leader 时返回 local=true，否则返回首次转发的目标地址。
func (n *Node) route(ctx context.Context, s *Shard) (local bool, addr string, err error) {
	if s.IsLeader() {
		return true, "", nil
	}
	if IsForwarded(ctx) {
		return false, "", fmt.Errorf("shard %d: 请求已被转发过一次，本节点仍不是 leader: %w", s.id, ErrNoLeader)
	}
	if n.forwarder == nil {
		return false, "", fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err = n.shardLeaderGRPCAddr(s)
	return false, addr, err
}

func (n *Node) CreateTopic(ctx context.Context, name string) (broker.TopicSnapshot, error) {
	s := n.getShard(name)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return broker.TopicSnapshot{}, err
	}
	if !local {
		return n.forwarder.ForwardCreateTopic(ctx, addr, name)
	}
	if err := s.CreateTopic(name); err != nil {
		return broker.TopicSnapshot{}, err
	}
	topic, ok := s.GetTopic(name)
	if !ok {
		return broker.TopicSnapshot{}, fmt.Errorf("topic %q 创建后无法读取", name)
	}
	return broker.TopicSnapshot{Name: topic.Name, CreatedAt: topic.CreatedAt}, nil
}

func (n *Node) DeleteTopic(ctx context.Context, name string) error {
	s := n.getShard(name)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return err
	}
	if local {
		return s.DeleteTopic(name)
	}
	return n.forwarder.ForwardDeleteTopic(ctx, addr, name)
}

func (n *Node) GetTopic(name string) (*broker.Topic, bool) {
	return n.getShard(name).GetTopic(name)
}

func (n *Node) ListTopics() []*broker.Topic {
	var all []*broker.Topic
	seen := make(map[int]bool)
	for id, s := range n.shards {
		if seen[id] {
			continue
		}
		seen[id] = true
		all = append(all, s.ListTopics()...)
	}
	return all
}

func (n *Node) Publish(ctx context.Context, topicName string, msgs []broker.RawMessage) ([]string, error) {
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return nil, err
	}
	if local {
		return s.Publish(topicName, msgs)
	}
	return n.forwarder.ForwardPublish(ctx, addr, topicName, msgs)
}

// ─── 路由层：subscription 相关操作 ───────────────────────────────────────────

// subscription 的 shard 归属由其关联的 topic 决定。
// 调用方需要提供 topicName 来确定路由。

func (n *Node) CreateSubscription(ctx context.Context, name, topicName string, ackDeadline time.Duration) (broker.SubscriptionSnapshot, error) {
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return broker.SubscriptionSnapshot{}, err
	}
	var snapshot broker.SubscriptionSnapshot
	if local {
		if err := s.CreateSubscription(name, topicName, ackDeadline); err != nil {
			return broker.SubscriptionSnapshot{}, err
		}
		sub, ok := s.GetSubscription(name)
		if !ok {
			return broker.SubscriptionSnapshot{}, fmt.Errorf("subscription %q 创建后无法读取", name)
		}
		snapshot = broker.SubscriptionSnapshot{
			Name: sub.Name, TopicName: sub.TopicName, AckDeadline: sub.AckDeadline, CreatedAt: sub.CreatedAt,
		}
	} else {
		snapshot, err = n.forwarder.ForwardCreateSubscription(ctx, addr, name, topicName, ackDeadline)
		if err != nil {
			return broker.SubscriptionSnapshot{}, err
		}
	}
	n.mu.Lock()
	n.subToTopic[name] = topicName
	n.mu.Unlock()
	return snapshot, nil
}

func (n *Node) DeleteSubscription(ctx context.Context, name string) error {
	topicName := n.topicForSub(name)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, name)
	}
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return err
	}
	if local {
		err = s.DeleteSubscription(name)
	} else {
		err = n.forwarder.ForwardDeleteSubscription(ctx, addr, name)
	}
	if err == nil {
		n.mu.Lock()
		delete(n.subToTopic, name)
		n.mu.Unlock()
	}
	return err
}

func (n *Node) topicForSub(subName string) string {
	n.mu.RLock()
	topic, ok := n.subToTopic[subName]
	n.mu.RUnlock()
	if ok {
		return topic
	}
	// 回退：在所有 shard 中搜索
	for _, s := range n.shards {
		if sub, found := s.GetSubscription(subName); found {
			n.mu.Lock()
			n.subToTopic[subName] = sub.TopicName
			n.mu.Unlock()
			return sub.TopicName
		}
	}
	return ""
}

func (n *Node) Pull(ctx context.Context, subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error) {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return nil, fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return nil, err
	}
	if local {
		return s.Pull(subscription, maxMessages, visibilityTimeout)
	}
	return n.forwarder.ForwardPull(ctx, addr, subscription, maxMessages, visibilityTimeout)
}

func (n *Node) Acknowledge(ctx context.Context, subscription string, messageIDs []string) error {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return err
	}
	if local {
		return s.Acknowledge(subscription, messageIDs)
	}
	return n.forwarder.ForwardAcknowledge(ctx, addr, subscription, messageIDs)
}

func (n *Node) ModifyAckDeadline(ctx context.Context, subscription string, messageIDs []string, newDeadline time.Duration) error {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	local, addr, err := n.route(ctx, s)
	if err != nil {
		return err
	}
	if local {
		return s.ModifyAckDeadline(subscription, messageIDs, newDeadline)
	}
	return n.forwarder.ForwardModifyAckDeadline(ctx, addr, subscription, messageIDs, newDeadline)
}

func (n *Node) GetSubscription(name string) (*broker.Subscription, bool) {
	topicName := n.topicForSub(name)
	if topicName == "" {
		return nil, false
	}
	return n.getShard(topicName).GetSubscription(name)
}

// GetMessageFromAnyShard 在所有 shard 中查找消息（当不知道 topic 时使用）。
func (n *Node) GetMessageFromAnyShard(messageID string) (*broker.InternalMessage, bool) {
	for _, s := range n.shards {
		if msg, ok := s.GetMessage(messageID); ok {
			return msg, true
		}
	}
	return nil, false
}

func (n *Node) ID() string {
	return n.id
}

func (n *Node) GRPCAddr() string {
	return n.grpcAddr
}

func (n *Node) ShardCount() int {
	return n.ring.ShardCount()
}

func (n *Node) GetShardForTopic(topicName string) *Shard {
	return n.getShard(topicName)
}

// Join 把节点加入指定分片，默认加入全部分片。对已有且地址相同的成员，
// AddVoter 是幂等的，因此部分分片成功后也可以整体重试。
func (n *Node) Join(ctx context.Context, nodeID, raftAddr, grpcAddr string, shardIDs []int) error {
	if len(shardIDs) == 0 {
		shardIDs = make([]int, len(n.shards))
		for id := range shardIDs {
			shardIDs[id] = id
		}
	}
	for _, id := range shardIDs {
		if n.shards[id] == nil {
			return fmt.Errorf("shard %d 不存在", id)
		}
	}
	byAddr := make(map[string][]int32)
	for _, id := range shardIDs {
		if err := ctx.Err(); err != nil {
			return err
		}
		shard := n.shards[id]
		local, addr, err := n.route(ctx, shard)
		if err != nil {
			return err
		}
		if !local {
			byAddr[addr] = append(byAddr[addr], int32(id))
			continue
		}
		if err := shard.AddVoter(nodeID, shardRaftAddr(raftAddr, id)); err != nil {
			return fmt.Errorf("shard %d 添加 voter 失败: %w", id, err)
		}
		if err := shard.setPeer(nodeID, grpcAddr); err != nil {
			return fmt.Errorf("shard %d 复制节点地址失败: %w", id, err)
		}
	}
	for addr, ids := range byAddr {
		if err := n.forwarder.ForwardJoin(ctx, addr, &pb.JoinRequest{NodeId: nodeID, RaftAddr: raftAddr, GrpcAddr: grpcAddr, ShardIds: ids}); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) Close() error {
	var firstErr error
	for _, s := range n.shards {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
