package cluster

import (
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"sync"
	"time"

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
	ForwardPublish(addr string, topicName string, msgs []broker.RawMessage) ([]string, error)
	ForwardPull(addr string, subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error)
	ForwardCreateTopic(addr string, name string) error
	ForwardDeleteTopic(addr string, name string) error
	ForwardCreateSubscription(addr string, name, topic string, ackDeadline time.Duration) error
	ForwardDeleteSubscription(addr string, name string) error
	ForwardAcknowledge(addr string, subscription string, messageIDs []string) error
	ForwardModifyAckDeadline(addr string, subscription string, messageIDs []string, newDeadline time.Duration) error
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

// shardLeaderGRPCAddr 通过 raft leader 的 raft 地址反查 gRPC 地址。
func (n *Node) shardLeaderGRPCAddr(s *Shard) (string, error) {
	raftAddr, leaderID := s.raft.LeaderWithID()
	if raftAddr == "" {
		return "", fmt.Errorf("shard %d: %w", s.id, ErrNoLeader)
	}
	if grpcAddr, ok := n.peerAddrs[string(leaderID)]; ok {
		return grpcAddr, nil
	}
	return "", fmt.Errorf("shard %d: 找不到 leader %s 的 gRPC 地址", s.id, leaderID)
}

func (n *Node) CreateTopic(name string) error {
	s := n.getShard(name)
	if s.IsLeader() {
		return s.CreateTopic(name)
	}
	if n.forwarder == nil {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return err
	}
	return n.forwarder.ForwardCreateTopic(addr, name)
}

func (n *Node) DeleteTopic(name string) error {
	s := n.getShard(name)
	if s.IsLeader() {
		return s.DeleteTopic(name)
	}
	if n.forwarder == nil {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return err
	}
	return n.forwarder.ForwardDeleteTopic(addr, name)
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

func (n *Node) Publish(topicName string, msgs []broker.RawMessage) ([]string, error) {
	s := n.getShard(topicName)
	if s.IsLeader() {
		return s.Publish(topicName, msgs)
	}
	if n.forwarder == nil {
		return nil, fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return nil, err
	}
	return n.forwarder.ForwardPublish(addr, topicName, msgs)
}

// ─── 路由层：subscription 相关操作 ───────────────────────────────────────────

// subscription 的 shard 归属由其关联的 topic 决定。
// 调用方需要提供 topicName 来确定路由。

func (n *Node) CreateSubscription(name, topicName string, ackDeadline time.Duration) error {
	s := n.getShard(topicName)
	var err error
	if s.IsLeader() {
		err = s.CreateSubscription(name, topicName, ackDeadline)
	} else if n.forwarder != nil {
		addr, fErr := n.shardLeaderGRPCAddr(s)
		if fErr != nil {
			return fErr
		}
		err = n.forwarder.ForwardCreateSubscription(addr, name, topicName, ackDeadline)
	} else {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	if err == nil {
		n.mu.Lock()
		n.subToTopic[name] = topicName
		n.mu.Unlock()
	}
	return err
}

func (n *Node) DeleteSubscription(name string) error {
	topicName := n.topicForSub(name)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, name)
	}
	s := n.getShard(topicName)
	var err error
	if s.IsLeader() {
		err = s.DeleteSubscription(name)
	} else if n.forwarder != nil {
		addr, fErr := n.shardLeaderGRPCAddr(s)
		if fErr != nil {
			return fErr
		}
		err = n.forwarder.ForwardDeleteSubscription(addr, name)
	} else {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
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

func (n *Node) Pull(subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error) {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return nil, fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	if s.IsLeader() {
		return s.Pull(subscription, maxMessages, visibilityTimeout)
	}
	if n.forwarder == nil {
		return nil, fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return nil, err
	}
	return n.forwarder.ForwardPull(addr, subscription, maxMessages, visibilityTimeout)
}

func (n *Node) Acknowledge(subscription string, messageIDs []string) error {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	if s.IsLeader() {
		return s.Acknowledge(subscription, messageIDs)
	}
	if n.forwarder == nil {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return err
	}
	return n.forwarder.ForwardAcknowledge(addr, subscription, messageIDs)
}

func (n *Node) ModifyAckDeadline(subscription string, messageIDs []string, newDeadline time.Duration) error {
	topicName := n.topicForSub(subscription)
	if topicName == "" {
		return fmt.Errorf("%w: %q 的路由信息缺失", broker.ErrSubscriptionNotFound, subscription)
	}
	s := n.getShard(topicName)
	if s.IsLeader() {
		return s.ModifyAckDeadline(subscription, messageIDs, newDeadline)
	}
	if n.forwarder == nil {
		return fmt.Errorf("非 leader 且没有配置转发器: %w", ErrNoLeader)
	}
	addr, err := n.shardLeaderGRPCAddr(s)
	if err != nil {
		return err
	}
	return n.forwarder.ForwardModifyAckDeadline(addr, subscription, messageIDs, newDeadline)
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

// AddVoterToAllShards 把新节点加到所有 shard 的 Raft 组中。
func (n *Node) AddVoterToAllShards(nodeID, raftAddr string) error {
	for _, s := range n.shards {
		if !s.IsLeader() {
			continue
		}
		if err := s.AddVoter(nodeID, raftAddr); err != nil {
			return fmt.Errorf("shard %d 添加 voter 失败: %w", s.id, err)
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
