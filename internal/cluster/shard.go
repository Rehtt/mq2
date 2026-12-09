package cluster

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/broker/persistpb"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"github.com/google/uuid"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

const (
	raftTimeout    = 10 * time.Second
	snapshotRetain = 2
	applyTimeout   = 10 * time.Second
	tickInterval   = 200 * time.Millisecond
)

type Shard struct {
	id          int
	raft        *raft.Raft
	fsm         *FSM
	transport   raft.Transport
	logStore    *raftboltdb.BoltStore
	stableStore *raftboltdb.BoltStore
	snapStore   raft.SnapshotStore
	stopMonitor context.CancelFunc
	monitorDone chan struct{}
}

// ShardConfig 是创建单个 shard 所需的配置。
type ShardConfig struct {
	ID       int
	NodeID   string
	GRPCAddr string
	RaftAddr string
	RaftDir  string
	// 如果非 nil，使用此 transport（用于测试中的 InmemTransport）。
	Transport raft.Transport
}

func NewShard(cfg ShardConfig) (*Shard, error) {
	shardDir := filepath.Join(cfg.RaftDir, fmt.Sprintf("shard-%d", cfg.ID))
	if err := os.MkdirAll(shardDir, 0o755); err != nil {
		return nil, fmt.Errorf("创建 shard 目录失败: %w", err)
	}

	b, err := broker.NewForCluster(broker.StoreConfig{}, 0)
	if err != nil {
		return nil, fmt.Errorf("创建 shard broker 失败: %w", err)
	}

	fsm := NewFSM(b)

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	raftCfg.SnapshotThreshold = 8192
	raftCfg.SnapshotInterval = 120 * time.Second

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(shardDir, "raft-log.db"))
	if err != nil {
		return nil, fmt.Errorf("打开 raft log store 失败: %w", err)
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(shardDir, "raft-stable.db"))
	if err != nil {
		logStore.Close()
		return nil, fmt.Errorf("打开 raft stable store 失败: %w", err)
	}

	snapStore, err := raft.NewFileSnapshotStore(shardDir, snapshotRetain, os.Stderr)
	if err != nil {
		logStore.Close()
		stableStore.Close()
		return nil, fmt.Errorf("创建 snapshot store 失败: %w", err)
	}

	var transport raft.Transport
	if cfg.Transport != nil {
		transport = cfg.Transport
	} else {
		addr, err := net.ResolveTCPAddr("tcp", cfg.RaftAddr)
		if err != nil {
			logStore.Close()
			stableStore.Close()
			return nil, fmt.Errorf("解析 raft 地址失败: %w", err)
		}
		transport, err = raft.NewTCPTransport(cfg.RaftAddr, addr, 3, raftTimeout, os.Stderr)
		if err != nil {
			logStore.Close()
			stableStore.Close()
			return nil, fmt.Errorf("创建 raft transport 失败: %w", err)
		}
	}

	r, err := raft.NewRaft(raftCfg, fsm, logStore, stableStore, snapStore, transport)
	if err != nil {
		logStore.Close()
		stableStore.Close()
		return nil, fmt.Errorf("创建 raft 实例失败: %w", err)
	}

	monitor, stop := context.WithCancel(context.Background())
	s := &Shard{
		id:          cfg.ID,
		raft:        r,
		fsm:         fsm,
		transport:   transport,
		logStore:    logStore,
		stableStore: stableStore,
		snapStore:   snapStore,
		stopMonitor: stop,
		monitorDone: make(chan struct{}),
	}

	go s.leadershipMonitor(monitor.Done(), cfg.NodeID, cfg.GRPCAddr)

	return s, nil
}

// Bootstrap 引导单节点集群或多节点初始集群。
func (s *Shard) Bootstrap(servers []raft.Server) error {
	cfg := raft.Configuration{Servers: servers}
	f := s.raft.BootstrapCluster(cfg)
	return f.Error()
}

func (s *Shard) leadershipMonitor(stop <-chan struct{}, nodeID, grpcAddr string) {
	defer close(s.monitorDone)
	ticker := time.NewTicker(tickInterval)
	ticker.Stop()
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case isLeader, open := <-s.raft.LeaderCh():
			if !open {
				return
			}
			if isLeader {
				log.Printf("shard %d: 成为 leader", s.id)
				ticker.Reset(tickInterval)
				if grpcAddr != "" {
					if current, _ := s.fsm.PeerAddr(nodeID); current != grpcAddr {
						if err := s.setPeer(nodeID, grpcAddr); err != nil {
							log.Printf("shard %d: 复制 leader 的 gRPC 地址失败: %v", s.id, err)
						}
					}
				}
			} else {
				log.Printf("shard %d: 不再是 leader", s.id)
				ticker.Stop()
			}
		case <-ticker.C:
			// 这里只读 leader 本地状态；读到旧状态只会让到期工作稍晚处理。
			due, ok := s.fsm.NextDue()
			if now := time.Now(); ok && !now.Before(due) {
				if err := s.applyTick(now); err != nil {
					log.Printf("shard %d: 提交 tick 失败: %v", s.id, err)
				}
			}
		}
	}
}

func (s *Shard) setPeer(nodeID, grpcAddr string) error {
	data, err := MarshalCommand(pb.CommandType_CMD_SET_PEER, &pb.SetPeerCmd{NodeId: nodeID, GrpcAddr: grpcAddr})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) applyTick(now time.Time) error {
	data, err := MarshalCommand(pb.CommandType_CMD_TICK, &pb.TickCmd{NowUnixNano: now.UnixNano()})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) IsLeader() bool {
	return s.raft.State() == raft.Leader
}

// LastIndex 返回分片最后一条 Raft 日志的索引。
func (s *Shard) LastIndex() uint64 {
	return s.raft.LastIndex()
}

func (s *Shard) LeaderAddr() (string, error) {
	addr, _ := s.raft.LeaderWithID()
	if addr == "" {
		return "", fmt.Errorf("shard %d: %w", s.id, ErrNoLeader)
	}
	return string(addr), nil
}

func (s *Shard) ID() int {
	return s.id
}

// ─── 写操作：走 Raft 共识 ────────────────────────────────────────────────────

func (s *Shard) CreateTopic(name string) error {
	now := time.Now()
	data, err := MarshalCommand(pb.CommandType_CMD_CREATE_TOPIC, &pb.CreateTopicCmd{
		Name:              name,
		CreatedAtUnixNano: now.UnixNano(),
	})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) DeleteTopic(name string) error {
	data, err := MarshalCommand(pb.CommandType_CMD_DELETE_TOPIC, &pb.DeleteTopicCmd{Name: name})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) CreateSubscription(name, topic string, ackDeadline time.Duration) error {
	now := time.Now()
	data, err := MarshalCommand(pb.CommandType_CMD_CREATE_SUBSCRIPTION, &pb.CreateSubscriptionCmd{
		Name:               name,
		Topic:              topic,
		AckDeadlineSeconds: int32(ackDeadline / time.Second),
		CreatedAtUnixNano:  now.UnixNano(),
	})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) DeleteSubscription(name string) error {
	data, err := MarshalCommand(pb.CommandType_CMD_DELETE_SUBSCRIPTION, &pb.DeleteSubscriptionCmd{Name: name})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) Publish(topicName string, msgs []broker.RawMessage) ([]string, error) {
	now := time.Now()
	records := make([]*persistpb.Record, len(msgs))
	ids := make([]string, len(msgs))
	for i, raw := range msgs {
		id := uuid.New().String()
		ids[i] = id
		rec := &persistpb.Record{
			Id:                  id,
			Topic:               topicName,
			Key:                 raw.Key,
			Tag:                 raw.Tag,
			Payload:             raw.Payload,
			Attributes:          raw.Attributes,
			PublishTimeUnixNano: now.UnixNano(),
		}
		if raw.DelaySeconds > 0 {
			rec.DeliverAfterUnixNano = now.Add(time.Duration(raw.DelaySeconds) * time.Second).UnixNano()
		}
		records[i] = rec
	}

	data, err := MarshalCommand(pb.CommandType_CMD_PUBLISH, &pb.PublishCmd{
		Topic:    topicName,
		Messages: records,
	})
	if err != nil {
		return nil, err
	}

	f := s.raft.Apply(data, applyTimeout)
	if err := f.Error(); err != nil {
		return nil, err
	}
	resp := f.Response()
	if err, ok := resp.(error); ok {
		return nil, err
	}
	if retIDs, ok := resp.([]string); ok {
		return retIDs, nil
	}
	return ids, nil
}

func (s *Shard) Pull(subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error) {
	sub, ok := s.fsm.Broker().GetSubscription(subscription)
	// 这里读的是 leader 本地状态；读到旧状态只会让本次少拉，不影响一致性。
	if ok && !sub.HasReady() {
		return nil, nil
	}
	if visibilityTimeout <= 0 {
		if !ok {
			return nil, fmt.Errorf("%w: %q", broker.ErrSubscriptionNotFound, subscription)
		}
		visibilityTimeout = sub.AckDeadline
	}
	deadline := time.Now().Add(visibilityTimeout)

	data, err := MarshalCommand(pb.CommandType_CMD_PULL, &pb.PullCmd{
		Subscription:     subscription,
		MaxMessages:      int32(maxMessages),
		DeadlineUnixNano: deadline.UnixNano(),
	})
	if err != nil {
		return nil, err
	}

	f := s.raft.Apply(data, applyTimeout)
	if err := f.Error(); err != nil {
		return nil, err
	}
	resp := f.Response()
	if err, ok := resp.(error); ok {
		return nil, err
	}
	if msgs, ok := resp.([]*broker.InternalMessage); ok {
		return msgs, nil
	}
	return nil, nil
}

func (s *Shard) Acknowledge(subscription string, messageIDs []string) error {
	data, err := MarshalCommand(pb.CommandType_CMD_ACKNOWLEDGE, &pb.AcknowledgeCmd{
		Subscription: subscription,
		MessageIds:   messageIDs,
	})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

func (s *Shard) ModifyAckDeadline(subscription string, messageIDs []string, newDeadline time.Duration) error {
	var deadlineNano int64
	if newDeadline > 0 {
		deadlineNano = time.Now().Add(newDeadline).UnixNano()
	}
	data, err := MarshalCommand(pb.CommandType_CMD_MODIFY_ACK_DEADLINE, &pb.ModifyAckDeadlineCmd{
		Subscription:        subscription,
		MessageIds:          messageIDs,
		NewDeadlineUnixNano: deadlineNano,
	})
	if err != nil {
		return err
	}
	return s.applyRaft(data)
}

// ─── 读操作：直接从本地 Broker 读取 ────────────────────────────────────────────

func (s *Shard) GetTopic(name string) (*broker.Topic, bool) {
	return s.fsm.Broker().GetTopic(name)
}

func (s *Shard) ListTopics() []*broker.Topic {
	return s.fsm.Broker().ListTopics()
}

func (s *Shard) GetSubscription(name string) (*broker.Subscription, bool) {
	return s.fsm.Broker().GetSubscription(name)
}

func (s *Shard) GetMessage(messageID string) (*broker.InternalMessage, bool) {
	return s.fsm.Broker().GetMessage(messageID)
}

func (s *Shard) StoreStats() (int, int64) {
	return s.fsm.Broker().StoreStats()
}

// ─── 内部辅助 ────────────────────────────────────────────────────────────────

func (s *Shard) applyRaft(data []byte) error {
	f := s.raft.Apply(data, applyTimeout)
	if err := f.Error(); err != nil {
		return err
	}
	if resp := f.Response(); resp != nil {
		if err, ok := resp.(error); ok {
			return err
		}
	}
	return nil
}

func (s *Shard) AddVoter(nodeID, addr string) error {
	f := s.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, raftTimeout)
	return f.Error()
}

func (s *Shard) Close() error {
	s.stopMonitor()
	f := s.raft.Shutdown()
	<-s.monitorDone
	if err := f.Error(); err != nil {
		return err
	}
	s.fsm.Broker().Close()
	s.logStore.Close()
	s.stableStore.Close()
	return nil
}
