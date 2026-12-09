package cluster

import (
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/broker/persistpb"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"
)

// FSM 实现 raft.FSM，内部持有一个 Broker 实例。
type FSM struct {
	mu       sync.Mutex
	broker   *broker.Broker
	lastTick int64
	peers    map[string]string
}

func NewFSM(b *broker.Broker) *FSM {
	return &FSM{broker: b, peers: make(map[string]string)}
}

func (f *FSM) PeerAddr(nodeID string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	addr, ok := f.peers[nodeID]
	return addr, ok
}

func (f *FSM) Broker() *broker.Broker {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.broker
}

func (f *FSM) NextDue() (time.Time, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.broker.NextDue()
}

func (f *FSM) LastTick() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastTick
}

// Apply 实现 raft.FSM.Apply。反序列化 RaftCommand 后调用对应 Broker 方法。
func (f *FSM) Apply(log *raft.Log) interface{} {
	var cmd pb.RaftCommand
	if err := proto.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("反序列化 Raft 命令失败: %w", err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case pb.CommandType_CMD_CREATE_TOPIC:
		return f.applyCreateTopic(cmd.Payload)
	case pb.CommandType_CMD_DELETE_TOPIC:
		return f.applyDeleteTopic(cmd.Payload)
	case pb.CommandType_CMD_CREATE_SUBSCRIPTION:
		return f.applyCreateSubscription(cmd.Payload)
	case pb.CommandType_CMD_DELETE_SUBSCRIPTION:
		return f.applyDeleteSubscription(cmd.Payload)
	case pb.CommandType_CMD_PUBLISH:
		return f.applyPublish(cmd.Payload)
	case pb.CommandType_CMD_ACKNOWLEDGE:
		return f.applyAcknowledge(cmd.Payload)
	case pb.CommandType_CMD_PULL:
		return f.applyPull(cmd.Payload)
	case pb.CommandType_CMD_MODIFY_ACK_DEADLINE:
		return f.applyModifyAckDeadline(cmd.Payload)
	case pb.CommandType_CMD_TICK:
		return f.applyTick(cmd.Payload)
	case pb.CommandType_CMD_SET_PEER:
		return f.applySetPeer(cmd.Payload)
	default:
		return fmt.Errorf("未知命令类型: %d", cmd.Type)
	}
}

func (f *FSM) applySetPeer(data []byte) error {
	var cmd pb.SetPeerCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	if cmd.GrpcAddr == "" {
		delete(f.peers, cmd.NodeId)
	} else {
		f.peers[cmd.NodeId] = cmd.GrpcAddr
	}
	return nil
}

func (f *FSM) applyCreateTopic(data []byte) interface{} {
	var cmd pb.CreateTopicCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	_, err := f.broker.CreateTopicAt(cmd.Name, time.Unix(0, cmd.CreatedAtUnixNano))
	return err
}

func (f *FSM) applyDeleteTopic(data []byte) interface{} {
	var cmd pb.DeleteTopicCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	return f.broker.DeleteTopic(cmd.Name)
}

func (f *FSM) applyCreateSubscription(data []byte) interface{} {
	var cmd pb.CreateSubscriptionCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	_, err := f.broker.CreateSubscriptionAt(
		cmd.Name,
		cmd.Topic,
		time.Duration(cmd.AckDeadlineSeconds)*time.Second,
		time.Unix(0, cmd.CreatedAtUnixNano),
	)
	return err
}

func (f *FSM) applyDeleteSubscription(data []byte) interface{} {
	var cmd pb.DeleteSubscriptionCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	return f.broker.DeleteSubscription(cmd.Name)
}

func (f *FSM) applyPublish(data []byte) interface{} {
	var cmd pb.PublishCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	msgs := make([]*broker.InternalMessage, len(cmd.Messages))
	for i, rec := range cmd.Messages {
		msgs[i] = recordToInternal(rec)
	}
	if err := f.broker.ApplyPublish(cmd.Topic, msgs); err != nil {
		return err
	}
	ids := make([]string, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	return ids
}

func (f *FSM) applyAcknowledge(data []byte) interface{} {
	var cmd pb.AcknowledgeCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	return f.broker.Acknowledge(cmd.Subscription, cmd.MessageIds)
}

func (f *FSM) applyPull(data []byte) interface{} {
	var cmd pb.PullCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	sub, ok := f.broker.GetSubscription(cmd.Subscription)
	if !ok {
		return fmt.Errorf("%w: %q", broker.ErrSubscriptionNotFound, cmd.Subscription)
	}
	deadline := time.Unix(0, cmd.DeadlineUnixNano)
	return sub.PullAt(int(cmd.MaxMessages), deadline)
}

func (f *FSM) applyModifyAckDeadline(data []byte) interface{} {
	var cmd pb.ModifyAckDeadlineCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	sub, ok := f.broker.GetSubscription(cmd.Subscription)
	if !ok {
		return fmt.Errorf("%w: %q", broker.ErrSubscriptionNotFound, cmd.Subscription)
	}
	var deadline time.Time
	if cmd.NewDeadlineUnixNano > 0 {
		deadline = time.Unix(0, cmd.NewDeadlineUnixNano)
	}
	sub.ModifyAckDeadlineAt(cmd.MessageIds, deadline)
	return nil
}

func (f *FSM) applyTick(data []byte) error {
	var cmd pb.TickCmd
	if err := proto.Unmarshal(data, &cmd); err != nil {
		return err
	}
	f.lastTick = max(f.lastTick, cmd.NowUnixNano)
	f.broker.ApplyTick(time.Unix(0, f.lastTick))
	return nil
}

// Snapshot 实现 raft.FSM.Snapshot。
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return newFSMSnapshot(f.broker, f.lastTick, f.peers), nil
}

// Restore 实现 raft.FSM.Restore。
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	f.mu.Lock()
	defer f.mu.Unlock()

	newBroker, err := f.broker.NewEmptyForRestore()
	if err != nil {
		return fmt.Errorf("恢复时创建 broker 失败: %w", err)
	}

	state, err := restoreFromSnapshot(rc, newBroker)
	if err != nil {
		newBroker.Close()
		return err
	}

	f.broker.Close()
	f.broker = newBroker
	f.lastTick = state.LastTickUnixNano
	f.peers = state.Peers
	return nil
}

// ─── 辅助转换 ────────────────────────────────────────────────────────────────

func recordToInternal(r *persistpb.Record) *broker.InternalMessage {
	msg := &broker.InternalMessage{
		ID:           r.Id,
		Topic:        r.Topic,
		Key:          r.Key,
		Tag:          r.Tag,
		Payload:      r.Payload,
		Attributes:   r.Attributes,
		PublishTime:  time.Unix(0, r.PublishTimeUnixNano),
		DeliverCount: r.DeliverCount,
	}
	if r.DeliverAfterUnixNano != 0 {
		msg.DeliverAfter = time.Unix(0, r.DeliverAfterUnixNano)
	}
	return msg
}

func internalToRecord(msg *broker.InternalMessage) *persistpb.Record {
	rec := &persistpb.Record{
		Id:                  msg.ID,
		Topic:               msg.Topic,
		Key:                 msg.Key,
		Tag:                 msg.Tag,
		Payload:             msg.Payload,
		Attributes:          msg.Attributes,
		PublishTimeUnixNano: msg.PublishTime.UnixNano(),
		DeliverCount:        msg.DeliverCount,
	}
	if !msg.DeliverAfter.IsZero() {
		rec.DeliverAfterUnixNano = msg.DeliverAfter.UnixNano()
	}
	return rec
}

// MarshalCommand 将命令类型和 payload 序列化为 RaftCommand 的 bytes。
func MarshalCommand(cmdType pb.CommandType, payload proto.Message) ([]byte, error) {
	data, err := proto.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return proto.Marshal(&pb.RaftCommand{Type: cmdType, Payload: data})
}
