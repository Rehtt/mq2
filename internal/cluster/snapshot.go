package cluster

// 快照分别保存消息正文和各订阅的未完成状态，不兼容旧快照；没有状态帧的订阅为空。

import (
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/broker/persistpb"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"
)

const (
	frameTopicSnap   byte = 0x01
	frameSubSnap     byte = 0x02
	frameMessage     byte = 0x03
	frameSubState    byte = 0x04
	frameFSMState    byte = 0x05
	frameEnd         byte = 0xFF
	maxSubStateItems      = 10_000
)

type fsmSnapshot struct {
	state         *pb.FSMStateSnap
	topics        []broker.TopicSnapshot
	subscriptions []broker.SubscriptionSnapshot
	messages      []*broker.InternalMessage
	subStates     map[string][]broker.SubStateEntry
}

func newFSMSnapshot(b *broker.Broker, lastTick int64, peers map[string]string) *fsmSnapshot {
	return &fsmSnapshot{
		state:         &pb.FSMStateSnap{LastTickUnixNano: lastTick, Peers: maps.Clone(peers)},
		topics:        b.SnapshotTopics(),
		subscriptions: b.SnapshotSubscriptions(),
		messages:      b.SnapshotMessages(),
		subStates:     b.SnapshotSubscriptionStates(),
	}
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := writeSnapshotFrame(sink, frameFSMState, s.state); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("写入 FSM 状态帧失败: %w", err)
	}
	for _, t := range s.topics {
		snap := &pb.TopicSnap{
			Name:              t.Name,
			CreatedAtUnixNano: t.CreatedAt.UnixNano(),
		}
		if err := writeSnapshotFrame(sink, frameTopicSnap, snap); err != nil {
			_ = sink.Cancel()
			return fmt.Errorf("写入 topic 快照帧失败: %w", err)
		}
	}

	for _, sub := range s.subscriptions {
		snap := &pb.SubscriptionSnap{
			Name:               sub.Name,
			Topic:              sub.TopicName,
			AckDeadlineSeconds: int32(sub.AckDeadline / time.Second),
			CreatedAtUnixNano:  sub.CreatedAt.UnixNano(),
		}
		if err := writeSnapshotFrame(sink, frameSubSnap, snap); err != nil {
			_ = sink.Cancel()
			return fmt.Errorf("写入 subscription 快照帧失败: %w", err)
		}
	}

	for _, msg := range s.messages {
		rec := internalToRecord(msg)
		if err := writeSnapshotFrame(sink, frameMessage, rec); err != nil {
			_ = sink.Cancel()
			return fmt.Errorf("写入 message 快照帧失败: %w", err)
		}
	}

	for name, entries := range s.subStates {
		for chunk := range slices.Chunk(entries, maxSubStateItems) {
			snap := &pb.SubStateSnap{Subscription: name, Items: make([]*pb.SubStateItem, 0, len(chunk))}
			for _, entry := range chunk {
				item := &pb.SubStateItem{MessageId: entry.MessageID, Kind: pb.SubStateKind(entry.Kind), DeliverCount: entry.DeliverCount}
				if entry.Kind == broker.SubStateUnacked {
					item.DeadlineUnixNano = entry.Deadline.UnixNano()
				}
				snap.Items = append(snap.Items, item)
			}
			if err := writeSnapshotFrame(sink, frameSubState, snap); err != nil {
				_ = sink.Cancel()
				return fmt.Errorf("写入订阅 %q 状态帧失败: %w", name, err)
			}
		}
	}

	if _, err := sink.Write([]byte{frameEnd}); err != nil {
		_ = sink.Cancel()
		return err
	}

	return sink.Close()
}

func (s *fsmSnapshot) Release() {}

// ─── 帧读写 ──────────────────────────────────────────────────────────────────

func writeSnapshotFrame(w io.Writer, frameType byte, msg proto.Message) error {
	data, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	header := make([]byte, 5)
	header[0] = frameType
	binary.BigEndian.PutUint32(header[1:], uint32(len(data)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func readSnapshotFrame(r io.Reader) (byte, []byte, error) {
	var typeBuf [1]byte
	if _, err := io.ReadFull(r, typeBuf[:]); err != nil {
		return 0, nil, err
	}
	if typeBuf[0] == frameEnd {
		return frameEnd, nil, nil
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, fmt.Errorf("读取帧长度失败: %w", err)
	}
	size := binary.BigEndian.Uint32(lenBuf[:])
	if size > 64*1024*1024 {
		return 0, nil, fmt.Errorf("帧大小异常: %d 字节", size)
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(r, data); err != nil {
		return 0, nil, fmt.Errorf("读取帧数据失败: %w", err)
	}
	return typeBuf[0], data, nil
}

// restoreFromSnapshot 从快照流恢复 Broker 状态。
func restoreFromSnapshot(r io.Reader, b *broker.Broker) (*pb.FSMStateSnap, error) {
	var state pb.FSMStateSnap
	states := make(map[string][]broker.SubStateEntry)
	for {
		frameType, data, err := readSnapshotFrame(r)
		if err != nil {
			return nil, fmt.Errorf("读取快照帧失败: %w", err)
		}
		if frameType == frameEnd {
			break
		}

		switch frameType {
		case frameFSMState:
			if err := proto.Unmarshal(data, &state); err != nil {
				return nil, err
			}

		case frameTopicSnap:
			var snap pb.TopicSnap
			if err := proto.Unmarshal(data, &snap); err != nil {
				return nil, err
			}
			if _, err := b.CreateTopicAt(snap.Name, time.Unix(0, snap.CreatedAtUnixNano)); err != nil {
				return nil, err
			}

		case frameSubSnap:
			var snap pb.SubscriptionSnap
			if err := proto.Unmarshal(data, &snap); err != nil {
				return nil, err
			}
			if _, err := b.CreateSubscriptionAt(
				snap.Name,
				snap.Topic,
				time.Duration(snap.AckDeadlineSeconds)*time.Second,
				time.Unix(0, snap.CreatedAtUnixNano),
			); err != nil {
				return nil, err
			}

		case frameMessage:
			var rec persistpb.Record
			if err := proto.Unmarshal(data, &rec); err != nil {
				return nil, err
			}
			b.RestoreMessage(recordToInternal(&rec))

		case frameSubState:
			var snap pb.SubStateSnap
			if err := proto.Unmarshal(data, &snap); err != nil {
				return nil, err
			}
			entries := states[snap.Subscription]
			for _, item := range snap.Items {
				entry := broker.SubStateEntry{MessageID: item.MessageId, Kind: broker.SubStateKind(item.Kind), DeliverCount: item.DeliverCount}
				if item.Kind == pb.SubStateKind_SUB_STATE_UNACKED {
					entry.Deadline = time.Unix(0, item.DeadlineUnixNano)
				}
				entries = append(entries, entry)
			}
			states[snap.Subscription] = entries
		}
	}
	for name, entries := range states {
		sub, ok := b.GetSubscription(name)
		if !ok {
			return nil, fmt.Errorf("恢复订阅状态 %q 失败: %w", name, broker.ErrSubscriptionNotFound)
		}
		if err := sub.ImportState(entries); err != nil {
			return nil, err
		}
	}
	if state.Peers == nil {
		state.Peers = make(map[string]string)
	}
	return &state, nil
}
