package cluster

import (
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/broker/persistpb"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"
)

const (
	frameTopicSnap byte = 0x01
	frameSubSnap   byte = 0x02
	frameMessage   byte = 0x03
	frameEnd       byte = 0xFF
)

type fsmSnapshot struct {
	topics        []broker.TopicSnapshot
	subscriptions []broker.SubscriptionSnapshot
	messages      []*broker.InternalMessage
}

func newFSMSnapshot(b *broker.Broker) *fsmSnapshot {
	return &fsmSnapshot{
		topics:        b.SnapshotTopics(),
		subscriptions: b.SnapshotSubscriptions(),
		messages:      b.SnapshotMessages(),
	}
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	for _, t := range s.topics {
		snap := &pb.TopicSnap{
			Name:              t.Name,
			CreatedAtUnixNano: t.CreatedAt.UnixNano(),
		}
		if err := writeSnapshotFrame(sink, frameTopicSnap, snap); err != nil {
			sink.Cancel()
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
			sink.Cancel()
			return fmt.Errorf("写入 subscription 快照帧失败: %w", err)
		}
	}

	for _, msg := range s.messages {
		rec := internalToRecord(msg)
		if err := writeSnapshotFrame(sink, frameMessage, rec); err != nil {
			sink.Cancel()
			return fmt.Errorf("写入 message 快照帧失败: %w", err)
		}
	}

	if _, err := sink.Write([]byte{frameEnd}); err != nil {
		sink.Cancel()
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
func restoreFromSnapshot(r io.Reader, b *broker.Broker) error {
	for {
		frameType, data, err := readSnapshotFrame(r)
		if err != nil {
			return fmt.Errorf("读取快照帧失败: %w", err)
		}
		if frameType == frameEnd {
			break
		}

		switch frameType {
		case frameTopicSnap:
			var snap pb.TopicSnap
			if err := proto.Unmarshal(data, &snap); err != nil {
				return err
			}
			if _, err := b.CreateTopicAt(snap.Name, time.Unix(0, snap.CreatedAtUnixNano)); err != nil {
				return err
			}

		case frameSubSnap:
			var snap pb.SubscriptionSnap
			if err := proto.Unmarshal(data, &snap); err != nil {
				return err
			}
			if _, err := b.CreateSubscriptionAt(
				snap.Name,
				snap.Topic,
				time.Duration(snap.AckDeadlineSeconds)*time.Second,
				time.Unix(0, snap.CreatedAtUnixNano),
			); err != nil {
				return err
			}

		case frameMessage:
			var rec persistpb.Record
			if err := proto.Unmarshal(data, &rec); err != nil {
				return err
			}
			msg := recordToInternal(&rec)
			// topic 可能已被删除，忽略错误
			_ = b.ApplyPublish(msg.Topic, []*broker.InternalMessage{msg})
		}
	}
	return nil
}
