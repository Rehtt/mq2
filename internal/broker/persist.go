package broker

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Rehtt/mq2/internal/broker/persistpb"
	"google.golang.org/protobuf/proto"
)

type ackLogFile interface {
	io.WriteCloser
	Truncate(int64) error
}

type persister struct {
	dir      string
	ackMu    sync.Mutex
	ackFile  ackLogFile
	ackSize  int64
	ackDirty bool
}

func topicMeta(topic *Topic) *persistpb.TopicMeta {
	return &persistpb.TopicMeta{Name: topic.Name, CreatedAtUnixNano: topic.CreatedAt.UnixNano()}
}

func subscriptionMeta(sub *Subscription) *persistpb.SubscriptionMeta {
	return &persistpb.SubscriptionMeta{
		Name: sub.Name, Topic: sub.TopicName, AckDeadlineNanos: int64(sub.AckDeadline),
		CreatedAtUnixNano: sub.CreatedAt.UnixNano(), StartAfterSeq: sub.startAfterSeq,
	}
}

func (b *Broker) metaSnapshot(removeTopic *Topic, removeSub *Subscription) *persistpb.MetaSnap {
	snap := &persistpb.MetaSnap{}
	for _, topic := range b.topics {
		if topic != removeTopic {
			snap.Topics = append(snap.Topics, topicMeta(topic))
		}
	}
	for _, sub := range b.subscriptions {
		if sub == removeSub || (removeTopic != nil && sub.TopicName == removeTopic.Name) {
			continue
		}
		snap.Subscriptions = append(snap.Subscriptions, subscriptionMeta(sub))
	}
	return snap
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

func replaceFile(path string, write func(io.Writer) error) error {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err = write(file); err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	// 重命名已生效；同步失败只表示无法确认目录项已持久化。
	return syncDir(filepath.Dir(path))
}

func (p *persister) saveMeta(snap *persistpb.MetaSnap) error {
	data, err := proto.Marshal(snap)
	if err != nil {
		return fmt.Errorf("编码元数据失败: %w", err)
	}
	return replaceFile(filepath.Join(p.dir, "meta.pb"), func(writer io.Writer) error {
		_, err := writer.Write(data)
		return err
	})
}

type ackIndex map[string]map[string]struct{}

func readAcks(path string) (ackIndex, error) {
	acked := make(ackIndex)
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return acked, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	for {
		var size uint32
		err := binary.Read(reader, binary.BigEndian, &size)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return acked, nil
		}
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(io.LimitReader(reader, int64(size)))
		if err != nil {
			return nil, err
		}
		if int64(len(data)) < int64(size) {
			return acked, nil
		}
		var record persistpb.AckRecord
		if err := proto.Unmarshal(data, &record); err != nil {
			return nil, fmt.Errorf("解析确认记录失败: %w", err)
		}
		ids := acked[record.Subscription]
		if ids == nil {
			ids = make(map[string]struct{})
			acked[record.Subscription] = ids
		}
		for _, id := range record.MessageIds {
			ids[id] = struct{}{}
		}
	}
}

func (p *persister) appendAcks(sub string, ids []string) error {
	frame, err := encodeFrame(&persistpb.AckRecord{Subscription: sub, MessageIds: ids})
	if err != nil {
		return err
	}
	p.ackMu.Lock()
	defer p.ackMu.Unlock()
	if p.ackDirty {
		if err := p.ackFile.Truncate(p.ackSize); err != nil {
			return fmt.Errorf("重试截断确认日志失败: %w", err)
		}
		p.ackDirty = false
	}
	// 句柄以 O_APPEND 打开，截断后下一帧会追加到新文件尾，无需调整偏移。
	written, err := p.ackFile.Write(frame)
	if err == nil && written != len(frame) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if truncateErr := p.ackFile.Truncate(p.ackSize); truncateErr != nil {
			p.ackDirty = true
			return fmt.Errorf("追加确认日志失败: %w；截断确认日志失败: %w", err, truncateErr)
		}
		return fmt.Errorf("追加确认日志失败: %w", err)
	}
	p.ackSize += int64(len(frame))
	return nil
}

func (p *persister) close() {
	p.ackMu.Lock()
	defer p.ackMu.Unlock()
	if p.ackFile != nil {
		p.ackFile.Close()
		p.ackFile = nil
	}
}

func (p *persister) restore(b *Broker) error {
	var snap persistpb.MetaSnap
	data, err := os.ReadFile(filepath.Join(p.dir, "meta.pb"))
	if err == nil {
		if err := proto.Unmarshal(data, &snap); err != nil {
			return fmt.Errorf("解析元数据失败: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	ackPath := filepath.Join(p.dir, "acks.log")
	acked, err := readAcks(ackPath)
	if err != nil {
		return err
	}
	var maxStart uint64
	for _, meta := range snap.Subscriptions {
		maxStart = max(maxStart, meta.StartAfterSeq)
	}
	b.store.EnsureSeqAtLeast(maxStart)
	for _, meta := range snap.Topics {
		if _, err := b.CreateTopicAt(meta.Name, time.Unix(0, meta.CreatedAtUnixNano)); err != nil {
			return err
		}
	}
	for _, meta := range snap.Subscriptions {
		sub, err := b.CreateSubscriptionAt(meta.Name, meta.Topic, time.Duration(meta.AckDeadlineNanos), time.Unix(0, meta.CreatedAtUnixNano))
		if err != nil {
			return err
		}
		sub.startAfterSeq = meta.StartAfterSeq
		sub.ackLog = p.appendAcks
	}
	b.store.ForEach(func(msg *InternalMessage, seq uint64) {
		topic := b.topics[msg.Topic]
		if topic == nil {
			return
		}
		for _, sub := range topic.subscriptions {
			if _, confirmed := acked[sub.Name][msg.ID]; !confirmed && seq > sub.startAfterSeq {
				sub.Deliver(msg)
			}
		}
	})
	err = replaceFile(ackPath, func(writer io.Writer) error {
		for sub, ids := range acked {
			if _, exists := b.subscriptions[sub]; !exists {
				continue
			}
			var kept []string
			for id := range ids {
				if b.store.Has(id) {
					kept = append(kept, id)
				}
			}
			if len(kept) > 0 {
				if err := writeFrame(writer, &persistpb.AckRecord{Subscription: sub, MessageIds: kept}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	file, err := os.OpenFile(ackPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return err
	}
	p.ackFile = file
	p.ackSize = info.Size()
	return nil
}
