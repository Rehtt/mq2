package broker

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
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
	dir             string
	ackMu           sync.Mutex
	ackFile         ackLogFile
	ackSize         int64
	ackDirty        bool
	store           *MessageStore
	lastCompactSize int64
	minCompactBytes int64
	compactInterval time.Duration
	stop            chan struct{}
	done            chan struct{}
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

// 重命名成功后返回新文件的追加句柄，即使随后同步目录失败也不能再写旧文件。
func replaceFile(path string, write func(*os.File) error) (*os.File, error) {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	if err = write(file); err == nil {
		err = file.Sync()
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		file.Close()
		os.Remove(tmp)
		return nil, err
	}
	// 重命名已生效；同步失败只表示无法确认目录项已持久化。
	return file, syncDir(filepath.Dir(path))
}

func (p *persister) saveMeta(snap *persistpb.MetaSnap) error {
	data, err := proto.Marshal(snap)
	if err != nil {
		return fmt.Errorf("编码元数据失败: %w", err)
	}
	file, err := replaceFile(filepath.Join(p.dir, "meta.pb"), func(writer *os.File) error {
		_, err := writer.Write(data)
		return err
	})
	if file != nil {
		err = errors.Join(err, file.Close())
	}
	return err
}

type ackIndex map[string]map[string]struct{}

func readAcks(path string) (ackIndex, error) {
	file, err := os.Open(path)
	if os.IsNotExist(err) {
		return make(ackIndex), nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return readAcksFrom(file)
}

func readAcksFrom(source io.Reader) (ackIndex, error) {
	acked := make(ackIndex)
	reader := bufio.NewReader(source)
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
	if p.ackFile == nil {
		return os.ErrClosed
	}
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
	if p.stop != nil {
		close(p.stop)
		<-p.done
		p.stop = nil
	}
	p.ackMu.Lock()
	defer p.ackMu.Unlock()
	if p.ackFile != nil {
		p.ackFile.Close()
		p.ackFile = nil
	}
}

func (p *persister) compactLoop() {
	ticker := time.NewTicker(p.compactInterval)
	defer close(p.done)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			p.ackMu.Lock()
			needed := p.ackSize > max(p.minCompactBytes, 2*p.lastCompactSize)
			p.ackMu.Unlock()
			if needed {
				if err := p.compactAcks(); err != nil {
					log.Printf("整理确认日志失败，等待重试: %v", err)
				}
			}
		}
	}
}

func (p *persister) compactAcks() error {
	p.ackMu.Lock()
	defer p.ackMu.Unlock()
	if p.ackFile == nil {
		return os.ErrClosed
	}
	file, err := os.Open(filepath.Join(p.dir, "acks.log"))
	if err != nil {
		return err
	}
	defer file.Close()
	acked, err := readAcksFrom(io.LimitReader(file, p.ackSize))
	if err != nil {
		return err
	}
	// 锁顺序是 Broker.mu → Subscription.mu → ackMu；这里不能反向查询订阅。
	// 已删除订阅的确认记录留到下次启动时过滤。
	return p.replaceAcks(acked)
}

func (p *persister) replaceAcks(acked ackIndex) error {
	var size int64
	file, err := replaceFile(filepath.Join(p.dir, "acks.log"), func(tmp *os.File) error {
		for _, sub := range slices.Sorted(maps.Keys(acked)) {
			var kept []string
			for id := range acked[sub] {
				if p.store.Has(id) {
					kept = append(kept, id)
				}
			}
			if len(kept) == 0 {
				continue
			}
			slices.Sort(kept)
			if err := writeFrame(tmp, &persistpb.AckRecord{Subscription: sub, MessageIds: kept}); err != nil {
				return err
			}
		}
		info, err := tmp.Stat()
		if err == nil {
			size = info.Size()
		}
		return err
	})
	if file == nil {
		return err
	}
	if err != nil {
		log.Printf("确认日志已替换，但同步父目录失败: %v", err)
	}
	if p.ackFile != nil {
		if err := p.ackFile.Close(); err != nil {
			log.Printf("关闭已替换的确认日志失败: %v", err)
		}
	}
	p.ackFile = file
	p.ackSize = size
	p.lastCompactSize = size
	p.ackDirty = false
	return nil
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
	for sub := range acked {
		if b.subscriptions[sub] == nil {
			delete(acked, sub)
		}
	}
	p.store = b.store
	if err := p.replaceAcks(acked); err != nil {
		return err
	}
	p.stop = make(chan struct{})
	p.done = make(chan struct{})
	go p.compactLoop()
	return nil
}
