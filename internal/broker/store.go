package broker

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Rehtt/mq2/internal/broker/persistpb"
	"google.golang.org/protobuf/proto"
)

// MessageStore 负责保存消息副本，方便后面按 ID 查。
// 开了落盘的话，会把消息追加写到日志文件里，服务重启时再读回来。
type MessageStore struct {
	mu           sync.RWMutex
	index        map[string]*storedEntry
	ordered      []*storedEntry // 按写入顺序保存，清理旧消息时会用到
	retentionTTL time.Duration
	maxBytes     int64
	currentBytes int64

	logPath string
	logFile *os.File

	stopCh   chan struct{}
	stopOnce sync.Once
}

type storedEntry struct {
	msg      *InternalMessage
	storedAt time.Time
	size     int64
}

type StoreConfig struct {
	RetentionTTL time.Duration // 0 表示默认 3 天
	MaxBytes     int64         // 0 表示不限制
	DataDir      string        // 为空时只走内存，不落盘
}


func NewMessageStore(cfg StoreConfig) (*MessageStore, error) {
	if cfg.RetentionTTL <= 0 {
		cfg.RetentionTTL = 72 * time.Hour
	}
	s := &MessageStore{
		index:        make(map[string]*storedEntry),
		retentionTTL: cfg.RetentionTTL,
		maxBytes:     cfg.MaxBytes,
		stopCh:       make(chan struct{}),
	}

	if cfg.DataDir != "" {
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			return nil, fmt.Errorf("创建数据目录失败: %w", err)
		}
		s.logPath = filepath.Join(cfg.DataDir, "messages.log")

		if err := s.loadFromDisk(); err != nil {
			return nil, fmt.Errorf("加载历史消息失败: %w", err)
		}

		f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, fmt.Errorf("打开消息日志失败: %w", err)
		}
		s.logFile = f
	}

	go s.cleanupLoop()
	return s, nil
}

func estimateSize(msg *InternalMessage) int64 {
	n := int64(len(msg.ID) + len(msg.Topic) + len(msg.Key) + len(msg.Tag) + len(msg.Payload))
	for k, v := range msg.Attributes {
		n += int64(len(k) + len(v))
	}
	return n + 128
}

// Store 保存一份消息快照；如果开了落盘，也会顺手写文件。
func (s *MessageStore) Store(msg *InternalMessage) {
	cp := *msg
	now := time.Now()
	entry := &storedEntry{
		msg:      &cp,
		storedAt: now,
		size:     estimateSize(msg),
	}

	s.mu.Lock()
	s.index[msg.ID] = entry
	s.ordered = append(s.ordered, entry)
	s.currentBytes += entry.size
	s.mu.Unlock()

	if s.logFile != nil {
		if err := s.appendToDisk(entry); err != nil {
			log.Printf("消息落盘失败: %v", err)
		}
	}
}

// Get 按 ID 取消息。
func (s *MessageStore) Get(id string) *InternalMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if entry, ok := s.index[id]; ok {
		cp := *entry.msg
		return &cp
	}
	return nil
}

// Stats 返回当前存储里的消息数和估算大小。
func (s *MessageStore) Stats() (count int, totalBytes int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.index), s.currentBytes
}

// ─── Persistence ────────────────────────────────────────────────────────────

func toRecord(e *storedEntry) *persistpb.Record {
	rec := &persistpb.Record{
		Id:                  e.msg.ID,
		Topic:               e.msg.Topic,
		Key:                 e.msg.Key,
		Tag:                 e.msg.Tag,
		Payload:             e.msg.Payload,
		Attributes:          e.msg.Attributes,
		PublishTimeUnixNano: e.msg.PublishTime.UnixNano(),
		DeliverCount:        e.msg.DeliverCount,
		StoredAtUnixNano:    e.storedAt.UnixNano(),
	}
	if !e.msg.DeliverAfter.IsZero() {
		rec.DeliverAfterUnixNano = e.msg.DeliverAfter.UnixNano()
	}
	return rec
}

func fromRecord(r *persistpb.Record) *storedEntry {
	msg := &InternalMessage{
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
	return &storedEntry{
		msg:      msg,
		storedAt: time.Unix(0, r.StoredAtUnixNano),
		size:     estimateSize(msg),
	}
}

func writeFrame(w io.Writer, rec *persistpb.Record) error {
	data, err := proto.Marshal(rec)
	if err != nil {
		return err
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func (s *MessageStore) appendToDisk(entry *storedEntry) error {
	return writeFrame(s.logFile, toRecord(entry))
}

func (s *MessageStore) loadFromDisk() error {
	f, err := os.Open(s.logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 256*1024)
	now := time.Now()

	loaded := 0
	skipped := 0
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return fmt.Errorf("读取帧头失败: %w", err)
		}
		size := binary.BigEndian.Uint32(hdr[:])
		if size > 64*1024*1024 {
			return fmt.Errorf("帧大小异常: %d 字节", size)
		}
		buf := make([]byte, size)
		if _, err := io.ReadFull(r, buf); err != nil {
			if err == io.ErrUnexpectedEOF {
				log.Printf("消息日志末尾截断，跳过不完整帧")
				break
			}
			return fmt.Errorf("读取帧体失败: %w", err)
		}
		var rec persistpb.Record
		if err := proto.Unmarshal(buf, &rec); err != nil {
			log.Printf("跳过一条损坏的消息记录: %v", err)
			skipped++
			continue
		}
		storedAt := time.Unix(0, rec.StoredAtUnixNano)
		if now.Sub(storedAt) >= s.retentionTTL {
			skipped++
			continue
		}
		entry := fromRecord(&rec)
		s.index[entry.msg.ID] = entry
		s.ordered = append(s.ordered, entry)
		s.currentBytes += entry.size
		loaded++
	}

	if s.maxBytes > 0 {
		cutoff := 0
		for cutoff < len(s.ordered) && s.currentBytes > s.maxBytes {
			entry := s.ordered[cutoff]
			delete(s.index, entry.msg.ID)
			s.currentBytes -= entry.size
			skipped++
			loaded--
			cutoff++
		}
		if cutoff > 0 {
			s.ordered = s.ordered[cutoff:]
		}
	}

	log.Printf("消息存储恢复完成：载入 %d 条，跳过 %d 条", loaded, skipped)

	if skipped > 0 {
		if err := s.compactLocked(); err != nil {
			log.Printf("启动后的日志整理失败: %v", err)
		}
	}
	return nil
}

// compact 会把当前还保留的数据重写到日志文件里。
func (s *MessageStore) compact() {
	s.mu.RLock()
	entries := make([]*storedEntry, len(s.ordered))
	copy(entries, s.ordered)
	s.mu.RUnlock()

	if err := s.writeEntries(entries); err != nil {
		log.Printf("整理消息日志失败: %v", err)
	}
}

// compactLocked 给启动恢复阶段用。
func (s *MessageStore) compactLocked() error {
	return s.writeEntries(s.ordered)
}

func (s *MessageStore) writeEntries(entries []*storedEntry) error {
	tmpPath := s.logPath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return err
	}

	w := bufio.NewWriter(f)
	for _, entry := range entries {
		if err := writeFrame(w, toRecord(entry)); err != nil {
			f.Close()
			os.Remove(tmpPath)
			return err
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return err
	}
	f.Close()

	if err := os.Rename(tmpPath, s.logPath); err != nil {
		os.Remove(tmpPath)
		return err
	}

	if s.logFile != nil {
		s.logFile.Close()
	}
	newF, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.logFile = newF
	return nil
}

// ─── Cleanup ────────────────────────────────────────────────────────────────

func (s *MessageStore) cleanupLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.evict()
		}
	}
}

func (s *MessageStore) evict() {
	now := time.Now()
	s.mu.Lock()

	cutoff := 0

	for cutoff < len(s.ordered) {
		entry := s.ordered[cutoff]
		if now.Sub(entry.storedAt) < s.retentionTTL {
			break
		}
		delete(s.index, entry.msg.ID)
		s.currentBytes -= entry.size
		cutoff++
	}

	if s.maxBytes > 0 {
		for cutoff < len(s.ordered) && s.currentBytes > s.maxBytes {
			entry := s.ordered[cutoff]
			delete(s.index, entry.msg.ID)
			s.currentBytes -= entry.size
			cutoff++
		}
	}

	if cutoff > 0 {
		for i := 0; i < cutoff; i++ {
			s.ordered[i] = nil
		}
		s.ordered = s.ordered[cutoff:]
	}
	s.mu.Unlock()

	// 内存里清掉以后，把磁盘文件也顺手收一收。
	if cutoff > 0 && s.logFile != nil {
		s.compact()
	}
}

func (s *MessageStore) Close() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.logFile != nil {
			s.logFile.Sync()
			s.logFile.Close()
		}
	})
}
