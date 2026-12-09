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
	seq          uint64
	retentionTTL time.Duration
	maxBytes     int64
	currentBytes int64

	logPath string
	logFile *os.File

	stopCh          chan struct{}
	closed          bool
	lateStoreLogged bool
}

type storedEntry struct {
	seq      uint64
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
	return newMessageStore(cfg, true)
}

func newMessageStore(cfg StoreConfig, autoEvict bool) (*MessageStore, error) {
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

		if s.logFile == nil {
			f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return nil, fmt.Errorf("打开消息日志失败: %w", err)
			}
			s.logFile = f
		}
	}

	if autoEvict {
		go s.cleanupLoop()
	}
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
	s.StoreAt(msg, time.Now())
}

func (s *MessageStore) StoreAt(msg *InternalMessage, storedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cp := *msg
	s.seq++
	entry := &storedEntry{
		seq:      s.seq,
		msg:      &cp,
		storedAt: storedAt,
		size:     estimateSize(msg),
	}

	if s.logFile != nil {
		if err := writeFrame(s.logFile, toRecord(entry)); err != nil {
			log.Printf("消息落盘失败: %v", err)
		}
	} else if s.closed && !s.lateStoreLogged {
		log.Print("消息存储已关闭，后续写入的消息只保存在内存中")
		s.lateStoreLogged = true
	}
	s.index[msg.ID] = entry
	s.ordered = append(s.ordered, entry)
	s.currentBytes += entry.size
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

func (s *MessageStore) LastSeq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.seq
}

func (s *MessageStore) EnsureSeqAtLeast(n uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq = max(s.seq, n)
}

func (s *MessageStore) ForEach(fn func(msg *InternalMessage, seq uint64)) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, entry := range s.ordered {
		cp := *entry.msg
		fn(&cp, entry.seq)
	}
}

func (s *MessageStore) Has(id string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.index[id]
	return ok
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
		StoreSeq:            e.seq,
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
		seq:      r.StoreSeq,
		msg:      msg,
		storedAt: time.Unix(0, r.StoredAtUnixNano),
		size:     estimateSize(msg),
	}
}

func encodeFrame(rec proto.Message) ([]byte, error) {
	frame, err := (proto.MarshalOptions{}).MarshalAppend(make([]byte, 4), rec)
	if err != nil {
		return nil, err
	}
	binary.BigEndian.PutUint32(frame[:4], uint32(len(frame)-4))
	return frame, nil
}

func writeFrame(w io.Writer, rec proto.Message) error {
	frame, err := encodeFrame(rec)
	if err != nil {
		return err
	}
	_, err = w.Write(frame)
	return err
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
			if err == io.EOF {
				break
			}
			if err == io.ErrUnexpectedEOF {
				log.Print("消息日志末尾帧头截断，跳过不完整帧")
				skipped++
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
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				log.Print("消息日志末尾帧体截断，跳过不完整帧")
				skipped++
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
		if rec.StoreSeq == 0 {
			rec.StoreSeq = s.seq + 1
		}
		s.seq = max(s.seq, rec.StoreSeq)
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
		if err := s.writeEntries(s.ordered); err != nil {
			return fmt.Errorf("启动时整理消息日志失败: %w", err)
		}
	}
	return nil
}

// writeEntries 仅在启动恢复或持有写锁时调用。整理期间会阻塞 Store 和 Get，
// 避免并发追加仍写进即将被替换的旧文件。
func (s *MessageStore) writeEntries(entries []*storedEntry) (err error) {
	tmpPath := s.logPath + ".tmp"
	// 先以追加模式打开临时文件，Rename 成功后直接沿用句柄，不再重新打开。
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(tmpPath)
		}
	}()

	w := bufio.NewWriter(f)
	for _, entry := range entries {
		if err := writeFrame(w, toRecord(entry)); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}

	if err := os.Rename(tmpPath, s.logPath); err != nil {
		return err
	}

	old := s.logFile
	s.logFile = f
	if old != nil {
		if err := old.Close(); err != nil {
			log.Printf("关闭已替换的消息日志失败: %v", err)
		}
	}
	if err := syncDir(filepath.Dir(s.logPath)); err != nil {
		log.Printf("消息日志已替换，但同步父目录失败: %v", err)
	}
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
	s.EvictAt(time.Now())
}

func (s *MessageStore) OldestStoredAt() (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.ordered) == 0 {
		return time.Time{}, false
	}
	return s.ordered[0].storedAt, true
}

func (s *MessageStore) nextEvictAt() (time.Time, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.ordered) == 0 {
		return time.Time{}, false
	}
	if s.maxBytes > 0 && s.currentBytes > s.maxBytes {
		return time.Time{}, true
	}
	return s.ordered[0].storedAt.Add(s.retentionTTL), true
}

func (s *MessageStore) EvictAt(now time.Time) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}

	cutoff := 0
	remainingBytes := s.currentBytes
	for cutoff < len(s.ordered) {
		entry := s.ordered[cutoff]
		overLimit := s.maxBytes > 0 && remainingBytes > s.maxBytes
		if !overLimit && now.Sub(entry.storedAt) < s.retentionTTL {
			break
		}
		remainingBytes -= entry.size
		cutoff++
	}
	if cutoff == 0 {
		return nil
	}
	if s.logFile != nil {
		if err := s.writeEntries(s.ordered[cutoff:]); err != nil {
			log.Printf("整理消息日志失败，保留原消息等待重试: %v", err)
			return nil
		}
	}
	ids := make([]string, 0, cutoff)
	for _, entry := range s.ordered[:cutoff] {
		ids = append(ids, entry.msg.ID)
		delete(s.index, entry.msg.ID)
	}
	clear(s.ordered[:cutoff])
	s.ordered = s.ordered[cutoff:]
	s.currentBytes = remainingBytes
	return ids
}

func (s *MessageStore) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	close(s.stopCh)
	if s.logFile != nil {
		if err := s.logFile.Sync(); err != nil {
			log.Printf("同步消息日志失败: %v", err)
		}
		if err := s.logFile.Close(); err != nil {
			log.Printf("关闭消息日志失败: %v", err)
		}
		s.logFile = nil
	}
}
