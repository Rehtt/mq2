package broker

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestStoreBasic(t *testing.T) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	msg := &InternalMessage{
		ID:          "msg-1",
		Topic:       "test",
		Payload:     []byte("hello"),
		Attributes:  map[string]string{"a": "b"},
		PublishTime: time.Now(),
	}
	store.Store(msg)

	got := store.Get("msg-1")
	if got == nil {
		t.Fatal("should find stored message")
	}
	if string(got.Payload) != "hello" {
		t.Errorf("payload: got %q, want %q", got.Payload, "hello")
	}
	if got.Attributes["a"] != "b" {
		t.Error("attributes 不匹配")
	}
}

func TestStoreGetCopy(t *testing.T) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	msg := &InternalMessage{ID: "copy-test", Payload: []byte("original")}
	store.Store(msg)

	got1 := store.Get("copy-test")
	got2 := store.Get("copy-test")
	got1.Payload = []byte("modified")
	if string(got2.Payload) != "original" {
		t.Error("Get 应该返回独立拷贝")
	}
}

func TestStoreGetNotFound(t *testing.T) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if got := store.Get("nonexistent"); got != nil {
		t.Error("不存在的消息应该返回 nil")
	}
}

func TestMessageStoreStats(t *testing.T) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	count, bytes := store.Stats()
	if count != 0 || bytes != 0 {
		t.Errorf("空 store: count=%d, bytes=%d", count, bytes)
	}

	for i := 0; i < 10; i++ {
		store.Store(&InternalMessage{
			ID:      "s-" + string(rune('a'+i)),
			Payload: []byte("data"),
		})
	}
	count, bytes = store.Stats()
	if count != 10 {
		t.Errorf("存了 10 条，count=%d", count)
	}
	if bytes <= 0 {
		t.Error("bytes 应该 > 0")
	}
}

// ─── Persistence Tests ──────────────────────────────────────────────────────

func TestStorePersistence(t *testing.T) {
	dir := t.TempDir()

	store1, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 5; i++ {
		store1.Store(&InternalMessage{
			ID:          fmt.Sprintf("persist-%d", i),
			Topic:       "t",
			Payload:     []byte("persisted"),
			PublishTime: time.Now(),
		})
	}
	store1.Close()

	store2, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	count, _ := store2.Stats()
	if count != 5 {
		t.Errorf("恢复后应有 5 条消息, 实际 %d", count)
	}
	for i := 0; i < 5; i++ {
		msg := store2.Get(fmt.Sprintf("persist-%d", i))
		if msg == nil {
			t.Errorf("恢复后找不到消息 persist-%d", i)
			continue
		}
		if string(msg.Payload) != "persisted" {
			t.Errorf("恢复后 payload 不对: %q", msg.Payload)
		}
	}
}

func TestStorePersistenceSkipsExpired(t *testing.T) {
	dir := t.TempDir()

	store1, err := NewMessageStore(StoreConfig{
		DataDir:      dir,
		RetentionTTL: 1 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	store1.Store(&InternalMessage{
		ID:          "old-msg",
		Payload:     []byte("old"),
		PublishTime: time.Now(),
	})
	store1.Close()

	time.Sleep(1500 * time.Millisecond)

	store2, err := NewMessageStore(StoreConfig{
		DataDir:      dir,
		RetentionTTL: 1 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	if msg := store2.Get("old-msg"); msg != nil {
		t.Error("过期消息在恢复时应该被跳过")
	}
}

func TestStoreMaxBytes(t *testing.T) {
	dir := t.TempDir()

	store, err := NewMessageStore(StoreConfig{
		DataDir:  dir,
		MaxBytes: 500,
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 100; i++ {
		store.Store(&InternalMessage{
			ID:      fmt.Sprintf("max-%d", i),
			Payload: make([]byte, 50),
		})
	}
	store.Close()

	store2, err := NewMessageStore(StoreConfig{
		DataDir:  dir,
		MaxBytes: 500,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()

	_, totalBytes := store2.Stats()
	if totalBytes > 500 {
		t.Errorf("MaxBytes 限制后不应该超出, 实际 %d", totalBytes)
	}
}

func TestStoreLogFileCreated(t *testing.T) {
	dir := t.TempDir()
	store, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	store.Store(&InternalMessage{ID: "log-test", Payload: []byte("x")})
	store.Close()

	logPath := filepath.Join(dir, "messages.log")
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("日志文件不存在: %v", err)
	}
	if info.Size() == 0 {
		t.Error("日志文件为空")
	}
}

func openTestStore(t *testing.T, cfg StoreConfig) *MessageStore {
	t.Helper()
	store, err := NewMessageStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

func TestStoreConcurrentAppendReopen(t *testing.T) {
	const workers, perWorker = 32, 200
	cfg := StoreConfig{DataDir: t.TempDir()}
	store := openTestStore(t, cfg)
	start := make(chan struct{})
	var writers sync.WaitGroup
	for worker := range workers {
		writers.Go(func() {
			<-start
			for seq := range perWorker {
				id := fmt.Sprintf("%d-%d", worker, seq)
				store.Store(&InternalMessage{ID: id, Payload: []byte("payload:" + id)})
			}
		})
	}
	close(start)
	writers.Wait()
	store.Close()

	reopened := openTestStore(t, cfg)
	if count, _ := reopened.Stats(); count != workers*perWorker {
		t.Fatalf("重启后有 %d 条消息，期望 %d 条", count, workers*perWorker)
	}
	for worker := range workers {
		for seq := range perWorker {
			id := fmt.Sprintf("%d-%d", worker, seq)
			if msg := reopened.Get(id); msg == nil || string(msg.Payload) != "payload:"+id {
				t.Fatalf("重启后消息 %s 缺失或内容不符：%v", id, msg)
			}
		}
	}
}

func TestStoreEvictDuringAppend(t *testing.T) {
	cfg := StoreConfig{DataDir: t.TempDir(), MaxBytes: 1024}
	store := openTestStore(t, cfg)
	batchWritten := make(chan struct{})
	go func() {
		defer close(batchWritten)
		for seq := range 1024 {
			store.Store(&InternalMessage{ID: fmt.Sprintf("msg-%04d", seq)})
			if (seq+1)%32 == 0 {
				batchWritten <- struct{}{}
			}
		}
	}()
	for range batchWritten {
		store.evict()
	}
	store.evict()
	orderedIDs := func(store *MessageStore) []string {
		store.mu.RLock()
		defer store.mu.RUnlock()
		ids := make([]string, len(store.ordered))
		for pos, entry := range store.ordered {
			ids[pos] = entry.msg.ID
		}
		return ids
	}
	want := orderedIDs(store)
	if count, size := store.Stats(); count == 0 || count >= 1024 || size > cfg.MaxBytes {
		t.Fatalf("淘汰后消息数或大小异常：%d 条，%d 字节", count, size)
	}
	store.Close()
	reopened := openTestStore(t, StoreConfig{DataDir: cfg.DataDir})
	if got := orderedIDs(reopened); !slices.Equal(got, want) {
		t.Fatalf("重启后日志与内存不一致：得到 %v，期望 %v", got, want)
	}
}

func TestStoreEvictRewriteFailureRetries(t *testing.T) {
	cfg := StoreConfig{DataDir: t.TempDir(), MaxBytes: 200}
	store := openTestStore(t, cfg)
	store.Store(&InternalMessage{ID: "first"})
	store.Store(&InternalMessage{ID: "second"})
	_, beforeSize := store.Stats()
	before, err := os.ReadFile(store.logPath)
	if err != nil {
		t.Fatal(err)
	}
	tmpPath := store.logPath + ".tmp"
	if err := os.Mkdir(tmpPath, 0o755); err != nil {
		t.Fatal(err)
	}
	store.evict()
	if count, size := store.Stats(); count != 2 || size != beforeSize || store.Get("first") == nil || store.Get("second") == nil {
		t.Fatalf("整理失败改变了内存状态：%d 条，%d 字节", count, size)
	}
	after, err := os.ReadFile(store.logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, before) {
		t.Fatal("整理失败改变了旧日志内容")
	}
	if err := os.Remove(tmpPath); err != nil {
		t.Fatal(err)
	}
	store.evict()
	if count, _ := store.Stats(); count != 1 || store.Get("second") == nil {
		t.Fatal("重试后内存中应只保留第二条消息")
	}
	store.Close()
	reopened := openTestStore(t, StoreConfig{DataDir: cfg.DataDir})
	if count, _ := reopened.Stats(); count != 1 || reopened.Get("second") == nil {
		t.Fatal("重试后日志中应只保留第二条消息")
	}
}

func TestStoreTruncatedTailThenAppend(t *testing.T) {
	for _, tail := range []struct {
		name string
		keep int64
	}{{"帧头不完整", 2}, {"只有帧头", 4}, {"帧体缺少三字节", -3}} {
		t.Run(tail.name, func(t *testing.T) {
			cfg := StoreConfig{DataDir: t.TempDir()}
			store := openTestStore(t, cfg)
			for _, id := range []string{"first", "second"} {
				store.Store(&InternalMessage{ID: id, Payload: []byte(id)})
			}
			prefix, err := os.Stat(store.logPath)
			if err != nil {
				t.Fatal(err)
			}
			store.Store(&InternalMessage{ID: "partial"})
			store.Close()
			size := prefix.Size() + tail.keep
			if tail.keep < 0 {
				full, err := os.Stat(store.logPath)
				if err != nil {
					t.Fatal(err)
				}
				size = full.Size() + tail.keep
			}
			if err := os.Truncate(store.logPath, size); err != nil {
				t.Fatal(err)
			}
			repaired := openTestStore(t, cfg)
			if count, _ := repaired.Stats(); count != 2 || repaired.Get("partial") != nil {
				t.Fatalf("截断后应只载入两条完整消息，实际 %d 条", count)
			}
			repaired.Store(&InternalMessage{ID: "new", Payload: []byte("new")})
			repaired.Close()
			reopened := openTestStore(t, cfg)
			for _, id := range []string{"first", "second", "new"} {
				if msg := reopened.Get(id); msg == nil || string(msg.Payload) != id {
					t.Fatalf("再次重启后消息 %s 缺失或内容不符：%v", id, msg)
				}
			}
		})
	}
}

func TestStoreCloseThenStore(t *testing.T) {
	cfg := StoreConfig{DataDir: t.TempDir()}
	store := openTestStore(t, cfg)
	store.Store(&InternalMessage{ID: "persisted"})
	store.Close()
	store.Close()
	var writers sync.WaitGroup
	for _, id := range []string{"late-1", "late-2"} {
		writers.Go(func() { store.Store(&InternalMessage{ID: id, Payload: []byte(id)}) })
	}
	writers.Wait()
	reopened := openTestStore(t, cfg)
	if reopened.Get("persisted") == nil {
		t.Fatal("重启后找不到关闭前的消息")
	}
	for _, id := range []string{"late-1", "late-2"} {
		if msg := store.Get(id); msg == nil || string(msg.Payload) != id || reopened.Get(id) != nil {
			t.Fatalf("关闭后写入的 %s 应只在原存储的内存中可见", id)
		}
	}
	if store.logFile != nil {
		t.Fatal("关闭后仍保留日志文件句柄")
	}
}

// ─── estimateSize Tests ─────────────────────────────────────────────────────

func TestEstimateSize(t *testing.T) {
	msg := &InternalMessage{
		ID:         "id",
		Topic:      "topic",
		Payload:    []byte("payload"),
		Attributes: map[string]string{"key": "value"},
	}
	size := estimateSize(msg)
	// 2 + 5 + 7 + len("key") + len("value") + 128 = 150
	if size <= 0 {
		t.Errorf("size 应该 > 0, 实际 %d", size)
	}
	expected := int64(2 + 5 + 7 + 3 + 5 + 128)
	if size != expected {
		t.Errorf("size: got %d, want %d", size, expected)
	}
}
