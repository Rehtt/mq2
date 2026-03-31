package broker

import (
	"fmt"
	"os"
	"path/filepath"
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
