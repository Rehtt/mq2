package broker

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// ─── helpers ─────────────────────────────────────────────────────────────────

func newTestBroker(t *testing.T) *Broker {
	t.Helper()
	b, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatalf("创建 broker 失败: %v", err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func setupTopicAndSub(t *testing.T, b *Broker, topic, sub string) {
	t.Helper()
	if _, err := b.CreateTopic(topic); err != nil {
		t.Fatalf("创建 topic 失败: %v", err)
	}
	if _, err := b.CreateSubscription(sub, topic, 10*time.Second); err != nil {
		t.Fatalf("创建 subscription 失败: %v", err)
	}
}

// ─── Topic Tests ─────────────────────────────────────────────────────────────

func TestCreateTopic(t *testing.T) {
	b := newTestBroker(t)
	topic, err := b.CreateTopic("test-topic")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if topic.Name != "test-topic" {
		t.Errorf("got name %q, want %q", topic.Name, "test-topic")
	}
}

func TestCreateDuplicateTopic(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("dup"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateTopic("dup"); err == nil {
		t.Fatal("创建重复 topic 应该报错")
	}
}

func TestDeleteTopic(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("to-delete"); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteTopic("to-delete"); err != nil {
		t.Fatalf("删除 topic 失败: %v", err)
	}
	if _, ok := b.GetTopic("to-delete"); ok {
		t.Fatal("删除后 topic 还在")
	}
}

func TestDeleteNonexistentTopic(t *testing.T) {
	b := newTestBroker(t)
	if err := b.DeleteTopic("nope"); err == nil {
		t.Fatal("删除不存在的 topic 应该报错")
	}
}

func TestDeleteTopicCascadesSubscriptions(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "cascade-topic", "cascade-sub")

	if err := b.DeleteTopic("cascade-topic"); err != nil {
		t.Fatalf("删除 topic 失败: %v", err)
	}
	if _, ok := b.GetSubscription("cascade-sub"); ok {
		t.Fatal("topic 删除后，subscription 应该一起被清理")
	}
}

func TestListTopics(t *testing.T) {
	b := newTestBroker(t)
	for i := 0; i < 5; i++ {
		if _, err := b.CreateTopic(fmt.Sprintf("topic-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	topics := b.ListTopics()
	if len(topics) != 5 {
		t.Errorf("got %d topics, want 5", len(topics))
	}
}

// ─── Subscription Tests ─────────────────────────────────────────────────────

func TestCreateSubscription(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("t"); err != nil {
		t.Fatal(err)
	}
	sub, err := b.CreateSubscription("s", "t", 20*time.Second)
	if err != nil {
		t.Fatalf("创建 subscription 失败: %v", err)
	}
	if sub.Name != "s" {
		t.Errorf("got name %q, want %q", sub.Name, "s")
	}
	if sub.AckDeadline != 20*time.Second {
		t.Errorf("got ack deadline %v, want %v", sub.AckDeadline, 20*time.Second)
	}
}

func TestCreateSubscriptionDefaultAckDeadline(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("t"); err != nil {
		t.Fatal(err)
	}
	sub, err := b.CreateSubscription("s", "t", 0)
	if err != nil {
		t.Fatal(err)
	}
	if sub.AckDeadline != 30*time.Second {
		t.Errorf("got ack deadline %v, want default 30s", sub.AckDeadline)
	}
}

func TestCreateDuplicateSubscription(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("t"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateSubscription("s", "t", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateSubscription("s", "t", 0); err == nil {
		t.Fatal("创建重复 subscription 应该报错")
	}
}

func TestCreateSubscriptionNoTopic(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateSubscription("s", "nope", 0); err == nil {
		t.Fatal("在不存在的 topic 上创建 subscription 应该报错")
	}
}

func TestDeleteSubscription(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")
	if err := b.DeleteSubscription("s"); err != nil {
		t.Fatalf("删除 subscription 失败: %v", err)
	}
	if _, ok := b.GetSubscription("s"); ok {
		t.Fatal("删除后 subscription 还在")
	}
}

// ─── Publish & Pull Tests ───────────────────────────────────────────────────

func TestPublishAndPull(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	ids, err := b.Publish("t", []RawMessage{
		{Payload: []byte("hello"), Attributes: map[string]string{"k": "v"}},
	})
	if err != nil {
		t.Fatalf("publish 失败: %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("got %d ids, want 1", len(ids))
	}

	msgs, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatalf("pull 失败: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("got %d msgs, want 1", len(msgs))
	}
	if string(msgs[0].Payload) != "hello" {
		t.Errorf("got payload %q, want %q", msgs[0].Payload, "hello")
	}
	if msgs[0].Attributes["k"] != "v" {
		t.Error("attributes 不匹配")
	}
}

func TestPublishBatch(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	raws := make([]RawMessage, 100)
	for i := range raws {
		raws[i] = RawMessage{Payload: []byte(fmt.Sprintf("msg-%d", i))}
	}
	ids, err := b.Publish("t", raws)
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 100 {
		t.Fatalf("got %d ids, want 100", len(ids))
	}

	msgs, err := b.Pull("s", 200, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 100 {
		t.Errorf("got %d msgs, want 100", len(msgs))
	}
}

func TestPublishToNonexistentTopic(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.Publish("nope", []RawMessage{{Payload: []byte("x")}}); err == nil {
		t.Fatal("往不存在的 topic 发消息应该报错")
	}
}

func TestPublishFanOut(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("fan"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := b.CreateSubscription(fmt.Sprintf("sub-%d", i), "fan", 10*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := b.Publish("fan", []RawMessage{{Payload: []byte("broadcast")}}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		msgs, err := b.Pull(fmt.Sprintf("sub-%d", i), 10, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) != 1 {
			t.Errorf("sub-%d: got %d msgs, want 1", i, len(msgs))
		}
	}
}

func TestPullEmpty(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	msgs, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 {
		t.Errorf("空订阅应该拉到 0 条，实际拉到 %d 条", len(msgs))
	}
}

// ─── Acknowledge Tests ──────────────────────────────────────────────────────

func TestAcknowledge(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	if _, err := b.Publish("t", []RawMessage{{Payload: []byte("ack-me")}}); err != nil {
		t.Fatal(err)
	}
	msgs, err := b.Pull("s", 10, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("got %d msgs, want 1", len(msgs))
	}

	if err := b.Acknowledge("s", []string{msgs[0].ID}); err != nil {
		t.Fatalf("ack 失败: %v", err)
	}

	// ack 完以后，再 pull 应该拿不到了
	msgs2, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs2) != 0 {
		t.Errorf("ack 之后不应该再拉到消息，实际拉到 %d 条", len(msgs2))
	}
}

func TestRedeliverAfterAckDeadline(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("t"); err != nil {
		t.Fatal(err)
	}
	// 用很短的 ackDeadline，方便测试重投
	if _, err := b.CreateSubscription("s", "t", 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	if _, err := b.Publish("t", []RawMessage{{Payload: []byte("redeliver-me")}}); err != nil {
		t.Fatal(err)
	}
	msgs, err := b.Pull("s", 10, 500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("got %d msgs, want 1", len(msgs))
	}

	// 等过期后消息会被重投
	time.Sleep(1200 * time.Millisecond)

	msgs2, err := b.Pull("s", 10, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs2) != 1 {
		t.Fatalf("超时后应该重投 1 条消息，实际拿到 %d 条", len(msgs2))
	}
	if msgs2[0].ID != msgs[0].ID {
		t.Error("重投的消息 ID 应该不变")
	}
	if msgs2[0].DeliverCount < 2 {
		t.Errorf("重投后 DeliverCount 应 >= 2, 实际 %d", msgs2[0].DeliverCount)
	}
}

// ─── ModifyAckDeadline Tests ────────────────────────────────────────────────

func TestModifyAckDeadlineExtend(t *testing.T) {
	b := newTestBroker(t)
	if _, err := b.CreateTopic("t"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateSubscription("s", "t", 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	if _, err := b.Publish("t", []RawMessage{{Payload: []byte("extend-me")}}); err != nil {
		t.Fatal(err)
	}
	msgs, err := b.Pull("s", 10, 500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatal("expected 1 msg")
	}

	// 续期到 5 秒
	if err := b.ModifyAckDeadline("s", []string{msgs[0].ID}, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// 1 秒后应该还没重投
	time.Sleep(1 * time.Second)
	msgs2, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs2) != 0 {
		t.Error("续期后不应该这么快重投")
	}

	// ack 掉
	if err := b.Acknowledge("s", []string{msgs[0].ID}); err != nil {
		t.Fatal(err)
	}
}

func TestModifyAckDeadlineNack(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	if _, err := b.Publish("t", []RawMessage{{Payload: []byte("nack-me")}}); err != nil {
		t.Fatal(err)
	}
	msgs, err := b.Pull("s", 10, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatal("expected 1 msg")
	}

	// deadline 设 0 = 立刻放回 pending
	if err := b.ModifyAckDeadline("s", []string{msgs[0].ID}, 0); err != nil {
		t.Fatal(err)
	}

	msgs2, err := b.Pull("s", 10, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs2) != 1 {
		t.Fatal("nack 后应该立刻可以再拉到消息")
	}
}

// ─── Delayed Message Tests ──────────────────────────────────────────────────

func TestDelayedMessage(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	if _, err := b.Publish("t", []RawMessage{
		{Payload: []byte("delayed"), DelaySeconds: 1},
	}); err != nil {
		t.Fatal(err)
	}

	// 刚发的时候拉不到
	msgs, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 {
		t.Error("延迟消息不应该立刻可拉取")
	}

	// 等延迟过去
	time.Sleep(1500 * time.Millisecond)

	msgs, err = b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("延迟过后应该拉到 1 条消息, 实际 %d", len(msgs))
	}
	if string(msgs[0].Payload) != "delayed" {
		t.Errorf("payload 不对: %q", msgs[0].Payload)
	}
}

// ─── Message Lookup Tests ───────────────────────────────────────────────────

func TestGetMessage(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	ids, err := b.Publish("t", []RawMessage{{Payload: []byte("lookup")}})
	if err != nil {
		t.Fatal(err)
	}
	msg, ok := b.GetMessage(ids[0])
	if !ok {
		t.Fatal("should find message by ID")
	}
	if string(msg.Payload) != "lookup" {
		t.Errorf("got payload %q, want %q", msg.Payload, "lookup")
	}
}

func TestGetMessageNotFound(t *testing.T) {
	b := newTestBroker(t)
	if _, ok := b.GetMessage("nonexistent"); ok {
		t.Error("should not find nonexistent message")
	}
}

// ─── Key & Tag Tests ────────────────────────────────────────────────────────

func TestMessageKeyAndTag(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	if _, err := b.Publish("t", []RawMessage{
		{Payload: []byte("x"), Key: "order-123", Tag: "payment"},
	}); err != nil {
		t.Fatal(err)
	}
	msgs, err := b.Pull("s", 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatal("expected 1 msg")
	}
	if msgs[0].Key != "order-123" {
		t.Errorf("key: got %q, want %q", msgs[0].Key, "order-123")
	}
	if msgs[0].Tag != "payment" {
		t.Errorf("tag: got %q, want %q", msgs[0].Tag, "payment")
	}
}

// ─── Concurrent Access Tests ────────────────────────────────────────────────

func TestConcurrentPublish(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	const goroutines = 20
	const msgsPerGoroutine = 50

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < msgsPerGoroutine; i++ {
				if _, err := b.Publish("t", []RawMessage{
					{Payload: []byte(fmt.Sprintf("g%d-m%d", g, i))},
				}); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	total := goroutines * msgsPerGoroutine
	var pulled []*InternalMessage
	for {
		msgs, err := b.Pull("s", 1000, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) == 0 {
			break
		}
		pulled = append(pulled, msgs...)
	}
	if len(pulled) != total {
		t.Errorf("拉到 %d 条消息, 期望 %d", len(pulled), total)
	}
}

func TestConcurrentCreateDelete(t *testing.T) {
	b := newTestBroker(t)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("topic-%d", i)
			if _, err := b.CreateTopic(name); err != nil {
				t.Error(err)
				return
			}
			if err := b.DeleteTopic(name); err != nil {
				t.Error(err)
				return
			}
		}(i)
	}
	wg.Wait()
}

// ─── StoreStats Tests ───────────────────────────────────────────────────────

func TestStoreStats(t *testing.T) {
	b := newTestBroker(t)
	setupTopicAndSub(t, b, "t", "s")

	count, bytes := b.StoreStats()
	if count != 0 || bytes != 0 {
		t.Errorf("空 store: count=%d, bytes=%d", count, bytes)
	}

	if _, err := b.Publish("t", []RawMessage{{Payload: []byte("stats")}}); err != nil {
		t.Fatal(err)
	}
	count, bytes = b.StoreStats()
	if count != 1 {
		t.Errorf("发 1 条后 count=%d", count)
	}
	if bytes <= 0 {
		t.Error("bytes 应该 > 0")
	}
}
