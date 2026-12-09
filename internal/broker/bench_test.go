package broker

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ─── Benchmark: Publish ─────────────────────────────────────────────────────

func BenchmarkPublishSingle(b *testing.B) {
	broker := benchBroker(b)
	setupBenchTopicSub(b, broker, "t", "s")
	raw := []RawMessage{{Payload: make([]byte, 256)}}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish("t", raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublishBatch100(b *testing.B) {
	broker := benchBroker(b)
	setupBenchTopicSub(b, broker, "t", "s")
	raws := make([]RawMessage, 100)
	for i := range raws {
		raws[i] = RawMessage{Payload: make([]byte, 256)}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish("t", raws); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublishParallel(b *testing.B) {
	broker := benchBroker(b)
	setupBenchTopicSub(b, broker, "t", "s")
	raw := []RawMessage{{Payload: make([]byte, 256)}}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := broker.Publish("t", raw); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// ─── Benchmark: Pull ────────────────────────────────────────────────────────

func BenchmarkPull(b *testing.B) {
	broker := benchBroker(b)
	setupBenchTopicSub(b, broker, "t", "s")

	raws := make([]RawMessage, b.N)
	for i := range raws {
		raws[i] = RawMessage{Payload: make([]byte, 64)}
	}
	if _, err := broker.Publish("t", raws); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msgs, err := broker.Pull("s", 1, 30*time.Second)
		if err != nil {
			b.Fatal(err)
		}
		if len(msgs) > 0 {
			if err := broker.Acknowledge("s", []string{msgs[0].ID}); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// ─── Benchmark: Publish + Pull + Ack ────────────────────────────────────────

func BenchmarkPublishPullAck(b *testing.B) {
	broker := benchBroker(b)
	setupBenchTopicSub(b, broker, "t", "s")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish("t", []RawMessage{{Payload: make([]byte, 128)}}); err != nil {
			b.Fatal(err)
		}
		msgs, err := broker.Pull("s", 1, 30*time.Second)
		if err != nil {
			b.Fatal(err)
		}
		if len(msgs) > 0 {
			if err := broker.Acknowledge("s", []string{msgs[0].ID}); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// ─── Benchmark: Fan-out ─────────────────────────────────────────────────────

func BenchmarkFanOut10Subs(b *testing.B) {
	broker := benchBroker(b)
	if _, err := broker.CreateTopic("fan"); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := broker.CreateSubscription(fmt.Sprintf("sub-%d", i), "fan", 30*time.Second); err != nil {
			b.Fatal(err)
		}
	}
	raw := []RawMessage{{Payload: make([]byte, 128)}}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish("fan", raw); err != nil {
			b.Fatal(err)
		}
	}
}

// ─── Benchmark: Store ───────────────────────────────────────────────────────

func BenchmarkStoreAndGet(b *testing.B) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	msg := &InternalMessage{
		ID:      "bench-msg",
		Payload: make([]byte, 256),
	}
	store.Store(msg)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Get("bench-msg")
	}
}

func BenchmarkStoreParallel(b *testing.B) {
	store, err := NewMessageStore(StoreConfig{})
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			store.Store(&InternalMessage{
				ID:      fmt.Sprintf("p-%d", i),
				Payload: make([]byte, 128),
			})
			i++
		}
	})
}

// ─── Benchmark: MemoryBudget ────────────────────────────────────────────────

func BenchmarkBudgetTryAcquireRelease(b *testing.B) {
	mb := NewMemoryBudget(1 << 30)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mb.TryAcquire(128)
		mb.Release(128)
	}
}

func BenchmarkBudgetParallel(b *testing.B) {
	mb := NewMemoryBudget(1 << 30)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mb.TryAcquire(128)
			mb.Release(128)
		}
	})
}

// ─── Benchmark: Persistence (protobuf binary) ──────────────────────────────

func BenchmarkStorePersistWrite(b *testing.B) {
	dir := b.TempDir()
	store, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store.Store(&InternalMessage{
			ID:          fmt.Sprintf("pw-%d", i),
			Topic:       "bench",
			Payload:     make([]byte, 256),
			Attributes:  map[string]string{"k": "v"},
			PublishTime: time.Now(),
		})
	}
}

func BenchmarkStorePersistLoad(b *testing.B) {
	dir := b.TempDir()
	store, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < b.N; i++ {
		store.Store(&InternalMessage{
			ID:          fmt.Sprintf("pl-%d", i),
			Topic:       "bench",
			Payload:     make([]byte, 256),
			PublishTime: time.Now(),
		})
	}
	store.Close()

	b.ResetTimer()
	store2, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		b.Fatal(err)
	}
	store2.Close()
}

// ─── Benchmark: Batch Dispatch ──────────────────────────────────────────────

func BenchmarkDispatchBatch(b *testing.B) {
	broker := benchBroker(b)
	if _, err := broker.CreateTopic("dispatch"); err != nil {
		b.Fatal(err)
	}
	sub, err := broker.CreateSubscription("dispatch-sub", "dispatch", 30*time.Second)
	if err != nil {
		b.Fatal(err)
	}

	const numConsumers = 4
	consumers := make([]struct {
		id string
		ch <-chan *InternalMessage
	}, numConsumers)
	for i := range consumers {
		id, ch := sub.AddConsumer()
		consumers[i].id = id
		consumers[i].ch = ch
	}

	var consumed atomic.Int64
	var wg sync.WaitGroup
	wg.Add(numConsumers)
	for i := range consumers {
		go func(ch <-chan *InternalMessage) {
			defer wg.Done()
			for msg := range ch {
				if err := sub.Ack([]string{msg.ID}); err != nil {
					b.Errorf("确认消息失败: %v", err)
				}
				consumed.Add(1)
			}
		}(consumers[i].ch)
	}

	b.ResetTimer()
	payload := make([]byte, 64)
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish("dispatch", []RawMessage{{Payload: payload}}); err != nil {
			b.Fatal(err)
		}
	}

	for consumed.Load() < int64(b.N) {
		runtime.Gosched()
	}
	b.StopTimer()

	for _, c := range consumers {
		sub.RemoveConsumer(c.id)
	}
	wg.Wait()
}

// ═══════════════════════════════════════════════════════════════════════════════
//
//	Stress Tests
//
// ═══════════════════════════════════════════════════════════════════════════════

// TestStressHighThroughput 模拟高并发场景：多个生产者同时发消息，多个消费者同时消费。
func TestStressHighThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	if _, err := broker.CreateTopic("stress"); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.CreateSubscription("stress-sub", "stress", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	const (
		producers   = 10
		consumers   = 5
		msgsPerProd = 5000
		totalMsgs   = producers * msgsPerProd
		pullBatch   = 100
	)

	var published atomic.Int64
	var consumed atomic.Int64

	// 发布
	var pubWg sync.WaitGroup
	pubWg.Add(producers)
	pubStart := time.Now()
	for p := 0; p < producers; p++ {
		go func(p int) {
			defer pubWg.Done()
			payload := make([]byte, 256)
			for i := 0; i < msgsPerProd; i++ {
				if _, err := broker.Publish("stress", []RawMessage{{Payload: payload, Key: fmt.Sprintf("p%d", p)}}); err != nil {
					t.Error(err)
					return
				}
				published.Add(1)
			}
		}(p)
	}
	pubWg.Wait()
	pubDur := time.Since(pubStart)

	if published.Load() != totalMsgs {
		t.Fatalf("发布了 %d 条, 期望 %d", published.Load(), totalMsgs)
	}
	t.Logf("发布完成: %d 条, 耗时 %v, 吞吐 %.0f msg/s",
		totalMsgs, pubDur, float64(totalMsgs)/pubDur.Seconds())

	// 消费
	var conWg sync.WaitGroup
	conWg.Add(consumers)
	conStart := time.Now()
	for c := 0; c < consumers; c++ {
		go func() {
			defer conWg.Done()
			for !t.Failed() {
				msgs, err := broker.Pull("stress-sub", pullBatch, 30*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				if len(msgs) == 0 {
					if consumed.Load() >= totalMsgs {
						return
					}
					runtime.Gosched()
					continue
				}
				ids := make([]string, len(msgs))
				for i, m := range msgs {
					ids[i] = m.ID
				}
				if err := broker.Acknowledge("stress-sub", ids); err != nil {
					t.Error(err)
					return
				}
				consumed.Add(int64(len(msgs)))
			}
		}()
	}
	conWg.Wait()
	conDur := time.Since(conStart)

	if consumed.Load() != totalMsgs {
		t.Fatalf("消费了 %d 条, 期望 %d", consumed.Load(), totalMsgs)
	}
	t.Logf("消费完成: %d 条, 耗时 %v, 吞吐 %.0f msg/s",
		totalMsgs, conDur, float64(totalMsgs)/conDur.Seconds())

	count, bytes := broker.StoreStats()
	t.Logf("Store: count=%d, size=%s", count, FormatBytes(bytes))
}

// TestStressManySubscriptions 测试一个 topic 挂大量订阅时的 fan-out 性能。
func TestStressManySubscriptions(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	const (
		numSubs   = 50
		numMsgs   = 1000
		pullBatch = 50
	)

	if _, err := broker.CreateTopic("fan-stress"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numSubs; i++ {
		if _, err := broker.CreateSubscription(fmt.Sprintf("fan-sub-%d", i), "fan-stress", 30*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	start := time.Now()
	payload := make([]byte, 128)
	raws := make([]RawMessage, numMsgs)
	for i := range raws {
		raws[i] = RawMessage{Payload: payload}
	}
	if _, err := broker.Publish("fan-stress", raws); err != nil {
		t.Fatal(err)
	}
	pubDur := time.Since(start)
	t.Logf("发布 %d 条到 %d 个订阅, 耗时 %v", numMsgs, numSubs, pubDur)

	var total atomic.Int64
	var wg sync.WaitGroup
	wg.Add(numSubs)
	conStart := time.Now()
	for i := 0; i < numSubs; i++ {
		go func(i int) {
			defer wg.Done()
			subName := fmt.Sprintf("fan-sub-%d", i)
			pulled := 0
			for pulled < numMsgs {
				msgs, err := broker.Pull(subName, pullBatch, 30*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				if len(msgs) == 0 {
					runtime.Gosched()
					continue
				}
				ids := make([]string, len(msgs))
				for j, m := range msgs {
					ids[j] = m.ID
				}
				if err := broker.Acknowledge(subName, ids); err != nil {
					t.Error(err)
					return
				}
				pulled += len(msgs)
				total.Add(int64(len(msgs)))
			}
		}(i)
	}
	wg.Wait()
	conDur := time.Since(conStart)

	expected := int64(numSubs * numMsgs)
	if total.Load() != expected {
		t.Errorf("总消费 %d 条, 期望 %d", total.Load(), expected)
	}
	t.Logf("消费完成: %d 条 (across %d subs), 耗时 %v, 吞吐 %.0f msg/s",
		total.Load(), numSubs, conDur, float64(total.Load())/conDur.Seconds())
}

// TestStressMemoryBudget 在内存受限情况下进行大量发布和消费。
func TestStressMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 64*1024) // 64KB 内存上限
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	if _, err := broker.CreateTopic("budget-stress"); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.CreateSubscription("budget-sub", "budget-stress", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	const (
		numMsgs   = 10000
		pullBatch = 100
	)

	start := time.Now()
	for i := 0; i < numMsgs; i++ {
		if _, err := broker.Publish("budget-stress", []RawMessage{
			{Payload: make([]byte, 128)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	pubDur := time.Since(start)
	t.Logf("发布 %d 条 (128B payload, 64KB budget), 耗时 %v", numMsgs, pubDur)

	consumed := 0
	conStart := time.Now()
	stall := 0
	for consumed < numMsgs {
		msgs, err := broker.Pull("budget-sub", pullBatch, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) == 0 {
			stall++
			if stall > 100 {
				// overflow 回填需要时间，等一下再试
				time.Sleep(10 * time.Millisecond)
				stall = 0
			}
			runtime.Gosched()
			continue
		}
		stall = 0
		ids := make([]string, len(msgs))
		for i, m := range msgs {
			ids[i] = m.ID
		}
		if err := broker.Acknowledge("budget-sub", ids); err != nil {
			t.Fatal(err)
		}
		consumed += len(msgs)
	}
	conDur := time.Since(conStart)

	if consumed != numMsgs {
		t.Fatalf("消费了 %d 条, 期望 %d", consumed, numMsgs)
	}
	t.Logf("消费完成: %d 条, 耗时 %v, 吞吐 %.0f msg/s",
		consumed, conDur, float64(consumed)/conDur.Seconds())
}

// TestStressPushMode 测试推模式下多消费者并发消费。
func TestStressPushMode(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	if _, err := broker.CreateTopic("push"); err != nil {
		t.Fatal(err)
	}
	sub, err := broker.CreateSubscription("push-sub", "push", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	const (
		numConsumers = 5
		numMsgs      = 5000
	)

	var consumed atomic.Int64
	var conWg sync.WaitGroup

	// 先添加消费者
	type consumerInfo struct {
		id string
		ch <-chan *InternalMessage
	}
	consumers := make([]consumerInfo, numConsumers)
	for i := range consumers {
		id, ch := sub.AddConsumer()
		consumers[i] = consumerInfo{id: id, ch: ch}
	}

	// 启动 Dispatch 在 CreateSubscription 时已经启动了

	// 消费者
	conWg.Add(numConsumers)
	for i := range consumers {
		go func(ci consumerInfo) {
			defer conWg.Done()
			for msg := range ci.ch {
				if err := sub.Ack([]string{msg.ID}); err != nil {
					t.Errorf("确认消息失败: %v", err)
				}
				consumed.Add(1)
			}
		}(consumers[i])
	}

	// 发布
	start := time.Now()
	payload := make([]byte, 64)
	for i := 0; i < numMsgs; i++ {
		if _, err := broker.Publish("push", []RawMessage{{Payload: payload}}); err != nil {
			t.Fatal(err)
		}
	}
	pubDur := time.Since(start)
	t.Logf("发布 %d 条, 耗时 %v", numMsgs, pubDur)

	// 等消费完
	deadline := time.After(30 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatalf("消费超时, 已消费 %d/%d", consumed.Load(), numMsgs)
		default:
			if consumed.Load() >= numMsgs {
				goto done
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
done:
	conDur := time.Since(start)
	t.Logf("推模式消费完成: %d 条, 耗时 %v, 吞吐 %.0f msg/s",
		consumed.Load(), conDur, float64(consumed.Load())/conDur.Seconds())

	for _, ci := range consumers {
		sub.RemoveConsumer(ci.id)
	}
	conWg.Wait()
}

// TestStressDelayedMessages 大量延迟消息的压力测试。
func TestStressDelayedMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	if _, err := broker.CreateTopic("delay-stress"); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.CreateSubscription("delay-sub", "delay-stress", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	const numMsgs = 500

	start := time.Now()
	for i := 0; i < numMsgs; i++ {
		if _, err := broker.Publish("delay-stress", []RawMessage{
			{Payload: make([]byte, 64), DelaySeconds: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("发布 %d 条延迟消息, 耗时 %v", numMsgs, time.Since(start))

	// 立刻拉不到
	msgs, err := broker.Pull("delay-sub", numMsgs, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 0 {
		t.Errorf("延迟消息刚发就拉到 %d 条", len(msgs))
	}

	// 等延迟过去
	time.Sleep(2 * time.Second)

	consumed := 0
	for consumed < numMsgs {
		msgs, err := broker.Pull("delay-sub", 100, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) == 0 {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		ids := make([]string, len(msgs))
		for i, m := range msgs {
			ids[i] = m.ID
		}
		if err := broker.Acknowledge("delay-sub", ids); err != nil {
			t.Fatal(err)
		}
		consumed += len(msgs)
	}
	t.Logf("延迟消息消费完成: %d 条, 总耗时 %v", consumed, time.Since(start))
}

// TestStressPersistence 大量消息的落盘和恢复。
func TestStressPersistence(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	dir := t.TempDir()
	const numMsgs = 10000

	store1, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	for i := 0; i < numMsgs; i++ {
		store1.Store(&InternalMessage{
			ID:          fmt.Sprintf("persist-stress-%d", i),
			Topic:       "t",
			Payload:     make([]byte, 128),
			PublishTime: time.Now(),
		})
	}
	writeDur := time.Since(start)
	store1.Close()
	t.Logf("写入 %d 条, 耗时 %v, 吞吐 %.0f msg/s", numMsgs, writeDur, float64(numMsgs)/writeDur.Seconds())

	loadStart := time.Now()
	store2, err := NewMessageStore(StoreConfig{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	loadDur := time.Since(loadStart)
	defer store2.Close()

	count, bytes := store2.Stats()
	if count != numMsgs {
		t.Errorf("恢复后应有 %d 条, 实际 %d", numMsgs, count)
	}
	t.Logf("恢复 %d 条 (%s), 耗时 %v, 吞吐 %.0f msg/s",
		count, FormatBytes(bytes), loadDur, float64(count)/loadDur.Seconds())
}

// TestStressConcurrentPublishPull 模拟生产者和消费者同时运作的真实场景。
func TestStressConcurrentPublishPull(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()

	if _, err := broker.CreateTopic("concurrent"); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.CreateSubscription("concurrent-sub", "concurrent", 30*time.Second); err != nil {
		t.Fatal(err)
	}

	const (
		producers   = 5
		consumers   = 3
		msgsPerProd = 2000
		totalMsgs   = producers * msgsPerProd
		pullBatch   = 50
		duration    = 30 * time.Second
	)

	var (
		published atomic.Int64
		consumed  atomic.Int64
	)
	ctx := make(chan struct{})

	// 生产者
	var pubWg sync.WaitGroup
	pubWg.Add(producers)
	for p := 0; p < producers; p++ {
		go func() {
			defer pubWg.Done()
			payload := make([]byte, 128)
			for i := 0; i < msgsPerProd; i++ {
				if _, err := broker.Publish("concurrent", []RawMessage{{Payload: payload}}); err != nil {
					t.Error(err)
					return
				}
				published.Add(1)
			}
		}()
	}

	// 消费者
	var conWg sync.WaitGroup
	conWg.Add(consumers)
	for c := 0; c < consumers; c++ {
		go func() {
			defer conWg.Done()
			for {
				select {
				case <-ctx:
					return
				default:
				}
				msgs, err := broker.Pull("concurrent-sub", pullBatch, 30*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				if len(msgs) == 0 {
					runtime.Gosched()
					continue
				}
				ids := make([]string, len(msgs))
				for i, m := range msgs {
					ids[i] = m.ID
				}
				if err := broker.Acknowledge("concurrent-sub", ids); err != nil {
					t.Error(err)
					return
				}
				consumed.Add(int64(len(msgs)))
			}
		}()
	}

	// 等发布完成
	pubWg.Wait()

	// 等消费完成
	deadline := time.After(duration)
	for {
		select {
		case <-deadline:
			close(ctx)
			conWg.Wait()
			t.Fatalf("消费超时: 发布 %d, 消费 %d", published.Load(), consumed.Load())
		default:
			if t.Failed() {
				close(ctx)
				conWg.Wait()
				return
			}
			if consumed.Load() >= totalMsgs {
				close(ctx)
				conWg.Wait()
				t.Logf("并发读写完成: 发布 %d 条, 消费 %d 条", published.Load(), consumed.Load())
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func benchBroker(b *testing.B) *Broker {
	b.Helper()
	broker, err := New(StoreConfig{}, 0)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { broker.Close() })
	return broker
}

func setupBenchTopicSub(b *testing.B, broker *Broker, topic, sub string) {
	b.Helper()
	if _, err := broker.CreateTopic(topic); err != nil {
		b.Fatal(err)
	}
	if _, err := broker.CreateSubscription(sub, topic, 30*time.Second); err != nil {
		b.Fatal(err)
	}
}
