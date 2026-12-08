package broker

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSnapshotRestoreBudget(t *testing.T) {
	restored, err := NewForCluster(StoreConfig{}, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restored.Close)
	if _, err := restored.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	sub, err := restored.CreateSubscription("sub", "topic", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Hour)
	entries := []SubStateEntry{
		{MessageID: "p", Kind: SubStatePending},
		{MessageID: "o", Kind: SubStateOverflow},
		{MessageID: "d", Kind: SubStateDelayed},
		{MessageID: "u", Kind: SubStateUnacked, Deadline: deadline},
	}
	var expectedUsed int64
	for _, entry := range entries {
		msg := &InternalMessage{ID: entry.MessageID, Topic: "topic"}
		if entry.Kind == SubStateDelayed {
			msg.DeliverAfter = deadline
		}
		restored.RestoreMessage(msg)
		if entry.Kind != SubStateOverflow {
			expectedUsed += estimateSize(msg)
		}
	}
	entries = append(entries, SubStateEntry{MessageID: "缺失", Kind: SubStatePending})
	if err := sub.ImportState(entries); err != nil {
		t.Fatal(err)
	}
	if used := restored.budget.Used(); used != expectedUsed {
		t.Errorf("导入后占用 %d 字节，期望 %d", used, expectedUsed)
	}
	restored.Close()
	if used := restored.budget.Used(); used != 0 {
		t.Errorf("关闭后仍占用 %d 字节", used)
	}
}

func TestPushConsumerChurnNoPanic(t *testing.T) {
	broker := newTestBroker(t)
	setupTopicAndSub(t, broker, "topic", "sub")
	sub, _ := broker.GetSubscription("sub")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var workers sync.WaitGroup
	workers.Go(func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		batch := make([]RawMessage, 32)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := broker.Publish("topic", batch); err != nil {
					t.Error(err)
					return
				}
			}
		}
	})
	for range 4 {
		workers.Go(func() {
			cycles := 0
			for ctx.Err() == nil {
				id, messages := sub.AddConsumer()
				for range 3 {
					select {
					case <-messages:
					case <-ctx.Done():
					}
				}
				sub.RemoveConsumer(id)
				if ctx.Err() == nil {
					cycles++
				}
			}
			if cycles == 0 {
				t.Error("消费者未完成一次接收和移除")
			}
		})
	}
	workers.Wait()
}

func TestDispatchSlowConsumerNoSpin(t *testing.T) {
	broker := newTestBroker(t)
	setupTopicAndSub(t, broker, "topic", "sub")
	sub, _ := broker.GetSubscription("sub")
	_, messages := sub.AddConsumer()
	const total = 500
	ids, err := broker.Publish("topic", make([]RawMessage, total))
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)
	func() {
		sub.mu.Lock()
		defer sub.mu.Unlock()
		if got, want := len(sub.pending), total-cap(messages); got != want {
			t.Fatalf("积压消息数为 %d，期望 %d", got, want)
		}
		for _, msg := range sub.pending {
			if msg.DeliverCount != 0 {
				t.Fatalf("未送出消息 %s 的投递次数为 %d，期望 0", msg.ID, msg.DeliverCount)
			}
		}
	}()

	var robin int
	if sent, backlog := sub.dispatchBatch(&robin); sent || !backlog {
		t.Fatalf("通道已满时应报告积压且未送出消息，实际为 sent=%v backlog=%v", sent, backlog)
	}
	remaining := make(map[string]bool, total)
	for _, id := range ids {
		remaining[id] = true
	}
	timeout := time.After(3 * time.Second)
	for range total {
		select {
		case msg := <-messages:
			if !remaining[msg.ID] || msg.DeliverCount != 1 {
				t.Fatalf("收到重复或非预期的消息 %s，投递次数为 %d", msg.ID, msg.DeliverCount)
			}
			delete(remaining, msg.ID)
		case <-timeout:
			t.Fatalf("恢复读取后仍缺少 %d 条消息", len(remaining))
		}
	}
}

func TestStartStopDispatchingNoLeak(t *testing.T) {
	broker, err := NewForCluster(StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	if _, err := broker.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	for index := range 6 {
		if _, err := broker.CreateSubscription(fmt.Sprintf("sub-%d", index), "topic", 0); err != nil {
			t.Fatal(err)
		}
	}
	baseline := runtime.NumGoroutine()
	broker.EnableConsumption()
	running := runtime.NumGoroutine()
	broker.EnableConsumption()
	if current := runtime.NumGoroutine(); current > running+5 {
		t.Errorf("重复启用后 goroutine 从 %d 增至 %d", running, current)
	}
	broker.DisableConsumption()
	for range 50 {
		broker.EnableConsumption()
		broker.DisableConsumption()
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline+5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if current := runtime.NumGoroutine(); current > baseline+5 {
		t.Errorf("停止后仍有 %d 个 goroutine，基线为 %d", current, baseline)
	}
}

func TestCreateSubscriptionAtKeepsCreatedAt(t *testing.T) {
	broker := newTestBroker(t)
	if _, err := broker.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	createdAt := time.Unix(1700000000, 123456789).UTC()
	sub, err := broker.CreateSubscriptionAt("sub", "topic", time.Minute, createdAt)
	if err != nil {
		t.Fatal(err)
	}
	if !sub.CreatedAt.Equal(createdAt) {
		t.Fatalf("订阅创建时间为 %v，期望 %v", sub.CreatedAt, createdAt)
	}
}
