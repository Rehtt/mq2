package broker

import (
	"slices"
	"testing"
	"time"
)

func TestTickEvictsAllQueueKinds(t *testing.T) {
	base := time.Unix(100, 0)
	const ttl = time.Second
	instance, err := NewForCluster(StoreConfig{RetentionTTL: ttl}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(instance.Close)
	if _, err := instance.CreateTopicAt("topic", base); err != nil {
		t.Fatal(err)
	}
	old := []SubStateEntry{
		{MessageID: "p", Kind: SubStatePending},
		{MessageID: "o", Kind: SubStateOverflow},
		{MessageID: "d", Kind: SubStateDelayed},
		{MessageID: "u", Kind: SubStateUnacked, Deadline: base.Add(ttl)},
	}
	for _, entry := range old {
		instance.RestoreMessage(&InternalMessage{ID: entry.MessageID, Topic: "topic", PublishTime: base, DeliverAfter: base.Add(ttl)})
	}
	live := &InternalMessage{ID: "live", Topic: "topic", PublishTime: base.Add(ttl / 2), DeliverAfter: base.Add(time.Minute)}
	instance.RestoreMessage(live)
	keep := SubStateEntry{MessageID: live.ID, Kind: SubStateDelayed}
	for _, name := range []string{"A", "B"} {
		sub, err := instance.CreateSubscriptionAt(name, "topic", ttl, base)
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.ImportState(append(slices.Clone(old), keep)); err != nil {
			t.Fatal(err)
		}
	}
	instance.ApplyTick(base.Add(ttl))
	if got, ok := instance.store.OldestStoredAt(); !ok || !got.Equal(live.PublishTime) {
		t.Fatalf("存储最早时间不符：%v, %t", got, ok)
	}
	for name, entries := range instance.SnapshotSubscriptionStates() {
		if !slices.Equal(entries, []SubStateEntry{keep}) {
			t.Fatalf("订阅 %s 的剩余队列不符：%+v", name, entries)
		}
	}
	if used := instance.budget.Used(); used != 2*estimateSize(live) {
		t.Fatalf("未按订阅释放预算：剩余 %d", used)
	}
	instance.ApplyTick(live.PublishTime.Add(ttl))
	if _, ok := instance.NextDue(); ok || instance.budget.Used() != 0 {
		t.Fatal("全部淘汰后不应占用预算或触发 tick")
	}
}

func TestTickMaxBytesAndSharedBudget(t *testing.T) {
	base := time.Unix(100, 0)
	first := &InternalMessage{ID: "1", Topic: "topic", PublishTime: base}
	second := &InternalMessage{ID: "2", Topic: "topic", PublishTime: base}
	limit := estimateSize(first)
	instance, err := NewForCluster(StoreConfig{MaxBytes: limit}, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(instance.Close)
	if _, err := instance.CreateTopicAt("topic", base); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"B", "A"} {
		if _, err := instance.CreateSubscriptionAt(name, "topic", time.Minute, base); err != nil {
			t.Fatal(err)
		}
	}
	if err := instance.ApplyPublish("topic", []*InternalMessage{first, second}); err != nil {
		t.Fatal(err)
	}
	states := instance.SnapshotSubscriptionStates()
	if states["A"][0].Kind != SubStatePending || states["B"][0].Kind != SubStateOverflow {
		t.Fatalf("并发竞争预算的订阅应按名称分配：%+v", states)
	}
	if due, ok := instance.NextDue(); !ok || due.After(base) {
		t.Fatalf("超过存储上限时应立即提交 tick：%v, %t", due, ok)
	}
	instance.ApplyTick(base)
	states = instance.SnapshotSubscriptionStates()
	if !slices.Equal(states["A"], []SubStateEntry{{MessageID: "2", Kind: SubStatePending}}) ||
		!slices.Equal(states["B"], []SubStateEntry{{MessageID: "2", Kind: SubStateOverflow}}) {
		t.Fatalf("淘汰后应按名称顺序回填剩余消息：%+v", states)
	}
}
