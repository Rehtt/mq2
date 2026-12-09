package cluster

import (
	"io"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/broker/persistpb"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"
)

func commandLog(t *testing.T, kind pb.CommandType, payload proto.Message) *raft.Log {
	t.Helper()
	data, err := MarshalCommand(kind, payload)
	if err != nil {
		t.Fatal(err)
	}
	return &raft.Log{Data: data}
}

func applyTestLog(t *testing.T, fsm *FSM, entry *raft.Log) any {
	t.Helper()
	result := fsm.Apply(entry)
	if err, ok := result.(error); ok {
		t.Fatal(err)
	}
	return result
}

func TestFSMDelayedPublishAcrossApplyTimes(t *testing.T) {
	first := NewFSM(newSnapshotBroker(t, 0))
	second := NewFSM(newSnapshotBroker(t, 0))
	for _, entry := range []*raft.Log{
		commandLog(t, pb.CommandType_CMD_CREATE_TOPIC, &pb.CreateTopicCmd{Name: "topic"}),
		commandLog(t, pb.CommandType_CMD_CREATE_SUBSCRIPTION, &pb.CreateSubscriptionCmd{Name: "sub", Topic: "topic"}),
	} {
		applyTestLog(t, first, entry)
		applyTestLog(t, second, entry)
	}
	published := time.Now()
	due := published.Add(50 * time.Millisecond)
	entry := commandLog(t, pb.CommandType_CMD_PUBLISH, &pb.PublishCmd{Topic: "topic", Messages: []*persistpb.Record{
		{Id: "later", Topic: "topic", PublishTimeUnixNano: published.UnixNano(), DeliverAfterUnixNano: due.UnixNano()},
	}})
	applyTestLog(t, first, entry)
	time.Sleep(time.Until(due))
	applyTestLog(t, second, entry)
	want := []broker.SubStateEntry{{MessageID: "later", Kind: broker.SubStateDelayed}}
	for _, fsm := range []*FSM{first, second} {
		sub, _ := fsm.Broker().GetSubscription("sub")
		if got := sub.ExportState(); !reflect.DeepEqual(got, want) {
			t.Fatalf("未收到 tick，不应提升延时消息：得到 %+v，期望 %+v", got, want)
		}
	}
}

func TestFSMDeterministicTicks(t *testing.T) {
	first := NewFSM(newSnapshotBroker(t, 0))
	second := NewFSM(newSnapshotBroker(t, 0))
	compare := func(left, right *FSM) {
		t.Helper()
		if left.LastTick() != right.LastTick() ||
			!reflect.DeepEqual(left.Broker().SnapshotMessages(), right.Broker().SnapshotMessages()) ||
			!reflect.DeepEqual(left.Broker().SnapshotSubscriptionStates(), right.Broker().SnapshotSubscriptionStates()) {
			t.Fatalf("逻辑时钟、正文或订阅队列不一致：%+v / %+v", left.Broker().SnapshotSubscriptionStates(), right.Broker().SnapshotSubscriptionStates())
		}
	}
	apply := func(kind pb.CommandType, payload proto.Message) any {
		t.Helper()
		entry := commandLog(t, kind, payload)
		left := applyTestLog(t, first, entry)
		right := applyTestLog(t, second, entry)
		if !reflect.DeepEqual(left, right) {
			t.Fatalf("%s 命令结果不一致：%+v / %+v", kind, left, right)
		}
		compare(first, second)
		return left
	}
	base := time.Unix(1700000000, 0)
	due := base.Add(time.Minute)
	deadline := due.Add(time.Minute)
	tick := func(now time.Time) {
		t.Helper()
		apply(pb.CommandType_CMD_TICK, &pb.TickCmd{NowUnixNano: now.UnixNano()})
	}
	pull := func(sub string, until time.Time, want ...string) {
		t.Helper()
		msgs := apply(pb.CommandType_CMD_PULL, &pb.PullCmd{Subscription: sub, MaxMessages: 10, DeadlineUnixNano: until.UnixNano()}).([]*broker.InternalMessage)
		var ids []string
		for _, msg := range msgs {
			ids = append(ids, msg.ID)
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("%s 拉到 %v，期望 %v", sub, ids, want)
		}
	}
	apply(pb.CommandType_CMD_CREATE_TOPIC, &pb.CreateTopicCmd{Name: "topic", CreatedAtUnixNano: base.UnixNano()})
	for _, sub := range []string{"A", "B"} {
		apply(pb.CommandType_CMD_CREATE_SUBSCRIPTION, &pb.CreateSubscriptionCmd{Name: sub, Topic: "topic", CreatedAtUnixNano: base.UnixNano()})
	}
	var records []*persistpb.Record
	for _, id := range []string{"ack", "z", "a", "delay", "long-delay"} {
		records = append(records, &persistpb.Record{Id: id, Topic: "topic", PublishTimeUnixNano: base.UnixNano()})
	}
	records[3].DeliverAfterUnixNano = due.UnixNano()
	records[4].DeliverAfterUnixNano = base.Add(73 * time.Hour).UnixNano()
	apply(pb.CommandType_CMD_PUBLISH, &pb.PublishCmd{Topic: "topic", Messages: records})
	pull("A", deadline, "ack", "z", "a")
	apply(pb.CommandType_CMD_ACKNOWLEDGE, &pb.AcknowledgeCmd{Subscription: "A", MessageIds: []string{"ack"}})
	tick(due.Add(-time.Nanosecond))
	pull("A", deadline)
	tick(due)
	pull("A", deadline, "delay")
	apply(pb.CommandType_CMD_MODIFY_ACK_DEADLINE, &pb.ModifyAckDeadlineCmd{Subscription: "A", MessageIds: []string{"delay"}, NewDeadlineUnixNano: base.Add(74 * time.Hour).UnixNano()})
	tick(deadline.Add(-time.Nanosecond))
	pull("A", deadline)
	tick(deadline)
	tick(base)
	if first.LastTick() != deadline.UnixNano() {
		t.Fatal("较早的 tick 不应使逻辑时钟倒退")
	}
	pull("A", base.Add(74*time.Hour), "a", "z")

	snap, err := first.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	sink := new(memorySnapshotSink)
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	second = NewFSM(newSnapshotBroker(t, 0))
	if err := second.Restore(io.NopCloser(sink)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Broker().Close)
	compare(first, second)
	expires := base.Add(72 * time.Hour)
	for _, fsm := range []*FSM{first, second} {
		if got, ok := fsm.NextDue(); !ok || !got.Equal(expires) {
			t.Fatalf("下次 tick 应在正文到期时触发，得到 %v, %t", got, ok)
		}
	}
	tick(expires.Add(-time.Nanosecond))
	if got := len(first.Broker().SnapshotMessages()); got != len(records) {
		t.Fatalf("正文提前淘汰，剩余 %d 条", got)
	}
	tick(expires)
	if _, ok := first.NextDue(); ok || len(first.Broker().SnapshotMessages()) != 0 {
		t.Fatal("TTL 到期后不应保留正文或截止时间")
	}
	for name, entries := range first.Broker().SnapshotSubscriptionStates() {
		if len(entries) != 0 {
			t.Fatalf("订阅 %s 仍有已淘汰的消息：%+v", name, entries)
		}
	}
}
