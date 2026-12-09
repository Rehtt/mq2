package cluster

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	pb "github.com/Rehtt/mq2/internal/cluster/clusterpb"
	"google.golang.org/protobuf/proto"
)

type memorySnapshotSink struct{ bytes.Buffer }

func (*memorySnapshotSink) ID() string    { return "snapshot" }
func (*memorySnapshotSink) Close() error  { return nil }
func (*memorySnapshotSink) Cancel() error { return nil }

func newSnapshotBroker(t *testing.T, limit int64) *broker.Broker {
	t.Helper()
	instance, err := broker.NewForCluster(broker.StoreConfig{}, limit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(instance.Close)
	return instance
}

func persistSnapshot(t *testing.T, source *broker.Broker) *memorySnapshotSink {
	t.Helper()
	sink := new(memorySnapshotSink)
	if err := newFSMSnapshot(source, 0, nil).Persist(sink); err != nil {
		t.Fatal(err)
	}
	return sink
}

func TestSnapshotRestoreSubscriptionIsolation(t *testing.T) {
	source := newSnapshotBroker(t, 0)
	if _, err := source.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"A", "B"} {
		if _, err := source.CreateSubscription(name, "topic", time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	msg := &broker.InternalMessage{ID: "m1", Topic: "topic", Payload: []byte("正文")}
	if err := source.ApplyPublish("topic", []*broker.InternalMessage{msg}); err != nil {
		t.Fatal(err)
	}
	pulled, err := source.Pull("A", 1, time.Minute)
	if err != nil || len(pulled) != 1 || pulled[0].ID != msg.ID {
		t.Fatalf("A 未拉到 m1: %v, %v", pulled, err)
	}
	if err := source.Acknowledge("A", []string{msg.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateSubscription("C", "topic", time.Minute); err != nil {
		t.Fatal(err)
	}
	restored := newSnapshotBroker(t, 0)
	if _, err := restoreFromSnapshot(persistSnapshot(t, source), restored); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"A", "C"} {
		pulled, err := restored.Pull(name, 1, time.Minute)
		if err != nil || len(pulled) != 0 {
			t.Errorf("订阅 %s 恢复后应为空，实际拉到 %d 条，错误: %v", name, len(pulled), err)
		}
	}
	pulled, err = restored.Pull("B", 1, time.Minute)
	if err != nil || len(pulled) != 1 || pulled[0].ID != msg.ID {
		t.Errorf("B 恢复后未拉到 m1: %v, %v", pulled, err)
	}
	if stored, ok := restored.GetMessage(msg.ID); !ok || !bytes.Equal(stored.Payload, msg.Payload) {
		t.Error("恢复后查不到 m1 的正文")
	}
}

func TestSnapshotRestoreQueueState(t *testing.T) {
	const limit = 1 << 16
	source := newSnapshotBroker(t, limit)
	if _, err := source.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	sub, err := source.CreateSubscription("sub", "topic", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().UTC().Add(time.Hour)
	extended := deadline.Add(time.Minute)
	publish := func(id string, after time.Time, payload []byte) {
		t.Helper()
		msg := &broker.InternalMessage{ID: id, Topic: "topic", DeliverAfter: after, Payload: payload}
		if err := source.ApplyPublish("topic", []*broker.InternalMessage{msg}); err != nil {
			t.Fatal(err)
		}
	}
	publish("u2", time.Time{}, nil)
	publish("u1", time.Time{}, nil)
	sub.PullAt(2, deadline)
	sub.ModifyAckDeadlineAt([]string{"u1"}, time.Time{})
	sub.PullAt(1, deadline)
	sub.ModifyAckDeadlineAt([]string{"u2"}, extended)
	publish("p2", time.Time{}, nil)
	publish("p1", time.Time{}, nil)
	publish("d2", extended, nil)
	publish("d1", deadline, nil)
	publish("o2", time.Time{}, make([]byte, limit))
	publish("o1", time.Time{}, nil)

	want := []broker.SubStateEntry{
		{MessageID: "p2", Kind: broker.SubStatePending},
		{MessageID: "p1", Kind: broker.SubStatePending},
		{MessageID: "o2", Kind: broker.SubStateOverflow},
		{MessageID: "o1", Kind: broker.SubStateOverflow},
		{MessageID: "d1", Kind: broker.SubStateDelayed},
		{MessageID: "d2", Kind: broker.SubStateDelayed},
		{MessageID: "u1", Kind: broker.SubStateUnacked, DeliverCount: 2, Deadline: deadline},
		{MessageID: "u2", Kind: broker.SubStateUnacked, DeliverCount: 1, Deadline: extended},
	}
	original := sub.ExportState()
	if !slices.Equal(original, want) {
		t.Fatalf("快照前队列状态不符: %+v", original)
	}
	restored := newSnapshotBroker(t, 0)
	if _, err := restoreFromSnapshot(persistSnapshot(t, source), restored); err != nil {
		t.Fatal(err)
	}
	sub, ok := restored.GetSubscription("sub")
	if !ok {
		t.Fatal("订阅未恢复")
	}
	if got := sub.ExportState(); !slices.Equal(got, original) {
		t.Fatalf("恢复前: %+v；恢复后: %+v", original, got)
	}
	for id, after := range map[string]time.Time{"d1": deadline, "d2": extended} {
		if msg, ok := restored.GetMessage(id); !ok || !msg.DeliverAfter.Equal(after) {
			t.Errorf("消息 %s 的延时投递时间未恢复", id)
		}
	}
}

func TestSnapshotRestoreStateFrames(t *testing.T) {
	source := newSnapshotBroker(t, 0)
	if _, err := source.CreateTopic("topic"); err != nil {
		t.Fatal(err)
	}
	sub, err := source.CreateSubscription("sub", "topic", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for index := range 10_001 {
		msg := &broker.InternalMessage{ID: strconv.Itoa(index), Topic: "topic"}
		if err := source.ApplyPublish("topic", []*broker.InternalMessage{msg}); err != nil {
			t.Fatal(err)
		}
	}
	sink := persistSnapshot(t, source)
	reader := bytes.NewReader(sink.Bytes())
	var sizes []int
	for {
		kind, data, err := readSnapshotFrame(reader)
		if err != nil {
			t.Fatal(err)
		}
		if kind == frameEnd {
			break
		}
		if kind == frameSubState {
			var frame pb.SubStateSnap
			if err := proto.Unmarshal(data, &frame); err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, len(frame.Items))
		}
	}
	if !slices.Equal(sizes, []int{10_000, 1}) {
		t.Fatalf("状态帧条目数不符: %v", sizes)
	}
	restored := newSnapshotBroker(t, 0)
	if _, err := restoreFromSnapshot(sink, restored); err != nil {
		t.Fatal(err)
	}
	got, ok := restored.GetSubscription("sub")
	if !ok || !slices.Equal(got.ExportState(), sub.ExportState()) {
		t.Fatal("状态帧未按原顺序完整拼接")
	}
}

func TestPeerSnapshotRestore(t *testing.T) {
	fsm := NewFSM(newSnapshotBroker(t, 0))
	set := func(id, addr string) {
		t.Helper()
		applyTestLog(t, fsm, commandLog(t, pb.CommandType_CMD_SET_PEER, &pb.SetPeerCmd{NodeId: id, GrpcAddr: addr}))
	}
	set("one", "old")
	set("one", "grpc-one")
	set("two", "grpc-two")
	set("removed", "grpc-removed")
	set("removed", "")
	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Release()
	set("one", "later")
	set("two", "")
	set("later", "new")
	sink := new(memorySnapshotSink)
	if err := snapshot.Persist(sink); err != nil {
		t.Fatal(err)
	}
	if err := fsm.Restore(io.NopCloser(sink)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fsm.Broker().Close)
	for id, want := range map[string]string{"one": "grpc-one", "two": "grpc-two", "removed": "", "later": ""} {
		if addr, ok := fsm.PeerAddr(id); addr != want || ok != (want != "") {
			t.Fatalf("恢复后 %s 的地址为 %q, %v；期望 %q", id, addr, ok, want)
		}
	}
	var legacy bytes.Buffer
	if err := writeSnapshotFrame(&legacy, frameFSMState, &pb.FSMStateSnap{LastTickUnixNano: 42}); err != nil {
		t.Fatal(err)
	}
	legacy.WriteByte(frameEnd)
	if err := fsm.Restore(io.NopCloser(&legacy)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fsm.Broker().Close)
	if _, ok := fsm.PeerAddr("one"); ok || fsm.LastTick() != 42 {
		t.Fatal("旧状态帧应清空地址并保留逻辑时钟")
	}
	set("new", "grpc-new")
	if addr, ok := fsm.PeerAddr("new"); !ok || addr != "grpc-new" {
		t.Fatal("旧快照恢复后无法添加地址")
	}
}

func TestFSMRestoreLegacyAndInvalidSnapshot(t *testing.T) {
	fsm := NewFSM(newSnapshotBroker(t, 0))
	applyTestLog(t, fsm, commandLog(t, pb.CommandType_CMD_TICK, &pb.TickCmd{NowUnixNano: 42}))
	var legacy bytes.Buffer
	if err := writeSnapshotFrame(&legacy, frameTopicSnap, &pb.TopicSnap{Name: "topic"}); err != nil {
		t.Fatal(err)
	}
	legacy.WriteByte(frameEnd)
	if err := fsm.Restore(io.NopCloser(&legacy)); err != nil {
		t.Fatal(err)
	}
	restored := fsm.Broker()
	t.Cleanup(restored.Close)
	if _, ok := restored.GetTopic("topic"); !ok || fsm.LastTick() != 0 {
		t.Fatal("旧快照应恢复主题并将逻辑时钟置零")
	}

	var invalid bytes.Buffer
	if err := writeSnapshotFrame(&invalid, frameFSMState, &pb.FSMStateSnap{LastTickUnixNano: 99}); err != nil {
		t.Fatal(err)
	}
	if err := writeSnapshotFrame(&invalid, frameSubState, &pb.SubStateSnap{Subscription: "不存在"}); err != nil {
		t.Fatal(err)
	}
	invalid.WriteByte(frameEnd)
	if err := fsm.Restore(io.NopCloser(&invalid)); !errors.Is(err, broker.ErrSubscriptionNotFound) {
		t.Fatalf("应报告订阅不存在，得到 %v", err)
	}
	if fsm.Broker() != restored || fsm.LastTick() != 0 {
		t.Fatal("恢复失败时不应替换 broker 或逻辑时钟")
	}
}
