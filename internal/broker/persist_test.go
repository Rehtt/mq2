package broker

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Rehtt/mq2/internal/broker/persistpb"
)

func openPersistentBroker(t *testing.T, dir string) *Broker {
	t.Helper()
	b, err := New(StoreConfig{DataDir: dir}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b
}

func TestCompactAcksAfterEviction(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	setupTopicAndSub(t, b, "T", "S")
	if _, err := b.CreateSubscription("A", "T", time.Minute); err != nil {
		t.Fatal(err)
	}
	ids := publishMessages(t, b, 200)
	for _, sub := range []string{"S", "A"} {
		checkPull(t, b, sub, len(ids), ids...)
		confirmIDs(t, b, sub, ids[:100]...)
		confirmIDs(t, b, sub, ids[100:]...)
	}
	if err := b.DeleteSubscription("A"); err != nil {
		t.Fatal(err)
	}
	messageSize := estimateSize(b.store.Get(ids[0]))
	b.store.mu.Lock()
	b.store.maxBytes = 50 * messageSize
	b.store.mu.Unlock()
	b.store.evict()
	path := filepath.Join(b.persist.dir, "acks.log")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.persist.compactAcks(); err != nil {
		t.Fatal(err)
	}
	acked, err := readAcks(path)
	if err != nil {
		t.Fatal(err)
	}
	kept := slices.Clone(ids[150:])
	slices.Sort(kept)
	var want bytes.Buffer
	for _, sub := range []string{"A", "S"} {
		if !slices.Equal(slices.Sorted(maps.Keys(acked[sub])), kept) {
			t.Fatalf("订阅 %s 的确认记录与保留的消息不符", sub)
		}
		if err := writeFrame(&want, &persistpb.AckRecord{Subscription: sub, MessageIds: kept}); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(data)) >= before.Size() || !bytes.Equal(data, want.Bytes()) {
		t.Fatalf("整理后未按订阅及 ID 合并为有序帧：整理前 %d 字节，整理后 %d 字节", before.Size(), len(data))
	}
	newIDs := publishMessages(t, b, 2)
	checkPull(t, b, "S", 2, newIDs...)
	confirmIDs(t, b, "S", newIDs[0])
	b = restartBroker(t, b)
	checkPull(t, b, "S", len(ids)+2, newIDs[1])
	acked, err = readAcks(path)
	if err != nil || len(acked) != 1 || len(acked["S"]) != len(kept)+1 {
		t.Fatalf("重启后应只保留订阅 S 的确认记录：%v，错误 %v", acked, err)
	}
}

func TestCompactAcksThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := openPersistentBroker(t, t.TempDir())
		defer b.Close()
		setupTopicAndSub(t, b, "T", "S")
		ids := publishMessages(t, b, 1)
		checkPull(t, b, "S", 1, ids...)
		confirmIDs(t, b, "S", ids...)
		p := b.persist
		synctest.Wait()
		p.ackMu.Lock()
		frameSize := p.ackSize
		p.minCompactBytes = 2 * frameSize
		p.ackMu.Unlock()
		path := filepath.Join(p.dir, "acks.log")
		appendFrame := func() {
			t.Helper()
			if err := p.appendAcks("S", ids); err != nil {
				t.Fatal(err)
			}
		}
		checkTick := func(wantSize int64, replaced bool) {
			t.Helper()
			old, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(p.compactInterval + time.Second)
			synctest.Wait()
			current, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			changed := !os.SameFile(old, current)
			if changed != replaced || current.Size() != wantSize {
				t.Fatalf("后台检查后：文件已替换=%v，大小=%d；期望 %v、%d", changed, current.Size(), replaced, wantSize)
			}
		}
		appendFrame()
		checkTick(2*frameSize, false)
		appendFrame()
		checkTick(frameSize, true)
		p.ackMu.Lock()
		p.minCompactBytes = 1
		p.ackMu.Unlock()
		appendFrame()
		checkTick(2*frameSize, false)
		appendFrame()
		checkTick(frameSize, true)
	})
}

func TestCompactAcksConcurrent(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	if _, err := b.CreateTopic("T"); err != nil {
		t.Fatal(err)
	}
	subs := []string{"A", "B", "C", "D"}
	for _, sub := range subs {
		if _, err := b.CreateSubscription(sub, "T", time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	ids := publishMessages(t, b, 65)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, sub := range subs {
		checkPull(t, b, sub, len(ids), ids...)
		workers.Go(func() {
			<-start
			for _, id := range ids[:64] {
				if err := b.Acknowledge(sub, []string{id}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	close(start)
	for range 16 {
		if err := b.persist.compactAcks(); err != nil {
			t.Error(err)
			break
		}
	}
	workers.Wait()
	b = restartBroker(t, b)
	for _, sub := range subs {
		checkPull(t, b, sub, len(ids), ids[64])
	}
}

func TestCompactAcksDirtyRetry(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	setupTopicAndSub(t, b, "T", "S")
	ids := publishMessages(t, b, 3)
	checkPull(t, b, "S", len(ids), ids...)
	confirmIDs(t, b, "S", ids[0])
	p := b.persist
	file := &partialAckFile{ackLogFile: p.ackFile, truncateFailures: 1}
	p.ackFile = file
	size, baseline := p.ackSize, p.lastCompactSize
	if err := b.Acknowledge("S", ids[1:2]); err == nil || !p.ackDirty {
		t.Fatal("半帧截断失败后应标记为脏尾")
	}
	tmp := filepath.Join(p.dir, "acks.log.tmp")
	if err := os.Mkdir(tmp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := p.compactAcks(); err == nil || p.ackFile != file || !p.ackDirty || p.ackSize != size || p.lastCompactSize != baseline {
		t.Fatalf("替换失败后应保留旧句柄和整理状态：%v", err)
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	if err := p.compactAcks(); err != nil || p.ackDirty || p.ackSize != size {
		t.Fatalf("整理失败或未清除半帧：%v", err)
	}
	confirmIDs(t, b, "S", ids[1])
	b = restartBroker(t, b)
	checkPull(t, b, "S", 3, ids[2])
}

func TestCompactAcksClose(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	p := b.persist
	b.Close()
	select {
	case <-p.done:
	default:
		t.Fatal("Broker.Close 返回后整理协程仍在运行")
	}
	if err := p.compactAcks(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("关闭后不应整理：%v", err)
	}
	if err := p.appendAcks("S", []string{"id"}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("关闭后不应追加：%v", err)
	}
}

func restartBroker(t *testing.T, b *Broker) *Broker {
	t.Helper()
	b.Close()
	return openPersistentBroker(t, b.persist.dir)
}

func publishMessages(t *testing.T, b *Broker, count int) []string {
	t.Helper()
	ids, err := b.Publish("T", make([]RawMessage, count))
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func checkPull(t *testing.T, b *Broker, sub string, limit int, want ...string) {
	t.Helper()
	msgs, err := b.Pull(sub, limit, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, msg := range msgs {
		got = append(got, msg.ID)
		if msg.DeliverCount != 1 {
			t.Fatalf("订阅 %s 首次投递 %s 的次数为 %d", sub, msg.ID, msg.DeliverCount)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("订阅 %s 拉到 %v，期望 %v", sub, got, want)
	}
}

func confirmIDs(t *testing.T, b *Broker, sub string, ids ...string) {
	t.Helper()
	if err := b.Acknowledge(sub, ids); err != nil {
		t.Fatal(err)
	}
}

func TestRestartRestoresTopicsAndSubscriptions(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	created := time.Now()
	if _, err := b.CreateTopicAt("T", created); err != nil {
		t.Fatal(err)
	}
	var before []*Subscription
	for index, name := range []string{"A", "B"} {
		sub, err := b.CreateSubscriptionAt(name, "T", time.Duration(index)*time.Minute, created.Add(time.Duration(index+1)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		before = append(before, sub)
	}
	b = restartBroker(t, b)
	topics := b.ListTopics()
	if len(topics) != 1 || topics[0].Name != "T" || !topics[0].CreatedAt.Equal(created) {
		t.Fatalf("topic 元数据未恢复: %v", topics)
	}
	for _, old := range before {
		sub, ok := b.GetSubscription(old.Name)
		if !ok || sub.TopicName != old.TopicName || !sub.CreatedAt.Equal(old.CreatedAt) || sub.AckDeadline != old.AckDeadline {
			t.Fatalf("订阅 %s 元数据未恢复", old.Name)
		}
	}
}

func TestRestartReplaysOnlyOutstanding(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	setupTopicAndSub(t, b, "T", "A")
	if _, err := b.CreateSubscription("B", "T", time.Minute); err != nil {
		t.Fatal(err)
	}
	ids := publishMessages(t, b, 4)
	checkPull(t, b, "A", 4, ids...)
	confirmIDs(t, b, "A", ids[:2]...)
	checkPull(t, b, "B", 2, ids[:2]...)
	confirmIDs(t, b, "B", ids[0])
	b = restartBroker(t, b)
	checkPull(t, b, "A", 10, ids[2:]...)
	checkPull(t, b, "B", 10, ids[1:]...)
}

func TestRestartCreateBoundary(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	if _, err := b.CreateTopic("T"); err != nil {
		t.Fatal(err)
	}
	publishMessages(t, b, 1)
	if _, err := b.CreateSubscription("S", "T", time.Minute); err != nil {
		t.Fatal(err)
	}
	ids := publishMessages(t, b, 1)
	b = restartBroker(t, b)
	checkPull(t, b, "S", 10, ids...)
}

func TestRestartDelayedMessage(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	setupTopicAndSub(t, b, "T", "S")
	ids, err := b.Publish("T", []RawMessage{{DelaySeconds: 2}})
	if err != nil {
		t.Fatal(err)
	}
	b = restartBroker(t, b)
	checkPull(t, b, "S", 1)
	msg, ok := b.GetMessage(ids[0])
	if !ok {
		t.Fatal("未恢复延时消息")
	}
	time.Sleep(time.Until(msg.DeliverAfter))
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		msgs, err := b.Pull("S", 1, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(msgs) == 1 && msgs[0].ID == ids[0] {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("延时消息到期后未投递")
}

func TestRestartDeleteTopicAndRecreate(t *testing.T) {
	b := openPersistentBroker(t, t.TempDir())
	setupTopicAndSub(t, b, "T", "S")
	first := publishMessages(t, b, 1)
	checkPull(t, b, "S", 1, first...)
	confirmIDs(t, b, "S", first...)
	if err := b.DeleteTopic("T"); err != nil {
		t.Fatal(err)
	}
	b = restartBroker(t, b)
	if _, ok := b.GetTopic("T"); ok {
		t.Fatal("已删除的 topic 又出现了")
	}
	if _, ok := b.GetSubscription("S"); ok {
		t.Fatal("已级联删除的订阅又出现了")
	}
	setupTopicAndSub(t, b, "T", "S")
	second := publishMessages(t, b, 1)
	b = restartBroker(t, b)
	checkPull(t, b, "S", 10, second...)
}

func TestAckOnlyRecordsUnacked(t *testing.T) {
	dir := t.TempDir()
	b := openPersistentBroker(t, dir)
	setupTopicAndSub(t, b, "T", "S")
	ids := publishMessages(t, b, 2)
	confirmIDs(t, b, "S", ids...)
	path := filepath.Join(dir, "acks.log")
	data, err := os.ReadFile(path)
	if err != nil || len(data) != 0 {
		t.Fatalf("待投递消息不应写确认日志: %x, %v", data, err)
	}
	b = restartBroker(t, b)
	checkPull(t, b, "S", 1, ids[0])
	confirmIDs(t, b, "S", ids[0], ids[1], ids[0], "不存在")
	confirmIDs(t, b, "S", ids[0])
	sub, _ := b.GetSubscription("S")
	if sub.ackTotal != 1 {
		t.Fatalf("实际确认 1 条，计数为 %d", sub.ackTotal)
	}
	want, err := encodeFrame(&persistpb.AckRecord{Subscription: "S", MessageIds: ids[:1]})
	if err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(path)
	if err != nil || !slices.Equal(data, want) {
		t.Fatalf("日志应只含一帧、一个 ID: %x, %v", data, err)
	}
	b = restartBroker(t, b)
	checkPull(t, b, "S", 10, ids[1])
}

func TestNoPersistFilesWithoutDataDir(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	for _, open := range []func() (*Broker, error){
		func() (*Broker, error) { return New(StoreConfig{}, 0) },
		func() (*Broker, error) { return NewForCluster(StoreConfig{DataDir: dir}, 0) },
	} {
		b, err := open()
		if err != nil {
			t.Fatal(err)
		}
		setupTopicAndSub(t, b, "T", "S")
		ids := publishMessages(t, b, 1)
		checkPull(t, b, "S", 1, ids...)
		confirmIDs(t, b, "S", ids...)
		b.Close()
		for _, name := range []string{"meta.pb", "acks.log"} {
			if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
				t.Fatalf("不应创建 %s: %v", name, err)
			}
		}
	}
}

func TestMetaSaveFailureKeepsMemory(t *testing.T) {
	dir := t.TempDir()
	b := openPersistentBroker(t, dir)
	setupTopicAndSub(t, b, "T", "S")
	if err := os.Mkdir(filepath.Join(dir, "meta.pb.tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateTopic("新 topic"); err == nil {
		t.Fatal("创建 topic 应返回写入错误")
	}
	if _, ok := b.GetTopic("新 topic"); ok {
		t.Fatal("保存失败却创建了 topic")
	}
	if _, err := b.CreateSubscription("新订阅", "T", time.Minute); err == nil {
		t.Fatal("创建订阅应返回写入错误")
	}
	if _, ok := b.GetSubscription("新订阅"); ok {
		t.Fatal("保存失败却创建了订阅")
	}
	if err := b.DeleteSubscription("S"); err == nil {
		t.Fatal("删除订阅应返回写入错误")
	}
	if err := b.DeleteTopic("T"); err == nil {
		t.Fatal("删除 topic 应返回写入错误")
	}
	ids := publishMessages(t, b, 1)
	checkPull(t, b, "S", 1, ids...)
	b = restartBroker(t, b)
	checkPull(t, b, "S", 1, ids...)
}

func TestRestartLegacyStoreAndSequenceFloor(t *testing.T) {
	dir := t.TempDir()
	file, err := os.Create(filepath.Join(dir, "messages.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"旧消息一", "旧消息二"} {
		if err := writeFrame(file, &persistpb.Record{Id: id, Topic: "T", StoredAtUnixNano: time.Now().UnixNano()}); err != nil {
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	b := openPersistentBroker(t, dir)
	if len(b.ListTopics()) != 0 || len(b.subscriptions) != 0 {
		t.Fatal("不应从旧消息推测 topic 或订阅")
	}
	if _, ok := b.GetMessage("旧消息一"); !ok {
		t.Fatal("启动后无法查询旧消息")
	}
	var seqs []uint64
	b.store.ForEach(func(_ *InternalMessage, seq uint64) { seqs = append(seqs, seq) })
	if !slices.Equal(seqs, []uint64{1, 2}) {
		t.Fatalf("旧消息序号错误: %v", seqs)
	}
	setupTopicAndSub(t, b, "T", "S")
	b.Close()
	store := openTestStore(t, StoreConfig{DataDir: dir, MaxBytes: 1})
	store.Close()
	b = openPersistentBroker(t, dir)
	if count, _ := b.StoreStats(); count != 0 || b.store.LastSeq() != 2 {
		t.Fatal("消息全部清理后仍应保留订阅创建时的序号边界")
	}
	ids := publishMessages(t, b, 1)
	b = restartBroker(t, b)
	checkPull(t, b, "S", 10, ids...)
}

func TestRestartCompactsAckLog(t *testing.T) {
	for _, tail := range [][]byte{{0, 0}, {0, 0, 0, 8, 1}} {
		dir := t.TempDir()
		b := openPersistentBroker(t, dir)
		setupTopicAndSub(t, b, "T", "S")
		ids := publishMessages(t, b, 2)
		checkPull(t, b, "S", 1, ids[0])
		confirmIDs(t, b, "S", ids[0])
		b.Close()
		path := filepath.Join(dir, "acks.log")
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, stale := range []*persistpb.AckRecord{
			{Subscription: "已删除订阅", MessageIds: ids},
			{Subscription: "S", MessageIds: []string{"已淘汰消息"}},
		} {
			if err := writeFrame(file, stale); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := file.Write(tail); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		b = openPersistentBroker(t, dir)
		acked, err := readAcks(path)
		if err != nil || len(acked) != 1 || len(acked["S"]) != 1 {
			t.Fatalf("整理后仍有过期记录: %v, %v", acked, err)
		}
		checkPull(t, b, "S", 10, ids[1])
		confirmIDs(t, b, "S", ids[1])
		b = restartBroker(t, b)
		checkPull(t, b, "S", 10)
	}
}

type partialAckFile struct {
	ackLogFile
	writes           int
	truncateFailures int
}

func (file *partialAckFile) Write(frame []byte) (int, error) {
	file.writes++
	if file.writes == 1 {
		written, err := file.ackLogFile.Write(frame[:len(frame)/2])
		if err != nil {
			return written, err
		}
		return written, os.ErrPermission
	}
	return file.ackLogFile.Write(frame)
}

func (file *partialAckFile) Truncate(size int64) error {
	if file.truncateFailures > 0 {
		file.truncateFailures--
		return os.ErrPermission
	}
	return file.ackLogFile.Truncate(size)
}

func TestAckPartialWriteRecovery(t *testing.T) {
	for failures, name := range []string{"立即截断", "下次确认时截断", "截断仍失败时禁止追加"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			b := openPersistentBroker(t, dir)
			setupTopicAndSub(t, b, "T", "S")
			ids := publishMessages(t, b, 4)
			checkPull(t, b, "S", 1, ids[0])
			confirmIDs(t, b, "S", ids[0])
			b = restartBroker(t, b)
			checkPull(t, b, "S", 2, ids[1:3]...)
			confirmIDs(t, b, "S", ids[1])

			file := &partialAckFile{ackLogFile: b.persist.ackFile, truncateFailures: failures}
			b.persist.ackFile = file
			sub, _ := b.GetSubscription("S")
			if err := sub.Ack(ids[2:3]); err == nil {
				t.Fatal("部分写入应返回错误")
			}
			if !slices.ContainsFunc(sub.ExportState(), func(entry SubStateEntry) bool {
				return entry.MessageID == ids[2] && entry.Kind == SubStateUnacked
			}) {
				t.Fatal("写入失败后消息应保留在 unacked")
			}
			if failures == 2 {
				if err := sub.Ack(ids[2:3]); err == nil || file.writes != 1 {
					t.Fatalf("截断仍失败时不应写入: 写入次数 %d，错误 %v", file.writes, err)
				}
			}
			confirmIDs(t, b, "S", ids[2])
			acked, err := readAcks(filepath.Join(dir, "acks.log"))
			if err != nil || len(acked) != 1 || len(acked["S"]) != 3 {
				t.Fatalf("重试后的确认日志不完整: %v，错误 %v", acked, err)
			}
			for _, id := range ids[:3] {
				if _, ok := acked["S"][id]; !ok {
					t.Fatalf("缺少消息 %s 的确认记录", id)
				}
			}
			b = restartBroker(t, b)
			checkPull(t, b, "S", 4, ids[3])
		})
	}
}

func TestAckWriteFailureAllowsRetry(t *testing.T) {
	b, err := New(StoreConfig{DataDir: t.TempDir()}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	setupTopicAndSub(t, b, "T", "S")
	ids := publishMessages(t, b, 1)
	checkPull(t, b, "S", 1, ids...)
	sub, _ := b.GetSubscription("S")
	used := b.budget.Used()
	appendAcks := sub.ackLog
	sub.ackLog = func(string, []string) error { return os.ErrPermission }
	if err := b.Acknowledge("S", ids); err != os.ErrPermission {
		t.Fatalf("未返回确认日志写入错误: %v", err)
	}
	if sub.ackTotal != 0 || b.budget.Used() != used {
		t.Fatal("写入失败不应更新确认计数或释放额度")
	}
	sub.ackLog = appendAcks
	confirmIDs(t, b, "S", ids...)
	if sub.ackTotal != 1 || b.budget.Used() != 0 {
		t.Fatal("重试确认未成功")
	}
	b = restartBroker(t, b)
	checkPull(t, b, "S", 10)
}
