package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/Rehtt/mq2/internal/broker"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/metadata"
)

// testCluster 在进程内创建 N 个节点的集群，使用 InmemTransport。
type testCluster struct {
	nodes []*Node
	dirs  []string
}

func newTestCluster(t *testing.T, nodeCount, shardCount int) *testCluster {
	t.Helper()

	// 为每个节点、每个 shard 创建 InmemTransport 并互连
	type transportEntry struct {
		transport *raft.InmemTransport
		addr      raft.ServerAddress
	}
	// [nodeIdx][shardIdx] → transport
	transports := make([][]transportEntry, nodeCount)
	for i := 0; i < nodeCount; i++ {
		transports[i] = make([]transportEntry, shardCount)
		for s := 0; s < shardCount; s++ {
			addr := raft.ServerAddress(fmt.Sprintf("node-%d-shard-%d", i, s))
			_, trans := raft.NewInmemTransport(addr)
			transports[i][s] = transportEntry{transport: trans, addr: addr}
		}
	}

	// 互连同一 shard 的所有节点
	for s := 0; s < shardCount; s++ {
		for i := 0; i < nodeCount; i++ {
			for j := 0; j < nodeCount; j++ {
				if i != j {
					transports[i][s].transport.Connect(transports[j][s].addr, transports[j][s].transport)
				}
			}
		}
	}

	tc := &testCluster{}
	for i := 0; i < nodeCount; i++ {
		dir, err := os.MkdirTemp("", fmt.Sprintf("mq-test-node-%d-*", i))
		if err != nil {
			t.Fatal(err)
		}
		tc.dirs = append(tc.dirs, dir)

		transMap := make(map[int]raft.Transport, shardCount)
		for s := 0; s < shardCount; s++ {
			transMap[s] = transports[i][s].transport
		}

		// 构建 peers（不包含自己）
		var peers []PeerInfo
		for j := 0; j < nodeCount; j++ {
			if j == i {
				continue
			}
			peers = append(peers, PeerInfo{
				NodeID:   fmt.Sprintf("node-%d", j),
				RaftAddr: fmt.Sprintf("node-%d-shard-0", j), // 会被 transport 覆盖
				GRPCAddr: fmt.Sprintf("127.0.0.1:%d", 19090+j),
			})
		}

		cfg := NodeConfig{
			NodeID:     fmt.Sprintf("node-%d", i),
			RaftAddr:   fmt.Sprintf("node-%d-shard-0", i),
			RaftDir:    dir,
			GRPCAddr:   fmt.Sprintf("127.0.0.1:%d", 19090+i),
			ShardCount: shardCount,
			Peers:      peers,
			Bootstrap:  i == 0,
			Transports: transMap,
		}

		node, err := NewNode(cfg)
		if err != nil {
			t.Fatalf("创建节点 %d 失败: %v", i, err)
		}
		tc.nodes = append(tc.nodes, node)
	}

	return tc
}

func (tc *testCluster) close() {
	for _, n := range tc.nodes {
		n.Close()
	}
	for _, d := range tc.dirs {
		os.RemoveAll(d)
	}
}

func (tc *testCluster) waitForLeaders(t *testing.T, shardCount int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		allHaveLeader := true
		for s := 0; s < shardCount; s++ {
			hasLeader := false
			for _, n := range tc.nodes {
				shard := n.shards[s]
				if shard != nil && shard.IsLeader() {
					hasLeader = true
					break
				}
			}
			if !hasLeader {
				allHaveLeader = false
				break
			}
		}
		if allHaveLeader {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("等待 leader 选举超时")
}

type countingForwarder struct {
	calls int
}

func (f *countingForwarder) ForwardPublish(context.Context, string, string, []broker.RawMessage) ([]string, error) {
	f.calls++
	return nil, nil
}

func (f *countingForwarder) ForwardPull(context.Context, string, string, int, time.Duration) ([]*broker.InternalMessage, error) {
	f.calls++
	return nil, nil
}

func (f *countingForwarder) ForwardCreateTopic(context.Context, string, string) error {
	f.calls++
	return nil
}

func (f *countingForwarder) ForwardDeleteTopic(context.Context, string, string) error {
	f.calls++
	return nil
}

func (f *countingForwarder) ForwardCreateSubscription(context.Context, string, string, string, time.Duration) error {
	f.calls++
	return nil
}

func (f *countingForwarder) ForwardDeleteSubscription(context.Context, string, string) error {
	f.calls++
	return nil
}

func (f *countingForwarder) ForwardAcknowledge(context.Context, string, string, []string) error {
	f.calls++
	return nil
}

func (f *countingForwarder) ForwardModifyAckDeadline(context.Context, string, string, []string, time.Duration) error {
	f.calls++
	return nil
}

func TestForwardedRequestNotForwardedAgain(t *testing.T) {
	tc := newTestCluster(t, 3, 1)
	defer tc.close()
	tc.waitForLeaders(t, 1, 10*time.Second)
	var leader, follower *Node
	for _, node := range tc.nodes {
		if node.shards[0].IsLeader() {
			leader = node
		} else {
			follower = node
		}
	}
	ctx := t.Context()
	if err := leader.CreateTopic(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := leader.CreateSubscription(ctx, "billing", "orders", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; {
		if _, ok := follower.GetSubscription("billing"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("等待 follower 上的订阅超时")
		}
		time.Sleep(20 * time.Millisecond)
	}
	forwarder := &countingForwarder{}
	follower.SetForwarder(forwarder)
	marked := metadata.NewIncomingContext(ctx, metadata.Pairs(forwardedKey, forwardedVal))
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"CreateTopic", func() error { return follower.CreateTopic(marked, "orders") }},
		{"DeleteTopic", func() error { return follower.DeleteTopic(marked, "orders") }},
		{"Publish", func() error { _, err := follower.Publish(marked, "orders", nil); return err }},
		{"CreateSubscription", func() error { return follower.CreateSubscription(marked, "billing", "orders", time.Second) }},
		{"DeleteSubscription", func() error { return follower.DeleteSubscription(marked, "billing") }},
		{"Pull", func() error { _, err := follower.Pull(marked, "billing", 1, 0); return err }},
		{"Acknowledge", func() error { return follower.Acknowledge(marked, "billing", nil) }},
		{"ModifyAckDeadline", func() error { return follower.ModifyAckDeadline(marked, "billing", nil, 0) }},
	} {
		if err := test.call(); !errors.Is(err, ErrNoLeader) {
			t.Errorf("%s 返回 %v，期望 ErrNoLeader", test.name, err)
		}
	}
	if forwarder.calls != 0 {
		t.Fatalf("已标记请求又转发了 %d 次", forwarder.calls)
	}
	if err := follower.CreateTopic(ctx, "orders"); err != nil || forwarder.calls != 1 {
		t.Fatalf("普通请求转发了 %d 次，期望 1 次，错误：%v", forwarder.calls, err)
	}
}

func TestClusterSingleNodePublishPull(t *testing.T) {
	tc := newTestCluster(t, 1, 2)
	defer tc.close()
	tc.waitForLeaders(t, 2, 10*time.Second)

	node := tc.nodes[0]

	if err := node.CreateTopic(t.Context(), "orders"); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	if err := node.CreateSubscription(t.Context(), "sub1", "orders", 30*time.Second); err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}

	ids, err := node.Publish(t.Context(), "orders", []broker.RawMessage{
		{Payload: []byte("msg-1"), Key: "k1"},
		{Payload: []byte("msg-2"), Key: "k2"},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(ids) != 2 {
		t.Fatalf("expected 2 IDs, got %d", len(ids))
	}

	msgs, err := node.Pull(t.Context(), "sub1", 10, 30*time.Second)
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(msgs))
	}

	msgIDs := make([]string, len(msgs))
	for i, m := range msgs {
		msgIDs[i] = m.ID
	}
	if err := node.Acknowledge(t.Context(), "sub1", msgIDs); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	// Pull again should return empty
	msgs2, err := node.Pull(t.Context(), "sub1", 10, 30*time.Second)
	if err != nil {
		t.Fatalf("Pull after ack: %v", err)
	}
	if len(msgs2) != 0 {
		t.Fatalf("expected 0 messages after ack, got %d", len(msgs2))
	}
}

func TestClusterMultiNodeReplication(t *testing.T) {
	tc := newTestCluster(t, 3, 2)
	defer tc.close()
	tc.waitForLeaders(t, 2, 10*time.Second)

	// 在 node 0 上操作（它可能是某些 shard 的 leader）
	node := tc.nodes[0]

	if err := node.CreateTopic(t.Context(), "events"); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	if err := node.CreateSubscription(t.Context(), "sub-events", "events", 30*time.Second); err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}

	_, err := node.Publish(t.Context(), "events", []broker.RawMessage{
		{Payload: []byte("event-1")},
		{Payload: []byte("event-2")},
		{Payload: []byte("event-3")},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// 验证数据在其他节点的 shard 中也存在
	time.Sleep(500 * time.Millisecond)
	shardID := tc.nodes[0].ring.GetShard("events")
	for i, n := range tc.nodes {
		shard := n.shards[shardID]
		if _, ok := shard.GetTopic("events"); !ok {
			t.Errorf("node %d shard %d: topic 'events' 不存在", i, shardID)
		}
		count, _ := shard.StoreStats()
		if count != 3 {
			t.Errorf("node %d shard %d: expected 3 messages, got %d", i, shardID, count)
		}
	}
}

func TestClusterTopicSharding(t *testing.T) {
	tc := newTestCluster(t, 1, 4)
	defer tc.close()
	tc.waitForLeaders(t, 4, 10*time.Second)

	node := tc.nodes[0]

	topics := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	for _, name := range topics {
		if err := node.CreateTopic(t.Context(), name); err != nil {
			t.Fatalf("CreateTopic(%s): %v", name, err)
		}
	}

	// 验证 topic 分散在不同 shard 上
	shardHits := make(map[int]int)
	for _, name := range topics {
		shardID := node.ring.GetShard(name)
		shardHits[shardID]++
	}

	if len(shardHits) < 2 {
		t.Errorf("6 个 topic 只落在 %d 个 shard 上，分散度不够", len(shardHits))
	}
	t.Logf("topic 分布: %v", shardHits)
}

func TestClusterGetMessage(t *testing.T) {
	tc := newTestCluster(t, 1, 2)
	defer tc.close()
	tc.waitForLeaders(t, 2, 10*time.Second)

	node := tc.nodes[0]

	if err := node.CreateTopic(t.Context(), "test-topic"); err != nil {
		t.Fatal(err)
	}

	ids, err := node.Publish(t.Context(), "test-topic", []broker.RawMessage{
		{Payload: []byte("hello")},
	})
	if err != nil {
		t.Fatal(err)
	}

	msg, ok := node.GetMessageFromAnyShard(ids[0])
	if !ok {
		t.Fatal("GetMessageFromAnyShard: 找不到消息")
	}
	if string(msg.Payload) != "hello" {
		t.Fatalf("expected payload 'hello', got %q", string(msg.Payload))
	}
}
