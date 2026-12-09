package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/metadata"
)

type loopbackForwarder struct {
	countingForwarder
	nodes map[string]*Node
	joins []*pb.JoinRequest
}

func (f *loopbackForwarder) ForwardJoin(ctx context.Context, addr string, req *pb.JoinRequest) error {
	f.joins = append(f.joins, req)
	ids := make([]int, len(req.ShardIds))
	for index, id := range req.ShardIds {
		ids[index] = int(id)
	}
	return f.nodes[addr].Join(incomingForward(ctx), req.NodeId, req.RaftAddr, req.GrpcAddr, ids)
}

func incomingForward(ctx context.Context) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(forwardedKey, forwardedVal))
}

func (f *loopbackForwarder) ForwardCreateTopic(ctx context.Context, addr, name string) (broker.TopicSnapshot, error) {
	return f.nodes[addr].CreateTopic(incomingForward(ctx), name)
}

func (f *loopbackForwarder) ForwardPublish(ctx context.Context, addr, topic string, msgs []broker.RawMessage) ([]string, error) {
	return f.nodes[addr].Publish(incomingForward(ctx), topic, msgs)
}

func (f *loopbackForwarder) ForwardCreateSubscription(ctx context.Context, addr, name, topic string, deadline time.Duration) (broker.SubscriptionSnapshot, error) {
	return f.nodes[addr].CreateSubscription(incomingForward(ctx), name, topic, deadline)
}

func (f *loopbackForwarder) ForwardPull(ctx context.Context, addr, name string, maxMessages int, timeout time.Duration) ([]*broker.InternalMessage, error) {
	return f.nodes[addr].Pull(incomingForward(ctx), name, maxMessages, timeout)
}

func waitForJoinState(t *testing.T, description string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待%s超时", description)
}

func newJoinNodes(t *testing.T, shardCount int, ids ...string) ([]*Node, *loopbackForwarder) {
	t.Helper()
	forwarder := &loopbackForwarder{nodes: make(map[string]*Node)}
	var nodes []*Node
	for index, id := range ids {
		transports := make(map[int]raft.Transport)
		for shardID := range shardCount {
			addr, transport := raft.NewInmemTransport(raft.ServerAddress(fmt.Sprintf("%s-shard-%d", id, shardID)))
			for _, existing := range nodes {
				other := existing.shards[shardID].transport.(*raft.InmemTransport)
				other.Connect(addr, transport)
				transport.Connect(other.LocalAddr(), other)
			}
			transports[shardID] = transport
		}
		node, err := NewNode(NodeConfig{
			NodeID: id, GRPCAddr: "grpc-" + strings.TrimPrefix(id, "node-"), RaftAddr: id, RaftDir: t.TempDir(),
			ShardCount: shardCount, Bootstrap: index == 0, Transports: transports,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := node.Close(); err != nil {
				t.Error(err)
			}
		})
		node.SetForwarder(forwarder)
		forwarder.nodes[node.GRPCAddr()] = node
		nodes = append(nodes, node)
	}
	for _, shard := range nodes[0].shards {
		waitForJoinState(t, "初始 leader", shard.IsLeader)
	}
	return nodes, forwarder
}

func requireJoined(t *testing.T, shard *Shard, member *Node) {
	t.Helper()
	config := shard.raft.GetConfiguration()
	if err := config.Error(); err != nil {
		t.Fatal(err)
	}
	want := raft.Server{ID: raft.ServerID(member.ID()), Address: member.shards[shard.id].transport.LocalAddr(), Suffrage: raft.Voter}
	if !slices.Contains(config.Configuration().Servers, want) {
		t.Fatalf("shard %d 的配置缺少 %v：%v", shard.id, want, config.Configuration())
	}
	if addr, ok := shard.fsm.PeerAddr(member.ID()); !ok || addr != member.GRPCAddr() {
		t.Fatalf("shard %d 上 %s 的地址为 %q", shard.id, member.ID(), addr)
	}
}

func NewLaggingFollowerForTest(t *testing.T) (leader, follower *Node) {
	t.Helper()
	nodes, _ := newJoinNodes(t, 1, "node-0", "node-1", "node-2")
	leader, follower = nodes[0], nodes[1]
	for _, member := range nodes[1:] {
		if err := leader.Join(t.Context(), member.ID(), member.ID(), member.GRPCAddr(), nil); err != nil {
			t.Fatal(err)
		}
	}
	waitForJoinState(t, "follower 学到 leader 地址", func() bool {
		addr, err := follower.shardLeaderGRPCAddr(follower.shards[0])
		return err == nil && addr == leader.GRPCAddr()
	})
	leader.shards[0].transport.(*raft.InmemTransport).Disconnect(follower.shards[0].transport.LocalAddr())
	return leader, follower
}

func TestJoinAddsNodeToAllShards(t *testing.T) {
	nodes, _ := newJoinNodes(t, 2, "node-0", "node-new")
	leader, member := nodes[0], nodes[1]
	if err := leader.Join(t.Context(), member.ID(), member.ID(), member.GRPCAddr(), []int{0, 2}); err == nil {
		t.Fatal("不存在的 shard 应返回错误")
	}
	for range 2 {
		if err := leader.Join(t.Context(), member.ID(), member.ID(), member.GRPCAddr(), nil); err != nil {
			t.Fatal(err)
		}
		for _, shard := range leader.shards {
			requireJoined(t, shard, member)
		}
	}
	if _, err := leader.CreateTopic(t.Context(), "topic"); err != nil {
		t.Fatal(err)
	}
	ids, err := leader.Publish(t.Context(), "topic", []broker.RawMessage{{Payload: []byte("正文")}})
	if err != nil || len(ids) != 1 {
		t.Fatalf("发布失败：%v, %v", ids, err)
	}
	waitForJoinState(t, "新节点收到消息", func() bool {
		msg, ok := member.getShard("topic").GetMessage(ids[0])
		return ok && string(msg.Payload) == "正文"
	})
}

func TestJoinForwardsToShardLeaders(t *testing.T) {
	nodes, forwarder := newJoinNodes(t, 2, "node-0", "node-1", "node-2", "node-new")
	seed, nextLeader, follower, member := nodes[0], nodes[1], nodes[2], nodes[3]
	for _, node := range nodes[1:3] {
		for id, shard := range seed.shards {
			if err := shard.AddVoter(node.ID(), string(node.shards[id].transport.LocalAddr())); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, shard := range follower.shards {
		waitForJoinState(t, "follower 学到初始 leader 地址", func() bool {
			addr, err := follower.shardLeaderGRPCAddr(shard)
			return err == nil && addr == seed.GRPCAddr()
		})
	}
	if err := follower.Join(t.Context(), follower.ID(), follower.ID(), follower.GRPCAddr(), nil); err != nil {
		t.Fatal(err)
	}
	if len(forwarder.joins) != 1 || !slices.Equal(forwarder.joins[0].ShardIds, []int32{0, 1}) {
		t.Fatalf("同一 leader 的 Join 未合并：%v", forwarder.joins)
	}
	target := nextLeader.shards[1]
	if err := seed.shards[1].raft.LeadershipTransferToServer(raft.ServerID(nextLeader.ID()), target.transport.LocalAddr()).Error(); err != nil {
		t.Fatal(err)
	}
	waitForJoinState(t, "新 leader 地址复制到原 leader", func() bool {
		addr, err := seed.shardLeaderGRPCAddr(seed.shards[1])
		return target.IsLeader() && err == nil && addr == nextLeader.GRPCAddr()
	})
	if err := seed.Join(t.Context(), member.ID(), member.ID(), member.GRPCAddr(), nil); err != nil {
		t.Fatal(err)
	}
	if len(forwarder.joins) != 2 || !slices.Equal(forwarder.joins[1].ShardIds, []int32{1}) {
		t.Fatalf("应只转发 shard 1：%v", forwarder.joins)
	}
	requireJoined(t, seed.shards[0], member)
	requireJoined(t, target, member)
}

func TestForwardedJoinOnFollowerReturnsNoLeader(t *testing.T) {
	nodes, forwarder := newJoinNodes(t, 1, "node-0", "node-1")
	follower := nodes[1]
	if err := nodes[0].Join(t.Context(), follower.ID(), follower.ID(), follower.GRPCAddr(), nil); err != nil {
		t.Fatal(err)
	}
	err := follower.Join(incomingForward(t.Context()), "node-new", "node-new", "grpc-new", nil)
	if !errors.Is(err, ErrNoLeader) || len(forwarder.joins) != 0 {
		t.Fatalf("旧转发应返回 ErrNoLeader 且不再转发：%v, %v", err, forwarder.joins)
	}
}

func TestFollowerForwardsWithoutStaticPeers(t *testing.T) {
	nodes, _ := newJoinNodes(t, 1, "node-0", "node-1")
	leader, follower := nodes[0], nodes[1]
	shard := follower.shards[0]
	if err := leader.shards[0].AddVoter(follower.ID(), string(shard.transport.LocalAddr())); err != nil {
		t.Fatal(err)
	}
	var routeErr error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		_, routeErr = follower.shardLeaderGRPCAddr(shard)
		if routeErr == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if routeErr != nil {
		t.Fatal(routeErr)
	}
	if _, err := follower.CreateTopic(t.Context(), "topic"); err != nil {
		t.Fatal(err)
	}
	ids, err := follower.Publish(t.Context(), "topic", []broker.RawMessage{{Payload: []byte("正文")}})
	if err != nil || len(ids) != 1 {
		t.Fatalf("转发发布失败：%v, %v", ids, err)
	}
	if _, ok := leader.shards[0].GetMessage(ids[0]); !ok {
		t.Fatal("leader 未保存转发的消息")
	}
}
