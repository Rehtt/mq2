package service

import (
	"context"
	"fmt"
	"maps"
	"net"
	"testing"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/cluster"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func newClusterService(t *testing.T) (context.Context, pb.MQServiceClient, *cluster.Node, []*cluster.Node) {
	t.Helper()
	var transports [3]*raft.InmemTransport
	var peers []cluster.PeerInfo
	for index := range transports {
		id := fmt.Sprintf("node-%d", index)
		_, transports[index] = raft.NewInmemTransport(raft.ServerAddress(id + "-shard-0"))
		peers = append(peers, cluster.PeerInfo{NodeID: id, GRPCAddr: id})
	}
	var nodes []*cluster.Node
	for index, transport := range transports {
		var others []cluster.PeerInfo
		for other, peer := range peers {
			if other != index {
				transport.Connect(transports[other].LocalAddr(), transports[other])
				others = append(others, peer)
			}
		}
		node, err := cluster.NewNode(cluster.NodeConfig{
			NodeID: peers[index].NodeID, RaftDir: t.TempDir(), Peers: others,
			ShardCount: 1, Bootstrap: index == 0, Transports: map[int]raft.Transport{0: transport},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = node.Close() })
		nodes = append(nodes, node)
	}
	var leader *cluster.Node
	for deadline := time.Now().Add(10 * time.Second); leader == nil; {
		for _, node := range nodes {
			if node.GetShardForTopic("orders").IsLeader() {
				leader = node
				break
			}
		}
		if leader == nil {
			if time.Now().After(deadline) {
				t.Fatal("等待分片选出 leader 超时")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	pb.RegisterMQServiceServer(server, NewCluster(leader))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.GracefulStop)
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	client := pb.NewMQServiceClient(conn)
	_, err = client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: "orders"})
	requireCode(t, err, codes.OK)
	_, err = client.CreateSubscription(ctx, &pb.CreateSubscriptionRequest{Name: "billing", Topic: "orders", AckDeadlineSeconds: 30})
	requireCode(t, err, codes.OK)
	return ctx, client, leader, nodes
}

func waitForSubState(t *testing.T, node *cluster.Node, want map[string]broker.SubStateKind) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); ; {
		got := make(map[string]broker.SubStateKind)
		if sub, ok := node.GetSubscription("billing"); ok {
			for _, entry := range sub.ExportState() {
				got[entry.MessageID] = entry.Kind
			}
			if maps.Equal(got, want) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("节点 %s 订阅状态为 %v，期望 %v", node.ID(), got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestClusterSubscribeReplicatesInFlight(t *testing.T) {
	ctx, client, leader, nodes := newClusterService(t)
	ids := publishMessages(t, ctx, client, &pb.MessageData{}, &pb.MessageData{}, &pb.MessageData{})
	stream, err := client.Subscribe(ctx, &pb.SubscribeRequest{Subscription: "billing"})
	requireCode(t, err, codes.OK)
	want := make(map[string]broker.SubStateKind)
	for _, id := range ids {
		msg, err := stream.Recv()
		requireCode(t, err, codes.OK)
		if msg.GetId() != id {
			t.Fatalf("收到 %q，期望 %q", msg.GetId(), id)
		}
		want[id] = broker.SubStateUnacked
	}
	for _, node := range nodes {
		if node != leader {
			waitForSubState(t, node, want)
		}
	}
}

func TestClusterSubscribeIdleNoRaftLog(t *testing.T) {
	ctx, client, leader, nodes := newClusterService(t)
	for _, node := range nodes {
		waitForSubState(t, node, nil)
	}
	stream, err := client.Subscribe(ctx, &pb.SubscribeRequest{Subscription: "billing"})
	requireCode(t, err, codes.OK)
	shard := leader.GetShardForTopic("orders")
	before := shard.LastIndex()
	time.Sleep(time.Second)
	if after := shard.LastIndex(); after != before {
		t.Fatalf("空订阅让 Raft 日志索引从 %d 增至 %d", before, after)
	}
	id := publishMessages(t, ctx, client, &pb.MessageData{})[0]
	msg, err := stream.Recv()
	requireCode(t, err, codes.OK)
	if msg.GetId() != id {
		t.Fatalf("空闲后收到 %q，期望 %q", msg.GetId(), id)
	}
}

type failingSubscribeStream struct {
	pb.MQService_SubscribeServer
	ctx    context.Context
	cancel context.CancelFunc
	sent   string
}

func (stream *failingSubscribeStream) Context() context.Context { return stream.ctx }

func (stream *failingSubscribeStream) Send(msg *pb.Message) error {
	if stream.sent == "" {
		stream.sent = msg.GetId()
		return nil
	}
	stream.cancel()
	return status.Error(codes.Unavailable, "模拟发送失败")
}

func TestClusterSubscribeSendFailureRequeues(t *testing.T) {
	ctx, client, leader, nodes := newClusterService(t)
	ids := publishMessages(t, ctx, client, &pb.MessageData{}, &pb.MessageData{}, &pb.MessageData{})
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream := &failingSubscribeStream{ctx: streamCtx, cancel: cancel}
	err := NewCluster(leader).Subscribe(&pb.SubscribeRequest{Subscription: "billing"}, stream)
	requireCode(t, err, codes.Unavailable)
	if stream.sent != ids[0] {
		t.Fatalf("已发送 %q，期望 %q", stream.sent, ids[0])
	}
	for _, node := range nodes {
		waitForSubState(t, node, map[string]broker.SubStateKind{
			ids[0]: broker.SubStateUnacked, ids[1]: broker.SubStatePending, ids[2]: broker.SubStatePending,
		})
	}
}
