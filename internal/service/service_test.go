package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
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

func newTestClient(t *testing.T, opts ...grpc.ServerOption) (context.Context, pb.MQServiceClient) {
	t.Helper()
	messageBroker, err := broker.New(broker.StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(messageBroker.Close)
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	server := grpc.NewServer(opts...)
	pb.RegisterMQServiceServer(server, New(messageBroker))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx, pb.NewMQServiceClient(conn)
}

func TestJoinValidation(t *testing.T) {
	ctx, client := newTestClient(t)
	for _, tc := range []struct {
		name string
		req  *pb.JoinRequest
		code codes.Code
	}{
		{"单机模式", &pb.JoinRequest{NodeId: "new", RaftAddr: "raft", GrpcAddr: "grpc"}, codes.FailedPrecondition},
		{"缺节点标识", &pb.JoinRequest{RaftAddr: "raft", GrpcAddr: "grpc"}, codes.InvalidArgument},
		{"缺Raft地址", &pb.JoinRequest{NodeId: "new", GrpcAddr: "grpc"}, codes.InvalidArgument},
		{"缺gRPC地址", &pb.JoinRequest{NodeId: "new", RaftAddr: "raft"}, codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) { _, err := client.Join(ctx, tc.req); requireCode(t, err, tc.code) })
	}
}

func requireCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("错误码为 %v，期望 %v；错误：%v", got, want, err)
	}
}

func TestToStatus(t *testing.T) {
	forwarded := status.Error(codes.FailedPrecondition, "x")
	for _, test := range []struct {
		name     string
		err      error
		code     codes.Code
		preserve bool
	}{
		{"成功", nil, codes.OK, true},
		{"topic 不存在", broker.ErrTopicNotFound, codes.NotFound, false},
		{"subscription 不存在", broker.ErrSubscriptionNotFound, codes.NotFound, false},
		{"topic 已存在", broker.ErrTopicExists, codes.AlreadyExists, false},
		{"subscription 已存在", broker.ErrSubscriptionExists, codes.AlreadyExists, false},
		{"无 leader", cluster.ErrNoLeader, codes.Unavailable, false},
		{"非 leader", raft.ErrNotLeader, codes.Unavailable, false},
		{"失去领导权", raft.ErrLeadershipLost, codes.Unavailable, false},
		{"转发错误", forwarded, codes.FailedPrecondition, true},
		{"转发 Unknown", status.Error(codes.Unknown, "未知状态"), codes.Unknown, true},
		{"普通错误", errors.New("写入失败"), codes.Internal, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			inputs := []error{test.err}
			if test.err != nil {
				inputs = append(inputs, fmt.Errorf("操作失败: %w", test.err))
			}
			for _, input := range inputs {
				got := toStatus(input)
				requireCode(t, got, test.code)
				if test.preserve {
					if got != input {
						t.Fatalf("错误未原样保留：%v", input)
					}
				} else if status.Convert(got).Message() != input.Error() {
					t.Fatalf("错误消息为 %q，期望 %q", status.Convert(got).Message(), input.Error())
				}
			}
		})
	}
}

func TestTopicAndSubscription(t *testing.T) {
	ctx, client := newTestClient(t)
	_, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{})
	requireCode(t, err, codes.InvalidArgument)
	topic := &pb.CreateTopicRequest{Name: "orders"}
	created, err := client.CreateTopic(ctx, topic)
	requireCode(t, err, codes.OK)
	if created.GetTopic().GetName() != topic.Name {
		t.Fatalf("创建的 topic 不符：%v", created)
	}
	_, err = client.CreateTopic(ctx, topic)
	requireCode(t, err, codes.AlreadyExists)

	sub := &pb.CreateSubscriptionRequest{Name: "billing", Topic: "missing"}
	_, err = client.CreateSubscription(ctx, sub)
	requireCode(t, err, codes.NotFound)
	sub.Topic = topic.Name
	_, err = client.CreateSubscription(ctx, sub)
	requireCode(t, err, codes.OK)
	_, err = client.CreateSubscription(ctx, sub)
	requireCode(t, err, codes.AlreadyExists)
	listed, err := client.ListTopics(ctx, &pb.ListTopicsRequest{})
	requireCode(t, err, codes.OK)
	topics := listed.GetTopics()
	if len(topics) != 1 || topics[0].GetName() != topic.Name || !slices.Equal(topics[0].GetSubscriptions(), []string{sub.Name}) {
		t.Fatalf("topic 或订阅列表不符：%v", listed)
	}

	_, err = client.DeleteSubscription(ctx, &pb.DeleteSubscriptionRequest{})
	requireCode(t, err, codes.InvalidArgument)
	deleteSub := &pb.DeleteSubscriptionRequest{Name: sub.Name}
	_, err = client.DeleteSubscription(ctx, deleteSub)
	requireCode(t, err, codes.OK)
	_, err = client.DeleteSubscription(ctx, deleteSub)
	requireCode(t, err, codes.NotFound)
	_, err = client.DeleteTopic(ctx, &pb.DeleteTopicRequest{})
	requireCode(t, err, codes.InvalidArgument)
	deleteTopic := &pb.DeleteTopicRequest{Name: topic.Name}
	_, err = client.DeleteTopic(ctx, deleteTopic)
	requireCode(t, err, codes.OK)
	_, err = client.DeleteTopic(ctx, deleteTopic)
	requireCode(t, err, codes.NotFound)
}

func createTestSubscription(t *testing.T, ctx context.Context, client pb.MQServiceClient) {
	t.Helper()
	_, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: "orders"})
	requireCode(t, err, codes.OK)
	_, err = client.CreateSubscription(ctx, &pb.CreateSubscriptionRequest{Name: "billing", Topic: "orders"})
	requireCode(t, err, codes.OK)
}

func publishMessages(t *testing.T, ctx context.Context, client pb.MQServiceClient, messages ...*pb.MessageData) []string {
	t.Helper()
	published, err := client.Publish(ctx, &pb.PublishRequest{Topic: "orders", Messages: messages})
	requireCode(t, err, codes.OK)
	ids := published.GetMessageIds()
	if len(ids) != len(messages) || slices.Contains(ids, "") {
		t.Fatalf("发布后的消息 ID 不符：%v", ids)
	}
	return ids
}

func TestPublishPullAndAcknowledge(t *testing.T) {
	ctx, client := newTestClient(t)
	data := &pb.MessageData{Payload: []byte{0, 42, 255}, Key: "order-1", Tag: "paid", Attributes: map[string]string{"来源": "收银台"}}
	_, err := client.Publish(ctx, &pb.PublishRequest{Topic: "orders", Messages: []*pb.MessageData{data}})
	requireCode(t, err, codes.NotFound)
	createTestSubscription(t, ctx, client)
	ids := publishMessages(t, ctx, client, data, &pb.MessageData{Key: "未确认的对照消息"})
	found, err := client.GetMessage(ctx, &pb.GetMessageRequest{MessageId: ids[0]})
	requireCode(t, err, codes.OK)
	if found.GetMessage().GetId() != ids[0] || !bytes.Equal(found.GetMessage().GetPayload(), data.Payload) {
		t.Fatalf("查到的消息不符：%v", found)
	}
	_, err = client.GetMessage(ctx, &pb.GetMessageRequest{MessageId: "missing"})
	requireCode(t, err, codes.NotFound)
	pull := &pb.PullRequest{Subscription: "billing", MaxMessages: 2, VisibilityTimeoutSeconds: 1}
	batch, err := client.Pull(ctx, pull)
	requireCode(t, err, codes.OK)
	if len(batch.GetMessages()) != 2 || batch.Messages[1].GetId() != ids[1] {
		t.Fatalf("首次拉取的消息不符：%v", batch)
	}
	msg := batch.Messages[0]
	if msg.GetId() != ids[0] || !bytes.Equal(msg.GetPayload(), data.Payload) || msg.GetKey() != data.Key || msg.GetTag() != data.Tag || !maps.Equal(msg.GetAttributes(), data.Attributes) {
		t.Fatalf("拉取的消息字段不符：%v", msg)
	}
	_, err = client.Acknowledge(ctx, &pb.AcknowledgeRequest{Subscription: "billing", MessageIds: []string{ids[0]}})
	requireCode(t, err, codes.OK)
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("等待未确认的消息重新可见超时")
		case <-ticker.C:
			batch, err = client.Pull(ctx, pull)
			requireCode(t, err, codes.OK)
			if len(batch.GetMessages()) == 0 {
				continue
			}
			if len(batch.Messages) != 1 || batch.Messages[0].GetId() != ids[1] || batch.Messages[0].GetDeliverCount() != 2 {
				t.Fatalf("超时后应只重投未确认的消息：%v", batch)
			}
			return
		}
	}
}

func TestModifyAckDeadline(t *testing.T) {
	ctx, client := newTestClient(t)
	createTestSubscription(t, ctx, client)
	ids := publishMessages(t, ctx, client, &pb.MessageData{Key: "order-2"})
	pull := &pb.PullRequest{Subscription: "billing", VisibilityTimeoutSeconds: 60}
	first, err := client.Pull(ctx, pull)
	requireCode(t, err, codes.OK)
	if len(first.GetMessages()) != 1 || first.Messages[0].GetId() != ids[0] || first.Messages[0].GetDeliverCount() != 1 {
		t.Fatalf("首次投递不符：%v", first)
	}
	_, err = client.ModifyAckDeadline(ctx, &pb.ModifyAckDeadlineRequest{Subscription: "billing", MessageIds: ids, AckDeadlineSeconds: 0})
	requireCode(t, err, codes.OK)
	second, err := client.Pull(ctx, pull)
	requireCode(t, err, codes.OK)
	if len(second.GetMessages()) != 1 || second.Messages[0].GetId() != ids[0] || second.Messages[0].GetDeliverCount() != 2 {
		t.Fatalf("应立即收到第二次投递：%v", second)
	}
}

func TestSubscribeCancel(t *testing.T) {
	exited := make(chan struct{})
	ctx, client := newTestClient(t, grpc.StreamInterceptor(func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		defer close(exited)
		return handler(server, stream)
	}))
	createTestSubscription(t, ctx, client)
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.Subscribe(streamCtx, &pb.SubscribeRequest{Subscription: "billing"})
	requireCode(t, err, codes.OK)
	ids := publishMessages(t, ctx, client, &pb.MessageData{Payload: []byte("已付款")})
	msg, err := stream.Recv()
	requireCode(t, err, codes.OK)
	if msg.GetId() != ids[0] || string(msg.GetPayload()) != "已付款" || msg.GetSubscription() != "billing" {
		t.Fatalf("推送的消息不符：%v", msg)
	}
	cancel()
	_, err = stream.Recv()
	requireCode(t, err, codes.Canceled)
	select {
	case <-exited:
	case <-ctx.Done():
		t.Fatal("取消后服务端 Subscribe 未退出")
	}
}

func TestSubscriptionNames(t *testing.T) {
	ctx, client := newTestClient(t)
	for _, test := range []struct {
		name string
		code codes.Code
	}{{"", codes.InvalidArgument}, {"missing", codes.NotFound}} {
		_, err := client.Pull(ctx, &pb.PullRequest{Subscription: test.name})
		requireCode(t, err, test.code)
		_, err = client.Acknowledge(ctx, &pb.AcknowledgeRequest{Subscription: test.name, MessageIds: []string{"id"}})
		requireCode(t, err, test.code)
		_, err = client.ModifyAckDeadline(ctx, &pb.ModifyAckDeadlineRequest{Subscription: test.name, MessageIds: []string{"id"}})
		requireCode(t, err, test.code)
		stream, err := client.Subscribe(ctx, &pb.SubscribeRequest{Subscription: test.name})
		if err == nil {
			_, err = stream.Recv()
		}
		requireCode(t, err, test.code)
	}
}
