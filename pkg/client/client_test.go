package client

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func newTestClient(t *testing.T, opts ...grpc.ServerOption) (context.Context, *Client) {
	t.Helper()
	messageBroker, err := broker.New(broker.StoreConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(messageBroker.Close)
	listener := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = listener.Close() })
	server := grpc.NewServer(opts...)
	pb.RegisterMQServiceServer(server, service.New(messageBroker))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := New("passthrough:///bufnet", WithDialOptions(
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx, client
}

func createQueue(t *testing.T, ctx context.Context, client *Client) (*Producer, *Consumer) {
	t.Helper()
	if _, err := client.CreateTopic(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateSubscription(ctx, "workers", "orders", 0); err != nil {
		t.Fatal(err)
	}
	return client.NewProducer("orders"), client.NewConsumer("workers")
}

func TestTopicAndSubscription(t *testing.T) {
	ctx, client := newTestClient(t)
	topic, err := client.CreateTopic(ctx, "orders")
	if err != nil || topic.Name != "orders" {
		t.Fatalf("创建主题：%v，错误：%v", topic, err)
	}
	sub, err := client.CreateSubscription(ctx, "workers", topic.Name, 3*time.Second)
	if err != nil || sub.Name != "workers" || sub.Topic != topic.Name || sub.AckDeadlineSeconds != 3 {
		t.Fatalf("创建订阅：%v，错误：%v", sub, err)
	}
	topics, err := client.ListTopics(ctx)
	if err != nil || len(topics) != 1 || topics[0].Name != topic.Name || !slices.Equal(topics[0].Subscriptions, []string{sub.Name}) {
		t.Fatalf("主题列表未包含新建订阅：%v，错误：%v", topics, err)
	}
	if err := client.DeleteSubscription(ctx, sub.Name); err != nil {
		t.Fatal(err)
	}
	topics, err = client.ListTopics(ctx)
	if err != nil || len(topics) != 1 || len(topics[0].Subscriptions) != 0 {
		t.Fatalf("删除订阅后主题列表不符：%v，错误：%v", topics, err)
	}
	if err := client.DeleteTopic(ctx, topic.Name); err != nil {
		t.Fatal(err)
	}
	topics, err = client.ListTopics(ctx)
	if err != nil || len(topics) != 0 {
		t.Fatalf("删除主题后列表不为空：%v，错误：%v", topics, err)
	}
}

func pullMessages(t *testing.T, ctx context.Context, consumer *Consumer) []*Message {
	t.Helper()
	messages, err := consumer.Pull(ctx, 10, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return messages
}

func waitForMessages(t *testing.T, ctx context.Context, consumer *Consumer) []*Message {
	t.Helper()
	for {
		if messages := pullMessages(t, ctx, consumer); len(messages) > 0 {
			return messages
		}
		select {
		case <-ctx.Done():
			t.Fatal("等待消息超时")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestSendPullAndAck(t *testing.T) {
	ctx, client := newTestClient(t)
	producer, consumer := createQueue(t, ctx, client)
	ackID, err := producer.Send(ctx, []byte("单条"), map[string]string{"来源": "单发"})
	if err != nil {
		t.Fatal(err)
	}
	stored, err := client.GetMessage(ctx, ackID)
	if err != nil || ackID == "" || stored.ID != ackID || stored.Topic != producer.Topic() || string(stored.Payload) != "单条" || stored.Attributes["来源"] != "单发" {
		t.Fatalf("查询消息与发送内容不符：%v，错误：%v", stored, err)
	}
	batchIDs, err := producer.SendBatch(ctx,
		&OutgoingMessage{Payload: []byte("续期"), Attributes: map[string]string{"方式": "续期"}},
		&OutgoingMessage{Payload: []byte("到期"), Attributes: map[string]string{"方式": "到期"}},
	)
	if err != nil || len(batchIDs) != 2 {
		t.Fatalf("批量发送返回 %v，错误：%v", batchIDs, err)
	}
	messages := pullMessages(t, ctx, consumer)
	if len(messages) != 3 || messages[0].ID != ackID {
		t.Fatalf("首次拉取应包含单发消息和两条批量消息：%v", messages)
	}
	for index, want := range []string{"续期", "到期"} {
		msg := messages[index+1]
		if msg.ID != batchIDs[index] || string(msg.Payload) != want || msg.Attributes["方式"] != want {
			t.Fatalf("拉取的第 %d 条批量消息不符：%v", index+1, msg)
		}
	}
	if err := consumer.Ack(ctx, ackID); err != nil {
		t.Fatal(err)
	}
	if err := consumer.ExtendAck(ctx, 5*time.Second, batchIDs[0]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	redelivered := waitForMessages(t, ctx, consumer)
	if len(redelivered) != 1 || redelivered[0].ID != batchIDs[1] || redelivered[0].DeliverCount != 2 {
		t.Fatalf("原可见性期限过后，仅未确认且未续期的消息应重投：%v", redelivered)
	}
}

func TestSendDelay(t *testing.T) {
	ctx, client := newTestClient(t)
	producer, consumer := createQueue(t, ctx, client)
	start := time.Now()
	id, err := producer.SendDelay(ctx, []byte("延时"), nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if messages := pullMessages(t, ctx, consumer); len(messages) != 0 {
		t.Fatalf("不应立即拉到延时消息：%v", messages)
	}
	messages := waitForMessages(t, ctx, consumer)
	if len(messages) != 1 || messages[0].ID != id || time.Since(start) < time.Second {
		t.Fatalf("延时一秒后应收到消息 %s，实际结果：%v", id, messages)
	}
}

func TestStartAutoAck(t *testing.T) {
	ctx, client := newTestClient(t)
	producer, consumer := createQueue(t, ctx, client)
	ids, err := producer.SendBatch(ctx, &OutgoingMessage{Payload: []byte("一")}, &OutgoingMessage{Payload: []byte("二")}, &OutgoingMessage{Payload: []byte("三")})
	if err != nil || len(ids) != 3 {
		t.Fatalf("发送三条消息失败：%v，错误：%v", ids, err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var received []string
	err = consumer.Start(runCtx, func(_ context.Context, msg *Message) error {
		received = append(received, msg.ID)
		if len(received) == len(ids) {
			cancel()
		}
		return nil
	})
	if err != nil || !slices.Equal(received, ids) {
		t.Fatalf("推模式收到 %v，期望 %v，错误：%v", received, ids, err)
	}
	if err := consumer.ExtendAck(ctx, 0, ids...); err != nil {
		t.Fatal(err)
	}
	for _, msg := range pullMessages(t, ctx, consumer) {
		if msg.ID != ids[len(ids)-1] {
			t.Fatalf("取消前已自动确认的消息 %s 不应重投", msg.ID)
		}
	}
}

func TestReconnectBackoffReset(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprintf("并发数%d", concurrency), func(t *testing.T) {
			var attempts atomic.Int32
			arrivals := make(chan time.Time, 8)
			intercept := func(_ any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
				arrivals <- time.Now()
				if attempts.Add(1) == 5 {
					if err := stream.SendMsg(&pb.Message{Id: "恢复投递"}); err != nil {
						return err
					}
				}
				return status.Error(codes.Unavailable, "模拟断流")
			}
			ctx, client := newTestClient(t, grpc.StreamInterceptor(intercept))
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			consumer := client.NewConsumer("sub", WithAutoAck(false), WithConcurrency(concurrency),
				WithReconnectBackoff(20*time.Millisecond, 400*time.Millisecond))
			var received atomic.Int32
			done := make(chan error, 1)
			go func() {
				done <- consumer.Start(runCtx, func(_ context.Context, msg *Message) error {
					if msg.ID == "恢复投递" {
						received.Add(1)
					}
					return nil
				})
			}()
			var times [8]time.Time
			for index := range times {
				select {
				case times[index] = <-arrivals:
				case <-ctx.Done():
					t.Fatalf("等待第 %d 次订阅超时", index+1)
				}
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if received.Load() != 1 {
				t.Fatalf("收到 %d 条恢复投递的消息，期望 1 条", received.Load())
			}
			if gap := times[4].Sub(times[3]); gap < 150*time.Millisecond {
				t.Fatalf("连续四次失败后未增大退避：%v", gap)
			}
			if gap := times[5].Sub(times[4]); gap < 20*time.Millisecond || gap >= 150*time.Millisecond {
				t.Fatalf("收到消息后首次重连耗时 %v，期望接近 20ms（小于 150ms）", gap)
			}
		})
	}
}

func TestConcurrentStart(t *testing.T) {
	arrivals := make(chan struct{})
	intercept := func(_ any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
		select {
		case arrivals <- struct{}{}:
		case <-stream.Context().Done():
		}
		return status.Error(codes.Unavailable, "模拟断流")
	}
	ctx, client := newTestClient(t, grpc.StreamInterceptor(intercept))
	consumer := client.NewConsumer("sub", WithReconnectBackoff(10*time.Millisecond, 20*time.Millisecond))
	first, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	second, cancelSecond := context.WithCancel(ctx)
	defer cancelSecond()
	done := make(chan error, 2)
	for _, runCtx := range []context.Context{first, second} {
		go func() { done <- consumer.Start(runCtx, func(context.Context, *Message) error { return nil }) }()
	}
	for range 8 {
		select {
		case <-arrivals:
		case <-ctx.Done():
			t.Fatal("等待并发重连超时")
		}
	}
	cancelFirst()
	cancelSecond()
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
