package client

import (
	"context"
	"fmt"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"google.golang.org/grpc"
)

// Client 是 SDK 的入口。
// 连接管理、资源管理和创建 Producer / Consumer 都从这里开始。
type Client struct {
	conn *grpc.ClientConn
	rpc  pb.MQServiceClient
}

// New 建一个客户端连接。
func New(addr string, opts ...ClientOption) (*Client, error) {
	o := defaultClientOptions()
	for _, fn := range opts {
		fn(o)
	}
	conn, err := grpc.NewClient(addr, o.dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("连接 MQ 服务 %s 失败: %w", addr, err)
	}
	return &Client{
		conn: conn,
		rpc:  pb.NewMQServiceClient(conn),
	}, nil
}

// Close 关闭底层 gRPC 连接。
func (c *Client) Close() error {
	return c.conn.Close()
}

// ─── Factory Methods ────────────────────────────────────────────────────────

// NewProducer 返回一个绑定到指定 topic 的生产者。
func (c *Client) NewProducer(topic string) *Producer {
	return &Producer{rpc: c.rpc, topic: topic}
}

// NewConsumer 返回一个绑定到指定订阅的消费者。
func (c *Client) NewConsumer(subscription string, opts ...ConsumerOption) *Consumer {
	o := defaultConsumerOptions()
	for _, fn := range opts {
		fn(o)
	}
	return &Consumer{
		rpc:          c.rpc,
		subscription: subscription,
		opts:         o,
	}
}

// ─── Admin: Topics ──────────────────────────────────────────────────────────

// CreateTopic 创建 topic。
func (c *Client) CreateTopic(ctx context.Context, name string) (*TopicInfo, error) {
	resp, err := c.rpc.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name})
	if err != nil {
		return nil, fmt.Errorf("创建 topic %q 失败: %w", name, err)
	}
	return topicInfoFromProto(resp.GetTopic()), nil
}

// DeleteTopic 删除 topic，同时会把它下面的订阅一起删掉。
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	_, err := c.rpc.DeleteTopic(ctx, &pb.DeleteTopicRequest{Name: name})
	if err != nil {
		return fmt.Errorf("删除 topic %q 失败: %w", name, err)
	}
	return nil
}

// ListTopics 列出当前所有 topic。
func (c *Client) ListTopics(ctx context.Context) ([]*TopicInfo, error) {
	resp, err := c.rpc.ListTopics(ctx, &pb.ListTopicsRequest{})
	if err != nil {
		return nil, fmt.Errorf("获取 topic 列表失败: %w", err)
	}
	out := make([]*TopicInfo, len(resp.GetTopics()))
	for i, t := range resp.GetTopics() {
		out[i] = topicInfoFromProto(t)
	}
	return out, nil
}

// ─── Admin: Subscriptions ───────────────────────────────────────────────────

// CreateSubscription 在某个 topic 上创建订阅。
// ackDeadline 为 0 时走服务端默认值。
func (c *Client) CreateSubscription(ctx context.Context, name, topic string, ackDeadline time.Duration) (*SubscriptionInfo, error) {
	resp, err := c.rpc.CreateSubscription(ctx, &pb.CreateSubscriptionRequest{
		Name:               name,
		Topic:              topic,
		AckDeadlineSeconds: int32(ackDeadline / time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("创建 subscription %q 失败: %w", name, err)
	}
	return subscriptionInfoFromProto(resp.GetSubscription()), nil
}

// DeleteSubscription 删除订阅。
func (c *Client) DeleteSubscription(ctx context.Context, name string) error {
	_, err := c.rpc.DeleteSubscription(ctx, &pb.DeleteSubscriptionRequest{Name: name})
	if err != nil {
		return fmt.Errorf("删除 subscription %q 失败: %w", name, err)
	}
	return nil
}

// ─── Message Lookup ─────────────────────────────────────────────────────────

// GetMessage 按消息 ID 查消息。
// 只要消息还没被清掉，不管它当前在哪个状态，都能查出来。
func (c *Client) GetMessage(ctx context.Context, messageID string) (*Message, error) {
	resp, err := c.rpc.GetMessage(ctx, &pb.GetMessageRequest{MessageId: messageID})
	if err != nil {
		return nil, fmt.Errorf("查询消息 %q 失败: %w", messageID, err)
	}
	return messageFromProto(resp.GetMessage()), nil
}
