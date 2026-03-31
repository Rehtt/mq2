package client

import (
	"context"
	"fmt"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
)

// Producer 负责往某个 topic 发消息。
type Producer struct {
	rpc   pb.MQServiceClient
	topic string
}

// Send 发一条消息，返回服务端生成的消息 ID。
func (p *Producer) Send(ctx context.Context, payload []byte, attrs map[string]string) (string, error) {
	ids, err := p.SendBatch(ctx, &OutgoingMessage{Payload: payload, Attributes: attrs})
	if err != nil {
		return "", err
	}
	if len(ids) == 0 {
		return "", fmt.Errorf("服务端没有返回消息 ID")
	}
	return ids[0], nil
}

// SendDelay 发一条延时消息。
func (p *Producer) SendDelay(ctx context.Context, payload []byte, attrs map[string]string, delay time.Duration) (string, error) {
	ids, err := p.SendBatch(ctx, &OutgoingMessage{
		Payload:      payload,
		Attributes:   attrs,
		DelaySeconds: int32(delay / time.Second),
	})
	if err != nil {
		return "", err
	}
	if len(ids) == 0 {
		return "", fmt.Errorf("服务端没有返回消息 ID")
	}
	return ids[0], nil
}

// OutgoingMessage 是发消息时用的结构。
type OutgoingMessage struct {
	Payload      []byte
	Attributes   map[string]string
	DelaySeconds int32  // 0 表示立即投递
	Key          string // 业务主键，方便排查或做路由
	Tag          string // 业务标签，方便分类
}

// SendBatch 一次发多条消息。
// 返回值里的 ID 顺序和入参一致。
func (p *Producer) SendBatch(ctx context.Context, messages ...*OutgoingMessage) ([]string, error) {
	if len(messages) == 0 {
		return nil, fmt.Errorf("至少要发一条消息")
	}

	pbMsgs := make([]*pb.MessageData, len(messages))
	for i, m := range messages {
		pbMsgs[i] = &pb.MessageData{
			Payload:      m.Payload,
			Attributes:   m.Attributes,
			DelaySeconds: m.DelaySeconds,
			Key:          m.Key,
			Tag:          m.Tag,
		}
	}

	resp, err := p.rpc.Publish(ctx, &pb.PublishRequest{
		Topic:    p.topic,
		Messages: pbMsgs,
	})
	if err != nil {
		return nil, fmt.Errorf("发消息到 topic %q 失败: %w", p.topic, err)
	}
	return resp.GetMessageIds(), nil
}

// Topic 返回当前生产者绑定的 topic 名。
func (p *Producer) Topic() string {
	return p.topic
}
