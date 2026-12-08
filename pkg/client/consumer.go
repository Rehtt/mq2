package client

import (
	"context"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
)

// Handler 是消费函数。
// 返回 nil 表示处理成功；如果开了 auto-ack，会自动回 ACK。
type Handler func(ctx context.Context, msg *Message) error

// Consumer 对应一个订阅。
// 既可以推模式消费，也可以主动拉消息。
type Consumer struct {
	rpc          pb.MQServiceClient
	subscription string
	opts         *consumerOptions
}

// Subscription 返回当前绑定的订阅名。
func (c *Consumer) Subscription() string {
	return c.subscription
}

// ─── Push Mode ──────────────────────────────────────────────────────────────

// Start 用推模式消费消息。
// 这个调用会一直阻塞，直到 ctx 结束，或者遇到不可恢复的错误。
func (c *Consumer) Start(ctx context.Context, handler Handler) error {
	backoff := c.opts.reconnectBackoff
	for {
		received, err := c.consume(ctx, handler)
		if ctx.Err() != nil {
			return nil
		}
		if !c.opts.reconnect {
			return err
		}
		if err != nil {
			log.Printf("订阅 %q 的消费流出错，准备重连: %v", c.subscription, err)
		}
		if received {
			backoff = c.opts.reconnectBackoff
		}
		if waitErr := backoffWait(ctx, min(backoff, c.opts.reconnectMaxWait)); waitErr != nil {
			return nil
		}
		if !received {
			backoff = min(backoff*2, c.opts.reconnectMaxWait)
		}
	}
}

func (c *Consumer) consume(ctx context.Context, handler Handler) (bool, error) {
	stream, err := c.rpc.Subscribe(ctx, &pb.SubscribeRequest{Subscription: c.subscription})
	if err != nil {
		return false, fmt.Errorf("订阅 %q 失败: %w", c.subscription, err)
	}

	if c.opts.concurrency <= 1 {
		return c.consumeSerial(ctx, stream, handler)
	}
	return c.consumeConcurrent(ctx, stream, handler)
}

func (c *Consumer) consumeSerial(ctx context.Context, stream pb.MQService_SubscribeClient, handler Handler) (bool, error) {
	received := false
	for {
		pbMsg, err := stream.Recv()
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				return received, nil
			}
			return received, err
		}
		received = true
		msg := messageFromProto(pbMsg)
		if handleErr := handler(ctx, msg); handleErr != nil {
			return received, fmt.Errorf("处理消息失败: %w", handleErr)
		}
		if c.opts.autoAck {
			if ackErr := c.ack(ctx, msg.ID); ackErr != nil {
				return received, fmt.Errorf("自动 ACK 失败: %w", ackErr)
			}
		}
	}
}

func (c *Consumer) consumeConcurrent(ctx context.Context, stream pb.MQService_SubscribeClient, handler Handler) (bool, error) {
	sem := make(chan struct{}, c.opts.concurrency)
	var (
		mu       sync.Mutex
		firstErr error
	)
	setErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	defer wg.Wait()

	received := false
	for {
		pbMsg, err := stream.Recv()
		if err != nil {
			if err == io.EOF || ctx.Err() != nil {
				mu.Lock()
				defer mu.Unlock()
				return received, firstErr
			}
			return received, err
		}

		received = true
		msg := messageFromProto(pbMsg)

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return received, nil
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			if handleErr := handler(ctx, msg); handleErr != nil {
				setErr(fmt.Errorf("处理消息失败: %w", handleErr))
				return
			}
			if c.opts.autoAck {
				if ackErr := c.ack(ctx, msg.ID); ackErr != nil {
					setErr(fmt.Errorf("自动 ACK 失败: %w", ackErr))
				}
			}
		}()
	}
}

// ─── Pull Mode ──────────────────────────────────────────────────────────────

// Pull 主动拉一批消息。
// visibilityTimeout 表示这批消息在多长时间内对其他消费者不可见。
// 如果处理时间不够，可以再调用 ExtendAck 续一下。
func (c *Consumer) Pull(ctx context.Context, maxMessages int, visibilityTimeout time.Duration) ([]*Message, error) {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	resp, err := c.rpc.Pull(ctx, &pb.PullRequest{
		Subscription:             c.subscription,
		MaxMessages:              int32(maxMessages),
		VisibilityTimeoutSeconds: int32(visibilityTimeout / time.Second),
	})
	if err != nil {
		return nil, fmt.Errorf("从订阅 %q 拉消息失败: %w", c.subscription, err)
	}
	msgs := make([]*Message, len(resp.GetMessages()))
	for i, m := range resp.GetMessages() {
		msgs[i] = messageFromProto(m)
	}
	return msgs, nil
}

// ExtendAck 给还在处理中的消息续期。
// 新的超时时间从当前这一刻开始重新计算。
func (c *Consumer) ExtendAck(ctx context.Context, newDeadline time.Duration, messageIDs ...string) error {
	_, err := c.rpc.ModifyAckDeadline(ctx, &pb.ModifyAckDeadlineRequest{
		Subscription:       c.subscription,
		MessageIds:         messageIDs,
		AckDeadlineSeconds: int32(newDeadline / time.Second),
	})
	if err != nil {
		return fmt.Errorf("给订阅 %q 的消息续期失败: %w", c.subscription, err)
	}
	return nil
}

// ─── ACK ────────────────────────────────────────────────────────────────────

func (c *Consumer) ack(ctx context.Context, messageID string) error {
	_, err := c.rpc.Acknowledge(ctx, &pb.AcknowledgeRequest{
		Subscription: c.subscription,
		MessageIds:   []string{messageID},
	})
	return err
}

// Ack 手动确认一条或多条消息。
// 拉模式下通常需要自己调这个方法。
func (c *Consumer) Ack(ctx context.Context, messageIDs ...string) error {
	_, err := c.rpc.Acknowledge(ctx, &pb.AcknowledgeRequest{
		Subscription: c.subscription,
		MessageIds:   messageIDs,
	})
	if err != nil {
		return fmt.Errorf("确认订阅 %q 的消息失败: %w", c.subscription, err)
	}
	return nil
}

// ─── Reconnect backoff ──────────────────────────────────────────────────────

func backoffWait(ctx context.Context, wait time.Duration) error {
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
