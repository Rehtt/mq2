package client

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

// ─── Client Options ─────────────────────────────────────────────────────────

type ClientOption func(*clientOptions)

type clientOptions struct {
	dialOpts []grpc.DialOption
}

func defaultClientOptions() *clientOptions {
	return &clientOptions{
		dialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			// 周期性发送 HTTP/2 PING，及时发现半开连接，使订阅流能触发重连。
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                30 * time.Second,
				Timeout:             10 * time.Second,
				PermitWithoutStream: true,
			}),
		},
	}
}

// WithDialOptions 自定义 gRPC 连接参数。
func WithDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(o *clientOptions) {
		o.dialOpts = opts
	}
}

// ─── Consumer Options ───────────────────────────────────────────────────────

type ConsumerOption func(*consumerOptions)

type consumerOptions struct {
	autoAck     bool
	concurrency int
	// 重连相关配置
	reconnect        bool
	reconnectBackoff time.Duration
	reconnectMaxWait time.Duration
}

func defaultConsumerOptions() *consumerOptions {
	return &consumerOptions{
		autoAck:          true,
		concurrency:      1,
		reconnect:        true,
		reconnectBackoff: time.Second,
		reconnectMaxWait: 30 * time.Second,
	}
}

// WithAutoAck 控制是否自动 ACK。
func WithAutoAck(enabled bool) ConsumerOption {
	return func(o *consumerOptions) {
		o.autoAck = enabled
	}
}

// WithConcurrency 设置单个消费者内部的并发数。
func WithConcurrency(n int) ConsumerOption {
	return func(o *consumerOptions) {
		if n < 1 {
			n = 1
		}
		o.concurrency = n
	}
}

// WithReconnect 控制推模式断线后是否自动重连。
func WithReconnect(enabled bool) ConsumerOption {
	return func(o *consumerOptions) {
		o.reconnect = enabled
	}
}

// WithReconnectBackoff 设置重连退避的起始值和最大等待时间。
func WithReconnectBackoff(initial, maxWait time.Duration) ConsumerOption {
	return func(o *consumerOptions) {
		o.reconnectBackoff = initial
		o.reconnectMaxWait = maxWait
	}
}
