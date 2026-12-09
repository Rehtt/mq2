package cluster

import (
	"context"
	"sync"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

const (
	forwardedKey   = "x-mq-forwarded"
	forwardedVal   = "true"
	forwardTimeout = 10 * time.Second
)

// IsForwarded 检查请求是否已经被转发过。
func IsForwarded(ctx context.Context) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	vals := md.Get(forwardedKey)
	return len(vals) > 0 && vals[0] == forwardedVal
}

func forwardCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	ctx = metadata.AppendToOutgoingContext(ctx, forwardedKey, forwardedVal)
	return ctx, cancel
}

// GRPCForwarder 通过 gRPC 把请求转发到其他节点。
type GRPCForwarder struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewGRPCForwarder() *GRPCForwarder {
	return &GRPCForwarder{conns: make(map[string]*grpc.ClientConn)}
}

func (f *GRPCForwarder) getClient(addr string) (pb.MQServiceClient, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if conn, ok := f.conns[addr]; ok {
		return pb.NewMQServiceClient(conn), nil
	}

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	)
	if err != nil {
		return nil, err
	}
	f.conns[addr] = conn
	return pb.NewMQServiceClient(conn), nil
}

func (f *GRPCForwarder) ForwardJoin(ctx context.Context, addr string, req *pb.JoinRequest) error {
	client, err := f.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	_, err = client.Join(ctx, req)
	return err
}

func (f *GRPCForwarder) ForwardPublish(ctx context.Context, addr string, topicName string, msgs []broker.RawMessage) ([]string, error) {
	client, err := f.getClient(addr)
	if err != nil {
		return nil, err
	}

	pbMsgs := make([]*pb.MessageData, len(msgs))
	for i, m := range msgs {
		pbMsgs[i] = &pb.MessageData{
			Payload:      m.Payload,
			Attributes:   m.Attributes,
			DelaySeconds: m.DelaySeconds,
			Key:          m.Key,
			Tag:          m.Tag,
		}
	}

	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	resp, err := client.Publish(ctx, &pb.PublishRequest{
		Topic:    topicName,
		Messages: pbMsgs,
	})
	if err != nil {
		return nil, err
	}
	return resp.MessageIds, nil
}

func (f *GRPCForwarder) ForwardPull(ctx context.Context, addr string, subscription string, maxMessages int, visibilityTimeout time.Duration) ([]*broker.InternalMessage, error) {
	client, err := f.getClient(addr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	resp, err := client.Pull(ctx, &pb.PullRequest{
		Subscription:             subscription,
		MaxMessages:              int32(maxMessages),
		VisibilityTimeoutSeconds: int32(visibilityTimeout / time.Second),
	})
	if err != nil {
		return nil, err
	}

	msgs := make([]*broker.InternalMessage, len(resp.Messages))
	for i, m := range resp.Messages {
		msgs[i] = &broker.InternalMessage{
			ID:           m.Id,
			Topic:        m.Topic,
			Key:          m.Key,
			Tag:          m.Tag,
			Payload:      m.Payload,
			Attributes:   m.Attributes,
			DeliverCount: m.DeliverCount,
		}
		if m.PublishTime != nil {
			msgs[i].PublishTime = m.PublishTime.AsTime()
		}
		if m.DeliverAfter != nil {
			msgs[i].DeliverAfter = m.DeliverAfter.AsTime()
		}
	}
	return msgs, nil
}

func (f *GRPCForwarder) ForwardCreateTopic(ctx context.Context, addr string, name string) (broker.TopicSnapshot, error) {
	client, err := f.getClient(addr)
	if err != nil {
		return broker.TopicSnapshot{}, err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	resp, err := client.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name})
	if err != nil {
		return broker.TopicSnapshot{}, err
	}
	topic := resp.GetTopic()
	return broker.TopicSnapshot{Name: topic.GetName(), CreatedAt: topic.GetCreatedAt().AsTime()}, nil
}

func (f *GRPCForwarder) ForwardDeleteTopic(ctx context.Context, addr string, name string) error {
	client, err := f.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	_, err = client.DeleteTopic(ctx, &pb.DeleteTopicRequest{Name: name})
	return err
}

func (f *GRPCForwarder) ForwardCreateSubscription(ctx context.Context, addr string, name, topic string, ackDeadline time.Duration) (broker.SubscriptionSnapshot, error) {
	client, err := f.getClient(addr)
	if err != nil {
		return broker.SubscriptionSnapshot{}, err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	resp, err := client.CreateSubscription(ctx, &pb.CreateSubscriptionRequest{
		Name:               name,
		Topic:              topic,
		AckDeadlineSeconds: int32(ackDeadline / time.Second),
	})
	if err != nil {
		return broker.SubscriptionSnapshot{}, err
	}
	sub := resp.GetSubscription()
	return broker.SubscriptionSnapshot{
		Name:        sub.GetName(),
		TopicName:   sub.GetTopic(),
		AckDeadline: time.Duration(sub.GetAckDeadlineSeconds()) * time.Second,
		CreatedAt:   sub.GetCreatedAt().AsTime(),
	}, nil
}

func (f *GRPCForwarder) ForwardDeleteSubscription(ctx context.Context, addr string, name string) error {
	client, err := f.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	_, err = client.DeleteSubscription(ctx, &pb.DeleteSubscriptionRequest{Name: name})
	return err
}

func (f *GRPCForwarder) ForwardAcknowledge(ctx context.Context, addr string, subscription string, messageIDs []string) error {
	client, err := f.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	_, err = client.Acknowledge(ctx, &pb.AcknowledgeRequest{
		Subscription: subscription,
		MessageIds:   messageIDs,
	})
	return err
}

func (f *GRPCForwarder) ForwardModifyAckDeadline(ctx context.Context, addr string, subscription string, messageIDs []string, newDeadline time.Duration) error {
	client, err := f.getClient(addr)
	if err != nil {
		return err
	}
	ctx, cancel := forwardCtx(ctx)
	defer cancel()
	_, err = client.ModifyAckDeadline(ctx, &pb.ModifyAckDeadlineRequest{
		Subscription:       subscription,
		MessageIds:         messageIDs,
		AckDeadlineSeconds: int32(newDeadline / time.Second),
	})
	return err
}

func (f *GRPCForwarder) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range f.conns {
		conn.Close()
	}
	f.conns = nil
}
