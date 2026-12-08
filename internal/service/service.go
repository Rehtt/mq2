package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/broker"
	"github.com/Rehtt/mq2/internal/cluster"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type Service struct {
	pb.UnimplementedMQServiceServer
	broker *broker.Broker // 单机模式
	node   *cluster.Node  // 集群模式（二者互斥）
}

func New(b *broker.Broker) *Service {
	return &Service{broker: b}
}

func NewCluster(n *cluster.Node) *Service {
	return &Service{node: n}
}

func (s *Service) isCluster() bool {
	return s.node != nil
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	var code codes.Code
	switch {
	case errors.Is(err, broker.ErrTopicNotFound), errors.Is(err, broker.ErrSubscriptionNotFound):
		code = codes.NotFound
	case errors.Is(err, broker.ErrTopicExists), errors.Is(err, broker.ErrSubscriptionExists):
		code = codes.AlreadyExists
	case errors.Is(err, cluster.ErrNoLeader), errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		code = codes.Unavailable
	default:
		code = codes.Internal
	}
	return status.Error(code, err.Error())
}

// ─── Topic ──────────────────────────────────────────────────────────────────

func (s *Service) CreateTopic(_ context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic 名不能为空")
	}

	if s.isCluster() {
		if err := s.node.CreateTopic(req.GetName()); err != nil {
			return nil, toStatus(err)
		}
		t, ok := s.node.GetTopic(req.GetName())
		if !ok {
			return nil, toStatus(errors.New("topic 创建后无法读取"))
		}
		return &pb.CreateTopicResponse{Topic: topicToProto(t)}, nil
	}

	t, err := s.broker.CreateTopic(req.GetName())
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.CreateTopicResponse{Topic: topicToProto(t)}, nil
}

func (s *Service) DeleteTopic(_ context.Context, req *pb.DeleteTopicRequest) (*emptypb.Empty, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic 名不能为空")
	}
	if s.isCluster() {
		if err := s.node.DeleteTopic(req.GetName()); err != nil {
			return nil, toStatus(err)
		}
		return &emptypb.Empty{}, nil
	}
	if err := s.broker.DeleteTopic(req.GetName()); err != nil {
		return nil, toStatus(err)
	}
	return &emptypb.Empty{}, nil
}

func (s *Service) ListTopics(_ context.Context, _ *pb.ListTopicsRequest) (*pb.ListTopicsResponse, error) {
	var topics []*broker.Topic
	if s.isCluster() {
		topics = s.node.ListTopics()
	} else {
		topics = s.broker.ListTopics()
	}
	resp := &pb.ListTopicsResponse{
		Topics: make([]*pb.TopicInfo, len(topics)),
	}
	for i, t := range topics {
		resp.Topics[i] = topicToProto(t)
	}
	return resp, nil
}

// ─── Subscription ───────────────────────────────────────────────────────────

func (s *Service) CreateSubscription(_ context.Context, req *pb.CreateSubscriptionRequest) (*pb.CreateSubscriptionResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription 名不能为空")
	}
	if req.GetTopic() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic 不能为空")
	}
	deadline := time.Duration(req.GetAckDeadlineSeconds()) * time.Second

	if s.isCluster() {
		if err := s.node.CreateSubscription(req.GetName(), req.GetTopic(), deadline); err != nil {
			return nil, toStatus(err)
		}
		sub, ok := s.node.GetSubscription(req.GetName())
		if !ok {
			return nil, toStatus(errors.New("subscription 创建后无法读取"))
		}
		return &pb.CreateSubscriptionResponse{Subscription: subToProto(sub)}, nil
	}

	sub, err := s.broker.CreateSubscription(req.GetName(), req.GetTopic(), deadline)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.CreateSubscriptionResponse{Subscription: subToProto(sub)}, nil
}

func (s *Service) DeleteSubscription(_ context.Context, req *pb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription 名不能为空")
	}
	if s.isCluster() {
		if err := s.node.DeleteSubscription(req.GetName()); err != nil {
			return nil, toStatus(err)
		}
		return &emptypb.Empty{}, nil
	}
	if err := s.broker.DeleteSubscription(req.GetName()); err != nil {
		return nil, toStatus(err)
	}
	return &emptypb.Empty{}, nil
}

// ─── Publish ────────────────────────────────────────────────────────────────

func (s *Service) Publish(_ context.Context, req *pb.PublishRequest) (*pb.PublishResponse, error) {
	if req.GetTopic() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic 不能为空")
	}
	if len(req.GetMessages()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "至少要带一条消息")
	}

	raws := make([]broker.RawMessage, len(req.GetMessages()))
	for i, m := range req.GetMessages() {
		raws[i] = broker.RawMessage{
			Payload:      m.GetPayload(),
			Attributes:   m.GetAttributes(),
			DelaySeconds: m.GetDelaySeconds(),
			Key:          m.GetKey(),
			Tag:          m.GetTag(),
		}
	}

	if s.isCluster() {
		ids, err := s.node.Publish(req.GetTopic(), raws)
		if err != nil {
			return nil, toStatus(err)
		}
		return &pb.PublishResponse{MessageIds: ids}, nil
	}

	ids, err := s.broker.Publish(req.GetTopic(), raws)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.PublishResponse{MessageIds: ids}, nil
}

// ─── Subscribe (Push mode: server-side streaming) ───────────────────────────

func (s *Service) Subscribe(req *pb.SubscribeRequest, stream pb.MQService_SubscribeServer) error {
	if req.GetSubscription() == "" {
		return status.Error(codes.InvalidArgument, "subscription 不能为空")
	}
	var sub *broker.Subscription
	var ok bool
	if s.isCluster() {
		sub, ok = s.node.GetSubscription(req.GetSubscription())
	} else {
		sub, ok = s.broker.GetSubscription(req.GetSubscription())
	}
	if !ok {
		return toStatus(fmt.Errorf("%w: %q", broker.ErrSubscriptionNotFound, req.GetSubscription()))
	}

	consumerID, ch := sub.AddConsumer()
	defer sub.RemoveConsumer(consumerID)

	log.Printf("推模式消费者 %s 已连接订阅 %q", consumerID, req.GetSubscription())

	for {
		select {
		case <-stream.Context().Done():
			log.Printf("推模式消费者 %s 已断开订阅 %q", consumerID, req.GetSubscription())
			return nil
		case msg, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(msgToProto(msg, sub.Name)); err != nil {
				return toStatus(err)
			}
		}
	}
}

// ─── Pull (Pull mode: client requests a batch) ─────────────────────────────

func (s *Service) Pull(_ context.Context, req *pb.PullRequest) (*pb.PullResponse, error) {
	if req.GetSubscription() == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription 不能为空")
	}
	maxMessages := int(req.GetMaxMessages())
	if maxMessages <= 0 {
		maxMessages = 1
	}
	visibilityTimeout := time.Duration(req.GetVisibilityTimeoutSeconds()) * time.Second

	var msgs []*broker.InternalMessage
	var err error
	if s.isCluster() {
		msgs, err = s.node.Pull(req.GetSubscription(), maxMessages, visibilityTimeout)
	} else {
		msgs, err = s.broker.Pull(req.GetSubscription(), maxMessages, visibilityTimeout)
	}
	if err != nil {
		return nil, toStatus(err)
	}

	pbMsgs := make([]*pb.Message, len(msgs))
	for i, msg := range msgs {
		pbMsgs[i] = msgToProto(msg, req.GetSubscription())
	}
	return &pb.PullResponse{Messages: pbMsgs}, nil
}

// ─── Acknowledge ────────────────────────────────────────────────────────────

func (s *Service) Acknowledge(_ context.Context, req *pb.AcknowledgeRequest) (*emptypb.Empty, error) {
	if req.GetSubscription() == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription 不能为空")
	}
	var err error
	if s.isCluster() {
		err = s.node.Acknowledge(req.GetSubscription(), req.GetMessageIds())
	} else {
		err = s.broker.Acknowledge(req.GetSubscription(), req.GetMessageIds())
	}
	if err != nil {
		return nil, toStatus(err)
	}
	return &emptypb.Empty{}, nil
}

// ─── ModifyAckDeadline ──────────────────────────────────────────────────────

func (s *Service) ModifyAckDeadline(_ context.Context, req *pb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	if req.GetSubscription() == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription 不能为空")
	}
	if len(req.GetMessageIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "至少要传一个 message_id")
	}
	newDeadline := time.Duration(req.GetAckDeadlineSeconds()) * time.Second
	var err error
	if s.isCluster() {
		err = s.node.ModifyAckDeadline(req.GetSubscription(), req.GetMessageIds(), newDeadline)
	} else {
		err = s.broker.ModifyAckDeadline(req.GetSubscription(), req.GetMessageIds(), newDeadline)
	}
	if err != nil {
		return nil, toStatus(err)
	}
	return &emptypb.Empty{}, nil
}

// ─── GetMessage (lookup by ID) ──────────────────────────────────────────────

func (s *Service) GetMessage(_ context.Context, req *pb.GetMessageRequest) (*pb.GetMessageResponse, error) {
	if req.GetMessageId() == "" {
		return nil, status.Error(codes.InvalidArgument, "message_id 不能为空")
	}
	var msg *broker.InternalMessage
	var ok bool
	if s.isCluster() {
		msg, ok = s.node.GetMessageFromAnyShard(req.GetMessageId())
	} else {
		msg, ok = s.broker.GetMessage(req.GetMessageId())
	}
	if !ok {
		return nil, status.Errorf(codes.NotFound, "找不到消息 %q，可能已经过期或压根不存在", req.GetMessageId())
	}
	return &pb.GetMessageResponse{Message: msgToProto(msg, "")}, nil
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func msgToProto(msg *broker.InternalMessage, subscription string) *pb.Message {
	m := &pb.Message{
		Id:           msg.ID,
		Topic:        msg.Topic,
		Key:          msg.Key,
		Tag:          msg.Tag,
		Payload:      msg.Payload,
		Attributes:   msg.Attributes,
		PublishTime:  timestamppb.New(msg.PublishTime),
		DeliverCount: msg.DeliverCount,
		Subscription: subscription,
	}
	if !msg.DeliverAfter.IsZero() {
		m.DeliverAfter = timestamppb.New(msg.DeliverAfter)
	}
	return m
}

func topicToProto(t *broker.Topic) *pb.TopicInfo {
	return &pb.TopicInfo{
		Name:          t.Name,
		CreatedAt:     timestamppb.New(t.CreatedAt),
		Subscriptions: t.SubscriptionNames(),
	}
}

func subToProto(sub *broker.Subscription) *pb.SubscriptionInfo {
	return &pb.SubscriptionInfo{
		Name:               sub.Name,
		Topic:              sub.TopicName,
		AckDeadlineSeconds: int32(sub.AckDeadline / time.Second),
		CreatedAt:          timestamppb.New(sub.CreatedAt),
	}
}
