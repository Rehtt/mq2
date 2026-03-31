package client

import (
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
)

// Message 是 SDK 暴露给业务侧的消息结构。
type Message struct {
	ID           string
	Topic        string
	Subscription string
	Key          string
	Tag          string
	Payload      []byte
	Attributes   map[string]string
	PublishTime  time.Time
	DeliverCount int32
	DeliverAfter time.Time // 非零表示这是延时消息
}

func messageFromProto(m *pb.Message) *Message {
	var pt time.Time
	if m.GetPublishTime() != nil {
		pt = m.GetPublishTime().AsTime()
	}
	var da time.Time
	if m.GetDeliverAfter() != nil {
		da = m.GetDeliverAfter().AsTime()
	}
	return &Message{
		ID:           m.GetId(),
		Topic:        m.GetTopic(),
		Subscription: m.GetSubscription(),
		Key:          m.GetKey(),
		Tag:          m.GetTag(),
		Payload:      m.GetPayload(),
		Attributes:   m.GetAttributes(),
		PublishTime:  pt,
		DeliverCount: m.GetDeliverCount(),
		DeliverAfter: da,
	}
}

// TopicInfo 是 topic 的基本信息。
type TopicInfo struct {
	Name          string
	Subscriptions []string
	CreatedAt     time.Time
}

func topicInfoFromProto(t *pb.TopicInfo) *TopicInfo {
	var ct time.Time
	if t.GetCreatedAt() != nil {
		ct = t.GetCreatedAt().AsTime()
	}
	return &TopicInfo{
		Name:          t.GetName(),
		Subscriptions: t.GetSubscriptions(),
		CreatedAt:     ct,
	}
}

// SubscriptionInfo 是订阅的基本信息。
type SubscriptionInfo struct {
	Name               string
	Topic              string
	AckDeadlineSeconds int32
	CreatedAt          time.Time
}

func subscriptionInfoFromProto(s *pb.SubscriptionInfo) *SubscriptionInfo {
	var ct time.Time
	if s.GetCreatedAt() != nil {
		ct = s.GetCreatedAt().AsTime()
	}
	return &SubscriptionInfo{
		Name:               s.GetName(),
		Topic:              s.GetTopic(),
		AckDeadlineSeconds: s.GetAckDeadlineSeconds(),
		CreatedAt:          ct,
	}
}
