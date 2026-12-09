package cluster_test

import (
	"testing"
	"time"

	pb "github.com/Rehtt/mq2/api/mq"
	"github.com/Rehtt/mq2/internal/cluster"
	"github.com/Rehtt/mq2/internal/service"
)

func TestCreateViaLaggingFollower(t *testing.T) {
	leader, follower := cluster.NewLaggingFollowerForTest(t)
	svc := service.NewCluster(follower)
	t.Run("Topic", func(t *testing.T) {
		resp, err := svc.CreateTopic(t.Context(), &pb.CreateTopicRequest{Name: "orders"})
		topic, ok := leader.GetTopic("orders")
		if !ok {
			t.Fatal("leader 未创建 topic")
		}
		if _, ok := follower.GetTopic("orders"); ok {
			t.Fatal("follower 不应已应用 topic")
		}
		if err != nil {
			t.Fatal(err)
		}
		got := resp.GetTopic()
		if got.GetName() != topic.Name || !got.GetCreatedAt().AsTime().Equal(topic.CreatedAt) || len(got.GetSubscriptions()) != 0 {
			t.Fatalf("topic 响应与 leader 不符：%v", got)
		}
	})
	t.Run("Subscription", func(t *testing.T) {
		if _, err := service.NewCluster(leader).CreateTopic(t.Context(), &pb.CreateTopicRequest{Name: "invoices"}); err != nil {
			t.Fatal(err)
		}
		resp, err := svc.CreateSubscription(t.Context(), &pb.CreateSubscriptionRequest{Name: "billing", Topic: "invoices"})
		sub, ok := leader.GetSubscription("billing")
		if !ok {
			t.Fatal("leader 未创建订阅")
		}
		if _, ok := follower.GetSubscription("billing"); ok {
			t.Fatal("follower 不应已应用订阅")
		}
		if err != nil {
			t.Fatal(err)
		}
		got := resp.GetSubscription()
		if got.GetName() != sub.Name || got.GetTopic() != sub.TopicName ||
			time.Duration(got.GetAckDeadlineSeconds())*time.Second != sub.AckDeadline || !got.GetCreatedAt().AsTime().Equal(sub.CreatedAt) {
			t.Fatalf("订阅响应与 leader 不符：%v", got)
		}
	})
}
