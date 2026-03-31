package broker

import (
	"fmt"
	"sync"
	"time"
)

type Topic struct {
	Name      string
	CreatedAt time.Time

	mu            sync.RWMutex
	subscriptions map[string]*Subscription
}

func NewTopic(name string) *Topic {
	return NewTopicWithTime(name, time.Now())
}

func NewTopicWithTime(name string, createdAt time.Time) *Topic {
	return &Topic{
		Name:          name,
		CreatedAt:     createdAt,
		subscriptions: make(map[string]*Subscription),
	}
}

func (t *Topic) AddSubscription(sub *Subscription) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.subscriptions[sub.Name]; exists {
		return fmt.Errorf("topic %q 下面已经有 subscription %q 了", t.Name, sub.Name)
	}
	t.subscriptions[sub.Name] = sub
	return nil
}

func (t *Topic) RemoveSubscription(name string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	sub, exists := t.subscriptions[name]
	if !exists {
		return fmt.Errorf("topic %q 下面找不到 subscription %q", t.Name, name)
	}
	sub.Close()
	delete(t.subscriptions, name)
	return nil
}

func (t *Topic) GetSubscription(name string) (*Subscription, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	sub, ok := t.subscriptions[name]
	return sub, ok
}

func (t *Topic) SubscriptionNames() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	names := make([]string, 0, len(t.subscriptions))
	for n := range t.subscriptions {
		names = append(names, n)
	}
	return names
}

// Publish 会把消息分发到这个 topic 下面的所有订阅。
func (t *Topic) Publish(msg *InternalMessage) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, sub := range t.subscriptions {
		sub.Deliver(msg)
	}
}

func (t *Topic) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, sub := range t.subscriptions {
		sub.Close()
	}
	t.subscriptions = nil
}
