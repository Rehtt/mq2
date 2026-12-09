package broker

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Broker struct {
	mu     sync.RWMutex
	topics map[string]*Topic
	// 按订阅名快速定位订阅。
	subscriptions map[string]*Subscription
	store         *MessageStore
	budget        *MemoryBudget
	persist       *persister

	standalone bool
}

// New 创建 broker。
// memoryLimit 表示所有订阅在内存里最多能放多少字节，0 表示不限制。
func New(storeCfg StoreConfig, memoryLimit int64) (*Broker, error) {
	return newBroker(storeCfg, memoryLimit, true)
}

// NewForCluster 创建集群模式下的 broker，不自动启动 dispatch goroutine。
func NewForCluster(storeCfg StoreConfig, memoryLimit int64) (*Broker, error) {
	return newBroker(storeCfg, memoryLimit, false)
}

func newBroker(storeCfg StoreConfig, memoryLimit int64, standalone bool) (*Broker, error) {
	store, err := newMessageStore(storeCfg, standalone)
	if err != nil {
		return nil, fmt.Errorf("初始化消息存储失败: %w", err)
	}
	var budget *MemoryBudget
	if memoryLimit > 0 {
		budget = NewMemoryBudget(memoryLimit)
	}
	b := &Broker{
		topics:        make(map[string]*Topic),
		subscriptions: make(map[string]*Subscription),
		store:         store,
		budget:        budget,
	}
	if standalone && storeCfg.DataDir != "" {
		p := &persister{dir: storeCfg.DataDir, compactInterval: time.Minute, minCompactBytes: 1 << 20}
		if err := p.restore(b); err != nil {
			b.Close()
			return nil, fmt.Errorf("恢复单机订阅失败: %w", err)
		}
		b.persist = p
		for _, sub := range b.subscriptions {
			sub.StartDispatching()
		}
	}
	b.standalone = standalone
	return b, nil
}

// ─── Topic Operations ───────────────────────────────────────────────────────

func (b *Broker) CreateTopic(name string) (*Topic, error) {
	return b.CreateTopicAt(name, time.Now())
}

// CreateTopicAt 使用预分配时间创建 topic，供 FSM 确定性回放使用。
func (b *Broker) CreateTopicAt(name string, createdAt time.Time) (*Topic, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.topics[name]; exists {
		return nil, fmt.Errorf("%w: %q", ErrTopicExists, name)
	}
	t := NewTopicWithTime(name, createdAt)
	if b.persist != nil {
		snap := b.metaSnapshot(nil, nil)
		snap.Topics = append(snap.Topics, topicMeta(t))
		if err := b.persist.saveMeta(snap); err != nil {
			return nil, err
		}
	}
	b.topics[name] = t
	return t, nil
}

func (b *Broker) DeleteTopic(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, exists := b.topics[name]
	if !exists {
		return fmt.Errorf("%w: %q", ErrTopicNotFound, name)
	}
	if b.persist != nil {
		if err := b.persist.saveMeta(b.metaSnapshot(t, nil)); err != nil {
			return err
		}
	}
	for _, subName := range t.SubscriptionNames() {
		delete(b.subscriptions, subName)
	}
	t.Close()
	delete(b.topics, name)
	return nil
}

func (b *Broker) GetTopic(name string) (*Topic, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	return t, ok
}

func (b *Broker) ListTopics() []*Topic {
	b.mu.RLock()
	defer b.mu.RUnlock()
	list := make([]*Topic, 0, len(b.topics))
	for _, t := range b.topics {
		list = append(list, t)
	}
	return list
}

// ─── Subscription Operations ────────────────────────────────────────────────

func (b *Broker) CreateSubscription(name, topicName string, ackDeadline time.Duration) (*Subscription, error) {
	return b.CreateSubscriptionAt(name, topicName, ackDeadline, time.Now())
}

// CreateSubscriptionAt 使用预分配时间创建订阅，只有单机模式启动后台调度。
func (b *Broker) CreateSubscriptionAt(name, topicName string, ackDeadline time.Duration, createdAt time.Time) (*Subscription, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.subscriptions[name]; exists {
		return nil, fmt.Errorf("%w: %q", ErrSubscriptionExists, name)
	}
	t, exists := b.topics[topicName]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTopicNotFound, topicName)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.subscriptions[name]; exists {
		return nil, fmt.Errorf("topic %q 下面已经有 subscription %q 了", t.Name, name)
	}
	sub := NewSubscriptionAt(name, topicName, ackDeadline, createdAt, b.store, b.budget)
	if b.persist != nil {
		sub.startAfterSeq = b.store.LastSeq()
		sub.ackLog = b.persist.appendAcks
		snap := b.metaSnapshot(nil, nil)
		snap.Subscriptions = append(snap.Subscriptions, subscriptionMeta(sub))
		if err := b.persist.saveMeta(snap); err != nil {
			return nil, err
		}
	}
	t.subscriptions[name] = sub
	b.subscriptions[name] = sub
	if b.standalone {
		sub.StartDispatching()
	}
	return sub, nil
}

func (b *Broker) DeleteSubscription(name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	sub, exists := b.subscriptions[name]
	if !exists {
		return fmt.Errorf("%w: %q", ErrSubscriptionNotFound, name)
	}
	if b.persist != nil {
		if err := b.persist.saveMeta(b.metaSnapshot(nil, sub)); err != nil {
			return err
		}
	}
	t, ok := b.topics[sub.TopicName]
	if ok {
		_ = t.RemoveSubscription(name)
	} else {
		sub.Close()
	}
	delete(b.subscriptions, name)
	return nil
}

func (b *Broker) GetSubscription(name string) (*Subscription, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	sub, ok := b.subscriptions[name]
	return sub, ok
}

// ─── Publish ────────────────────────────────────────────────────────────────

type RawMessage struct {
	Payload      []byte
	Attributes   map[string]string
	DelaySeconds int32
	Key          string
	Tag          string
}

func (b *Broker) Publish(topicName string, messages []RawMessage) ([]string, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, exists := b.topics[topicName]
	if !exists {
		return nil, fmt.Errorf("%w: %q", ErrTopicNotFound, topicName)
	}

	ids := make([]string, len(messages))
	now := time.Now()
	for i, raw := range messages {
		id := uuid.New().String()
		ids[i] = id
		msg := &InternalMessage{
			ID:          id,
			Topic:       topicName,
			Key:         raw.Key,
			Tag:         raw.Tag,
			Payload:     raw.Payload,
			Attributes:  raw.Attributes,
			PublishTime: now,
		}
		if raw.DelaySeconds > 0 {
			msg.DeliverAfter = now.Add(time.Duration(raw.DelaySeconds) * time.Second)
		}
		b.store.Store(msg)
		t.Publish(msg)
	}
	return ids, nil
}

// ─── Pull ───────────────────────────────────────────────────────────────────

func (b *Broker) Pull(subscriptionName string, maxMessages int, visibilityTimeout time.Duration) ([]*InternalMessage, error) {
	sub, ok := b.GetSubscription(subscriptionName)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrSubscriptionNotFound, subscriptionName)
	}
	return sub.Pull(maxMessages, visibilityTimeout), nil
}

// ModifyAckDeadline 用来续期，或者提前缩短消息的可见性超时。
func (b *Broker) ModifyAckDeadline(subscriptionName string, messageIDs []string, newDeadline time.Duration) error {
	sub, ok := b.GetSubscription(subscriptionName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrSubscriptionNotFound, subscriptionName)
	}
	sub.ModifyAckDeadline(messageIDs, newDeadline)
	return nil
}

// ─── Message Lookup ─────────────────────────────────────────────────────────

// GetMessage 按消息 ID 查消息。
// 只要还在存储里，不管消息当前是什么状态，都能查到。
func (b *Broker) GetMessage(messageID string) (*InternalMessage, bool) {
	msg := b.store.Get(messageID)
	return msg, msg != nil
}

// StoreStats 返回当前存了多少消息，以及大概占了多少空间。
func (b *Broker) StoreStats() (count int, totalBytes int64) {
	return b.store.Stats()
}

// ─── Acknowledge ────────────────────────────────────────────────────────────

func (b *Broker) Acknowledge(subscriptionName string, messageIDs []string) error {
	sub, ok := b.GetSubscription(subscriptionName)
	if !ok {
		return fmt.Errorf("%w: %q", ErrSubscriptionNotFound, subscriptionName)
	}
	return sub.Ack(messageIDs)
}

// ─── Cluster-mode operations ────────────────────────────────────────────────

// ApplyPublish 由 FSM 调用，发布预构建好的消息（ID 和时间戳已由 leader 分配）。
func (b *Broker) ApplyPublish(topicName string, msgs []*InternalMessage) error {
	b.mu.RLock()
	t, exists := b.topics[topicName]
	b.mu.RUnlock()
	if !exists {
		return fmt.Errorf("%w: %q", ErrTopicNotFound, topicName)
	}
	for _, msg := range msgs {
		b.store.StoreAt(msg, msg.PublishTime)
		t.PublishAt(msg, msg.PublishTime)
	}
	return nil
}

// RestoreMessage 只恢复存储里的正文，不要求 topic 存在，也不向订阅投递。
func (b *Broker) RestoreMessage(msg *InternalMessage) {
	b.store.StoreAt(msg, msg.PublishTime)
}

// ApplyTick 只按日志时间推进集群状态，不调用依赖本机时钟的 updateRate。
func (b *Broker) ApplyTick(now time.Time) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if ids := b.store.EvictAt(now); len(ids) != 0 {
		evicted := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			evicted[id] = struct{}{}
		}
		for _, sub := range b.subscriptions {
			sub.DropMessages(evicted)
		}
	}
	// 释放预算不分先后，但提升和回填可能竞争同一份预算。
	for _, name := range slices.Sorted(maps.Keys(b.subscriptions)) {
		sub := b.subscriptions[name]
		sub.promoteDelayedAt(now)
		sub.redeliverExpiredAt(now)
		sub.tryLoadOverflow()
	}
}

func (b *Broker) NextDue() (time.Time, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	earliest, found := b.store.nextEvictAt()
	for _, sub := range b.subscriptions {
		if due, ok := sub.NextDue(); ok && (!found || due.Before(earliest)) {
			earliest, found = due, true
		}
	}
	return earliest, found
}

// NewEmptyForRestore 保留影响重放的 TTL、存储上限和订阅预算，不复用旧正文。
func (b *Broker) NewEmptyForRestore() (*Broker, error) {
	var limit int64
	if b.budget != nil {
		limit = b.budget.Limit()
	}
	return NewForCluster(StoreConfig{RetentionTTL: b.store.retentionTTL, MaxBytes: b.store.maxBytes}, limit)
}

// SnapshotTopics 返回当前所有 topic 的快照数据，供 Raft 快照使用。
func (b *Broker) SnapshotTopics() []TopicSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	snaps := make([]TopicSnapshot, 0, len(b.topics))
	for _, t := range b.topics {
		snaps = append(snaps, TopicSnapshot{Name: t.Name, CreatedAt: t.CreatedAt})
	}
	return snaps
}

// TopicSnapshot 是 topic 的快照数据。
type TopicSnapshot struct {
	Name      string
	CreatedAt time.Time
}

// SnapshotSubscriptions 返回所有订阅的快照数据。
func (b *Broker) SnapshotSubscriptions() []SubscriptionSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	snaps := make([]SubscriptionSnapshot, 0, len(b.subscriptions))
	for _, sub := range b.subscriptions {
		snaps = append(snaps, SubscriptionSnapshot{
			Name:        sub.Name,
			TopicName:   sub.TopicName,
			AckDeadline: sub.AckDeadline,
			CreatedAt:   sub.CreatedAt,
		})
	}
	return snaps
}

// SubscriptionSnapshot 是订阅的快照数据。
type SubscriptionSnapshot struct {
	Name        string
	TopicName   string
	AckDeadline time.Duration
	CreatedAt   time.Time
}

// SnapshotSubscriptionStates 返回每个订阅未完成消息的快照。
func (b *Broker) SnapshotSubscriptionStates() map[string][]SubStateEntry {
	b.mu.RLock()
	defer b.mu.RUnlock()
	states := make(map[string][]SubStateEntry, len(b.subscriptions))
	for name, sub := range b.subscriptions {
		states[name] = sub.ExportState()
	}
	return states
}

// SnapshotMessages 返回存储中所有消息的拷贝。
func (b *Broker) SnapshotMessages() []*InternalMessage {
	b.store.mu.RLock()
	defer b.store.mu.RUnlock()
	msgs := make([]*InternalMessage, 0, len(b.store.ordered))
	for _, entry := range b.store.ordered {
		cp := *entry.msg
		msgs = append(msgs, &cp)
	}
	return msgs
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range b.topics {
		t.Close()
	}
	b.store.Close()
	if b.persist != nil {
		b.persist.close()
	}
	b.topics = nil
	b.subscriptions = nil
}
