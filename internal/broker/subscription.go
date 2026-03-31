package broker

import (
	"container/heap"
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
)

type InternalMessage struct {
	ID           string
	Topic        string
	Key          string
	Tag          string
	Payload      []byte
	Attributes   map[string]string
	PublishTime  time.Time
	DeliverCount int32
	DeliverAfter time.Time // 零值表示立即投递
}

type unackedEntry struct {
	msg      *InternalMessage
	deadline time.Time
}

type consumer struct {
	id string
	ch chan *InternalMessage
}

// ─── Delay Heap (min-heap by DeliverAfter) ──────────────────────────────────

type delayHeap []*InternalMessage

func (h delayHeap) Len() int            { return len(h) }
func (h delayHeap) Less(i, j int) bool  { return h[i].DeliverAfter.Before(h[j].DeliverAfter) }
func (h delayHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *delayHeap) Push(x any)         { *h = append(*h, x.(*InternalMessage)) }
func (h *delayHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

// ─── Flow Control Constants ─────────────────────────────────────────────────

const (
	fcMinPending     = 1000  // 每个订阅至少在内存里留这么多待消费消息
	fcRateBufferSecs = 30.0  // 目标积压量 = 当前消费速率 * 这个秒数
	fcLoadBatch      = 500   // 每次从落盘消息里回填多少条
	fcEMAAlpha       = 0.3   // 消费速率平滑系数
	fcDispatchBatch  = 64    // 推模式每次批量取消息上限
)

// ─── Subscription ───────────────────────────────────────────────────────────

type Subscription struct {
	Name        string
	TopicName   string
	AckDeadline time.Duration
	CreatedAt   time.Time

	mu        sync.Mutex
	pending   []*InternalMessage
	delayed   delayHeap
	unacked   map[string]*unackedEntry
	consumers []*consumer
	notify    chan struct{}
	closed    bool
	stopOnce  sync.Once
	stopCh    chan struct{}

	// overflow 里只放消息 ID，真正的消息体还在 store 里。
	overflow []string      // 等着回填进 pending 的消息 ID
	store    *MessageStore // 全局消息存储
	budget   *MemoryBudget // 全局内存额度

	// 自适应唤醒：Ack 后通知回填，精确定时器驱动延迟/重投。
	ackNotify  chan struct{}
	wakeupCh   chan struct{} // 让 resetWakeup 跨 goroutine 通知 timerLoop

	// 用指数移动平均估算消费速度。
	ackTotal     int64
	rateAckSnap  int64
	rateCalcTime time.Time
	consumeRate  float64 // 每秒大概能消费多少条
}

func NewSubscription(name, topicName string, ackDeadline time.Duration, store *MessageStore, budget *MemoryBudget) *Subscription {
	s := newSubscriptionCore(name, topicName, ackDeadline, time.Now(), store, budget)
	s.StartDispatching()
	return s
}

// NewSubscriptionAt 由集群 FSM 调用，使用预分配的 createdAt，不自动启动调度 goroutine。
func NewSubscriptionAt(name, topicName string, ackDeadline time.Duration, createdAt time.Time, store *MessageStore, budget *MemoryBudget) *Subscription {
	return newSubscriptionCore(name, topicName, ackDeadline, createdAt, store, budget)
}

func newSubscriptionCore(name, topicName string, ackDeadline time.Duration, createdAt time.Time, store *MessageStore, budget *MemoryBudget) *Subscription {
	if ackDeadline <= 0 {
		ackDeadline = 30 * time.Second
	}
	s := &Subscription{
		Name:         name,
		TopicName:    topicName,
		AckDeadline:  ackDeadline,
		CreatedAt:    createdAt,
		unacked:      make(map[string]*unackedEntry),
		notify:       make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
		store:        store,
		budget:       budget,
		ackNotify:    make(chan struct{}, 1),
		wakeupCh:     make(chan struct{}, 1),
		rateCalcTime: time.Now(),
	}
	heap.Init(&s.delayed)
	return s
}

// targetPending 根据当前消费速度算出这个订阅适合在内存里留多少消息。
func (s *Subscription) targetPending() int {
	target := int(s.consumeRate * fcRateBufferSecs)
	if target < fcMinPending {
		target = fcMinPending
	}
	return target
}

// shouldOverflow 判断新消息是不是该先落到 overflow。
func (s *Subscription) shouldOverflow() bool {
	if len(s.overflow) > 0 {
		return true // 先把前面的补完，顺序别乱
	}
	if len(s.pending) >= s.targetPending() {
		return true // 当前堆积已经够多了
	}
	if s.budget != nil && s.budget.Used() >= s.budget.Limit() {
		return true // 全局内存额度吃满了
	}
	return false
}

// budgetAcquire 尝试给一条消息占一份内存额度。
func (s *Subscription) budgetAcquire(msg *InternalMessage) bool {
	if s.budget == nil {
		return true
	}
	return s.budget.TryAcquire(estimateSize(msg))
}

func (s *Subscription) budgetForceAcquire(msg *InternalMessage) {
	if s.budget != nil {
		s.budget.ForceAcquire(estimateSize(msg))
	}
}

func (s *Subscription) budgetRelease(msg *InternalMessage) {
	if s.budget != nil {
		s.budget.Release(estimateSize(msg))
	}
}

// Deliver 往订阅里塞一条消息。
func (s *Subscription) Deliver(msg *InternalMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	cp := *msg
	cp.DeliverCount = 0

	if !cp.DeliverAfter.IsZero() && cp.DeliverAfter.After(time.Now()) {
		s.budgetForceAcquire(&cp)
		heap.Push(&s.delayed, &cp)
		s.signalWakeup()
		return
	}

	if s.store != nil && s.shouldOverflow() {
		if len(s.overflow) == 0 {
			s.logOverflowOn()
		}
		s.overflow = append(s.overflow, cp.ID)
		return
	}

	// 内存额度不够就别硬塞，直接先放 overflow。
	if s.store != nil && !s.budgetAcquire(&cp) {
		if len(s.overflow) == 0 {
			s.logOverflowOn()
		}
		s.overflow = append(s.overflow, cp.ID)
		return
	}
	if s.store == nil {
		s.budgetForceAcquire(&cp)
	}

	s.pending = append(s.pending, &cp)
	s.signal()
}

func (s *Subscription) logOverflowOn() {
	if s.budget != nil {
		log.Printf("订阅 %q 进入溢出模式：pending=%d, target=%d, 内存=%s/%s, 速率=%.1f/s",
			s.Name, len(s.pending), s.targetPending(),
			FormatBytes(s.budget.Used()), FormatBytes(s.budget.Limit()),
			s.consumeRate)
	} else {
		log.Printf("订阅 %q 进入溢出模式：pending=%d, target=%d, 速率=%.1f/s",
			s.Name, len(s.pending), s.targetPending(), s.consumeRate)
	}
}

func (s *Subscription) signal() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// ─── Push-mode consumer management ──────────────────────────────────────────

func (s *Subscription) AddConsumer() (string, <-chan *InternalMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &consumer{
		id: uuid.New().String(),
		ch: make(chan *InternalMessage, 64),
	}
	s.consumers = append(s.consumers, c)
	return c.id, c.ch
}

func (s *Subscription) RemoveConsumer(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, c := range s.consumers {
		if c.id == id {
			close(c.ch)
			s.consumers = append(s.consumers[:i], s.consumers[i+1:]...)
			return
		}
	}
}

// ─── ACK ────────────────────────────────────────────────────────────────────

func (s *Subscription) Ack(messageIDs []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range messageIDs {
		if entry, ok := s.unacked[id]; ok {
			s.budgetRelease(entry.msg)
			delete(s.unacked, id)
		}
	}
	s.ackTotal += int64(len(messageIDs))
	select {
	case s.ackNotify <- struct{}{}:
	default:
	}
}

// ─── Push dispatch ──────────────────────────────────────────────────────────

// Dispatch 按轮询把消息批量分给推模式消费者。
func (s *Subscription) Dispatch() {
	var robin int
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.notify:
		}

		for {
			batches := s.pickBatch(&robin, fcDispatchBatch)
			if batches == nil {
				break
			}
			for c, msgs := range batches {
				for _, msg := range msgs {
					select {
					case c.ch <- msg:
					default:
						s.mu.Lock()
						s.pending = append([]*InternalMessage{msg}, s.pending...)
						delete(s.unacked, msg.ID)
						s.mu.Unlock()
					}
				}
			}
		}
	}
}

// pickBatch 一次加锁批量取出最多 maxBatch 条消息，按 round-robin 分给各 consumer。
func (s *Subscription) pickBatch(robin *int, maxBatch int) map[*consumer][]*InternalMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.pending) == 0 && len(s.overflow) > 0 {
		s.loadOverflowLocked()
	}

	if len(s.pending) == 0 || len(s.consumers) == 0 {
		return nil
	}

	n := maxBatch
	if n > len(s.pending) {
		n = len(s.pending)
	}

	batches := make(map[*consumer][]*InternalMessage, len(s.consumers))
	now := time.Now()
	for i := 0; i < n; i++ {
		msg := s.pending[i]
		msg.DeliverCount++
		s.unacked[msg.ID] = &unackedEntry{
			msg:      msg,
			deadline: now.Add(s.AckDeadline),
		}
		c := s.consumers[*robin%len(s.consumers)]
		*robin++
		batches[c] = append(batches[c], msg)
	}
	s.pending = s.pending[n:]
	return batches
}

// ─── Pull mode ──────────────────────────────────────────────────────────────

func (s *Subscription) Pull(maxMessages int, visibilityTimeout time.Duration) []*InternalMessage {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	if visibilityTimeout <= 0 {
		visibilityTimeout = s.AckDeadline
	}
	s.mu.Lock()

	if len(s.pending) == 0 && len(s.overflow) > 0 {
		s.loadOverflowLocked()
	}

	n := maxMessages
	if n > len(s.pending) {
		n = len(s.pending)
	}
	if n == 0 {
		s.mu.Unlock()
		return nil
	}

	msgs := make([]*InternalMessage, n)
	copy(msgs, s.pending[:n])
	s.pending = s.pending[n:]

	now := time.Now()
	for _, msg := range msgs {
		msg.DeliverCount++
		s.unacked[msg.ID] = &unackedEntry{
			msg:      msg,
			deadline: now.Add(visibilityTimeout),
		}
	}
	s.mu.Unlock()
	s.signalWakeup()
	return msgs
}

// ModifyAckDeadline 用来改消息的可见性超时。
func (s *Subscription) ModifyAckDeadline(messageIDs []string, newDeadline time.Duration) {
	now := time.Now()
	s.mu.Lock()

	for _, id := range messageIDs {
		entry, ok := s.unacked[id]
		if !ok {
			continue
		}
		if newDeadline <= 0 {
			s.pending = append(s.pending, entry.msg)
			delete(s.unacked, id)
		} else {
			entry.deadline = now.Add(newDeadline)
		}
	}
	hasConsumers := len(s.consumers) > 0
	s.mu.Unlock()

	s.signalWakeup()
	if newDeadline <= 0 && hasConsumers {
		s.signal()
	}
}

// ─── Overflow loading ───────────────────────────────────────────────────────

// loadOverflowLocked 从 store 里捞一批消息回 pending。
// 调这个函数时，锁必须已经拿到。
func (s *Subscription) loadOverflowLocked() {
	if len(s.overflow) == 0 || s.store == nil {
		return
	}

	target := s.targetPending()
	space := target - len(s.pending)
	if space <= 0 {
		return
	}

	n := fcLoadBatch
	if n > len(s.overflow) {
		n = len(s.overflow)
	}
	if n > space {
		n = space
	}

	loaded := 0
	i := 0
	for i < n {
		id := s.overflow[i]
		msg := s.store.Get(id)
		if msg == nil {
			i++
			continue // 已经过期被清掉了
		}
		if !s.budgetAcquire(msg) {
			break // 内存额度不够了，先停
		}
		s.pending = append(s.pending, msg)
		loaded++
		i++
	}

	s.overflow = s.overflow[i:]

	if loaded > 0 && len(s.overflow) == 0 {
		log.Printf("订阅 %q 已退出溢出模式：回填 %d 条，当前 pending=%d",
			s.Name, loaded, len(s.pending))
	}
	if loaded > 0 && len(s.consumers) > 0 {
		s.signal()
	}
}

// tryLoadOverflow 在后台定时跑。
// pending 掉到低水位以后，就把 overflow 里的消息补一些回来。
func (s *Subscription) tryLoadOverflow() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.overflow) == 0 {
		return
	}
	if s.budget != nil && s.budget.Used() >= s.budget.Limit() {
		return
	}
	target := s.targetPending()
	if len(s.pending) > target/2 {
		return
	}
	s.loadOverflowLocked()
}

// ─── Consumption rate tracking ──────────────────────────────────────────────

func (s *Subscription) updateRate() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(s.rateCalcTime).Seconds()
	if elapsed < 1.0 {
		return
	}

	currentRate := float64(s.ackTotal-s.rateAckSnap) / elapsed
	s.consumeRate = fcEMAAlpha*currentRate + (1-fcEMAAlpha)*s.consumeRate
	s.rateAckSnap = s.ackTotal
	s.rateCalcTime = now
}

// ─── Timer loop (adaptive wakeup) ───────────────────────────────────────────

func (s *Subscription) signalWakeup() {
	select {
	case s.wakeupCh <- struct{}{}:
	default:
	}
}

// nextDeadline 返回最近一个需要处理的时间点（delayed 到期或 unacked 超时）。
// 调用方必须持有 s.mu。
func (s *Subscription) nextDeadline() (time.Time, bool) {
	var earliest time.Time
	if s.delayed.Len() > 0 {
		earliest = s.delayed[0].DeliverAfter
	}
	for _, entry := range s.unacked {
		if earliest.IsZero() || entry.deadline.Before(earliest) {
			earliest = entry.deadline
		}
	}
	return earliest, !earliest.IsZero()
}

func (s *Subscription) timerLoop() {
	rateTicker := time.NewTicker(5 * time.Second)
	defer rateTicker.Stop()
	nextWakeup := time.NewTimer(time.Hour)
	defer nextWakeup.Stop()

	resetTimer := func() {
		s.mu.Lock()
		deadline, ok := s.nextDeadline()
		s.mu.Unlock()
		if !ok {
			return
		}
		d := time.Until(deadline)
		if d < 0 {
			d = 0
		}
		if !nextWakeup.Stop() {
			select {
			case <-nextWakeup.C:
			default:
			}
		}
		nextWakeup.Reset(d)
	}

	for {
		select {
		case <-s.stopCh:
			return
		case <-s.ackNotify:
			s.tryLoadOverflow()
			s.updateRate()
		case <-s.wakeupCh:
			resetTimer()
		case <-nextWakeup.C:
			s.promoteDelayed()
			s.redeliverExpired()
			resetTimer()
		case <-rateTicker.C:
			s.updateRate()
		}
	}
}

func (s *Subscription) promoteDelayed() {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	promoted := false
	for s.delayed.Len() > 0 {
		earliest := s.delayed[0]
		if earliest.DeliverAfter.After(now) {
			break
		}
		msg := heap.Pop(&s.delayed).(*InternalMessage)

		if s.store != nil && s.shouldOverflow() {
			// 这条消息之前进 delayed 时已经记过内存了，这里转去 overflow 前要先退掉。
			s.budgetRelease(msg)
			if len(s.overflow) == 0 {
				s.logOverflowOn()
			}
			s.overflow = append(s.overflow, msg.ID)
		} else {
			// delayed 挪回 pending，不用重复记账。
			s.pending = append(s.pending, msg)
			promoted = true
		}
	}
	if promoted && len(s.consumers) > 0 {
		s.signal()
	}
}

func (s *Subscription) redeliverExpired() {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()

	redelivered := false
	for id, entry := range s.unacked {
		if now.After(entry.deadline) {
			// unacked 放回 pending，不用重复记账。
			s.pending = append(s.pending, entry.msg)
			delete(s.unacked, id)
			redelivered = true
		}
	}
	if redelivered && len(s.consumers) > 0 {
		s.signal()
	}
}

// ─── Deterministic methods (for Raft FSM) ───────────────────────────────────

// PullAt 是 Pull 的确定性版本，直接使用预计算的 deadline 而非 time.Now()。
func (s *Subscription) PullAt(maxMessages int, deadline time.Time) []*InternalMessage {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	s.mu.Lock()

	if len(s.pending) == 0 && len(s.overflow) > 0 {
		s.loadOverflowLocked()
	}

	n := maxMessages
	if n > len(s.pending) {
		n = len(s.pending)
	}
	if n == 0 {
		s.mu.Unlock()
		return nil
	}

	msgs := make([]*InternalMessage, n)
	copy(msgs, s.pending[:n])
	s.pending = s.pending[n:]

	for _, msg := range msgs {
		msg.DeliverCount++
		s.unacked[msg.ID] = &unackedEntry{
			msg:      msg,
			deadline: deadline,
		}
	}
	s.mu.Unlock()
	s.signalWakeup()
	return msgs
}

// ModifyAckDeadlineAt 是 ModifyAckDeadline 的确定性版本，使用绝对时间。
// newDeadline.IsZero() 表示立即放回 pending。
func (s *Subscription) ModifyAckDeadlineAt(messageIDs []string, newDeadline time.Time) {
	s.mu.Lock()

	for _, id := range messageIDs {
		entry, ok := s.unacked[id]
		if !ok {
			continue
		}
		if newDeadline.IsZero() {
			s.pending = append(s.pending, entry.msg)
			delete(s.unacked, id)
		} else {
			entry.deadline = newDeadline
		}
	}
	hasConsumers := len(s.consumers) > 0
	s.mu.Unlock()

	s.signalWakeup()
	if newDeadline.IsZero() && hasConsumers {
		s.signal()
	}
}

// ─── Dispatch goroutine control ─────────────────────────────────────────────

// StartDispatching 启动 timerLoop goroutine。可在创建后延迟调用。
func (s *Subscription) StartDispatching() {
	s.mu.Lock()
	alreadyClosed := s.closed
	s.mu.Unlock()
	if alreadyClosed {
		return
	}
	go s.timerLoop()
}

// StopDispatching 停止所有后台 goroutine（timerLoop + Dispatch），但不标记 closed，
// 之后可以重新 StartDispatching。
func (s *Subscription) StopDispatching() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	s.stopOnce.Do(func() {
		close(s.stopCh)
	})

	// 重建 stopCh 和 stopOnce 以便后续重新启动。
	s.mu.Lock()
	s.stopCh = make(chan struct{})
	s.stopOnce = sync.Once{}
	s.mu.Unlock()
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

func (s *Subscription) Close() {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		// 关掉订阅前，把还留在内存里的消息都退账。
		for _, msg := range s.pending {
			s.budgetRelease(msg)
		}
		for _, msg := range s.delayed {
			s.budgetRelease(msg)
		}
		for _, entry := range s.unacked {
			s.budgetRelease(entry.msg)
		}
		for _, c := range s.consumers {
			close(c.ch)
		}
		s.consumers = nil
		s.mu.Unlock()
		close(s.stopCh)
	})
}
