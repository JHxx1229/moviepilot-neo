// Package eventbus 提供进程内同步 ChainEvent 拦截链与异步非阻塞 EventBus，
// 属于 L1 基础设施层，仅依赖标准库与 L0 internal/domain。
package eventbus

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

const defaultMaxEventQueueSize = 4096

type asyncSubscriber struct {
	id           uint64
	evType       domain.EventType // 空串表示订阅全部事件
	maxQueueSize int
	mu           sync.Mutex
	queue        []domain.Event
	notify       chan struct{}
	closed       bool
	handler      domain.EventHandler
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

func (s *asyncSubscriber) enqueue(ev domain.Event) (enqueued bool, dropped bool) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, false
	}
	if s.maxQueueSize > 0 && len(s.queue) >= s.maxQueueSize {
		s.mu.Unlock()
		return false, true
	}
	s.queue = append(s.queue, ev)
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return true, false
}

type chainSubscriber struct {
	id       uint64
	priority int
	handler  domain.ChainEventHandler
}

// Bus 实现 domain.EventBus 契约：
// - Publish 异步非阻塞推送（按单订阅者上限隔离防护，突发风暴超限时有序丢弃并计数，绝不 OOM 且不卡死发送方）
// - DispatchChain 按 priority 从小到大同步串行执行拦截链，支持阻断或修改载荷
// - WaitIdle 等待所有已发布及级联派生的异步事件处理完毕
type Bus struct {
	mu           sync.RWMutex
	nextID       atomic.Uint64
	subs         map[uint64]*asyncSubscriber
	chains       map[domain.EventType][]*chainSubscriber
	bufferSize   int
	maxQueueSize int
	closed       atomic.Bool
	droppedCount atomic.Int64
	pending      atomic.Int64
	idleMu       sync.Mutex
	idleNotifyCh chan struct{}
}

// New 创建事件总线；bufferSize 为初始容量提示（默认 128），单订阅者队列上限默认 max(bufferSize, 4096)。
func New(bufferSize int) *Bus {
	if bufferSize < 8 {
		bufferSize = 128
	}
	maxQ := bufferSize
	if maxQ < defaultMaxEventQueueSize {
		maxQ = defaultMaxEventQueueSize
	}
	return &Bus{
		subs:         make(map[uint64]*asyncSubscriber),
		chains:       make(map[domain.EventType][]*chainSubscriber),
		bufferSize:   bufferSize,
		maxQueueSize: maxQ,
	}
}

// SetMaxQueueSize 调整单订阅者队列最大堆积条数（用于低内存容器保护与单元测试），仅对正数生效。
func (b *Bus) SetMaxQueueSize(limit int) {
	if b == nil || limit <= 0 {
		return
	}
	b.mu.Lock()
	b.maxQueueSize = limit
	for _, sub := range b.subs {
		sub.mu.Lock()
		sub.maxQueueSize = limit
		sub.mu.Unlock()
	}
	b.mu.Unlock()
}

// Subscribe 订阅指定事件类型（异步消费），返回取消订阅函数。
func (b *Bus) Subscribe(eventType domain.EventType, handler domain.EventHandler) func() {
	return b.addSubscriber(eventType, handler)
}

// SubscribeAll 订阅全量异步事件，返回取消订阅函数。
func (b *Bus) SubscribeAll(handler domain.EventHandler) func() {
	return b.addSubscriber("", handler)
}

func (b *Bus) addSubscriber(eventType domain.EventType, handler domain.EventHandler) func() {
	if handler == nil || b.closed.Load() {
		return func() {}
	}
	id := b.nextID.Add(1)
	ctx, cancel := context.WithCancel(context.Background())

	b.mu.Lock()
	if b.closed.Load() {
		b.mu.Unlock()
		cancel()
		return func() {}
	}
	sub := &asyncSubscriber{
		id:           id,
		evType:       eventType,
		maxQueueSize: b.maxQueueSize,
		notify:       make(chan struct{}, 1),
		handler:      handler,
		cancel:       cancel,
	}
	b.subs[id] = sub
	sub.wg.Add(1)
	b.mu.Unlock()

	go func() {
		defer sub.wg.Done()
		for {
			sub.mu.Lock()
			for len(sub.queue) == 0 && !sub.closed {
				sub.mu.Unlock()
				select {
				case <-ctx.Done():
					sub.mu.Lock()
					rem := len(sub.queue)
					sub.queue = nil
					sub.closed = true
					sub.mu.Unlock()
					b.markDone(int64(rem))
					return
				case <-sub.notify:
					sub.mu.Lock()
				}
			}
			if len(sub.queue) == 0 && sub.closed {
				sub.mu.Unlock()
				return
			}
			batch := sub.queue
			sub.queue = nil
			sub.mu.Unlock()

			for i, ev := range batch {
				if ctx.Err() != nil {
					b.markDone(int64(len(batch) - i))
					sub.mu.Lock()
					rem := len(sub.queue)
					sub.queue = nil
					sub.closed = true
					sub.mu.Unlock()
					b.markDone(int64(rem))
					return
				}
				safeCallHandler(ctx, sub.handler, ev)
				b.markDone(1)
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			_, exists := b.subs[id]
			if exists {
				delete(b.subs, id)
			}
			b.mu.Unlock()
			if exists {
				sub.mu.Lock()
				sub.closed = true
				sub.mu.Unlock()
				cancel()
				sub.wg.Wait()
			}
		})
	}
}

func safeCallHandler(ctx context.Context, h domain.EventHandler, ev domain.Event) {
	defer func() {
		_ = recover()
	}()
	h(ctx, ev)
}

// RegisterChain 注册同步拦截链处理器（priority 越小越先执行）。
func (b *Bus) RegisterChain(eventType domain.EventType, priority int, handler domain.ChainEventHandler) func() {
	if handler == nil {
		return func() {}
	}
	id := b.nextID.Add(1)
	entry := &chainSubscriber{
		id:       id,
		priority: priority,
		handler:  handler,
	}
	b.mu.Lock()
	list := append(b.chains[eventType], entry)
	sort.SliceStable(list, func(i, j int) bool {
		if list[i].priority != list[j].priority {
			return list[i].priority < list[j].priority
		}
		return list[i].id < list[j].id
	})
	b.chains[eventType] = list
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			cur := b.chains[eventType]
			for i, item := range cur {
				if item.id == id {
					b.chains[eventType] = append(cur[:i], cur[i+1:]...)
					break
				}
			}
		})
	}
}

// Publish 异步非阻塞广播事件至所有匹配订阅者无界队列。
func (b *Bus) Publish(_ context.Context, eventType domain.EventType, payload any) {
	if b == nil || b.closed.Load() {
		return
	}
	ev := domain.Event{
		ID:        fmt.Sprintf("ev-%d", b.nextID.Add(1)),
		Type:      eventType,
		Timestamp: time.Now().UTC(),
		Payload:   payload,
	}

	b.mu.RLock()
	targets := make([]*asyncSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		if sub.evType == "" || sub.evType == eventType {
			targets = append(targets, sub)
		}
	}
	b.mu.RUnlock()

	for _, sub := range targets {
		b.pending.Add(1)
		enqueued, dropped := sub.enqueue(ev)
		if !enqueued {
			if dropped {
				b.droppedCount.Add(1)
			}
			b.markDone(1)
		}
	}
}

func (b *Bus) markDone(delta int64) {
	if delta <= 0 {
		return
	}
	if b.pending.Add(-delta) <= 0 {
		b.idleMu.Lock()
		if b.pending.Load() <= 0 && b.idleNotifyCh != nil {
			close(b.idleNotifyCh)
			b.idleNotifyCh = nil
		}
		b.idleMu.Unlock()
	}
}

// WaitIdle 阻塞等待直到当前已投递事件（含处理过程中派生的级联事件）全部异步执行完成。
func (b *Bus) WaitIdle(ctx context.Context) error {
	if b == nil {
		return nil
	}
	for {
		if b.pending.Load() <= 0 || b.closed.Load() {
			return nil
		}
		b.idleMu.Lock()
		if b.pending.Load() <= 0 || b.closed.Load() {
			b.idleMu.Unlock()
			return nil
		}
		ch := b.idleNotifyCh
		if ch == nil {
			ch = make(chan struct{})
			b.idleNotifyCh = ch
		}
		b.idleMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// DispatchChain 按优先级同步执行拦截链；任一处理器将 ev.Blocked 置为 true 即短路返回。
func (b *Bus) DispatchChain(ctx context.Context, eventType domain.EventType, payload any) (*domain.ChainEvent, error) {
	ev := &domain.ChainEvent{
		Event: domain.Event{
			ID:        fmt.Sprintf("ch-%d", b.nextID.Add(1)),
			Type:      eventType,
			Timestamp: time.Now().UTC(),
			Payload:   payload,
		},
	}
	if b == nil {
		return ev, nil
	}

	b.mu.RLock()
	handlers := make([]domain.ChainEventHandler, 0, len(b.chains[eventType]))
	for _, sub := range b.chains[eventType] {
		handlers = append(handlers, sub.handler)
	}
	b.mu.RUnlock()

	for _, h := range handlers {
		if err := ctx.Err(); err != nil {
			return ev, err
		}
		if err := h(ctx, ev); err != nil {
			return ev, err
		}
		if ev.Blocked {
			break
		}
	}
	return ev, nil
}

// DroppedCount 返回因慢消费者丢弃的历史事件计数（用于监控观测）。
func (b *Bus) DroppedCount() int64 {
	return b.droppedCount.Load()
}

// Close 优雅关闭所有异步订阅协程。
func (b *Bus) Close() {
	if !b.closed.CompareAndSwap(false, true) {
		return
	}
	b.mu.Lock()
	subs := make([]*asyncSubscriber, 0, len(b.subs))
	for id, sub := range b.subs {
		subs = append(subs, sub)
		delete(b.subs, id)
	}
	b.mu.Unlock()

	for _, sub := range subs {
		sub.mu.Lock()
		sub.closed = true
		sub.mu.Unlock()
		sub.cancel()
		sub.wg.Wait()
	}
	b.idleMu.Lock()
	if b.idleNotifyCh != nil {
		close(b.idleNotifyCh)
		b.idleNotifyCh = nil
	}
	b.idleMu.Unlock()
}

var _ domain.EventBus = (*Bus)(nil)
