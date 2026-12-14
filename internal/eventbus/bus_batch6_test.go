package eventbus_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/eventbus"
)

func TestBatch6_EventBusBoundedQueueDropAndWaitIdleNoLeak(t *testing.T) {
	bus := eventbus.New(16)
	defer bus.Close()
	bus.SetMaxQueueSize(32)

	gate := make(chan struct{})
	firstEntered := make(chan struct{}, 1)
	var processed atomic.Int32

	unsub := bus.Subscribe(domain.EventTransferComplete, func(_ context.Context, _ domain.Event) {
		select {
		case firstEntered <- struct{}{}:
		default:
		}
		<-gate
		processed.Add(1)
	})
	defer unsub()

	// 先发 1 条阻塞住慢消费者协程
	bus.Publish(context.Background(), domain.EventTransferComplete, 0)
	select {
	case <-firstEntered:
	case <-time.After(time.Second):
		t.Fatal("subscriber did not start consuming first event")
	}

	// 再突发投递 120 条：队列上限 32，超出部分必须有序丢弃并计入 DroppedCount，且绝不阻塞 Publish
	for i := 1; i <= 120; i++ {
		bus.Publish(context.Background(), domain.EventTransferComplete, i)
	}
	dropped := bus.DroppedCount()
	if dropped == 0 {
		t.Fatalf("expected dropped events when exceeding maxQueueSize=32, got dropped=0")
	}

	close(gate)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := bus.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle hung after dropping overflow events (pending leaked): %v", err)
	}
	if int64(processed.Load())+dropped != 121 {
		t.Fatalf("accounting mismatch: processed=%d dropped=%d sum=%d want=121",
			processed.Load(), dropped, int64(processed.Load())+dropped)
	}
}
