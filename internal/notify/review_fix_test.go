package notify

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type raceTestDriver struct {
	name  string
	delay time.Duration
	sent  *atomic.Int64
}

func (d *raceTestDriver) Name() string { return d.name }
func (d *raceTestDriver) Send(ctx context.Context, _ domain.NotificationMessage) (string, error) {
	if d.delay > 0 {
		select {
		case <-time.After(d.delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if d.sent != nil {
		d.sent.Add(1)
	}
	return "ok", nil
}
func (d *raceTestDriver) Edit(_ context.Context, _ domain.NotificationMessage) error {
	return nil
}

func TestReviewFix_ConcurrentEnqueueReplaceAllAndCloseRaceFree(t *testing.T) {
	var sent atomic.Int64
	disp := NewDispatcher(QueueOptions{
		Capacity:       32,
		MaxRetries:     0,
		BaseRetryDelay: time.Millisecond,
		DrainTimeout:   2 * time.Second,
	})
	disp.Register(&raceTestDriver{name: "ch-a", delay: time.Millisecond, sent: &sent})
	disp.Register(&raceTestDriver{name: "ch-b", delay: time.Millisecond, sent: &sent})
	disp.Start(context.Background())

	var wg sync.WaitGroup
	// 并发 Enqueue
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				_ = disp.Enqueue(domain.NotificationMessage{
					Title: fmt.Sprintf("msg-%d-%d", id, i),
					Text:  "body",
				})
			}
		}(g)
	}
	// 并发热重载替换渠道，触发 detached worker 清理路径
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			disp.ReplaceAll([]ChannelDriver{
				&raceTestDriver{name: fmt.Sprintf("ch-dyn-%d", i%3), delay: time.Millisecond, sent: &sent},
				&raceTestDriver{name: "ch-a", delay: time.Millisecond, sent: &sent},
			})
			time.Sleep(2 * time.Millisecond)
		}
	}()

	time.Sleep(10 * time.Millisecond)
	if err := disp.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	wg.Wait()
	// Close 之后 Enqueue 必须稳定返回 ErrDispatcherClosed
	if err := disp.Enqueue(domain.NotificationMessage{Title: "after-close"}); err != ErrDispatcherClosed {
		t.Fatalf("expected ErrDispatcherClosed after Close, got %v", err)
	}
}
