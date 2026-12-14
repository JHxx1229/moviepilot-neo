package notify

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestDispatcherPerChannelIsolationPreventsHeadOfLineBlocking(t *testing.T) {
	var (
		wecomSent    atomic.Int32
		telegramHits atomic.Int32
	)
	slowTG := &mockFlakyDriver{
		name: "telegram",
		sendFn: func(ctx context.Context, _ domain.NotificationMessage) (string, error) {
			telegramHits.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
				return "", &HTTPStatusError{Channel: "telegram", StatusCode: 503}
			case <-ctx.Done():
				return "", ctx.Err()
			}
		},
	}
	fastWeCom := &mockFlakyDriver{
		name: "wecom",
		sendFn: func(_ context.Context, _ domain.NotificationMessage) (string, error) {
			wecomSent.Add(1)
			return "wx-ok", nil
		},
	}

	disp := NewDispatcher(QueueOptions{
		Capacity:       64,
		MaxRetries:     2,
		BaseRetryDelay: 200 * time.Millisecond,
		MaxRetryDelay:  400 * time.Millisecond,
		DrainTimeout:   200 * time.Millisecond,
	})
	disp.Register(slowTG)
	disp.Register(fastWeCom)
	disp.Start(context.Background())

	const total = 10
	start := time.Now()
	for i := 0; i < total; i++ {
		if err := disp.Enqueue(domain.NotificationMessage{
			Title: "入库通知",
			Text:  "健康渠道不得被故障渠道队头阻塞",
		}); err != nil {
			t.Fatalf("Enqueue %d 失败: %v", i, err)
		}
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && wecomSent.Load() < total {
		time.Sleep(10 * time.Millisecond)
	}
	elapsed := time.Since(start)
	if got := wecomSent.Load(); got != total {
		t.Fatalf("故障 telegram 不应阻塞健康 wecom，期望送达 %d 条，实际 %d 条（耗时 %v）", total, got, elapsed)
	}
	if elapsed > 400*time.Millisecond {
		t.Fatalf("健康渠道 wecom 应毫秒级送达，实际耗时 %v", elapsed)
	}

	// 优雅停机时即使 telegram 超时，Close 也必须在 DrainTimeout 附近返回不泄漏 goroutine
	closeStart := time.Now()
	_ = disp.Close(context.Background())
	if time.Since(closeStart) > 1500*time.Millisecond {
		t.Fatalf("Close 排空超时保护未按 DrainTimeout 退出，耗时 %v", time.Since(closeStart))
	}
}
