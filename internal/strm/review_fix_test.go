package strm

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type flakyBatchStore struct {
	*MemoryStore
	failNext atomic.Bool
	flushed  atomic.Int64
}

func (s *flakyBatchStore) RecordStrmPlayOutcomesBatch(ctx context.Context, deltas []domain.StrmPlayOutcomeDelta) error {
	if s.failNext.Swap(false) {
		return errors.New("sqlite busy transient")
	}
	for _, d := range deltas {
		s.flushed.Add(d.OKDelta + d.FailDelta)
	}
	return nil
}

func TestReviewFix_PlayHealthMonitorFlushRollbackAndCloseRace(t *testing.T) {
	store := &flakyBatchStore{MemoryStore: NewMemoryStore()}
	store.failNext.Store(true)

	h := NewPlayHealthMonitor(nil, store, nil, 2)
	h.flushInterval = 50 * time.Millisecond

	h.RecordOutcomeAsync("/strm/a.strm", true)
	h.RecordOutcomeAsync("/strm/a.strm", true)
	// 第一次 Flush 失败应把增量回滚回 pendingOutcomes，第二次 Flush 必须补刷成功
	if err := h.Flush(context.Background()); err == nil {
		t.Fatal("expected first Flush to fail transiently")
	}
	if err := h.Flush(context.Background()); err != nil {
		t.Fatalf("second Flush failed: %v", err)
	}
	if got := store.flushed.Load(); got != 2 {
		t.Fatalf("expected rolled-back 2 deltas flushed on retry, got %d", got)
	}

	// 并发 RecordOutcomeAsync + Close 严禁触发 WaitGroup Add/Wait 竞态 panic
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				h.RecordOutcomeAsync("/strm/race.strm", i%2 == 0)
			}
		}()
	}
	time.Sleep(2 * time.Millisecond)
	if err := h.Close(context.Background()); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	wg.Wait()
}
