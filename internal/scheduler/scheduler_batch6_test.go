package scheduler_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/scheduler"
)

func TestBatch6_SchedulerListDeepCopiesProgressData(t *testing.T) {
	sched := scheduler.New(scheduler.Options{})
	defer sched.Stop(context.Background())

	started := make(chan struct{})
	release := make(chan struct{})
	if err := sched.Register(scheduler.JobConfig{
		ID:   "progress-race-job",
		Name: "并发进度任务",
		Fn: func(ctx context.Context, report scheduler.ProgressReporter) error {
			report(10, "step 1", map[string]any{"count": 1})
			close(started)
			for i := 2; i <= 50; i++ {
				report(float64(i), "running", map[string]any{"count": i, "stage": "work"})
				time.Sleep(time.Millisecond)
			}
			<-release
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	var runWG sync.WaitGroup
	runWG.Add(1)
	go func() {
		defer runWG.Done()
		_ = sched.RunNow(context.Background(), "progress-race-job")
	}()
	<-started

	// 并发高频调用 List() 并原地读写返回快照的 Data map，在 -race 下必须零竞态且绝不污染调度器内部状态
	var readWG sync.WaitGroup
	for g := 0; g < 6; g++ {
		readWG.Add(1)
		go func(id int) {
			defer readWG.Done()
			for i := 0; i < 60; i++ {
				jobs := sched.List()
				for _, j := range jobs {
					if j.Progress != nil && j.Progress.Data != nil {
						_ = j.Progress.Data["count"]
						j.Progress.Data["mutated_by_caller"] = id
					}
				}
			}
		}(g)
	}
	readWG.Wait()
	close(release)
	runWG.Wait()

	finalProg := sched.GetProgress("progress-race-job")
	if finalProg != nil && finalProg.Data != nil {
		if _, leaked := finalProg.Data["mutated_by_caller"]; leaked {
			t.Fatalf("caller mutation leaked into scheduler internal progress.Data")
		}
	}
}

func TestBatch6_SchedulerPerJobExecutionTimeout(t *testing.T) {
	sched := scheduler.New(scheduler.Options{})
	defer sched.Stop(context.Background())

	if err := sched.Register(scheduler.JobConfig{
		ID:      "hang-job",
		Name:    "超时卡死任务",
		Timeout: 80 * time.Millisecond,
		Fn: func(ctx context.Context, _ scheduler.ProgressReporter) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	res := sched.RunNow(context.Background(), "hang-job")
	elapsed := time.Since(start)
	if res.Status != scheduler.StatusFailed || !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout failure with DeadlineExceeded, got status=%s err=%v", res.Status, res.Err)
	}
	if elapsed > time.Second {
		t.Fatalf("job timeout took too long: %v", elapsed)
	}
}
