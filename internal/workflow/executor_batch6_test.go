package workflow_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/workflow"
)

type blockingTestAction struct {
	started chan struct{}
}

func (a *blockingTestAction) Type() string                { return "BlockingAction" }
func (a *blockingTestAction) Name() string                { return "BlockingAction" }
func (a *blockingTestAction) Description() string         { return "blocks until canceled" }
func (a *blockingTestAction) Contract() workflow.ActionContract { return workflow.ActionContract{} }
func (a *blockingTestAction) DefaultData() map[string]any { return nil }
func (a *blockingTestAction) Execute(ctx context.Context, req workflow.ActionRequest) workflow.ActionResult {
	select {
	case a.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return workflow.ActionResult{Success: false, Context: req.Context, Message: "canceled"}
}

type mutateContextAction struct {
	typeName string
	key      string
}

func (a *mutateContextAction) Type() string                { return a.typeName }
func (a *mutateContextAction) Name() string                { return a.key }
func (a *mutateContextAction) Description() string         { return "mutates snapshot context concurrently" }
func (a *mutateContextAction) Contract() workflow.ActionContract { return workflow.ActionContract{} }
func (a *mutateContextAction) DefaultData() map[string]any { return nil }
func (a *mutateContextAction) Execute(_ context.Context, req workflow.ActionRequest) workflow.ActionResult {
	actCtx := req.Context
	actCtx.EnsurePartitions()
	actCtx.WorkflowContext[a.key] = map[string]any{"nested": a.key}
	if shared, ok := actCtx.WorkflowContext["shared"].(map[string]any); ok {
		shared["mutated_by_"+a.key] = true
	}
	actCtx.FileItems = append(actCtx.FileItems, workflow.FileItem{Name: a.key})
	if len(actCtx.Torrents) > 0 && actCtx.Torrents[0].TorrentInfo != nil {
		actCtx.Torrents[0].TorrentInfo.Title = "mutated-" + a.key
	}
	return workflow.ActionResult{
		Success: true,
		Context: actCtx,
		Outputs: map[string]any{a.key: "ok"},
	}
}

func TestBatch6_ConcurrentReentryDoesNotOverwriteActiveCancelToken(t *testing.T) {
	reg := workflow.NewRegistry()
	started := make(chan struct{}, 1)
	reg.Register(&blockingTestAction{started: started})
	eng := workflow.NewEngine(reg, nil)

	wf := &workflow.Workflow{
		ID:   42,
		Name: "CancelTokenTest",
		Actions: []workflow.Action{
			{ID: "n1", Type: "BlockingAction", Name: "Block"},
		},
	}

	var firstRes workflow.ExecuteResult
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		firstRes = eng.Execute(context.Background(), wf, true, nil)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first workflow execution did not start in time")
	}

	// 重叠重入调用应被 RunLocker 拒绝，且绝不能覆盖或删除第一次运行的 CancelToken
	secondRes := eng.Execute(context.Background(), wf, true, nil)
	if !errors.Is(secondRes.Err, workflow.ErrWorkflowAlreadyRunning) {
		t.Fatalf("expected ErrWorkflowAlreadyRunning, got %+v", secondRes)
	}

	// Stop(42) 必须仍能命中并取消第一次正在运行的实例
	if !eng.Stop(42) {
		t.Fatalf("Stop(42) returned false: overlapping re-entry corrupted active cancel token")
	}
	wg.Wait()
	if !firstRes.Stopped {
		t.Fatalf("expected first workflow run to be stopped after Stop(42), got %+v", firstRes)
	}
}

func TestBatch6_ParallelStructuralContextCloneIsolation(t *testing.T) {
	reg := workflow.NewRegistry()
	reg.Register(&mutateContextAction{typeName: "BranchA", key: "branch_a"})
	reg.Register(&mutateContextAction{typeName: "BranchB", key: "branch_b"})
	reg.Register(&mutateContextAction{typeName: "BranchC", key: "branch_c"})
	eng := workflow.NewEngine(reg, nil)

	initCtx := workflow.NewActionContext()
	initCtx.WorkflowContext["shared"] = map[string]any{"orig": 1}
	initCtx.Torrents = []workflow.TorrentContext{
		{TorrentInfo: &domain.TorrentInfo{Title: "Original.Title"}},
	}

	wf := &workflow.Workflow{
		ID:      77,
		Name:    "ParallelCloneTest",
		Context: initCtx,
		Actions: []workflow.Action{
			{ID: "a", Type: "BranchA", Name: "A"},
			{ID: "b", Type: "BranchB", Name: "B"},
			{ID: "c", Type: "BranchC", Name: "C"},
		},
	}

	var cbMu sync.Mutex
	var cbCalls int
	res := eng.Execute(context.Background(), wf, false, func(_ workflow.Action, cbCtx *workflow.ActionContext, _ *workflow.ExecutionState, completed bool) {
		if !completed || cbCtx == nil {
			return
		}
		cbMu.Lock()
		cbCalls++
		cbMu.Unlock()
		// 回调方原地修改 cbCtx 不得与并发执行的其他分支发生竞态
		cbCtx.WorkflowContext["cb_touch"] = true
	})
	if !res.Success {
		t.Fatalf("parallel workflow failed: %s (%v)", res.ErrMsg, res.Err)
	}
	if cbCalls != 3 {
		t.Fatalf("expected 3 stepCallback invocations, got %d", cbCalls)
	}
}
