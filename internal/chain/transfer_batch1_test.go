package chain

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/keylock"
)

type retrySlotCloudExec struct {
	failTarget string
	failCount  atomic.Int32
	okDone     chan struct{}
}

func (m *retrySlotCloudExec) EnsureCloudDir(_ context.Context, _, _ string) error { return nil }
func (m *retrySlotCloudExec) UploadToCloud(_ context.Context, slug, src, dst string) (*CloudUploadResult, error) {
	return m.UploadToCloudWithOptions(context.Background(), slug, src, dst, CloudUploadOptions{})
}
func (m *retrySlotCloudExec) UploadToCloudWithOptions(_ context.Context, _, src, cloudPath string, opts CloudUploadOptions) (*CloudUploadResult, error) {
	if opts.RapidOnly {
		return &CloudUploadResult{CloudPath: cloudPath, Rapid: false, NeedUpload: true}, nil
	}
	if src == m.failTarget {
		m.failCount.Add(1)
		return nil, errors.New("simulated transient network error")
	}
	if m.okDone != nil {
		select {
		case m.okDone <- struct{}{}:
		default:
		}
	}
	return &CloudUploadResult{
		CloudPath:    cloudPath,
		RemoteFileID: "fid_ok",
		PickCode:     "pc_ok",
		FileSize:     1024,
	}, nil
}
func (m *retrySlotCloudExec) RenameCloudFile(_ context.Context, _, _, _ string) error {
	return nil
}
func (m *retrySlotCloudExec) MoveCloudFile(_ context.Context, _, _, _ string) (*CloudUploadResult, error) {
	return nil, nil
}

func TestAsyncUploadReleasesSlotDuringRetryWaitAndReleasesPathMutexDuringDelay(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	database, err := db.Open(ctx, db.Config{SQLitePath: filepath.Join(tmpDir, "transfer_b1.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 1. 验证 waiting_rapid 休眠期间不长持 PathMutex，且对同路径重复入队具备轻量去重保护
	pm := keylock.NewPathMutex()
	delayPol := domain.DefaultCloud115UploadPolicy()
	delayPol.NonRapidStrategy = domain.NonRapidDelayThenUpload
	delayPol.DelayUploadSeconds = 120
	delayPol.InstantCheckInterval = 60
	delayPol.InstantCheckCount = 1
	delayPol.SmallFileThresholdMB = 1
	delayPol.PreUploadLocalStrm = false

	tcDelay := NewTransferChain(TransferChainDeps{
		PathMutex:    pm,
		Projector:    domain.PathProjector{LocalRoot: filepath.Join(tmpDir, "m"), CloudRoot: "/media", StrmRoot: filepath.Join(tmpDir, "s")},
		CloudExec:    &retrySlotCloudExec{},
		StrmWriter:   &mockStrmWriter{},
		StrmStore:    database,
		HistoryStore: NewDBTransferHistoryStore(database),
		UploadPolicy: &delayPol,
	})
	defer tcDelay.Close()

	relDelay, _ := domain.NewMediaRelPath("TV/DelayShow/Season 01/DelayShow - S01E01.mkv")
	out1, err := tcDelay.Execute(ctx, TransferTask{
		SrcStorage: "local", SrcPath: "/downloads/delay1.mkv", DestStorage: "u115",
		MediaRelPath: relDelay, Mode: TransferModeLocalUpload115, FileSize: 100 * 1024 * 1024, AsyncUpload: true,
	})
	if err != nil || !out1.Queued || out1.QueueState != "waiting_rapid" {
		t.Fatalf("期望进入 waiting_rapid，实际 out=%+v err=%v", out1, err)
	}
	if active := pm.ActiveCount(); active != 0 {
		t.Fatalf("waiting_rapid 期间不应长持 PathMutex，实际 ActiveCount=%d", active)
	}
	// 同路径同源文件再次触发应幂等返回 Queued 而不死锁也不覆盖任务
	outDup, err := tcDelay.Execute(ctx, TransferTask{
		SrcStorage: "local", SrcPath: "/downloads/delay1.mkv", DestStorage: "u115",
		MediaRelPath: relDelay, Mode: TransferModeLocalUpload115, FileSize: 100 * 1024 * 1024, AsyncUpload: true,
	})
	if err != nil || !outDup.Queued {
		t.Fatalf("同路径重复入队应幂等返回 Queued，实际 out=%+v err=%v", outDup, err)
	}
	tcDelay.Close()

	// 2. 验证 MaxUploadTasks=1 时，任务 A 失败进入 30s 重试等待后立即释放上传槽位，任务 B 毫秒级完成不被阻塞
	okDone := make(chan struct{}, 1)
	exec := &retrySlotCloudExec{
		failTarget: "/downloads/bad.mkv",
		okDone:     okDone,
	}
	pol := domain.DefaultCloud115UploadPolicy()
	pol.NonRapidStrategy = domain.NonRapidDirect
	pol.MaxUploadTasks = 1
	pol.UploadRetryCount = 2
	pol.UploadRetryInterval = 30

	tcSlot := NewTransferChain(TransferChainDeps{
		Projector:    domain.PathProjector{LocalRoot: filepath.Join(tmpDir, "m2"), CloudRoot: "/media", StrmRoot: filepath.Join(tmpDir, "s2")},
		CloudExec:    exec,
		StrmWriter:   &mockStrmWriter{},
		StrmStore:    database,
		HistoryStore: NewDBTransferHistoryStore(database),
		UploadPolicy: &pol,
	})
	defer tcSlot.Close()

	relBad, _ := domain.NewMediaRelPath("Movies/Bad (2025)/Bad (2025).mkv")
	relGood, _ := domain.NewMediaRelPath("Movies/Good (2025)/Good (2025).mkv")

	if _, err := tcSlot.Execute(ctx, TransferTask{
		SrcStorage: "local", SrcPath: "/downloads/bad.mkv", DestStorage: "u115",
		MediaRelPath: relBad, Mode: TransferModeLocalUpload115, FileSize: 10 * 1024 * 1024, AsyncUpload: true,
	}); err != nil {
		t.Fatalf("入队坏文件失败: %v", err)
	}
	// 等待 bad 任务完成首轮失败并进入 retryWait
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && exec.failCount.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if exec.failCount.Load() == 0 {
		t.Fatalf("坏文件未执行首次上传尝试")
	}

	// 在坏文件 30s 重试休眠期间，提交好文件必须立即获得唯一的上传槽位并完成
	startGood := time.Now()
	if _, err := tcSlot.Execute(ctx, TransferTask{
		SrcStorage: "local", SrcPath: "/downloads/good.mkv", DestStorage: "u115",
		MediaRelPath: relGood, Mode: TransferModeLocalUpload115, FileSize: 10 * 1024 * 1024, AsyncUpload: true,
	}); err != nil {
		t.Fatalf("入队好文件失败: %v", err)
	}
	select {
	case <-okDone:
		if elapsed := time.Since(startGood); elapsed > 2*time.Second {
			t.Fatalf("好文件被重试休眠的坏文件阻塞了 %v", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("重试等待期间未释放上传并发槽位，导致后续健康上传饿死")
	}

	// 3. 验证 SetUploadPolicy 热更新 DynamicSemaphore 上限生效
	pol.MaxUploadTasks = 3
	tcSlot.SetUploadPolicy(pol)
	if got := tcSlot.uploadSem.Limit(); got != 3 {
		t.Fatalf("期望 DynamicSemaphore 上限热更新为 3，实际 %d", got)
	}
}
