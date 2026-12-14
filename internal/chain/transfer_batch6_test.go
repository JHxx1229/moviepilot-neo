package chain

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type slowBDMVCloudExec struct {
	delay time.Duration
}

func (s *slowBDMVCloudExec) UploadToCloud(_ context.Context, _, _, cloudPath string) (*CloudUploadResult, error) {
	time.Sleep(s.delay)
	return &CloudUploadResult{Rapid: true, PickCode: "pc1", RemoteFileID: "fid1", CloudPath: cloudPath}, nil
}
func (s *slowBDMVCloudExec) RenameCloudFile(_ context.Context, _, _, _ string) error {
	return nil
}
func (s *slowBDMVCloudExec) MoveCloudFile(_ context.Context, _, _, _ string) (*CloudUploadResult, error) {
	return &CloudUploadResult{}, nil
}
func (s *slowBDMVCloudExec) EnsureCloudFolder(_ context.Context, _, _ string) error {
	return nil
}

func TestBatch6_AsyncBDMVCloud115HandoffDoesNotBlockCaller(t *testing.T) {
	discDir := filepath.Join(t.TempDir(), "Slow.Disc.2025.2160p.BluRay")
	if err := os.MkdirAll(filepath.Join(discDir, "BDMV", "STREAM"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(discDir, "BDMV", "index.bdmv"), []byte("INDX"), 0o644)
	_ = os.WriteFile(filepath.Join(discDir, "BDMV", "STREAM", "00001.m2ts"), []byte("MAIN"), 0o644)

	tc := NewTransferChain(TransferChainDeps{
		CloudExec: &slowBDMVCloudExec{delay: 120 * time.Millisecond},
	})
	rel, err := domain.NewMediaRelPath("Movies/Slow Disc (2025)")
	if err != nil {
		t.Fatal(err)
	}

	doneCh := make(chan *TransferOutcome, 1)
	start := time.Now()
	out, err := tc.Execute(context.Background(), TransferTask{
		SrcStorage:   "local",
		SrcPath:      discDir,
		DestStorage:  "u115",
		StorageSlug:  "u115",
		DestRoot:     "/115_cloud",
		MediaRelPath: rel,
		Mode:         TransferModeLocalUpload115,
		AsyncUpload:  true,
		Media:        &domain.MediaInfo{Type: domain.MediaTypeMovie, Title: "Slow Disc", Year: "2025"},
		OnAsyncComplete: func(_ context.Context, res *TransferOutcome, _ error) {
			doneCh <- res
		},
	})
	elapsed := time.Since(start)
	if err != nil || out == nil || !out.Status || !out.Queued {
		t.Fatalf("expected async BDMV handoff to return Queued=true immediately, got out=%+v err=%v", out, err)
	}
	if elapsed > 80*time.Millisecond {
		t.Fatalf("async BDMV handoff blocked caller synchronously: %v", elapsed)
	}

	select {
	case finalOut := <-doneCh:
		if finalOut == nil || !finalOut.Status || !finalOut.CloudUploaded {
			t.Fatalf("async BDMV upload failed: %+v", finalOut)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async BDMV OnAsyncComplete")
	}
}
