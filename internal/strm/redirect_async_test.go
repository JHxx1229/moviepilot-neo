package strm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type slowBatchStrmStore struct {
	*MemoryStore
	mu          sync.Mutex
	batchCalls  int
	singleCalls int
	blockSingle time.Duration
	lastDeltas  []domain.StrmPlayOutcomeDelta
}

func (s *slowBatchStrmStore) RecordStrmPlayOutcome(ctx context.Context, strmPath string, ok bool) error {
	s.mu.Lock()
	s.singleCalls++
	d := s.blockSingle
	s.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	return s.MemoryStore.RecordStrmPlayOutcome(ctx, strmPath, ok)
}

func (s *slowBatchStrmStore) RecordStrmPlayOutcomesBatch(ctx context.Context, deltas []domain.StrmPlayOutcomeDelta) error {
	s.mu.Lock()
	s.batchCalls++
	s.lastDeltas = append(s.lastDeltas, deltas...)
	s.mu.Unlock()
	for _, d := range deltas {
		for i := int64(0); i < d.OKDelta; i++ {
			_ = s.MemoryStore.RecordStrmPlayOutcome(ctx, d.StrmPath, true)
		}
		for i := int64(0); i < d.FailDelta; i++ {
			_ = s.MemoryStore.RecordStrmPlayOutcome(ctx, d.StrmPath, false)
		}
	}
	return nil
}

func TestRedirectDoesNotBlockOnPlayMetricSQLiteWriteAndBatchesOnFlush(t *testing.T) {
	baseStore := NewMemoryStore()
	store := &slowBatchStrmStore{
		MemoryStore: baseStore,
		blockSingle: 2 * time.Second,
	}
	tmpDir := t.TempDir()
	proj := domain.PathProjector{
		LocalRoot: filepath.Join(tmpDir, "media"),
		CloudRoot: "/media",
		StrmRoot:  filepath.Join(tmpDir, "strm"),
	}
	writer := NewWriter(WriterConfig{
		Projector:       proj,
		RedirectBaseURL: "http://127.0.0.1:3001/redirect",
		SigningSecret:   "sig_key",
		Store:           store,
	})
	rel, _ := domain.NewMediaRelPath("Movies/FastPlay/FastPlay2025.mkv")
	res, err := writer.WriteAtomic(context.Background(), WriteInput{
		MediaRelPath:  rel,
		StorageSlug:   "u115",
		PickCode:      "pc_fast_play",
		CloudUploaded: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	health := NewPlayHealthMonitor(writer, store, nil, 3)
	redir := NewRedirectHandler(&mockCloudResolver{
		fn: func(_ context.Context, req domain.CloudLinkRequest) (*domain.CloudDirectLink, error) {
			return &domain.CloudDirectLink{URL: "https://cdn.example.com/video.mkv", FromCache: true}, nil
		},
	}, store, health, "sig_key")

	// 连续发 5 次 /redirect 请求，必须毫秒级返回 302（不被 DB 写阻塞），且计数在 Close() 时单批刷盘
	start := time.Now()
	targetURL := res.Content
	for len(targetURL) > 0 && (targetURL[len(targetURL)-1] == '\n' || targetURL[len(targetURL)-1] == '\r') {
		targetURL = targetURL[:len(targetURL)-1]
	}
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, targetURL, nil)
		rr := httptest.NewRecorder()
		redir.ServeHTTP(rr, req)
		if rr.Code != http.StatusFound || rr.Header().Get("Location") != "https://cdn.example.com/video.mkv" {
			t.Fatalf("期望 302 重定向，实际 code=%d loc=%q", rr.Code, rr.Header().Get("Location"))
		}
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("/redirect 不应被播放计数写库阻塞，5 次请求耗时 %v", elapsed)
	}

	if err := health.Close(context.Background()); err != nil {
		t.Fatalf("health.Close 失败: %v", err)
	}
	store.mu.Lock()
	batchCalls := store.batchCalls
	singleCalls := store.singleCalls
	store.mu.Unlock()
	if batchCalls < 1 || singleCalls != 0 {
		t.Fatalf("期望通过批量接口刷盘而非逐次同步写库，batchCalls=%d singleCalls=%d", batchCalls, singleCalls)
	}
	rec, _ := store.GetStrmByPath(context.Background(), res.StrmPath)
	if rec == nil || rec.PlayOKCount != 5 {
		t.Fatalf("期望聚合落盘 play_ok_count=5，实际 %+v", rec)
	}
}
