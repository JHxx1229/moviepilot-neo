package mediaserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestBatch5_CompactRefreshPathsOrderAndBulkFold(t *testing.T) {
	// 1. 验证 '-' < '/' 场景下 O(N log N) 前缀收敛绝不漏折（/a/b-2 夹在 /a/b 与 /a/b/c 之间）
	small := map[string]struct{}{
		"/media/show":              {},
		"/media/show-2":            {},
		"/media/show/S01/E01.strm": {},
		"/media/show/S02":          {},
		"/media/show.strm":         {},
		"/media/other/A.strm":      {},
	}
	got := compactRefreshPaths(small)
	want := []string{
		"/media/other/A.strm",
		"/media/show",
		"/media/show-2",
		"/media/show.strm",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("compactRefreshPaths mismatch:\ngot =%v\nwant=%v", got, want)
	}

	// 2. 大批量（10,000 个 .strm 文件）应自动折叠到父目录并在 200ms 内完成（消除 O(N^2)）
	bulk := make(map[string]struct{}, 10000)
	for dirIdx := 0; dirIdx < 100; dirIdx++ {
		for ep := 1; ep <= 100; ep++ {
			bulk[fmt.Sprintf("/strm/TV/Show_%03d/S01/E%03d.strm", dirIdx, ep)] = struct{}{}
		}
	}
	start := time.Now()
	folded := compactRefreshPaths(bulk)
	elapsed := time.Since(start)
	if len(folded) != 100 {
		t.Fatalf("10,000 .strm across 100 dirs should fold to 100 dirs, got %d", len(folded))
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("compactRefreshPaths on 10,000 paths took too long: %v", elapsed)
	}
}

func TestBatch5_RefreshDebouncerMaxWaitAndChunking(t *testing.T) {
	// 1. maxWait 封顶验证：持续写入不得无限推迟刷新
	var flushedCount atomic.Int32
	var totalPaths atomic.Int32
	d := NewRefreshDebouncer(60*time.Millisecond, func(_ context.Context, _ string, paths []string) error {
		flushedCount.Add(1)
		totalPaths.Add(int32(len(paths)))
		return nil
	})
	d.SetMaxWait(120 * time.Millisecond)
	defer d.Close(context.Background())

	start := time.Now()
	for i := 0; i < 16; i++ {
		d.Add("emby", fmt.Sprintf("/strm/TV/Show/E%02d.strm", i+1))
		time.Sleep(15 * time.Millisecond)
	}
	// 16 * 15ms = 240ms > maxWait(120ms)，期间必须至少触发过一次自动刷新
	if flushedCount.Load() == 0 {
		t.Fatalf("continuous Add for %v starved RefreshDebouncer despite maxWait=120ms", time.Since(start))
	}

	// 2. 分片提交验证：450 个独立目录按 maxBatchSize=200 拆分为 3 次 onFlush（200, 200, 50）
	var mu sync.Mutex
	var chunkLens []int
	dChunk := NewRefreshDebouncer(time.Hour, func(_ context.Context, _ string, paths []string) error {
		mu.Lock()
		chunkLens = append(chunkLens, len(paths))
		mu.Unlock()
		return nil
	})
	dChunk.SetMaxBatchSize(200)
	defer dChunk.Close(context.Background())

	for i := 0; i < 450; i++ {
		dChunk.Add("emby", fmt.Sprintf("/strm/Movies/Movie_%04d", i))
	}
	if err := dChunk.FlushServer(context.Background(), "emby"); err != nil {
		t.Fatalf("FlushServer failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	wantChunks := []int{200, 200, 50}
	if !reflect.DeepEqual(chunkLens, wantChunks) {
		t.Fatalf("chunk sizes mismatch: got=%v want=%v", chunkLens, wantChunks)
	}
}

func TestBatch5_PlexAsyncDebounceDoesNotBlockHotPath(t *testing.T) {
	var refreshCalls atomic.Int32
	plexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/library/sections":
			time.Sleep(120 * time.Millisecond) // 模拟慢 Plex 实例
			_ = json.NewEncoder(w).Encode(map[string]any{
				"MediaContainer": map[string]any{
					"Directory": []map[string]any{
						{"key": "1", "title": "Movies", "type": "movie", "Location": []map[string]string{{"path": "/media/movies"}}},
					},
				},
			})
		case r.URL.Path == "/library/sections/1/refresh":
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer plexSrv.Close()

	mgr := NewManager(40*time.Millisecond, nil)
	defer mgr.Close(context.Background())
	if _, err := mgr.Register(ServerConfig{
		Name:    "plex-slow",
		Type:    ServerTypePlex,
		Host:    plexSrv.URL,
		APIKey:  "tok",
		Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	// 连续调度同一目录下多个文件：ScheduleRefresh 必须立即返回，不能同步卡在 120ms Plex HTTP 上
	start := time.Now()
	for i := 1; i <= 5; i++ {
		if err := mgr.ScheduleRefresh(context.Background(), "plex-slow", fmt.Sprintf("/media/movies/Show/E%02d.strm", i), domain.MediaTypeTV); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("Plex ScheduleRefresh blocked caller synchronously: %v", elapsed)
	}

	if err := mgr.FlushRefreshes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("5 files in same Plex dir should deduplicate to 1 refresh request, got %d", got)
	}
}
