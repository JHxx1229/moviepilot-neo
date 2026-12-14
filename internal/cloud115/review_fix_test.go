package cloud115

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReviewFix_QoSSchedulerConcurrentSnapshotEmitAndClose(t *testing.T) {
	for iter := 0; iter < 15; iter++ {
		sched := NewQoSScheduler("u115", 10, 10, time.Minute, nil, nil)
		sched.SetOnGuardChange(func(_ PersistedGuardSnapshot) {})

		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					sched.RecordChannelRateLimit(context.Background(), "openapi", "429", time.Minute)
				}
			}()
		}
		sched.Close()
		wg.Wait()
	}
}

func TestReviewFix_EnsureFolderRecoversFromStaleFolderCache(t *testing.T) {
	var (
		folderAddCalls atomic.Int32
		getInfoCalls   atomic.Int32
		staleRejected  atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/open/folder/get_info":
			getInfoCalls.Add(1)
			_ = r.ParseForm()
			p := r.FormValue("path")
			if p == "/Media" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"state": true,
					"code":  0,
					"data": map[string]any{
						"file_id":       "cid-media-fresh",
						"file_name":     "Media",
						"file_category": "0",
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "code": 0, "data": map[string]any{}})
		case "/open/folder/add":
			folderAddCalls.Add(1)
			_ = r.ParseForm()
			pid := r.FormValue("pid")
			if pid == "cid-media-stale" {
				staleRejected.Store(true)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"state":   false,
					"code":    20001,
					"message": "parent folder deleted",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"code":  0,
				"data":  map[string]any{"file_id": "cid-sub-new"},
			})
		case "/open/ufile/files":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": false, "code": 20001, "message": "parent gone"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(Config{
		StorageSlug:    "u115",
		OpenAPIBaseURL: srv.URL,
		APIQPS:         100,
		DownURLQPS:     100,
		OpenAPI: OpenAPICredential{
			AccessToken: "tok",
			RefreshTime: time.Now().Unix(),
			ExpiresIn:   3600,
		},
	})
	defer client.Close()

	// 人工注入过期失效的父目录缓存（模拟云端外部删除重建后 CID 变化）
	client.putCachedFolder(&FileItem{
		Storage: "u115",
		FileID:  "cid-media-stale",
		Path:    "/Media",
		Name:    "Media",
		IsDir:   true,
	})

	got, err := client.EnsureFolder(context.Background(), "/Media/NewShow")
	if err != nil {
		t.Fatalf("EnsureFolder should recover from stale folderCache on retry, got err=%v", err)
	}
	if !staleRejected.Load() {
		t.Fatal("expected first attempt to hit stale cached CID and fail before recovery")
	}
	if got == nil || got.FileID != "cid-sub-new" {
		t.Fatalf("unexpected recovered folder: %+v", got)
	}
}
