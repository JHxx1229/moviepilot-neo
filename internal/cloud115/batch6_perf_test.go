package cloud115

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBatch6_EnsureFolderCachePrefixAndDeleteInvalidation(t *testing.T) {
	var mu sync.Mutex
	foldersByPath := map[string]string{
		"/Movies": "10",
	}
	foldersByID := map[string]string{
		"10": "/Movies",
	}
	nextID := 100
	var listDirCalls atomic.Int32
	var createCalls atomic.Int32
	var getInfoCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/open/folder/get_info":
			getInfoCalls.Add(1)
			_ = r.ParseForm()
			p := r.FormValue("path")
			mu.Lock()
			fid, ok := foldersByPath[p]
			mu.Unlock()
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "code": 0, "data": map[string]any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"code":  0,
				"data": map[string]any{
					"file_id":   fid,
					"file_name": path.Base(p),
					"file_category": "0",
				},
			})
		case "/open/folder/add":
			createCalls.Add(1)
			_ = r.ParseForm()
			pid := r.FormValue("pid")
			name := r.FormValue("file_name")
			mu.Lock()
			parentPath := foldersByID[pid]
			if parentPath == "" {
				parentPath = "/"
			}
			full := path.Join(parentPath, name)
			if existing, exists := foldersByPath[full]; exists {
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"state": false, "code": 20004, "message": "already exists", "data": map[string]any{"file_id": existing}})
				return
			}
			nextID++
			fid := fmt.Sprintf("%d", nextID)
			foldersByPath[full] = fid
			foldersByID[fid] = full
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "code": 0, "data": map[string]any{"file_id": fid}})
		case "/open/ufile/files":
			listDirCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "code": 0, "data": []any{}})
		case "/open/ufile/delete":
			_ = r.ParseForm()
			fid := r.FormValue("file_ids")
			mu.Lock()
			if p, ok := foldersByID[fid]; ok {
				delete(foldersByID, fid)
				delete(foldersByPath, p)
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "code": 0})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli := NewClient(Config{
		StorageSlug: "u115",
		OpenAPIBaseURL: srv.URL,
		APIQPS:      100,
		DownURLQPS:  100,
		OpenAPI: OpenAPICredential{
			AccessToken: "tok",
			RefreshTime: time.Now().Unix(),
			ExpiresIn:   3600,
		},
	})
	defer cli.Close()

	ctx := context.Background()
	// 1. 首次创建多级目录 /Movies/Dune/BDMV/STREAM：命中 /Movies 后直接创建 Dune -> BDMV -> STREAM，0 次 ListDir
	streamDir, err := cli.EnsureFolder(ctx, "/Movies/Dune/BDMV/STREAM")
	if err != nil || streamDir == nil {
		t.Fatalf("EnsureFolder STREAM failed: err=%v dir=%+v", err, streamDir)
	}
	if listDirCalls.Load() != 0 {
		t.Fatalf("expected 0 ListDir calls, got %d", listDirCalls.Load())
	}
	if createCalls.Load() != 3 {
		t.Fatalf("expected 3 CreateFolder calls (Dune/BDMV/STREAM), got %d", createCalls.Load())
	}

	// 2. 再次 EnsureFolder 同路径：直接命中 TTL folderCache，0 次新增网络请求！
	getBefore := getInfoCalls.Load()
	createBefore := createCalls.Load()
	streamDir2, err := cli.EnsureFolder(ctx, "/Movies/Dune/BDMV/STREAM")
	if err != nil || streamDir2 == nil || streamDir2.FileID != streamDir.FileID {
		t.Fatalf("cached EnsureFolder mismatch: err=%v got=%+v want=%+v", err, streamDir2, streamDir)
	}
	if getInfoCalls.Load() != getBefore || createCalls.Load() != createBefore {
		t.Fatalf("second EnsureFolder should hit folderCache with 0 API calls")
	}

	// 3. 创建兄弟目录 /Movies/Dune/BDMV/PLAYLIST：命中已缓存父目录 /Movies/Dune/BDMV，仅新增 1 次 CreateFolder
	playlistDir, err := cli.EnsureFolder(ctx, "/Movies/Dune/BDMV/PLAYLIST")
	if err != nil || playlistDir == nil {
		t.Fatalf("EnsureFolder PLAYLIST failed: %v", err)
	}
	if createCalls.Load() != createBefore+1 {
		t.Fatalf("sibling EnsureFolder should only call CreateFolder once, got delta=%d", createCalls.Load()-createBefore)
	}

	// 4. Delete 父目录 /Movies/Dune/BDMV 后，自身及子目录缓存必须失效
	bdmvCached, ok := cli.getCachedFolder("/Movies/Dune/BDMV")
	if !ok {
		t.Fatal("expected /Movies/Dune/BDMV to be cached before Delete")
	}
	if err := cli.Delete(ctx, *bdmvCached); err != nil {
		t.Fatalf("Delete BDMV failed: %v", err)
	}
	if _, stillCached := cli.getCachedFolder("/Movies/Dune/BDMV"); stillCached {
		t.Fatal("Delete should invalidate /Movies/Dune/BDMV from folderCache")
	}
	if _, stillCached := cli.getCachedFolder("/Movies/Dune/BDMV/STREAM"); stillCached {
		t.Fatal("Delete should invalidate child /Movies/Dune/BDMV/STREAM from folderCache")
	}
}

func TestBatch6_DetachedSingleflightFirstCallerCancelDoesNotPoisonWaiter(t *testing.T) {
	reqStarted := make(chan struct{}, 1)
	var apiHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/open/folder/get_info" {
			apiHits.Add(1)
			select {
			case reqStarted <- struct{}{}:
			default:
			}
			time.Sleep(120 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"code":  0,
				"data": map[string]any{
					"file_id":   "777",
					"file_name": "SharedDir",
					"file_category": "0",
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cli := NewClient(Config{
		StorageSlug: "u115",
		OpenAPIBaseURL: srv.URL,
		APIQPS:      100,
		DownURLQPS:  100,
		OpenAPI: OpenAPICredential{
			AccessToken: "tok",
			RefreshTime: time.Now().Unix(),
			ExpiresIn:   3600,
		},
	})
	defer cli.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	var err1, err2 error
	var item2 *FileItem
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err1 = cli.GetItemStrict(ctx1, "/SharedDir")
	}()

	<-reqStarted
	// Caller 2 加入同一个 singleflight key，然后 Caller 1 立刻取消自己的 ctx
	wg.Add(1)
	go func() {
		defer wg.Done()
		item2, err2 = cli.GetItemStrict(context.Background(), "/SharedDir")
	}()
	time.Sleep(20 * time.Millisecond)
	cancel1()

	wg.Wait()
	if !errors.Is(err1, context.Canceled) {
		t.Fatalf("expected caller 1 to receive context.Canceled, got %v", err1)
	}
	if err2 != nil || item2 == nil || item2.FileID != "777" {
		t.Fatalf("caller 2 should NOT be poisoned by caller 1 cancellation: item=%+v err=%v", item2, err2)
	}
	if apiHits.Load() != 1 {
		t.Fatalf("singleflight should coalesce both callers into 1 upstream API call, got %d", apiHits.Load())
	}
}
