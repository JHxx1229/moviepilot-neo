package metadata

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestTMDBSearchWithLangCachesAndClears(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"page":1,"results":[{"id":209867,"name":"葬送的芙莉莲","first_air_date":"2023-09-29"}]}`))
	}))
	defer srv.Close()

	cli := NewTMDBClient(TMDBConfig{
		APIKeyOrToken: "0123456789abcdef0123456789abcdef",
		BaseURL:       srv.URL,
		HTTPClient:    srv.Client(),
	})

	ctx := context.Background()
	res1, err := cli.SearchWithLang(ctx, "Frieren", domain.MediaTypeTV, "2023", 1, "zh-CN")
	if err != nil || len(res1) != 1 {
		t.Fatalf("首次 SearchWithLang 失败: res=%+v err=%v", res1, err)
	}
	res2, err := cli.SearchWithLang(ctx, "frieren", domain.MediaTypeTV, "2023", 1, "ZH-CN")
	if err != nil || len(res2) != 1 {
		t.Fatalf("第二次 SearchWithLang 失败: res=%+v err=%v", res2, err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("相同关键词 SearchWithLang 应命中缓存仅请求 1 次，实际=%d", got)
	}

	cli.ClearCache()
	_, err = cli.SearchWithLang(ctx, "Frieren", domain.MediaTypeTV, "2023", 1, "zh-CN")
	if err != nil {
		t.Fatalf("ClearCache 后 SearchWithLang 失败: %v", err)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("ClearCache 后应重新请求达到 2 次，实际=%d", got)
	}
}

func TestDoubanSearchCapsEnrichmentAndSharesSubjectCache(t *testing.T) {
	var searchHits, subjectHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/search") {
			searchHits.Add(1)
			var items []string
			for i := 1; i <= 12; i++ {
				items = append(items, fmt.Sprintf(`{"target_type":"movie","target":{"id":"%d","title":"片%d","year":"2024","rating":{"value":8.5}}}`, 1000+i, i))
			}
			_, _ = w.Write([]byte(`{"subjects":{"items":[` + strings.Join(items, ",") + `]}}`))
			return
		}
		if strings.Contains(r.URL.Path, "/subject/") {
			subjectHits.Add(1)
			id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"id":"%s","title":"详片%s","subtype":"movie","year":"2024","imdb":"tt1234567"}`, id, id)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cli := NewDoubanClient(DoubanConfig{
		RexxarBaseURL: srv.URL + "/rexxar",
		WebBaseURL:    srv.URL,
		HTTPClient:    srv.Client(),
	})

	ctx := context.Background()
	items, err := cli.Search(ctx, "测试片", 12)
	if err != nil || len(items) != 12 {
		t.Fatalf("DoubanClient.Search 失败: len=%d err=%v", len(items), err)
	}
	if got := subjectHits.Load(); got != doubanSearchEnrichCap {
		t.Fatalf("DoubanClient.Search 详情补全应限幅为 %d 次，实际=%d", doubanSearchEnrichCap, got)
	}

	// Aggregator 紧接着拉取前 5 命中之一的详情时，必须 0-HTTP 命中 subjectCache
	info, err := cli.GetSubject(ctx, "1001")
	if err != nil || info == nil || info.IMDBID != "tt1234567" {
		t.Fatalf("GetSubject 缓存命中异常: info=%+v err=%v", info, err)
	}
	if got := subjectHits.Load(); got != doubanSearchEnrichCap {
		t.Fatalf("GetSubject 应复用 Search 阶段写入的缓存，实际 subjectHits=%d", got)
	}

	// 同关键词二次 Search 直接命中 searchCache
	if _, err := cli.Search(ctx, "测试片", 12); err != nil {
		t.Fatalf("二次 Search 失败: %v", err)
	}
	if got := searchHits.Load(); got != 1 {
		t.Fatalf("二次 Search 应命中 searchCache，实际 searchHits=%d", got)
	}
}

func TestTVDBClientIsConfiguredDoesNotBlockDuringSlowLogin(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"token":"jwt-test-token"}}`))
	}))
	defer srv.Close()

	cli := NewTVDBClient(TVDBConfig{
		APIKey:     "test-api-key",
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})

	loginDone := make(chan error, 1)
	go func() {
		_, err := cli.ensureToken(context.Background(), true)
		loginDone <- err
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("TVDB 登录请求未发出")
	}

	checkStart := time.Now()
	if !cli.IsConfigured() {
		t.Fatalf("IsConfigured 应返回 true")
	}
	if elapsed := time.Since(checkStart); elapsed > 100*time.Millisecond {
		t.Fatalf("TVDBClient.IsConfigured 在慢登录期间被阻塞了 %v", elapsed)
	}

	close(release)
	if err := <-loginDone; err != nil {
		t.Fatalf("ensureToken 失败: %v", err)
	}
}
