package metadata

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestReviewFix_DoubanCacheDeepCloneClearAndForceRefresh(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":             "1292052",
			"title":          "肖申克的救赎",
			"original_title": "The Shawshank Redemption",
			"subtype":        "movie",
			"year":           "1994",
			"genres":         []string{"剧情", "犯罪"},
			"aka":            []string{"刺激1995", "月黑高飞"},
			"rating":         map[string]any{"value": 9.7},
			"intro":          "v" + string(rune('0'+n)),
		})
	}))
	defer srv.Close()

	client := NewDoubanClient(DoubanConfig{
		RexxarBaseURL: srv.URL,
		WebBaseURL:    srv.URL,
		HTTPClient:    srv.Client(),
	})
	ctx := context.Background()

	first, err := client.GetSubject(ctx, "1292052")
	if err != nil || first == nil {
		t.Fatalf("first GetSubject failed: %v", err)
	}
	// 原地篡改返回的 Extra 与 Genres，不得污染内部缓存
	if first.Extra == nil {
		first.Extra = map[string]any{}
	}
	first.Extra["poison"] = true
	first.Genres[0] = "POISON"

	second, err := client.GetSubject(ctx, "1292052")
	if err != nil || second == nil {
		t.Fatalf("second GetSubject failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected cache hit with 1 upstream request, got %d", hits.Load())
	}
	if _, poisoned := second.Extra["poison"]; poisoned {
		t.Fatal("DoubanClient.GetSubject shared Extra map with cached entry")
	}
	if second.Genres[0] != "剧情" {
		t.Fatalf("DoubanClient.GetSubject shared Genres slice with cached entry: %+v", second.Genres)
	}

	// ForceRefresh=true 必须穿透缓存重新请求
	refreshed, err := client.GetSubjectWithOptions(ctx, "1292052", true)
	if err != nil || refreshed == nil {
		t.Fatalf("ForceRefresh GetSubjectWithOptions failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected ForceRefresh to trigger 2nd upstream call, got %d", hits.Load())
	}

	// ClearCache 必须清空缓存
	client.ClearCache()
	if _, err := client.GetSubject(ctx, "1292052"); err != nil {
		t.Fatalf("post-ClearCache GetSubject failed: %v", err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected ClearCache to evict cache and trigger 3rd upstream call, got %d", hits.Load())
	}
}
