package indexer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestSearchSingleSiteEarlyStopOnWAFTimeoutAndRequestError(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{
			name:   "waf_or_cf_challenge",
			status: http.StatusForbidden,
			body:   "<html><title>Just a moment...</title>Checking your browser before accessing cloudflare</html>",
		},
		{
			name:   "server_502_request_error",
			status: http.StatusBadGateway,
			body:   "bad gateway",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			spiders := NewSpiderRegistry(srv.Client(), nil)
			sentinel := NewSiteHealthSentinel(nil)
			engine := NewSearchEngine(spiders, sentinel)

			site := &ResolvedSite{
				Def: SiteDefinition{
					Name:   "FailSite",
					Domain: "fail.example.com",
					URL:    srv.URL,
					Search: &SearchConfig{
						Paths: []SearchPath{{Path: "torrents.php?search={keyword}"}},
					},
					Torrents: &TorrentsConfig{
						List: ListSelectorConfig{Selector: "table.torrents tr"},
					},
				},
				Runtime: RuntimeSiteConfig{
					ID:      101,
					URL:     srv.URL,
					Timeout: 5,
				},
			}

			_ = engine.Search(context.Background(), SearchRequest{
				Keywords:        []string{"kw1", "kw2", "kw3", "kw4", "kw5"},
				Sites:           []*ResolvedSite{site},
				MaxPagesPerSite: 3,
				MaxConcurrency:  2,
			}, nil)

			if got := hits.Load(); got != 1 {
				t.Fatalf("case %s: 遇到异常应立即中止当前站剩余关键词，期望请求 1 次，实际 %d 次", tc.name, got)
			}
		})
	}
}

func TestSearchEngineSlowSiteDeadlineDoesNotStallFastSite(t *testing.T) {
	var slowHits atomic.Int32
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowHits.Add(1)
		select {
		case <-time.After(3 * time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><item><title>Fast.Movie.2025.1080p.WEB-DL.mkv</title><link>https://fast.example.com/t/1</link><enclosure url="https://fast.example.com/dl/1.torrent" length="1073741824"/></item></channel></rss>`))
	}))
	defer fastSrv.Close()

	spiders := NewSpiderRegistry(nil, nil)
	engine := NewSearchEngine(spiders, nil)

	slowSite := &ResolvedSite{
		Def: SiteDefinition{
			Name:         "SlowSite",
			Domain:       "slow.example.com",
			URL:          slowSrv.URL,
			RSSSearchURL: slowSrv.URL + "/rss?q={keyword}",
			Public:       true,
		},
		Runtime: RuntimeSiteConfig{ID: 1, URL: slowSrv.URL, Timeout: 5},
	}
	fastSite := &ResolvedSite{
		Def: SiteDefinition{
			Name:         "FastSite",
			Domain:       "fast.example.com",
			URL:          fastSrv.URL,
			RSSSearchURL: fastSrv.URL + "/rss?q={keyword}",
			Public:       true,
		},
		Runtime: RuntimeSiteConfig{ID: 2, URL: fastSrv.URL, Timeout: 5},
	}

	start := time.Now()
	items := engine.Search(context.Background(), SearchRequest{
		Keywords:        []string{"Movie", "Alias1", "Alias2"},
		MediaType:       domain.MediaTypeMovie,
		Sites:           []*ResolvedSite{slowSite, fastSite},
		MaxPagesPerSite: 1,
		MaxConcurrency:  2,
		SiteTimeout:     180 * time.Millisecond,
		TotalTimeout:    600 * time.Millisecond,
	}, nil)
	elapsed := time.Since(start)

	if elapsed > 1200*time.Millisecond {
		t.Fatalf("慢站应受 SiteTimeout/TotalTimeout 约束而不拖死整次搜索，实际耗时 %v", elapsed)
	}
	if len(items) != 1 {
		t.Fatalf("快站结果应正常保留返回，期望 1 条，实际 %d 条", len(items))
	}
	if got := slowHits.Load(); got != 1 {
		t.Fatalf("超时慢站应立即早停剩余关键词，期望 1 次请求，实际 %d 次", got)
	}
}
