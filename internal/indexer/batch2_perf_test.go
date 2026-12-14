package indexer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type countingFilter struct {
	calls atomic.Int32
}

func (f *countingFilter) Evaluate(_ context.Context, _ string, _ *domain.ParsedMedia, _ *domain.TorrentInfo) (*domain.FilterDecision, error) {
	f.calls.Add(1)
	return &domain.FilterDecision{Passed: true, EncodedPriority: 100}, nil
}

type stubSeasonRecognizer struct{}

func (r *stubSeasonRecognizer) Parse(_ context.Context, title, _ string, _ []string, _ bool) (*domain.ParsedMedia, error) {
	s1, s2 := 1, 2
	if title == "Target.Show.S02E01.1080p.mkv" {
		return &domain.ParsedMedia{Title: "Target Show", Type: domain.MediaTypeTV, BeginSeason: &s2}, nil
	}
	if title == "Target.Show.S01E01.1080p.mkv" {
		return &domain.ParsedMedia{Title: "Target Show", Type: domain.MediaTypeTV, BeginSeason: &s1}, nil
	}
	return &domain.ParsedMedia{Title: "Other Show", Type: domain.MediaTypeTV, BeginSeason: &s2}, nil
}

func (r *stubSeasonRecognizer) ParseBatch(ctx context.Context, inputs []domain.RecognizeInput) ([]*domain.ParsedMedia, error) {
	out := make([]*domain.ParsedMedia, len(inputs))
	for i, in := range inputs {
		p, _ := r.Parse(ctx, in.Title, in.Subtitle, nil, false)
		out[i] = p
	}
	return out, nil
}

func TestCachedSearchSiteSingleflightDoesNotPoisonWaiterOnLeaderCancel(t *testing.T) {
	var hits atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			close(started)
		}
		<-release
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><item><title>Shared.Movie.2025.1080p.mkv</title><link>https://s.example.com/1</link><enclosure url="https://s.example.com/1.torrent" length="1073741824"/></item></channel></rss>`))
	}))
	defer srv.Close()

	spiders := NewSpiderRegistry(srv.Client(), nil)
	engine := NewSearchEngine(spiders, nil)
	site := &ResolvedSite{
		Def: SiteDefinition{
			Name:         "SharedSite",
			Domain:       "shared.example.com",
			URL:          srv.URL,
			RSSSearchURL: srv.URL + "/rss?q={keyword}",
			Public:       true,
		},
		Runtime: RuntimeSiteConfig{ID: 7, URL: srv.URL, Timeout: 5},
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)

	var err1, err2 error
	var res2 SpiderResult
	go func() {
		defer wg.Done()
		_, err1 = engine.cachedSearchSite(ctx1, site, "Shared", domain.MediaTypeMovie, "", 0)
	}()

	<-started
	go func() {
		defer wg.Done()
		res2, err2 = engine.cachedSearchSite(context.Background(), site, "Shared", domain.MediaTypeMovie, "", 0)
	}()

	// 给第二个调用者进入 singleflight 等待的时间，随后取消首请求
	time.Sleep(30 * time.Millisecond)
	cancel1()
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	if err1 == nil {
		t.Fatalf("首请求主动取消后应返回 context.Canceled")
	}
	if err2 != nil || len(res2.Torrents) != 1 {
		t.Fatalf("首请求取消绝不能毒化同源并发等待者，实际 err2=%v torrents=%d", err2, len(res2.Torrents))
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("期望 singleflight 仅发起 1 次上游请求，实际 %d 次", got)
	}
}

func TestSearchSingleSiteFiltersRelevanceBeforeL1L3FilterAndReleasesSemBeforeEmit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>
			<item><title>Target.Show.S02E01.1080p.mkv</title><link>https://f.example.com/1</link><enclosure url="https://f.example.com/1.torrent" length="1073741824"/></item>
			<item><title>Target.Show.S01E01.1080p.mkv</title><link>https://f.example.com/2</link><enclosure url="https://f.example.com/2.torrent" length="1073741824"/></item>
			<item><title>Other.Show.S02E01.1080p.mkv</title><link>https://f.example.com/3</link><enclosure url="https://f.example.com/3.torrent" length="1073741824"/></item>
		</channel></rss>`))
	}))
	defer srv.Close()

	spiders := NewSpiderRegistry(srv.Client(), nil)
	engine := NewSearchEngine(spiders, nil)
	flt := &countingFilter{}
	wantSeason := 2
	site := &ResolvedSite{
		Def: SiteDefinition{
			Name:         "FilterSite",
			Domain:       "filter.example.com",
			URL:          srv.URL,
			RSSSearchURL: srv.URL + "/rss?q={keyword}",
			Public:       true,
		},
		Runtime: RuntimeSiteConfig{ID: 9, URL: srv.URL, Timeout: 5},
	}

	items := engine.Search(context.Background(), SearchRequest{
		Keywords:        []string{"Target Show"},
		MediaType:       domain.MediaTypeTV,
		Sites:           []*ResolvedSite{site},
		MaxPagesPerSite: 1,
		RequireSeason:   &wantSeason,
		ExpectedMedia:   &domain.MediaInfo{Title: "Target Show", Type: domain.MediaTypeTV},
		Recognizer:      &stubSeasonRecognizer{},
		Filter:          flt,
	}, nil)

	if len(items) != 1 {
		t.Fatalf("期望仅保留 1 条命中 S02 的结果，实际 %d 条", len(items))
	}
	if got := flt.calls.Load(); got != 1 {
		t.Fatalf("L1-L3 过滤应后置在媒体/季淘汰之后，期望仅调用 1 次，实际 %d 次", got)
	}
}
