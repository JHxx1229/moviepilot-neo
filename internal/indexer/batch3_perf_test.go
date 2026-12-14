package indexer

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

func TestPublicRSSAndMikanShortCircuitPageGreaterThanZero(t *testing.T) {
	var hits atomic.Int32
	// 构造返回 100 条（>= PageSize）的 RSS 响应；未修复前 SearchEngine 会连抓 5 页（5 次 HTTP）
	var sb strings.Builder
	sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>`)
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&sb, `<item><title>Frieren S01E%02d 1080p</title><link>https://example.com/t/%d</link><enclosure url="magnet:?xt=urn:btih:%040x" length="1073741824"/></item>`, i+1, i+1, i+1)
	}
	sb.WriteString(`</channel></rss>`)
	rssBody := []byte(sb.String())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write(rssBody)
	}))
	defer srv.Close()

	spiders := NewSpiderRegistry(srv.Client(), nil)
	engine := NewSearchEngine(spiders, nil)

	mikanSite := &ResolvedSite{
		Def:     SiteDefinition{ID: "mikan", Name: "Mikan", Domain: "mikanani.me", URL: srv.URL, Parser: "Mikan", Public: true},
		Runtime: RuntimeSiteConfig{ID: 1, Name: "Mikan", Domain: "mikanani.me", URL: srv.URL, Public: true, IsActive: true, Timeout: 5},
	}
	nyaaSite := &ResolvedSite{
		Def:     SiteDefinition{ID: "nyaa", Name: "Nyaa", Domain: "nyaa.si", URL: srv.URL, RSSSearchURL: srv.URL + "/?page=rss&q={keyword}", Public: true},
		Runtime: RuntimeSiteConfig{ID: 2, Name: "Nyaa", Domain: "nyaa.si", URL: srv.URL, Public: true, IsActive: true, Timeout: 5},
	}

	res := engine.Search(context.Background(), SearchRequest{
		Keywords:        []string{"Frieren"},
		MediaType:       domain.MediaTypeTV,
		Sites:           []*ResolvedSite{mikanSite, nyaaSite},
		MaxPagesPerSite: 5,
		MaxConcurrency:  2,
	}, nil)
	if len(res) < 100 {
		t.Fatalf("应返回至少 100 条结果，实际=%d", len(res))
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("Mikan 与公开 RSS 源不应触发 page>0 重复翻页，期望总计 2 次 HTTP，实际=%d", got)
	}
}

func TestSearchEngineSSEOrderReplaceAndSlimMedia(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>
			<item><title>Frieren S01E01 1080p</title><enclosure url="magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" length="1073741824"/></item>
			<item><title>Frieren S01E02 2160p</title><enclosure url="magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" length="2147483648"/></item>
		</channel></rss>`))
	}))
	defer srv.Close()

	spiders := NewSpiderRegistry(srv.Client(), nil)
	engine := NewSearchEngine(spiders, nil)
	site := &ResolvedSite{
		Def:     SiteDefinition{ID: "nyaa", Name: "Nyaa", Domain: "nyaa.si", URL: srv.URL, RSSSearchURL: srv.URL + "/?q={keyword}", Public: true},
		Runtime: RuntimeSiteConfig{ID: 1, Name: "Nyaa", Domain: "nyaa.si", URL: srv.URL, Public: true, IsActive: true, Timeout: 5},
	}

	heavyMedia := &domain.MediaInfo{
		Title:    "葬送的芙莉莲",
		EnTitle:  "Frieren",
		Year:     "2023",
		Type:     domain.MediaTypeTV,
		TMDBID:   209867,
		Overview: strings.Repeat("超长剧情简介", 200),
		Extra:    map[string]any{"actors": []string{"A", "B"}, "recommendations": []string{"X", "Y"}},
	}

	var (
		appended      []SearchResultItem
		replaceEvent  *SearchSSEEvent
		doneCount     int
	)
	final := engine.Search(context.Background(), SearchRequest{
		Keywords:        []string{"Frieren"},
		MediaType:       domain.MediaTypeTV,
		Sites:           []*ResolvedSite{site},
		ExpectedMedia:   heavyMedia,
		MaxPagesPerSite: 1,
		MaxConcurrency:  1,
		FlushInterval:   5 * time.Millisecond,
	}, func(ev SearchSSEEvent) {
		switch ev.Event {
		case SSEEventAppend:
			appended = append(appended, ev.Items...)
		case SSEEventReplace:
			cp := ev
			replaceEvent = &cp
		case SSEEventDone:
			doneCount++
		}
	})

	if len(final) != 2 || len(appended) != 2 {
		t.Fatalf("期望返回并 append 2 条，实际 final=%d appended=%d", len(final), len(appended))
	}
	if replaceEvent == nil {
		t.Fatalf("缺少 replace 事件")
	}
	if len(replaceEvent.Items) != 0 {
		t.Fatalf("replace 事件不应重复下发全量 Items，实际 len=%d", len(replaceEvent.Items))
	}
	if len(replaceEvent.Order) != 2 {
		t.Fatalf("replace 事件应携带长度为 2 的 Order 索引，实际=%v", replaceEvent.Order)
	}
	if doneCount != 1 {
		t.Fatalf("期望恰好 1 帧 done，实际=%d", doneCount)
	}
	if final[0].Media == nil || final[0].Media.TMDBID != 209867 || final[0].Media.Extra != nil || final[0].Media.Overview != "" {
		t.Fatalf("单条结果上的 MediaInfo 未裁剪冗余大字段: %+v", final[0].Media)
	}
}

func TestBundleRegistryResolveSiteCachesWithoutMutatingSharedDef(t *testing.T) {
	reg, err := NewBundleRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	rs1, ok := reg.ResolveSite("mikanani.me", 1, &RuntimeSiteConfig{
		ID:       1,
		Name:     "MirrorA",
		Domain:   "mikanani.me",
		URL:      "https://mirror-a.example.com/",
		Public:   true,
		IsActive: true,
	})
	if !ok || rs1 == nil {
		t.Fatalf("首次 ResolveSite 失败")
	}
	rs2, ok := reg.ResolveSite("mikanani.me", 1, &RuntimeSiteConfig{
		ID:       2,
		Name:     "MirrorB",
		Domain:   "mikanani.me",
		URL:      "https://mirror-b.example.com/",
		Public:   true,
		IsActive: true,
	})
	if !ok || rs2 == nil {
		t.Fatalf("缓存命中 ResolveSite 失败")
	}
	if rs1.Def.Name != "MirrorA" || rs1.Def.URL != "https://mirror-a.example.com/" {
		t.Fatalf("MirrorA 被污染: %+v", rs1.Def)
	}
	if rs2.Def.Name != "MirrorB" || rs2.Def.URL != "https://mirror-b.example.com/" {
		t.Fatalf("MirrorB 覆盖未生效: %+v", rs2.Def)
	}
}
