package indexer

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/html"
)

func TestReviewFix_SearchEngineSSEAppendOrderMatchesReplaceOrder(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		siteID := r.URL.Query().Get("site")
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel>`)
		for j := 0; j < 10; j++ {
			fmt.Fprintf(&sb,
				`<item><title>TestMovie.2025.Site%s.Item%02d.1080p.WEB-DL.mkv</title><link>https://%s.example.com/t/%d</link><enclosure url="https://%s.example.com/dl/%d" length="%d"/></item>`,
				siteID, j, siteID, j, siteID, j, (j+1)*(1<<30),
			)
		}
		sb.WriteString(`</channel></rss>`)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer srv.Close()

	sites := make([]*ResolvedSite, 0, 12)
	for i := 0; i < 12; i++ {
		dom := fmt.Sprintf("site-%02d.example.com", i)
		rssURL := fmt.Sprintf("%s/rss?site=%02d&q={keyword}", srv.URL, i)
		sites = append(sites, &ResolvedSite{
			Def: SiteDefinition{
				Domain:       dom,
				Name:         fmt.Sprintf("Site%02d", i),
				URL:          srv.URL,
				RSSSearchURL: rssURL,
				Public:       true,
			},
			Runtime: RuntimeSiteConfig{
				ID:      int64(i + 1),
				Domain:  dom,
				Name:    fmt.Sprintf("Site%02d", i),
				URL:     srv.URL,
				Pri:     i + 1,
				Public:  true,
				Timeout: 5,
			},
		})
	}

	spiders := NewSpiderRegistry(srv.Client(), nil)
	eng := NewSearchEngine(spiders, nil)

	var (
		appended    []SearchResultItem
		replaceOrd  []int
		lastProg    = -1
		progRegress bool
	)
	finalItems := eng.Search(context.Background(), SearchRequest{
		Keywords:       []string{"TestMovie"},
		Sites:          sites,
		MaxConcurrency: 12,
		FlushBatchSize: 3, // 极小批大小高频触发多 worker 并发 append
		FlushInterval:  2 * time.Millisecond,
	}, func(ev SearchSSEEvent) {
		// 模拟有抖动的网络 flush 延迟，放大并发乱序窗口
		time.Sleep(500 * time.Microsecond)
		switch ev.Event {
		case SSEEventAppend:
			appended = append(appended, ev.Items...)
		case SSEEventProgress:
			if ev.Progress < lastProg {
				progRegress = true
			}
			lastProg = ev.Progress
		case SSEEventReplace:
			replaceOrd = append([]int(nil), ev.Order...)
		}
	})

	if progRegress {
		t.Fatalf("SSE progress regressed backwards due to out-of-order emission")
	}
	if len(finalItems) != 120 {
		t.Fatalf("expected 120 items across 12 sites, got %d", len(finalItems))
	}
	if len(appended) != len(finalItems) || len(replaceOrd) != len(finalItems) {
		t.Fatalf("length mismatch: appended=%d order=%d final=%d", len(appended), len(replaceOrd), len(finalItems))
	}
	for i, origIdx := range replaceOrd {
		if origIdx < 0 || origIdx >= len(appended) {
			t.Fatalf("order[%d]=%d out of bounds (len=%d)", i, origIdx, len(appended))
		}
		gotTitle := appended[origIdx].Torrent.Title
		wantTitle := finalItems[i].Torrent.Title
		if gotTitle != wantTitle {
			t.Fatalf("SSE append/replace mismatch at rank %d: appended[%d]=%q != final[%d]=%q", i, origIdx, gotTitle, i, wantTitle)
		}
	}
}

func TestReviewFix_FallbackDownloadHrefSkipsEmptyAnchor(t *testing.T) {
	raw := `<table><tr>
		<td><a href="details.php?id=1001">Example.Movie.2025.1080p.WEB-DL</a></td>
		<td><a class="dl_a">JS-only</a><a href="download.php?id=1001">DL</a></td>
		<td><a href="https://www.imdb.com/title/tt">bad</a><a href="https://www.imdb.com/title/tt1234567/">good</a></td>
	</tr></table>`
	doc, err := html.Parse(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	row := queryFirstCSS(doc, "tr")
	if row == nil {
		t.Fatal("missing tr node")
	}
	href := findFallbackDownloadHref(row, false)
	if href != "download.php?id=1001" {
		t.Fatalf("expected fallback href download.php?id=1001 after skipping empty a.dl_a, got %q", href)
	}
}
