package indexer

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"golang.org/x/net/html"
)

func TestBatch5_CSSSelectorCacheShortCircuitAndHasDeferral(t *testing.T) {
	rawHTML := `
	<html><body>
		<table class="other"><tbody>
			<tr><td class="rowfollow"><a href="details.php?id=999">Other</a></td></tr>
		</tbody></table>
		<table class="torrents"><tbody>
			<tr><th>Header</th></tr>
			<tr>
				<td class="rowfollow"><a href="details.php?id=101"><b>Movie One</b></a></td>
				<td class="rowfollow"><img class="pro_free2up" alt="2X Free"/></td>
			</tr>
			<tr>
				<td class="rowfollow"><a href="details.php?id=102"><b>Movie Two</b></a></td>
				<td class="rowfollow"><span class="pro_50pctdown">50%</span></td>
			</tr>
		</tbody></table>
	</body></html>`

	doc, err := html.Parse(strings.NewReader(rawHTML))
	if err != nil {
		t.Fatalf("html.Parse failed: %v", err)
	}

	sel := `table.torrents > tbody > tr:has(td.rowfollow)`
	rows := queryAllCSS(doc, sel)
	if len(rows) != 2 {
		t.Fatalf("expected 2 torrent rows, got %d", len(rows))
	}
	first := queryFirstCSS(doc, sel)
	if first != rows[0] {
		t.Fatalf("queryFirstCSS mismatch with queryAllCSS[0]")
	}
	if !hasCSS(rows[0], `img.pro_free2up`) || hasCSS(rows[1], `img.pro_free2up`) {
		t.Fatalf("hasCSS promo check mismatch")
	}

	// 并发安全验证 CSS 选择器 AST 缓存
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				q := fmt.Sprintf("table.torrents > tbody > tr:has(a[href*='details.php?id=%d'])", 101+(j%2))
				if !hasCSS(doc, q) {
					t.Errorf("concurrent hasCSS failed for %s", q)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestBatch5_ZeroAllocLoginRedirectAndPromoWalk(t *testing.T) {
	if !looksLikeLoginRedirect(`<form ACTION="TakeLogin.php"><input name="username"><input name="password"></form>`) {
		t.Fatalf("expected login redirect to be detected")
	}
	if looksLikeLoginRedirect(`<a href="Torrents.php">Browse</a><form action="takelogin.php"></form>`) {
		t.Fatalf("page containing torrents.php should not be treated as login redirect")
	}
	if looksLikeLoginRedirect(`<div><input NAME="USERNAME"/><input NAME="PASSWORD"/></div>`) != true {
		t.Fatalf("expected case-insensitive username+password form detection")
	}

	// 验证 detectSemanticVolumeFactor 单遍扫描优先匹配 modern torrent-pro-*，再回退 U2 span
	u2Doc, _ := html.Parse(strings.NewReader(`<table><tr><td><table class="torrentname"><tr><td><span class="twoupfree">2X</span></td></tr></table></td></tr></table>`))
	u2Row := queryFirstCSS(u2Doc, "tr")
	dl, ul, ok := detectSemanticVolumeFactor(u2Row)
	if !ok || dl != 0.0 || ul != 2.0 {
		t.Fatalf("U2 semantic promo mismatch: dl=%v ul=%v ok=%v", dl, ul, ok)
	}

	bothDoc, _ := html.Parse(strings.NewReader(`<table><tr><td><table class="torrentname"><tr><td><span class="halfdown">50%</span><span class="torrent-pro-free">FREE</span></td></tr></table></td></tr></table>`))
	bothRow := queryFirstCSS(bothDoc, "tr")
	dl, ul, ok = detectSemanticVolumeFactor(bothRow)
	if !ok || dl != 0.0 || ul != 1.0 {
		t.Fatalf("modern torrent-pro-* should take precedence over U2 span: dl=%v ul=%v ok=%v", dl, ul, ok)
	}

	// 验证 detectFallbackPromoFactors 无需 html.Render 即可准确识别促销因子
	fbDoc, _ := html.Parse(strings.NewReader(`<div class="card"><span class="badge">Free</span><span>2X</span></div>`))
	fbRow := queryFirstCSS(fbDoc, "div.card")
	fbDL, fbUL := detectFallbackPromoFactors(fbRow)
	if fbDL != 0.0 || fbUL != 2.0 {
		t.Fatalf("fallback promo mismatch: dl=%v ul=%v", fbDL, fbUL)
	}

	// 验证 parseModernNexusFallbackRows 缓存多 ID 祖先判定并完整解析多卡片
	var cards strings.Builder
	cards.WriteString(`<div class="list">`)
	for i := 1; i <= 5; i++ {
		cards.WriteString(fmt.Sprintf(
			`<div class="card"><a href="details.php?id=%d" title="Test.Movie.%d.2025.2160p"><b>Test.Movie.%d</b></a><a href="download.php?id=%d">DL</a><span class="badge">Free</span><div>12.5 GB</div><div class="seeders">42</div><a href="https://www.imdb.com/title/tt123456%d/">IMDb</a></div>`,
			1000+i, i, i, 1000+i, i,
		))
	}
	cards.WriteString(`</div>`)
	parsedDoc, _ := html.Parse(strings.NewReader(cards.String()))
	site := &ResolvedSite{
		Def:     SiteDefinition{Name: "Modern", Domain: "modern.test"},
		Runtime: RuntimeSiteConfig{ID: 7, Name: "Modern", URL: "https://modern.test/"},
	}
	items := parseModernNexusFallbackRows(parsedDoc, cards.String(), site, "https://modern.test/")
	if len(items) != 5 {
		t.Fatalf("expected 5 fallback items, got %d", len(items))
	}
	if items[0].DownloadVolumeFactor != 0.0 || items[0].IMDBID != "tt1234561" || items[0].Seeders != 42 {
		t.Fatalf("unexpected fallback item[0]: %+v", items[0])
	}
}
