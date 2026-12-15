package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

type fakeHost struct {
	mu          sync.Mutex
	kv          map[string][]byte
	savedCfg    map[string]any
	doubanResp  map[string]*pluginsdk.DoubanMetadataResponse
	tmdbMatch   map[string]*pluginsdk.TMDBMetadataResponse
	tmdbDetails map[int]*pluginsdk.TMDBMetadataResponse
	recognize   map[string]*pluginsdk.MediaRecognizeResponse
	mediaExists map[int]*pluginsdk.MediaExistsResponse
	existingSub map[string]bool
	addedSubs   []pluginsdk.AddSubscribeRequest
	doubanCalls int
	rssViaProxy int
}

func newFakeHost() *fakeHost {
	return &fakeHost{
		kv:          map[string][]byte{},
		doubanResp:  map[string]*pluginsdk.DoubanMetadataResponse{},
		tmdbMatch:   map[string]*pluginsdk.TMDBMetadataResponse{},
		tmdbDetails: map[int]*pluginsdk.TMDBMetadataResponse{},
		recognize:   map[string]*pluginsdk.MediaRecognizeResponse{},
		mediaExists: map[int]*pluginsdk.MediaExistsResponse{},
		existingSub: map[string]bool{},
	}
}

func (f *fakeHost) KVGet(_ context.Context, key string, dst any) (bool, error) {
	f.mu.Lock()
	raw, ok := f.kv[key]
	f.mu.Unlock()
	if !ok {
		return false, nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, err
	}
	return true, nil
}

func (f *fakeHost) KVSet(_ context.Context, key string, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.kv[key] = b
	f.mu.Unlock()
	return nil
}

func (f *fakeHost) ConfigSave(_ context.Context, cfg map[string]any) error {
	f.mu.Lock()
	f.savedCfg = cfg
	f.mu.Unlock()
	return nil
}

func (f *fakeHost) RecognizeMedia(_ context.Context, req pluginsdk.MediaRecognizeRequest) (*pluginsdk.MediaRecognizeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.recognize[req.Title]; ok {
		cp := *r
		return &cp, nil
	}
	return &pluginsdk.MediaRecognizeResponse{Title: req.Title, Year: req.Year, Type: req.MediaType}, nil
}

func (f *fakeHost) GetTMDBMetadata(_ context.Context, _ string, tmdbID int, _ string) (*pluginsdk.TMDBMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.tmdbDetails[tmdbID]; ok {
		cp := *r
		return &cp, nil
	}
	return nil, nil
}

func (f *fakeHost) GetDoubanMetadata(_ context.Context, doubanID string, _ string) (*pluginsdk.DoubanMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.doubanCalls++
	if r, ok := f.doubanResp[doubanID]; ok {
		cp := *r
		return &cp, nil
	}
	return nil, nil
}

func (f *fakeHost) MatchTMDBMetadata(_ context.Context, req pluginsdk.TMDBMatchRequest) (*pluginsdk.TMDBMetadataResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.tmdbMatch[req.Name]; ok {
		cp := *r
		return &cp, nil
	}
	return nil, nil
}

func (f *fakeHost) FetchRSSFeed(ctx context.Context, req pluginsdk.RSSFetchRequest) (*pluginsdk.RSSFetchResponse, error) {
	f.mu.Lock()
	f.rssViaProxy++
	f.mu.Unlock()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, req.URL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var buf []byte
	buf, err = readAllLimit(resp.Body, 4<<20)
	if err != nil {
		return nil, err
	}
	return &pluginsdk.RSSFetchResponse{StatusCode: resp.StatusCode, Body: string(buf)}, nil
}

func readAllLimit(r interface{ Read([]byte) (int, error) }, n int64) ([]byte, error) {
	out := make([]byte, 0, 1024)
	tmp := make([]byte, 1024)
	for int64(len(out)) < n {
		k, err := r.Read(tmp)
		if k > 0 {
			out = append(out, tmp[:k]...)
		}
		if err != nil {
			if err.Error() == "EOF" {
				return out, nil
			}
			return out, err
		}
	}
	return out, nil
}

func (f *fakeHost) CheckMediaExists(_ context.Context, req pluginsdk.MediaExistsRequest) (*pluginsdk.MediaExistsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r, ok := f.mediaExists[req.TMDBID]; ok {
		return r, nil
	}
	return &pluginsdk.MediaExistsResponse{SeasonEpisodes: map[int][]int{}}, nil
}

func (f *fakeHost) UserHasSubscribe(_ context.Context, req pluginsdk.SubscribeExistsRequest) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if req.TMDBID != nil && *req.TMDBID > 0 {
		key := subKey(*req.TMDBID, req.Season)
		if f.existingSub[key] {
			return true, nil
		}
	}
	return false, nil
}

func subKey(tmdb int, season *int) string {
	s := 0
	if season != nil {
		s = *season
	}
	return string(rune('0'+s)) + ":" + anyToString(tmdb)
}

func (f *fakeHost) AddSubscribe(_ context.Context, req pluginsdk.AddSubscribeRequest) (*pluginsdk.AddSubscribeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.addedSubs = append(f.addedSubs, req)
	if req.TMDBID != nil {
		f.existingSub[subKey(*req.TMDBID, req.Season)] = true
	}
	return &pluginsdk.AddSubscribeResponse{Success: true, SubscribeID: int64(len(f.addedSubs))}, nil
}

func TestManifestValidation(t *testing.T) {
	m, err := pluginsdk.LoadManifestFile(filepath.Join(".", "manifest.yaml"))
	if err != nil {
		t.Fatalf("manifest.yaml 校验失败: %v", err)
	}
	if m.ID != pluginID {
		t.Fatalf("manifest.ID 期望 %s，实际 %s", pluginID, m.ID)
	}
	if m.Binary != "doubanrankplus" {
		t.Fatalf("manifest.Binary 异常: %s", m.Binary)
	}
}

func TestParseFeedLine(t *testing.T) {
	cases := []struct {
		raw       string
		wantURL   string
		wantType  string
		wantMovie string
		wantTV    string
		wantAnime string
	}{
		{
			raw:     "https://rsshub.app/douban/movie/ustop",
			wantURL: "https://rsshub.app/douban/movie/ustop",
		},
		{
			raw:       "https://rsshub.app/douban/movie/ustop;/dl/all",
			wantURL:   "https://rsshub.app/douban/movie/ustop",
			wantMovie: "/dl/all",
			wantTV:    "/dl/all",
			wantAnime: "/dl/all",
		},
		{
			raw:       "https://rsshub.app/douban/doulist/44852852;/dl/movies#/dl/tv#/dl/anime;@movies@",
			wantURL:   "https://rsshub.app/douban/doulist/44852852",
			wantType:  "movies",
			wantMovie: "/dl/movies",
			wantTV:    "/dl/tv",
			wantAnime: "/dl/anime",
		},
		{
			raw:      "https://rsshub.app/douban/doulist/44852852;;@tv@",
			wantURL:  "https://rsshub.app/douban/doulist/44852852",
			wantType: "tv",
		},
	}

	for _, tc := range cases {
		got := ParseFeedLine(tc.raw)
		if got.URL != tc.wantURL || got.SubscriptionType != tc.wantType {
			t.Fatalf("ParseFeedLine(%q) = %+v, want url=%q type=%q", tc.raw, got, tc.wantURL, tc.wantType)
		}
		if tc.wantMovie != "" {
			if got.SavePaths == nil || got.SavePaths.Movie != tc.wantMovie || got.SavePaths.TV != tc.wantTV || got.SavePaths.Anime != tc.wantAnime {
				t.Fatalf("ParseFeedLine(%q) savePaths=%+v, want (%q,%q,%q)", tc.raw, got.SavePaths, tc.wantMovie, tc.wantTV, tc.wantAnime)
			}
		}
	}
}

func TestParseRSSXML(t *testing.T) {
	xmlData := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Douban</title>
  <item>
    <title>沙丘2</title>
    <link>https://movie.douban.com/subject/35295960/</link>
    <description><![CDATA[<img src="https://img/2099.jpg"/><br/>评价数: 19982023<br/>上映日期: 2024-03-08]]></description>
  </item>
  <item>
    <title>葬送的芙莉莲</title>
    <link>https://movie.douban.com/subject/36087495/</link>
    <year>2023</year>
    <type>tv</type>
  </item>
</channel></rss>`

	items, err := ParseRSSXML([]byte(xmlData))
	if err != nil {
		t.Fatalf("ParseRSSXML 失败: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("期望 2 条，实际 %d", len(items))
	}
	if items[0].Title != "沙丘2" || items[0].DoubanID != "35295960" || items[0].Year != "2024" {
		t.Fatalf("条目 0 解析异常: %+v", items[0])
	}
	if items[1].Title != "葬送的芙莉莲" || items[1].DoubanID != "36087495" || items[1].Year != "2023" || items[1].MType != "tv" {
		t.Fatalf("条目 1 解析异常: %+v", items[1])
	}
}

func TestRunRefresh_EndToEndFiltersSeasonsAndDedup(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Bench</title>
  <item><title>高分新电影</title><link>https://movie.douban.com/subject/1001/</link><year>2024</year><type>movie</type></item>
  <item><title>低分电影</title><link>https://movie.douban.com/subject/1002/</link><year>2024</year><type>movie</type></item>
  <item><title>老电影</title><link>https://movie.douban.com/subject/1003/</link><year>1999</year><type>movie</type></item>
  <item><title>库已有电影</title><link>https://movie.douban.com/subject/1004/</link><year>2024</year><type>movie</type></item>
  <item><title>订阅已有电影</title><link>https://movie.douban.com/subject/1005/</link><year>2024</year><type>movie</type></item>
  <item><title>神作番剧</title><link>https://movie.douban.com/subject/1006/</link><year>2024</year><type>tv</type></item>
  <item><title>神秘未识别片</title><link>https://movie.douban.com/subject/1007/</link><year>2024</year></item>
</channel></rss>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	host := newFakeHost()
	host.doubanResp["1001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1001", Title: "高分新电影", Year: "2024", MediaType: "movie"}
	host.doubanResp["1002"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1002", Title: "低分电影", Year: "2024", MediaType: "movie"}
	host.doubanResp["1003"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1003", Title: "老电影", Year: "1999", MediaType: "movie"}
	host.doubanResp["1004"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1004", Title: "库已有电影", Year: "2024", MediaType: "movie"}
	host.doubanResp["1005"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1005", Title: "订阅已有电影", Year: "2024", MediaType: "movie"}
	host.doubanResp["1006"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1006", Title: "神作番剧", Year: "2024", MediaType: "tv"}
	host.doubanResp["1007"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "1007", Title: "神秘未识别片", Year: "2024", MediaType: "movie"}

	host.tmdbMatch["高分新电影"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 5001, MediaType: "movie", Title: "高分新电影", Year: "2024", VoteAverage: 8.6, PosterPath: "/m1.jpg"}
	host.tmdbMatch["低分电影"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 5002, MediaType: "movie", Title: "低分电影", Year: "2024", VoteAverage: 5.2, PosterPath: "/m2.jpg"}
	host.tmdbMatch["老电影"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 5003, MediaType: "movie", Title: "老电影", Year: "1999", VoteAverage: 9.0, PosterPath: "/m3.jpg"}
	host.tmdbMatch["库已有电影"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 5004, MediaType: "movie", Title: "库已有电影", Year: "2024", VoteAverage: 8.5}
	host.tmdbMatch["订阅已有电影"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 5005, MediaType: "movie", Title: "订阅已有电影", Year: "2024", VoteAverage: 8.5}
	host.tmdbMatch["神作番剧"] = &pluginsdk.TMDBMetadataResponse{
		TMDBID: 5006, MediaType: "tv", Title: "神作番剧", Year: "2024", VoteAverage: 9.1,
		GenreIDs: []int{16}, Genres: []string{"动画"}, NumberOfSeasons: 2,
		Seasons: []map[string]any{
			{"season_number": 1, "episode_count": 2},
			{"season_number": 2, "episode_count": 2},
		},
	}

	host.mediaExists[5004] = &pluginsdk.MediaExistsResponse{MovieExists: true}
	// 番剧第 1 季完整在库（2/2 集），第 2 季缺失（仅 1/2 集）-> 仅订阅第 2 季，且走动漫自定义路径
	host.mediaExists[5006] = &pluginsdk.MediaExistsResponse{SeasonEpisodes: map[int][]int{1: {1, 2}, 2: {1}}}
	host.existingSub[subKey(5005, nil)] = true

	p := NewPlugin()
	p.host = host
	p.sleepFunc = func(_ context.Context, _, _ int) error { return nil }
	p.nowFunc = func() time.Time { return time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC) }
	p.cfg = DefaultConfig()
	p.cfg.Enabled = true
	p.cfg.Proxy = true
	p.cfg.Vote = 7.5
	p.cfg.ReleaseYear = 2020
	p.cfg.IsSeasonsAll = true
	p.cfg.RSSAddrs = srv.URL + ";/dl/movies#/dl/tv#/dl/anime"

	res := p.RunRefresh(context.Background(), false)
	if !res.Success {
		t.Fatalf("RunRefresh 失败: %+v", res)
	}
	if res.Added != 2 || res.RatingFiltered != 1 || res.YearFiltered != 1 || res.MediaExists != 1 || res.SubExists != 1 || res.Unrecognized != 1 {
		t.Fatalf("统计不符预期: %+v", res)
	}
	if host.rssViaProxy != 1 {
		t.Fatalf("proxy=true 时应通过宿主 FetchRSSFeed 抓取，实际=%d", host.rssViaProxy)
	}
	if len(host.addedSubs) != 2 {
		t.Fatalf("应新增 2 条订阅（电影1 + 番剧第2季），实际=%d: %+v", len(host.addedSubs), host.addedSubs)
	}
	if host.addedSubs[0].SavePath != "/dl/movies" || host.addedSubs[0].Poster != "https://image.tmdb.org/t/p/w500/m1.jpg" {
		t.Fatalf("电影订阅路径或海报不符: %+v", host.addedSubs[0])
	}
	if host.addedSubs[1].Season == nil || *host.addedSubs[1].Season != 2 || host.addedSubs[1].SavePath != "/dl/anime" {
		t.Fatalf("番剧应仅订阅缺失第2季并走动漫路径 /dl/anime，实际=%+v", host.addedSubs[1])
	}

	// 二次刷新应全部命中历史去重
	res2 := p.RunRefresh(context.Background(), false)
	if res2.SkippedDuplicate != 7 || res2.Added != 0 {
		t.Fatalf("二次刷新应全部去重跳过 7 条，实际=%+v", res2)
	}

	// 清理未识别历史后应仅剩 6 条
	delResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/history",
		Method: http.MethodDelete,
		Query:  map[string]string{"mode": "unrecognized"},
	})
	if delResp == nil || delResp.StatusCode != http.StatusOK {
		t.Fatalf("清理未识别历史失败: %+v", delResp)
	}
	histAfter, _ := p.loadHistory(context.Background())
	if len(histAfter) != 6 {
		t.Fatalf("清理未识别后应剩 6 条，实际 %d", len(histAfter))
	}
}

func TestRunRefresh_DoubanRateLimitFallbackAndEarlyExit(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item><title>限流测试片A</title><link>https://movie.douban.com/subject/2001/</link><year>2025</year><type>movie</type></item>
  <item><title>限流测试片B</title><link>https://movie.douban.com/subject/2002/</link><year>2025</year><type>movie</type></item>
</channel></rss>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	// 1. 降级模式：第 1 条触发豆瓣限流后进入 70 分钟冷却，第 1 条和第 2 条均改走 RecognizeMedia 且第 2 条不再敲豆瓣
	host := newFakeHost()
	host.doubanResp["2001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "2001", RateLimited: true, Error: "subject_ip_rate_limit"}
	host.recognize["限流测试片A"] = &pluginsdk.MediaRecognizeResponse{Title: "限流测试片A", Year: "2025", Type: "电影", TMDBID: 6001, VoteAverage: 8.2, Poster: "/a.jpg"}
	host.recognize["限流测试片B"] = &pluginsdk.MediaRecognizeResponse{Title: "限流测试片B", Year: "2025", Type: "电影", TMDBID: 6002, VoteAverage: 8.3, Poster: "/b.jpg"}

	p := NewPlugin()
	p.host = host
	p.sleepFunc = func(_ context.Context, _, _ int) error { return nil }
	p.cfg = DefaultConfig()
	p.cfg.Enabled = true
	p.cfg.IsExitIPRateLimit = false
	p.cfg.RSSAddrs = srv.URL

	res := p.RunRefresh(context.Background(), false)
	if res.RateLimitHits != 1 || res.Added != 2 || host.doubanCalls != 1 {
		t.Fatalf("限流降级行为不符预期: res=%+v doubanCalls=%d", res, host.doubanCalls)
	}

	// 2. 限流即停模式：第 1 条限流后立即中止，不再处理第 2 条
	host2 := newFakeHost()
	host2.doubanResp["2001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "2001", RateLimited: true}
	p2 := NewPlugin()
	p2.host = host2
	p2.sleepFunc = func(_ context.Context, _, _ int) error { return nil }
	p2.cfg = DefaultConfig()
	p2.cfg.Enabled = true
	p2.cfg.IsExitIPRateLimit = true
	p2.cfg.RSSAddrs = srv.URL

	res2 := p2.RunRefresh(context.Background(), false)
	if res2.RateLimitHits != 1 || res2.ItemsScanned != 1 || res2.Added != 0 {
		t.Fatalf("限流即停行为不符预期: %+v", res2)
	}
}

func TestMigrateFromOldMP(t *testing.T) {
	oldMP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("migrate_api_token") != "legacy-tok-999" {
			_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "message": "API密钥错误"})
			return
		}
		switch r.URL.Path {
		case "/api/v1/plugin/DoubanRankPlus/migrate-config":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"enabled":               true,
				"cron":                  "0 9 * * *",
				"vote":                  8.0,
				"ranks":                 []string{"movie-weekly", "tv-hot"},
				"rss_addrs":             "https://example.com/rss;/movies",
				"_is_only_movies":       true, // 原 Python 版历史拼写兼容
				"release_year":          "2022",
				"sleep_time":            "2,5",
				"is_seasons_all":        false,
				"is_exit_ip_rate_limit": true,
			})
		case "/api/v1/plugin/DoubanRankPlus/migrate-history":
			_ = json.NewEncoder(w).Encode([]HistoryRecord{
				{
					Title:    "旧MP电影",
					Type:     "电影",
					Year:     "2023",
					TMDBID:   "777",
					DoubanID: "888",
					Unique:   "doubanrankplus_旧MP电影_2023_(DB:888)",
					Time:     "12-01 10:00",
					TimeFull: "2026-12-01 10:00:00",
					Vote:     8.8,
					Status:   StatusSubscriptionAdded,
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer oldMP.Close()

	host := newFakeHost()
	p := NewPlugin()
	p.host = host
	res := p.MigrateFromOldMP(context.Background(), oldMP.URL, "legacy-tok-999")
	if !res.Success || !res.ConfigMigrated || res.HistoryCount != 1 {
		t.Fatalf("迁移失败: %+v", res)
	}
	cfg := p.getConfig()
	if !cfg.Enabled || cfg.Cron != "0 9 * * *" || cfg.Vote != 8.0 || !cfg.IsOnlyMovies || cfg.ReleaseYear != 2022 || len(cfg.Ranks) != 2 {
		t.Fatalf("迁移后配置异常: %+v", cfg)
	}
	hist, err := p.loadHistory(context.Background())
	if err != nil || len(hist) != 1 || hist[0].Title != "旧MP电影" {
		t.Fatalf("迁移后历史异常: hist=%+v err=%v", hist, err)
	}

	// 验证 UISchema 生成正常且 Dry-Run 按钮携带 async: true
	schema, err := p.UISchema(context.Background())
	if err != nil || schema == nil || schema.PluginID != pluginID {
		t.Fatalf("UISchema 异常: schema=%+v err=%v", schema, err)
	}
	if len(schema.HeaderActions) < 2 || schema.HeaderActions[1].Payload["async"] != true {
		t.Fatalf("UISchema Dry-Run 按钮应携带 async=true，实际=%+v", schema.HeaderActions)
	}
}

func TestParseRSSXML_HTMLEntitiesAndGBKCharset(t *testing.T) {
	// 1. 包含 &nbsp; HTML 命名实体的非严格 RSS XML（标准 xml.Unmarshal 会报错）
	htmlEntityRSS := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item>
    <title>沙丘&nbsp;2</title>
    <link>https://movie.douban.com/subject/35295960/</link>
    <description>评价数: 19982023&lt;br/&gt;年份: 2024&nbsp;科幻</description>
  </item>
</channel></rss>`
	items, err := ParseRSSXML([]byte(htmlEntityRSS))
	if err != nil {
		t.Fatalf("含 &nbsp; 实体的 RSS 解析失败: %v", err)
	}
	if len(items) != 1 || items[0].DoubanID != "35295960" || items[0].Year != "2024" {
		t.Fatalf("HTML 实体 RSS 解析结果异常: %+v", items)
	}

	// 2. GBK 声明的中文 RSS XML（"沙丘" 在 GBK 中为 0xC9 0xB3 0xC7 0xF0）
	gbkBytes := append([]byte(`<?xml version="1.0" encoding="GBK"?><rss version="2.0"><channel><item><title>`), 0xC9, 0xB3, 0xC7, 0xF0)
	gbkBytes = append(gbkBytes, []byte(`</title><link>https://movie.douban.com/subject/3000001/</link><year>2024</year></item></channel></rss>`)...)
	gbkItems, err := ParseRSSXML(gbkBytes)
	if err != nil {
		t.Fatalf("GBK 编码 RSS 解析失败: %v", err)
	}
	if len(gbkItems) != 1 || gbkItems[0].Title != "沙丘" || gbkItems[0].DoubanID != "3000001" {
		t.Fatalf("GBK RSS 解析结果异常: %+v", gbkItems)
	}
}

func TestHistoryOrderMergeAndCapPreservesNewest(t *testing.T) {
	existing := []HistoryRecord{
		{Unique: "u-tie", Title: "本地优先", TimeFull: "2026-12-10 10:00:00", Poster: "/assets/no-image-legacy.png"},
		{Unique: "u-old-local", Title: "本地较旧", TimeFull: "2026-12-01 10:00:00"},
		{Unique: "u-new-local", Title: "本地较新", TimeFull: "2026-12-12 10:00:00"},
	}
	incoming := []HistoryRecord{
		{Unique: "u-tie", Title: "远端同时间", TimeFull: "2026-12-10 10:00:00"},
		{Unique: "u-old-local", Title: "远端更新版", TimeFull: "2026-12-14 10:00:00", Poster: "/new.jpg"},
		{Unique: "u-new-local", Title: "远端过时版", TimeFull: "2026-12-02 10:00:00"},
	}
	merged := mergeHistoryRecords(existing, incoming)
	if len(merged) != 3 {
		t.Fatalf("合并去重后应为 3 条，实际 %d", len(merged))
	}
	// 应按 TimeFull 降序排列
	if merged[0].Unique != "u-old-local" || merged[0].Title != "远端更新版" || merged[0].Poster != "https://image.tmdb.org/t/p/w500/new.jpg" {
		t.Fatalf("最新记录应排首位且由更新的 incoming 覆盖: %+v", merged[0])
	}
	if merged[1].Unique != "u-new-local" || merged[1].Title != "本地较新" {
		t.Fatalf("较旧的 incoming 不应覆盖较新的 existing: %+v", merged[1])
	}
	if merged[2].Unique != "u-tie" || merged[2].Title != "本地优先" || merged[2].Poster != "" {
		t.Fatalf("相同 TimeFull 应保留本地记录并清洗 /assets/no-image 占位图: %+v", merged[2])
	}

	// 验证超过 maxHistoryRecords 时截断保留最新的 5000 条（绝不丢最新记录）
	many := make([]HistoryRecord, 0, maxHistoryRecords+5)
	for i := 0; i < maxHistoryRecords+5; i++ {
		many = append(many, HistoryRecord{
			Unique:   "k-" + anyToString(i),
			Title:    "item",
			TimeFull: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Minute).Format("2006-01-02 15:04:05"),
		})
	}
	capped := sortAndCapHistory(many)
	if len(capped) != maxHistoryRecords {
		t.Fatalf("截断后长度应为 %d，实际 %d", maxHistoryRecords, len(capped))
	}
	if capped[0].Unique != "k-"+anyToString(maxHistoryRecords+4) {
		t.Fatalf("截断后首位应为最新一条，实际 %s", capped[0].Unique)
	}
}

func TestOnCronAsyncStopCancelFlushAndConcurrentGuards(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item><title>片1</title><link>https://movie.douban.com/subject/3001/</link><year>2025</year><type>movie</type></item>
  <item><title>片2</title><link>https://movie.douban.com/subject/3002/</link><year>2025</year><type>movie</type></item>
</channel></rss>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	host := newFakeHost()
	host.doubanResp["3001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "3001", Title: "片1", Year: "2025", MediaType: "movie"}
	host.tmdbMatch["片1"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 7001, MediaType: "movie", Title: "片1", Year: "2025", VoteAverage: 8.5}

	secondSleepEntered := make(chan struct{})
	sleepCalls := 0
	p := NewPlugin()
	p.host = host
	p.cfg = DefaultConfig()
	p.cfg.Enabled = true
	p.cfg.RSSAddrs = srv.URL
	p.sleepFunc = func(ctx context.Context, _, _ int) error {
		sleepCalls++
		if sleepCalls == 1 {
			return nil
		}
		close(secondSleepEntered)
		<-ctx.Done()
		return ctx.Err()
	}

	// OnCron 必须异步立即返回（不阻塞 35s UDS RPC）
	start := time.Now()
	if err := p.OnCron(context.Background(), pluginID); err != nil {
		t.Fatalf("OnCron 返回错误: %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("OnCron 应立即异步返回，实际耗时 %v", time.Since(start))
	}

	select {
	case <-secondSleepEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("等待后台刷新处理到第 2 条超时")
	}

	// 运行期间并发删除历史与迁移应立即返回友好拒绝，不阻塞且不竞态
	delResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/history",
		Method: http.MethodDelete,
		Query:  map[string]string{"mode": "all"},
	})
	var delBody pluginsdk.APIResponse
	_ = json.Unmarshal(delResp.Body, &delBody)
	if delBody.Success {
		t.Fatalf("刷新运行期间删除历史应被拒绝，实际=%+v", delBody)
	}
	migRes := p.MigrateFromOldMP(context.Background(), "http://example.com", "tok")
	if migRes.Success {
		t.Fatalf("刷新运行期间迁移应被拒绝，实际=%+v", migRes)
	}

	// Stop 取消运行并等待安全收尾，同时验证第 1 条已处理历史已用独立 flushCtx 成功落盘
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop 失败: %v", err)
	}
	if p.getProgress().Running {
		t.Fatal("Stop 返回后 Running 应已置为 false")
	}
	hist, err := p.loadHistory(context.Background())
	if err != nil || len(hist) != 1 || hist[0].Title != "片1" {
		t.Fatalf("取消前已处理的第 1 条历史应成功刷盘保留，实际 hist=%+v err=%v", hist, err)
	}
}

func TestDryRunDoesNotConsumeClearFlagsOrSleep(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item><title>模拟片</title><link>https://movie.douban.com/subject/4001/</link><year>2025</year><type>movie</type></item>
</channel></rss>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	host := newFakeHost()
	host.doubanResp["4001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "4001", Title: "模拟片", Year: "2025", MediaType: "movie"}
	host.tmdbMatch["模拟片"] = &pluginsdk.TMDBMetadataResponse{TMDBID: 7101, MediaType: "movie", Title: "模拟片", Year: "2025", VoteAverage: 8.5}

	p := NewPlugin()
	p.host = host
	_ = p.saveHistory(context.Background(), []HistoryRecord{
		{Unique: "keep-me", Title: "已有历史", TimeFull: "2026-12-01 00:00:00", Status: StatusSubscriptionAdded},
	})
	p.clearFlag = true
	p.cfg = DefaultConfig()
	p.cfg.Enabled = true
	p.cfg.SleepTime = "3,10"
	p.cfg.RSSAddrs = srv.URL

	sleepCalled := false
	p.sleepFunc = func(_ context.Context, _, _ int) error {
		sleepCalled = true
		return nil
	}

	res := p.RunRefresh(context.Background(), true)
	if !res.Success || !res.DryRun || res.Added != 1 {
		t.Fatalf("Dry-Run 结果异常: %+v", res)
	}
	if sleepCalled {
		t.Fatal("Dry-Run 不应触发随机休眠")
	}
	if len(host.addedSubs) != 0 {
		t.Fatalf("Dry-Run 不应真实提交订阅，实际=%d", len(host.addedSubs))
	}
	if !p.clearFlag {
		t.Fatal("Dry-Run 不应消费待执行的 clearFlag")
	}
	hist, _ := p.loadHistory(context.Background())
	if len(hist) != 1 || hist[0].Unique != "keep-me" {
		t.Fatalf("Dry-Run 不应修改或清空历史记录，实际=%+v", hist)
	}
}

func TestMultiSeasonPriorityDefaultSeasonOneAndExistOK(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
  <item><title>双季反转剧</title><link>https://movie.douban.com/subject/5001/</link><year>2025</year><type>tv</type></item>
  <item><title>单季默认剧</title><link>https://movie.douban.com/subject/5002/</link><year>2025</year><type>tv</type></item>
</channel></rss>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	// 1. is_seasons_all=true: 第 1 季缺失(新增订阅)，第 2 季已在库 -> 汇总状态必须为「已添加订阅」而非被第 2 季覆盖成「媒体库已存在」
	host := newFakeHost()
	host.doubanResp["5001"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "5001", Title: "双季反转剧", Year: "2025", MediaType: "tv"}
	host.tmdbMatch["双季反转剧"] = &pluginsdk.TMDBMetadataResponse{
		TMDBID: 8001, MediaType: "tv", Title: "双季反转剧", Year: "2025", VoteAverage: 8.8, NumberOfSeasons: 2,
		Seasons: []map[string]any{
			{"season_number": 1, "episode_count": 4},
			{"season_number": 2, "episode_count": 2},
		},
	}
	host.mediaExists[8001] = &pluginsdk.MediaExistsResponse{
		SeasonEpisodes: map[int][]int{1: {1}, 2: {1, 2}}, // 第 1 季缺集，第 2 季完整
	}
	// 测试 RecognizeMedia TMDBID 兜底（MatchTMDBMetadata 不配对，但 RecognizeMedia 返回 TMDBID=8002）
	host.doubanResp["5002"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "5002", Title: "单季默认剧", Year: "2025", MediaType: "tv"}
	host.recognize["单季默认剧"] = &pluginsdk.MediaRecognizeResponse{
		Title: "单季默认剧", Year: "2025", Type: "电视剧", TMDBID: 8002, VoteAverage: 8.1, NumberOfSeasons: 1,
	}
	host.tmdbDetails[8002] = &pluginsdk.TMDBMetadataResponse{
		TMDBID: 8002, MediaType: "tv", Title: "单季默认剧", Year: "2025", VoteAverage: 8.1, NumberOfSeasons: 1,
	}

	p := NewPlugin()
	p.host = host
	p.sleepFunc = func(_ context.Context, _, _ int) error { return nil }
	p.cfg = DefaultConfig()
	p.cfg.Enabled = true
	p.cfg.IsSeasonsAll = true
	p.cfg.RSSAddrs = srv.URL

	res := p.RunRefresh(context.Background(), false)
	if !res.Success || res.Added != 2 || res.Unrecognized != 0 {
		t.Fatalf("多季状态聚合与 RecognizeMedia TMDBID 兜底异常: %+v", res)
	}
	hist, _ := p.loadHistory(context.Background())
	for _, h := range hist {
		if h.Title == "双季反转剧" && h.Status != StatusSubscriptionAdded {
			t.Fatalf("双季剧第1季新增第2季在库，聚合状态应为 %s，实际 %s", StatusSubscriptionAdded, h.Status)
		}
		if h.Title == "单季默认剧" && h.Status != StatusSubscriptionAdded {
			t.Fatalf("RecognizeMedia 返回 TMDBID 兜底应成功识别订阅，实际 %s", h.Status)
		}
	}

	// 2. is_seasons_all=false 且 BeginSeason==nil -> 默认订阅第 1 季
	host2 := newFakeHost()
	host2.doubanResp["5002"] = &pluginsdk.DoubanMetadataResponse{DoubanID: "5002", Title: "单季默认剧", Year: "2025", MediaType: "tv"}
	host2.tmdbMatch["单季默认剧"] = &pluginsdk.TMDBMetadataResponse{
		TMDBID: 8002, MediaType: "tv", Title: "单季默认剧", Year: "2025", VoteAverage: 8.1, NumberOfSeasons: 2,
	}
	p2 := NewPlugin()
	p2.host = host2
	p2.sleepFunc = func(_ context.Context, _, _ int) error { return nil }
	p2.cfg = DefaultConfig()
	p2.cfg.Enabled = true
	p2.cfg.IsSeasonsAll = false
	p2.cfg.RSSAddrs = srv.URL

	_ = p2.RunRefresh(context.Background(), false)
	if len(host2.addedSubs) != 1 || host2.addedSubs[0].Season == nil || *host2.addedSubs[0].Season != 1 {
		t.Fatalf("is_seasons_all=false 且未解析到季号时应默认订阅第 1 季，实际=%+v", host2.addedSubs)
	}

	// 3. ExistOK=true 时宿主返回 Success=true + Message 含"已存在" -> 必须归类为 StatusSubscriptionExists
	existHost := &existOKFakeHost{fakeHost: newFakeHost()}
	st := p2.checkAndAddSubscribe(context.Background(), existHost, p2.cfg, resolvedMedia{
		Title: "重复剧", Year: "2025", Type: "电影", TMDBID: 9001, VoteAverage: 8.5,
	}, nil, "", false, nil, false)
	if st != StatusSubscriptionExists {
		t.Fatalf("ExistOK 返回 Success=true+已存在消息时应归类为 %s，实际 %s", StatusSubscriptionExists, st)
	}
}

type existOKFakeHost struct {
	*fakeHost
}

func (e *existOKFakeHost) AddSubscribe(_ context.Context, _ pluginsdk.AddSubscribeRequest) (*pluginsdk.AddSubscribeResponse, error) {
	return &pluginsdk.AddSubscribeResponse{Success: true, Message: "该媒体已存在订阅"}, nil
}

func TestConfigCronValidationAndMigrateGuards(t *testing.T) {
	host := newFakeHost()
	p := NewPlugin()
	p.host = host

	// 非法 Cron 应返回 400 且不覆盖配置
	badResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/config",
		Method: http.MethodPost,
		Body:   []byte(`{"enabled":true,"cron":"invalid cron expr"}`),
	})
	if badResp == nil || badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("非法 Cron 应返回 400，实际=%+v", badResp)
	}
	if p.getConfig().Enabled {
		t.Fatal("非法 Cron 保存失败不应修改内存配置")
	}

	// 合法 5 段 Cron 应保存成功
	okResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/config",
		Method: http.MethodPost,
		Body:   []byte(`{"enabled":true,"cron":"0 */6 * * *"}`),
	})
	if okResp == nil || okResp.StatusCode != http.StatusOK || p.getConfig().Cron != "0 */6 * * *" {
		t.Fatalf("合法 Cron 应保存成功，实际 resp=%+v cfg=%+v", okResp, p.getConfig())
	}

	// 迁移接口拒绝链路本地元数据地址
	ssrfMig := p.MigrateFromOldMP(context.Background(), "http://169.254.169.254", "tok")
	if ssrfMig.Success {
		t.Fatalf("MigrateFromOldMP 应拦截 169.254.169.254，实际=%+v", ssrfMig)
	}

	// 远端返回 {success:true} 且省略/null data 时 migrate-history 应按空数组正常迁移
	emptyHistSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/plugin/DoubanRankPlus/migrate-config":
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"enabled": true, "vote": 7.2}})
		case "/api/v1/plugin/DoubanRankPlus/migrate-history":
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": nil})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer emptyHistSrv.Close()

	migRes := p.MigrateFromOldMP(context.Background(), emptyHistSrv.URL, "tok")
	if !migRes.Success || migRes.HistoryCount != 0 {
		t.Fatalf("migrate-history 返回 data=null 时应视为空历史迁移成功，实际=%+v", migRes)
	}
}
