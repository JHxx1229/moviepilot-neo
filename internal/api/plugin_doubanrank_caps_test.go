package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/internal/chain"
	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/metadata"
	"github.com/4Nest/moviepilot-neo-go/internal/pluginhost"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

func TestPluginDoubanRankCapabilitiesAdapters(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 1. 测试 pluginMediaPresenceAdapter 从本地 mediaserveritem 快照查询电影与分季集数
	if err := database.UpsertMediaServerItems(ctx, []db.MediaServerItemRow{
		{
			Server:   "emby-main",
			Library:  "movies",
			ItemID:   "m1",
			ItemType: "Movie",
			Title:    "沙丘2",
			Year:     "2024",
			TMDBID:   693134,
		},
		{
			Server:     "emby-main",
			Library:    "tv",
			ItemID:     "tv1",
			ItemType:   "Series",
			Title:      "芙莉莲",
			Year:       "2023",
			TMDBID:     209867,
			SeasonInfo: map[int][]int{1: {1, 2, 3}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	presAdapter := &pluginMediaPresenceAdapter{db: database}
	mvRes, err := presAdapter.CheckMediaExists(ctx, pluginsdk.MediaExistsRequest{
		Type:   "电影",
		Title:  "沙丘2",
		Year:   "2024",
		TMDBID: 693134,
	})
	if err != nil || !mvRes.MovieExists {
		t.Fatalf("电影存在性查询失败: res=%+v err=%v", mvRes, err)
	}
	tvRes, err := presAdapter.CheckMediaExists(ctx, pluginsdk.MediaExistsRequest{
		Type:   "电视剧",
		Title:  "芙莉莲",
		Year:   "2023",
		TMDBID: 209867,
	})
	if err != nil || len(tvRes.SeasonEpisodes[1]) != 3 {
		t.Fatalf("剧集分季存在性查询失败: res=%+v err=%v", tvRes, err)
	}

	// 2. 测试 pluginMetadataAdapter: GetDouban 限流探测、MatchTMDB 搜索+详情、FetchRSS 与元数据 SSRF 拦截
	mockMetaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rexxar/subject/9999":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"msg":"subject_ip_rate_limit","code":1309}`))
		case "/web/subject/9999/":
			w.WriteHeader(http.StatusForbidden)
		case "/rexxar/subject/4001":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"msg":"subject_ip_rate_limit","code":1309}`))
		case "/web/subject/4001/":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<html><head><title>禁止访问 - 豆瓣</title></head><body>异常请求</body></html>`))
		case "/rexxar/subject/7777":
			_, _ = w.Write([]byte(`{"id":"7777","title":"类型未知片","year":"2024","type":"unknown"}`))
		case "/3/search/movie":
			q := r.URL.Query().Get("query")
			switch q {
			case "沙丘2":
				_, _ = w.Write([]byte(`{"results":[{"id":693134,"title":"沙丘2","original_title":"Dune: Part Two","release_date":"2024-02-27","vote_average":8.4,"poster_path":"/dune2.jpg"}]}`))
			case "老片误配测试":
				// 仅返回一个年份相差 20 年的电影和一条电视剧，验证不回落错类型且拦截超大年份差
				_, _ = w.Write([]byte(`{"results":[{"id":101,"title":"老片误配测试","release_date":"2001-01-01","media_type":"movie"}]}`))
			default:
				_, _ = w.Write([]byte(`{"results":[]}`))
			}
		case "/3/search/tv":
			q := r.URL.Query().Get("query")
			if q == "跨年续季剧" {
				// 验证 Season>1 时不带 first_air_date_year=2025 过滤，且首播 2020 年不被惩罚淘汰
				_, _ = w.Write([]byte(`{"results":[{"id":88801,"name":"跨年续季剧","first_air_date":"2020-05-01","vote_average":8.9}]}`))
			} else {
				_, _ = w.Write([]byte(`{"results":[]}`))
			}
		case "/3/movie/693134":
			_, _ = w.Write([]byte(`{"id":693134,"title":"沙丘2","original_title":"Dune: Part Two","release_date":"2024-02-27","vote_average":8.4,"poster_path":"/dune2.jpg","genres":[{"id":878,"name":"科幻"}]}`))
		case "/3/tv/88801":
			_, _ = w.Write([]byte(`{"id":88801,"name":"跨年续季剧","first_air_date":"2020-05-01","vote_average":8.9,"number_of_seasons":2,"seasons":[{"season_number":1,"episode_count":10},{"season_number":2,"episode_count":12}]}`))
		case "/rss/feed.xml":
			_, _ = w.Write([]byte(`<rss version="2.0"><channel><item><title>沙丘2</title><link>https://movie.douban.com/subject/35295960/</link></item></channel></rss>`))
		case "/rss/redirect-ssrf":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data", http.StatusFound)
		case "/rss/redirect-loop":
			http.Redirect(w, r, "/rss/redirect-loop", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockMetaSrv.Close()

	doubanCli := metadata.NewDoubanClient(metadata.DoubanConfig{
		RexxarBaseURL: mockMetaSrv.URL + "/rexxar",
		WebBaseURL:    mockMetaSrv.URL + "/web",
		HTTPClient:    mockMetaSrv.Client(),
	})
	tmdbCli := metadata.NewTMDBClient(metadata.TMDBConfig{
		APIKeyOrToken: "test-key",
		BaseURL:       mockMetaSrv.URL + "/3",
		HTTPClient:    mockMetaSrv.Client(),
	})

	caps := NewFullPluginCapabilities(PluginCapabilitiesDeps{
		DB:         database,
		TMDB:       tmdbCli,
		Douban:     doubanCli,
		HTTPClient: mockMetaSrv.Client(),
	})

	dg, ok := caps.Metadata.(pluginhost.DoubanMetadataGateway)
	if !ok {
		t.Fatal("Metadata 应实现 DoubanMetadataGateway")
	}
	dbRes, err := dg.GetDouban(ctx, "9999", string(domain.MediaTypeMovie))
	if err != nil || dbRes == nil || !dbRes.RateLimited {
		t.Fatalf("豆瓣 HTTP 403 应标记 RateLimited=true，实际 res=%+v err=%v", dbRes, err)
	}
	// HTTP 400 code:1309 + Web 200 禁止访问页应准确识别为限流而非缓存垃圾数据
	dbRes400, err := dg.GetDouban(ctx, "4001", string(domain.MediaTypeMovie))
	if err != nil || dbRes400 == nil || !dbRes400.RateLimited {
		t.Fatalf("豆瓣 HTTP 400(code:1309) + Web 反爬页应标记 RateLimited=true，实际 res=%+v err=%v", dbRes400, err)
	}
	// info.Type == Unknown 时沿用调用方 mediaType 提示（传空时保留空，不强行写成 movie）
	dbResUnk, err := dg.GetDouban(ctx, "7777", "tv")
	if err != nil || dbResUnk == nil || dbResUnk.MediaType != "tv" {
		t.Fatalf("GetDouban 未知类型应尊重调用方 tv 提示，实际 res=%+v err=%v", dbResUnk, err)
	}

	mg, ok := caps.Metadata.(pluginhost.TMDBMatchGateway)
	if !ok {
		t.Fatal("Metadata 应实现 TMDBMatchGateway")
	}
	tmdbRes, err := mg.MatchTMDB(ctx, pluginsdk.TMDBMatchRequest{Name: "沙丘2", Year: "2024", MediaType: "电影"})
	if err != nil || tmdbRes == nil || tmdbRes.TMDBID != 693134 || tmdbRes.VoteAverage != 8.4 {
		t.Fatalf("MatchTMDB 失败: res=%+v err=%v", tmdbRes, err)
	}
	// 电影年份差 > 3 年应拒绝误配
	mismatchRes, err := mg.MatchTMDB(ctx, pluginsdk.TMDBMatchRequest{Name: "老片误配测试", Year: "2025", MediaType: "电影"})
	if err != nil || mismatchRes != nil {
		t.Fatalf("电影年份差超过 3 年不应误配老片，实际 res=%+v err=%v", mismatchRes, err)
	}
	// 续季剧集 (Season=2, Year=2025) 应成功匹配 2020 年首播的剧集
	s2 := 2
	tvSeasonRes, err := mg.MatchTMDB(ctx, pluginsdk.TMDBMatchRequest{Name: "跨年续季剧", Year: "2025", MediaType: "电视剧", Season: &s2})
	if err != nil || tvSeasonRes == nil || tvSeasonRes.TMDBID != 88801 || tvSeasonRes.MediaType != "tv" {
		t.Fatalf("续季剧集 MatchTMDB 失败: res=%+v err=%v", tvSeasonRes, err)
	}

	// Recognize: 指定 TMDBID 但未传 MediaType 时，movie 404 应自动回落 tv
	recRes, err := caps.MediaRecognize.Recognize(ctx, pluginsdk.MediaRecognizeRequest{TMDBID: 88801})
	if err != nil || recRes == nil || recRes.TMDBID != 88801 || recRes.Type != string(domain.MediaTypeTV) {
		t.Fatalf("Recognize TMDBID Movie->TV 回落失败: res=%+v err=%v", recRes, err)
	}
	// Recognize: 仅传无效 TMDBID 无标题时应返回错误而非空 200
	if _, err := caps.MediaRecognize.Recognize(ctx, pluginsdk.MediaRecognizeRequest{TMDBID: 9999999}); err == nil {
		t.Fatal("Recognize 仅传不存在的 TMDBID 时应返回错误")
	}

	fg, ok := caps.Metadata.(pluginhost.RSSFetchGateway)
	if !ok {
		t.Fatal("Metadata 应实现 RSSFetchGateway")
	}
	rssRes, err := fg.FetchRSS(ctx, pluginsdk.RSSFetchRequest{URL: mockMetaSrv.URL + "/rss/feed.xml"})
	if err != nil || rssRes.StatusCode != 200 || rssRes.Body == "" {
		t.Fatalf("FetchRSS 失败: res=%+v err=%v", rssRes, err)
	}
	if _, err := fg.FetchRSS(ctx, pluginsdk.RSSFetchRequest{URL: "http://169.254.169.254/latest/meta-data"}); err == nil {
		t.Fatal("FetchRSS 应拦截链路本地元数据地址 169.254.169.254")
	}
	if _, err := fg.FetchRSS(ctx, pluginsdk.RSSFetchRequest{URL: mockMetaSrv.URL + "/rss/redirect-ssrf"}); err == nil {
		t.Fatal("FetchRSS 应拦截重定向至 169.254.169.254 的 SSRF 跳转")
	}
	if _, err := fg.FetchRSS(ctx, pluginsdk.RSSFetchRequest{URL: mockMetaSrv.URL + "/rss/redirect-loop"}); err == nil {
		t.Fatal("FetchRSS 应拦截超限重定向循环")
	}
}

func TestPluginFetchRSS_ProductionSSRFProxyAndTransportReuse(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	adapter := &pluginMetadataAdapter{db: database} // httpClient == nil -> 走完整生产 SSRF 校验路径

	blockedURLs := []string{
		"http://127.0.0.1:8080/rss.xml",
		"http://10.0.0.1/rss.xml",
		"http://192.168.1.1/rss.xml",
		"http://169.254.169.254/latest/meta-data",
		"http://metadata.google.internal/computeMetadata/v1/",
		"http://user:pass@example.com/rss.xml",
		"file:///etc/passwd",
		"ftp://example.com/rss.xml",
	}
	for _, u := range blockedURLs {
		if _, err := adapter.FetchRSS(ctx, pluginsdk.RSSFetchRequest{URL: u}); err == nil {
			t.Fatalf("生产路径 FetchRSS 应拦截高危地址: %s", u)
		}
	}

	// Env:PROXY_HOST 显式置空时，禁止回落旧键 PROXY_HOST
	_ = database.SetConfig(ctx, "PROXY_HOST", "http://proxyuser:secret123@127.0.0.1:7890")
	_ = database.SetConfig(ctx, "Env:PROXY_HOST", "")
	pu, _, explicitEmpty := adapter.resolveProxySettingsFromDB(ctx)
	if pu != nil || !explicitEmpty {
		t.Fatalf("Env:PROXY_HOST 为空时应显式禁用代理而非回落旧 PROXY_HOST，实际 pu=%v explicitEmpty=%v", pu, explicitEmpty)
	}

	// Transport 连接池复用验证
	tr1 := adapter.getOrCreateRSSTransport(false, nil, "", false)
	tr2 := adapter.getOrCreateRSSTransport(false, nil, "", false)
	if tr1 != tr2 {
		t.Fatal("相同代理配置应复用同一 *http.Transport 实例，避免连接与协程泄漏")
	}

	// 代理报错脱敏：绝不回显代理账号密码或地址
	leakedErr := errors.New(`Get "https://rsshub.app/douban": proxyconnect tcp: dial tcp 127.0.0.1:7890: http://proxyuser:supersecret@127.0.0.1:7890: connection refused`)
	safeErr := sanitizeFetchRSSError(leakedErr)
	if safeErr == nil || strings.Contains(safeErr.Error(), "supersecret") || strings.Contains(safeErr.Error(), "7890") {
		t.Fatalf("sanitizeFetchRSSError 未脱敏代理凭据或地址: %v", safeErr)
	}
}

func TestPluginSubscribeAdapter_SavePathExistOKAndPausedDedup(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 配置宿主允许目录白名单
	if err := database.SetConfig(ctx, "Directories", []any{
		map[string]any{"name": "media", "download_path": "/downloads", "library_path": "/media/movies"},
	}); err != nil {
		t.Fatal(err)
	}

	subRepo := chain.NewDBSubscribeRepository(database)
	subChain := chain.NewSubscribeChain(chain.SubscribeChainDeps{
		Repo: subRepo,
	})
	adapter := &pluginSubscribeAdapter{
		db:    database,
		chain: subChain,
		repo:  subRepo,
	}

	// 1. 校验非法 SavePath 拦截
	tmdbID := 693134
	for _, badPath := range []string{"relative/path", "/downloads/../etc/passwd", "/etc/shadow", "/outside/dir", "/downloads/\x00bad"} {
		res, err := adapter.AddSubscribe(ctx, pluginsdk.AddSubscribeRequest{
			Title:    "沙丘2",
			Year:     "2024",
			Type:     "电影",
			TMDBID:   &tmdbID,
			SavePath: badPath,
		})
		if err != nil || res == nil || res.Success {
			t.Fatalf("SavePath=%q 应被拒绝，实际 res=%+v err=%v", badPath, res, err)
		}
	}

	// 2. 合法目录内路径添加成功，且重复调用 ExistOK=true 返回 Success=true + 已存在提示
	res1, err := adapter.AddSubscribe(ctx, pluginsdk.AddSubscribeRequest{
		Title:    "沙丘2",
		Year:     "2024",
		Type:     "电影",
		TMDBID:   &tmdbID,
		SavePath: "/downloads/movies",
		ExistOK:  true,
		Username: "豆瓣榜单Plus",
	})
	if err != nil || res1 == nil || !res1.Success || res1.SubscribeID <= 0 {
		t.Fatalf("合法路径 AddSubscribe 失败: res=%+v err=%v", res1, err)
	}
	resDup, err := adapter.AddSubscribe(ctx, pluginsdk.AddSubscribeRequest{
		Title:    "沙丘2",
		Year:     "2024",
		Type:     "电影",
		TMDBID:   &tmdbID,
		SavePath: "/downloads/movies",
		ExistOK:  true,
		Username: "豆瓣榜单Plus",
	})
	if err != nil || resDup == nil || !resDup.Success || !strings.Contains(resDup.Message, "已存在") {
		t.Fatalf("ExistOK=true 重复订阅应返回 Success=true 且包含已存在提示，实际 res=%+v err=%v", resDup, err)
	}

	// 3. 暂停态 (state='S') 剧集订阅 + EpisodeGroup 查重 + Season==nil 归一化为 1
	tvID := 209867
	epGrp := "ep-group-A"
	s1 := 1
	tvRec := &chain.SubscribeRecord{
		Name:         "葬送的芙莉莲",
		Year:         "2023",
		Type:         domain.MediaTypeTV,
		TMDBID:       tvID,
		DoubanID:     "36087495",
		Season:       s1,
		EpisodeGroup: &epGrp,
		State:        chain.SubscribeStatePaused,
		Username:     "豆瓣榜单Plus",
	}
	if _, err := subRepo.CreateSubscribe(ctx, tvRec); err != nil {
		t.Fatal(err)
	}
	// Season==nil 对电视剧应按 Season=1 命中暂停态订阅
	has1, err := adapter.UserHasSubscribe(ctx, pluginsdk.SubscribeExistsRequest{
		Type:         "电视剧",
		TMDBID:       &tvID,
		EpisodeGroup: "ep-group-A",
	})
	if err != nil || !has1 {
		t.Fatalf("UserHasSubscribe 应命中暂停态(state=S)且 Season=nil 归一化为第 1 季的订阅，实际 has=%v err=%v", has1, err)
	}
	// EpisodeGroup 不同不应误命中
	hasOtherGrp, err := adapter.UserHasSubscribe(ctx, pluginsdk.SubscribeExistsRequest{
		Type:         "电视剧",
		TMDBID:       &tvID,
		EpisodeGroup: "ep-group-B",
	})
	if err != nil || hasOtherGrp {
		t.Fatalf("不同 EpisodeGroup 不应误命中，实际 has=%v err=%v", hasOtherGrp, err)
	}
	// 带前后空格的 DoubanID 也应命中
	hasDB, err := adapter.UserHasSubscribe(ctx, pluginsdk.SubscribeExistsRequest{
		Type:     "电视剧",
		DoubanID: " 36087495 ",
	})
	if err != nil || !hasDB {
		t.Fatalf("带空白的 DoubanID 查重失败: has=%v err=%v", hasDB, err)
	}
}
