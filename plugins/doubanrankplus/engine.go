package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

const (
	animeGenreID           = 16
	doubanRateLimitWindow  = 70 * time.Minute
	maxHistoryRecords      = 5000
	defaultRSSFetchTimeout = 120 * time.Second
)

// HistoryRecord 与原 Python 版 HistoryPayload 100% 兼容，便于老历史零转换导入与导出。
type HistoryRecord struct {
	Title    string  `json:"title"`
	Type     string  `json:"type"`
	Year     string  `json:"year"`
	Poster   string  `json:"poster"`
	Overview string  `json:"overview"`
	TMDBID   string  `json:"tmdbid"`
	DoubanID string  `json:"doubanid"`
	Unique   string  `json:"unique"`
	Time     string  `json:"time"`
	TimeFull string  `json:"time_full"`
	Vote     float64 `json:"vote"`
	Status   string  `json:"status"`
}

// RunStats 描述单次榜单刷新的详细汇总。
type RunStats struct {
	Success          bool     `json:"success"`
	DryRun           bool     `json:"dry_run,omitempty"`
	Message          string   `json:"message"`
	StartedAt        string   `json:"started_at"`
	FinishedAt       string   `json:"finished_at"`
	FeedsTotal       int      `json:"feeds_total"`
	ItemsScanned     int      `json:"items_scanned"`
	SkippedDuplicate int      `json:"skipped_duplicate"`
	SkippedType      int      `json:"skipped_type"`
	Added            int      `json:"added"`
	MediaExists      int      `json:"media_exists"`
	SubExists        int      `json:"sub_exists"`
	YearFiltered     int      `json:"year_filtered"`
	RatingFiltered   int      `json:"rating_filtered"`
	Unrecognized     int      `json:"unrecognized"`
	RateLimitHits    int      `json:"rate_limit_hits"`
	Canceled         bool     `json:"canceled,omitempty"`
	Errors           []string `json:"errors"`
}

// MigrateResult 描述从旧 MP 一键迁移配置与历史的结果。
type MigrateResult struct {
	Success        bool   `json:"success"`
	Message        string `json:"message"`
	ConfigMigrated bool   `json:"config_migrated"`
	HistoryCount   int    `json:"history_count"`
}

// RunProgress 描述实时运行态进度，供前端轮询展示。
type RunProgress struct {
	Running     bool      `json:"running"`
	CurrentFeed string    `json:"current_feed,omitempty"`
	FeedIndex   int       `json:"feed_index,omitempty"`
	FeedsTotal  int       `json:"feeds_total,omitempty"`
	ItemIndex   int       `json:"item_index,omitempty"`
	ItemsTotal  int       `json:"items_total,omitempty"`
	LastRun     *RunStats `json:"last_run,omitempty"`
}

type resolvedMedia struct {
	Title           string
	OriginalTitle   string
	Year            string
	Type            string // "电影" | "电视剧"
	TMDBID          int
	IMDBID          string
	DoubanID        string
	Poster          string
	Backdrop        string
	Overview        string
	VoteAverage     float64
	BeginSeason     *int
	NumberOfSeasons int
	SeasonEpCounts  map[int]int
	Genres          []string
	GenreIDs        []int
}

func (m resolvedMedia) titleYear() string {
	if m.Year != "" {
		return fmt.Sprintf("%s (%s)", m.Title, m.Year)
	}
	return m.Title
}

func (m resolvedMedia) isAnime() bool {
	for _, id := range m.GenreIDs {
		if id == animeGenreID {
			return true
		}
	}
	for _, g := range m.Genres {
		lg := strings.ToLower(strings.TrimSpace(g))
		if strings.Contains(lg, "动画") || strings.Contains(lg, "动漫") || strings.Contains(lg, "animation") {
			return true
		}
	}
	return false
}

// HostAPI 抽象插件对宿主能力桥的全部依赖，便于单元测试与真实 UDS HostClient 无缝切换。
type HostAPI interface {
	KVGet(ctx context.Context, key string, dst any) (bool, error)
	KVSet(ctx context.Context, key string, value any) error
	ConfigSave(ctx context.Context, cfg map[string]any) error
	RecognizeMedia(ctx context.Context, req pluginsdk.MediaRecognizeRequest) (*pluginsdk.MediaRecognizeResponse, error)
	GetTMDBMetadata(ctx context.Context, mediaType string, tmdbID int, language string) (*pluginsdk.TMDBMetadataResponse, error)
	GetDoubanMetadata(ctx context.Context, doubanID string, mediaType string) (*pluginsdk.DoubanMetadataResponse, error)
	MatchTMDBMetadata(ctx context.Context, req pluginsdk.TMDBMatchRequest) (*pluginsdk.TMDBMetadataResponse, error)
	FetchRSSFeed(ctx context.Context, req pluginsdk.RSSFetchRequest) (*pluginsdk.RSSFetchResponse, error)
	CheckMediaExists(ctx context.Context, req pluginsdk.MediaExistsRequest) (*pluginsdk.MediaExistsResponse, error)
	UserHasSubscribe(ctx context.Context, req pluginsdk.SubscribeExistsRequest) (bool, error)
	AddSubscribe(ctx context.Context, req pluginsdk.AddSubscribeRequest) (*pluginsdk.AddSubscribeResponse, error)
}

func makeUniqueFlag(title, year, doubanID string) string {
	y := strings.TrimSpace(year)
	if y == "" {
		y = "None"
	}
	d := strings.TrimSpace(doubanID)
	if d == "" {
		d = "None"
	}
	return fmt.Sprintf("%s%s_%s_(DB:%s)", pluginConfigPrefix, title, y, d)
}

func makeUniqueFlagEmptyVariant(title, year, doubanID string) string {
	return fmt.Sprintf("%s%s_%s_(DB:%s)", pluginConfigPrefix, title, strings.TrimSpace(year), strings.TrimSpace(doubanID))
}

func normalizeMediaTypeCN(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "movie", "电影", "film":
		return "电影"
	case "tv", "电视剧", "series", "show", "anime", "综艺", "动漫":
		return "电视剧"
	default:
		return ""
	}
}

func normalizePosterURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	low := strings.ToLower(s)
	// 清洗旧版 Python MP 遗留的 /assets/no-image-... 占位图路径，交由前端渲染占位图标
	if strings.HasPrefix(low, "/assets/") || strings.Contains(low, "/assets/no-image") {
		return ""
	}
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		return s
	}
	if strings.HasPrefix(s, "/") {
		return "https://image.tmdb.org/t/p/w500" + s
	}
	return "https://image.tmdb.org/t/p/w500/" + s
}

func sortAndCapHistory(list []HistoryRecord) []HistoryRecord {
	cp := append([]HistoryRecord(nil), list...)
	sort.SliceStable(cp, func(i, j int) bool {
		return cp[i].TimeFull > cp[j].TimeFull
	})
	if len(cp) > maxHistoryRecords {
		cp = cp[:maxHistoryRecords]
	}
	return cp
}

func statusPriority(st string) int {
	switch st {
	case StatusSubscriptionAdded:
		return 6
	case StatusSubscriptionExists:
		return 5
	case StatusYearNotMatch:
		return 4
	case StatusRatingNotMatch:
		return 3
	case StatusMediaExists:
		return 2
	case StatusUnrecognized:
		return 1
	default:
		return 0
	}
}

func validateDirectURL(u *url.URL) error {
	if u == nil {
		return errors.New("无效 URL")
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return errors.New("仅支持 http/https 协议")
	}
	if u.User != nil {
		return errors.New("禁止 URL 内嵌用户名/密码凭据")
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return errors.New("URL 缺少主机名")
	}
	lowHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if strings.HasSuffix(lowHost, ".internal") || lowHost == "metadata.goog" || lowHost == "metadata.google.internal" {
		return fmt.Errorf("禁止访问云元数据域名 %q", host)
	}
	if ip := net.ParseIP(host); ip != nil && (ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()) {
		return fmt.Errorf("禁止访问链路本地或未指定地址 %s", ip.String())
	}
	return nil
}

func newDirectHTTPClient(base *http.Client, timeout time.Duration) *http.Client {
	var cli http.Client
	if base != nil {
		cli = *base
	}
	if cli.Timeout <= 0 || timeout > 0 {
		cli.Timeout = timeout
	}
	origCheck := cli.CheckRedirect
	cli.CheckRedirect = func(r *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return errors.New("重定向次数过多")
		}
		if err := validateDirectURL(r.URL); err != nil {
			return err
		}
		if origCheck != nil {
			return origCheck(r, via)
		}
		return nil
	}
	return &cli
}

func parseSeasonEpCounts(seasons []map[string]any) (map[int]int, int) {
	counts := make(map[int]int)
	maxSeason := 0
	for _, s := range seasons {
		sn, ok := anyToInt(s["season_number"])
		if !ok || sn <= 0 {
			continue
		}
		if sn > maxSeason {
			maxSeason = sn
		}
		if ec, ok := anyToInt(s["episode_count"]); ok && ec > 0 {
			counts[sn] = ec
			continue
		}
		switch eps := s["episodes"].(type) {
		case []any:
			counts[sn] = len(eps)
		case []int:
			counts[sn] = len(eps)
		}
	}
	return counts, maxSeason
}

func formatNowPair(now time.Time) (string, string) {
	return now.Format("01-02 15:04"), now.Format("2006-01-02 15:04:05")
}

func newUnrecognizedHistory(now time.Time, title, uniqueFlag, year, doubanID string) HistoryRecord {
	tShort, tFull := formatNowPair(now)
	y := strings.TrimSpace(year)
	if y == "" {
		y = "0"
	}
	d := strings.TrimSpace(doubanID)
	if d == "" {
		d = "0"
	}
	return HistoryRecord{
		Title:    title,
		Type:     "未知",
		Year:     y,
		Poster:   "",
		Overview: "",
		TMDBID:   "0",
		DoubanID: d,
		Unique:   uniqueFlag,
		Time:     tShort,
		TimeFull: tFull,
		Vote:     0,
		Status:   StatusUnrecognized,
	}
}

// RunRefresh 执行一轮完整的豆瓣榜单 Plus 刷新与自动订阅流程。
func (p *DoubanRankPlusPlugin) RunRefresh(ctx context.Context, dryRun bool) RunStats {
	if !p.runLock.TryLock() {
		nowStr := p.now().Format(time.RFC3339)
		return RunStats{
			Success:    false,
			DryRun:     dryRun,
			Message:    "已有刷新任务正在运行中，请稍候",
			StartedAt:  nowStr,
			FinishedAt: nowStr,
			Errors:     []string{},
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	p.setCancelFunc(cancel)
	p.updateProgress(true, "", 0, 0, 0, 0)
	return p.runRefreshLocked(runCtx, cancel, dryRun)
}

func (p *DoubanRankPlusPlugin) runRefreshLocked(runCtx context.Context, cancel context.CancelFunc, dryRun bool) RunStats {
	started := p.now()
	stats := RunStats{
		Success:   true,
		DryRun:    dryRun,
		StartedAt: started.Format(time.RFC3339),
		Errors:    []string{},
	}

	defer p.runLock.Unlock()
	defer func() {
		cancel()
		p.setCancelFunc(nil)
		stats.FinishedAt = p.now().Format(time.RFC3339)
		p.finishProgress(stats)
	}()

	cfg := p.getConfig()
	host := p.getHost()
	if host == nil {
		stats.Success = false
		stats.Message = "插件尚未完成宿主初始化"
		return stats
	}

	// 1. 若开启了迁移一次开关，优先执行旧 MP 迁移
	if cfg.MigrateOnce && !dryRun {
		migRes := p.executeMigrationLocked(runCtx, cfg, host)
		if !migRes.Success {
			stats.Success = false
			stats.Message = migRes.Message
			stats.Errors = append(stats.Errors, migRes.Message)
			return stats
		}
		cfg = p.getConfig()
	}

	feeds := cfg.ResolveFeedSpecs()
	stats.FeedsTotal = len(feeds)
	p.updateProgress(true, "", 0, len(feeds), 0, 0)

	// 2. 读取与按需清理历史记录（Dry-Run 绝不消费 pending clear 标志）
	history, err := p.loadHistory(runCtx)
	if err != nil {
		stats.Errors = append(stats.Errors, "读取历史记录失败: "+err.Error())
		history = []HistoryRecord{}
	}

	if !dryRun {
		clearAll, clearUnrec := p.consumeClearFlags()
		if clearAll {
			history = []HistoryRecord{}
			_ = p.saveHistory(runCtx, history)
			pluginsdk.LogInfo("已清理所有豆瓣榜单Plus历史记录")
		} else if clearUnrec && len(history) > 0 {
			before := len(history)
			filtered := make([]HistoryRecord, 0, len(history))
			for _, h := range history {
				if h.Status != StatusUnrecognized {
					filtered = append(filtered, h)
				}
			}
			history = filtered
			_ = p.saveHistory(runCtx, history)
			pluginsdk.LogInfo("已清理未识别历史记录", map[string]any{"deleted": before - len(history)})
		}
	}

	if len(feeds) == 0 {
		stats.Message = "未设置榜单或自定义 RSS 地址"
		pluginsdk.LogInfo(stats.Message)
		return stats
	}

	// flushHistory 在正常落盘与取消/限流提前退出时统一按 TimeFull 降序截断并借助独立超时上下文落盘，防止丢进度
	flushHistory := func() {
		if dryRun {
			return
		}
		history = sortAndCapHistory(history)
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer flushCancel()
		if serr := p.saveHistory(flushCtx, history); serr != nil {
			stats.Errors = append(stats.Errors, "保存历史失败: "+serr.Error())
		}
	}

	uniqueSet := make(map[string]struct{}, len(history)*2)
	for _, h := range history {
		if h.Unique != "" {
			uniqueSet[h.Unique] = struct{}{}
		}
	}

	minSleep, maxSleep := cfg.ParseSleepRange()
	var rateLimitAt time.Time
	rateLimitCount := 0

	pluginsdk.LogInfo("开始刷新豆瓣榜单Plus", map[string]any{
		"feeds":   len(feeds),
		"dry_run": dryRun,
	})

	for feedIdx, feed := range feeds {
		if runCtx.Err() != nil {
			stats.Canceled = true
			stats.Message = "刷新任务已中止"
			return stats
		}
		feedLabel := feed.Label
		if feedLabel == "" {
			feedLabel = feed.URL
		}
		p.updateProgress(true, feedLabel, feedIdx+1, len(feeds), 0, 0)

		items, ferr := p.fetchRSSItems(runCtx, host, feed.URL, cfg.Proxy)
		if ferr != nil {
			errMsg := fmt.Sprintf("抓取 RSS 失败 (%s): %v", feed.URL, ferr)
			stats.Errors = append(stats.Errors, errMsg)
			pluginsdk.LogError(errMsg)
			continue
		}
		if len(items) == 0 {
			pluginsdk.LogWarn("RSS 未返回任何条目", map[string]any{"url": feed.URL})
			continue
		}

		feedModified := false
		for itemIdx, item := range items {
			if runCtx.Err() != nil {
				stats.Canceled = true
				stats.Message = "刷新任务已中止"
				if feedModified {
					flushHistory()
				}
				return stats
			}
			p.updateProgress(true, feedLabel, feedIdx+1, len(feeds), itemIdx+1, len(items))
			stats.ItemsScanned++

			title := strings.TrimSpace(item.Title)
			if title == "" {
				continue
			}

			uniqueFlag := makeUniqueFlag(title, item.Year, item.DoubanID)
			altUnique := makeUniqueFlagEmptyVariant(title, item.Year, item.DoubanID)
			if _, dup := uniqueSet[uniqueFlag]; dup {
				stats.SkippedDuplicate++
				continue
			}
			if _, dup := uniqueSet[altUnique]; dup {
				stats.SkippedDuplicate++
				continue
			}

			// 解除超过 70 分钟的豆瓣限流状态
			if !rateLimitAt.IsZero() && p.now().Sub(rateLimitAt) > doubanRateLimitWindow {
				pluginsdk.LogInfo("豆瓣限流冷却已满 70 分钟，恢复豆瓣详情识别", map[string]any{
					"prev_hits": rateLimitCount,
				})
				rateLimitAt = time.Time{}
			}

			// 豆瓣 ID 存在且非 Dry-Run、未处于限流冷却期时执行可中断随机休眠
			if !dryRun && item.DoubanID != "" && rateLimitAt.IsZero() && (minSleep > 0 || maxSleep > 0) {
				if err := p.sleepRandom(runCtx, minSleep, maxSleep); err != nil {
					stats.Canceled = true
					stats.Message = "刷新任务已中止"
					if feedModified {
						flushHistory()
					}
					return stats
				}
			}

			// 识别媒体信息
			media, rateLimited := p.resolveRSSItem(runCtx, host, item, !rateLimitAt.IsZero())
			if rateLimited {
				rateLimitCount++
				stats.RateLimitHits++
				pluginsdk.LogWarn("触发豆瓣 IP 速率限制", map[string]any{
					"douban_id": item.DoubanID,
					"hits":      rateLimitCount,
				})
				if cfg.IsExitIPRateLimit {
					stats.Message = fmt.Sprintf("触发豆瓣限流（豆瓣ID %s），按配置提前结束本轮", item.DoubanID)
					if feedModified {
						flushHistory()
					}
					return stats
				}
				rateLimitAt = p.now()
				// 限流降级为直接标题识别
				media, _ = p.resolveRSSItem(runCtx, host, item, true)
			}

			if media == nil || (media.TMDBID <= 0 && media.Title == "") {
				stats.Unrecognized++
				rec := newUnrecognizedHistory(p.now(), title, uniqueFlag, item.Year, item.DoubanID)
				history = append(history, rec)
				uniqueSet[uniqueFlag] = struct{}{}
				feedModified = true
				continue
			}

			// 仅电影或单条 RSS @movies@ / @tv@ 类型过滤
			if cfg.IsOnlyMovies && media.Type == "电视剧" {
				stats.SkippedType++
				continue
			}
			if feed.SubscriptionType == "movies" && media.Type == "电视剧" {
				stats.SkippedType++
				continue
			}
			if feed.SubscriptionType == "tv" && media.Type == "电影" {
				stats.SkippedType++
				continue
			}

			// 解析自定义保存路径（电影 / 电视剧 / 动漫）
			savePath := ""
			if feed.SavePaths != nil {
				switch media.Type {
				case "电影":
					savePath = feed.SavePaths.Movie
				case "电视剧":
					savePath = feed.SavePaths.TV
					if media.isAnime() && feed.SavePaths.Anime != "" {
						savePath = feed.SavePaths.Anime
					}
				}
			}

			// 查询媒体库存在性与缺失季
			isExistAll, missingSeasons := p.checkLibraryExists(runCtx, host, *media)

			status := StatusUncategorized
			if cfg.IsSeasonsAll && media.Type == "电视剧" && media.NumberOfSeasons > 0 && !isExistAll {
				bestStatus := ""
				for s := 1; s <= media.NumberOfSeasons; s++ {
					sv := s
					st := p.checkAndAddSubscribe(runCtx, host, cfg, *media, &sv, savePath, isExistAll, missingSeasons, dryRun)
					if bestStatus == "" || statusPriority(st) > statusPriority(bestStatus) {
						bestStatus = st
					}
				}
				if bestStatus != "" {
					status = bestStatus
				}
			} else {
				targetSeason := media.BeginSeason
				if media.Type == "电视剧" && targetSeason == nil {
					s := 1
					targetSeason = &s
				}
				status = p.checkAndAddSubscribe(runCtx, host, cfg, *media, targetSeason, savePath, isExistAll, missingSeasons, dryRun)
			}

			switch status {
			case StatusSubscriptionAdded:
				stats.Added++
			case StatusMediaExists:
				stats.MediaExists++
			case StatusSubscriptionExists:
				stats.SubExists++
			case StatusYearNotMatch:
				stats.YearFiltered++
			case StatusRatingNotMatch:
				stats.RatingFiltered++
			}

			tShort, tFull := formatNowPair(p.now())
			tmdbStr := "0"
			if media.TMDBID > 0 {
				tmdbStr = strconv.Itoa(media.TMDBID)
			}
			dbStr := item.DoubanID
			if dbStr == "" {
				dbStr = media.DoubanID
			}
			if dbStr == "" {
				dbStr = "0"
			}
			rec := HistoryRecord{
				Title:    title,
				Type:     media.Type,
				Year:     media.Year,
				Poster:   normalizePosterURL(media.Poster),
				Overview: media.Overview,
				TMDBID:   tmdbStr,
				DoubanID: dbStr,
				Unique:   uniqueFlag,
				Time:     tShort,
				TimeFull: tFull,
				Vote:     media.VoteAverage,
				Status:   status,
			}
			history = append(history, rec)
			uniqueSet[uniqueFlag] = struct{}{}
			feedModified = true
		}

		// 每处理完一个榜单即落盘一次历史（按 TimeFull 降序截断，防止丢最新记录或中断丢进度）
		if feedModified {
			flushHistory()
		}
	}

	stats.Message = fmt.Sprintf("刷新完成：共扫描 %d 条，新增订阅 %d，库已有 %d，订阅已有 %d，未识别 %d",
		stats.ItemsScanned, stats.Added, stats.MediaExists, stats.SubExists, stats.Unrecognized)
	pluginsdk.LogInfo(stats.Message, map[string]any{
		"added":        stats.Added,
		"media_exists": stats.MediaExists,
		"sub_exists":   stats.SubExists,
		"unrecognized": stats.Unrecognized,
		"dry_run":      dryRun,
	})
	return stats
}

func (p *DoubanRankPlusPlugin) fetchRSSItems(ctx context.Context, host HostAPI, feedURL string, useProxy bool) ([]RSSItem, error) {
	var body []byte
	if useProxy {
		resp, err := host.FetchRSSFeed(ctx, pluginsdk.RSSFetchRequest{
			URL:        feedURL,
			UseProxy:   true,
			TimeoutSec: int(defaultRSSFetchTimeout.Seconds()),
		})
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		body = []byte(resp.Body)
	} else {
		parsed, perr := url.Parse(strings.TrimSpace(feedURL))
		if perr != nil {
			return nil, fmt.Errorf("无效 RSS 地址: %w", perr)
		}
		if verr := validateDirectURL(parsed); verr != nil {
			return nil, verr
		}
		cli := newDirectHTTPClient(p.httpClient, defaultRSSFetchTimeout)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, feedURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/126.0 Safari/537.36")
		req.Header.Set("Accept", "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8")
		resp, err := cli.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
		}
		var rerr error
		body, rerr = io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		if rerr != nil {
			return nil, rerr
		}
	}
	return ParseRSSXML(body)
}

func (p *DoubanRankPlusPlugin) resolveRSSItem(ctx context.Context, host HostAPI, item RSSItem, skipDouban bool) (*resolvedMedia, bool) {
	hintType := normalizeMediaTypeCN(item.MType)

	// 路径 A：有豆瓣 ID 且未触发限流冷却 -> 先查豆瓣详情再依次按原名/中文名/去尾数字季号匹配 TMDB
	if item.DoubanID != "" && !skipDouban {
		dbInfo, err := host.GetDoubanMetadata(ctx, item.DoubanID, hintType)
		if err == nil && dbInfo != nil {
			if dbInfo.RateLimited {
				return nil, true
			}
			if dbInfo.Title != "" || dbInfo.OriginalTitle != "" {
				mtype := hintType
				if mtype == "" {
					mtype = normalizeMediaTypeCN(dbInfo.MediaType)
				}
				year := strings.TrimSpace(dbInfo.Year)
				if year == "" {
					year = strings.TrimSpace(item.Year)
				}
				tmdb, seasonHint := p.matchTMDBFromDouban(ctx, host, dbInfo, mtype, year)
				if tmdb != nil && tmdb.TMDBID > 0 {
					rm := resolvedFromTMDB(tmdb, item.DoubanID, seasonHint)
					if rm.Year == "" {
						rm.Year = year
					}
					if rm.Poster == "" {
						rm.Poster = dbInfo.PosterPath
					}
					if rm.VoteAverage == 0 && dbInfo.VoteAverage > 0 {
						rm.VoteAverage = dbInfo.VoteAverage
					}
					if rm.Overview == "" {
						rm.Overview = dbInfo.Overview
					}
					return rm, false
				}
				return nil, false
			}
		}
	}

	// 路径 B：无豆瓣 ID 或限流降级 -> 经宿主 NeoLex v2 + MediaChain 识别
	recResp, err := host.RecognizeMedia(ctx, pluginsdk.MediaRecognizeRequest{
		Title:     item.Title,
		Year:      item.Year,
		MediaType: hintType,
		DoubanID:  item.DoubanID,
	})
	if err != nil || recResp == nil {
		return nil, false
	}
	if recResp.TMDBID > 0 {
		mtype := normalizeMediaTypeCN(recResp.Type)
		if mtype == "" {
			mtype = hintType
		}
		if mtype == "" {
			mtype = "电影"
		}
		// 若宿主识别结果缺少季详情或评分，再补一次 GetTMDBMetadata
		if (mtype == "电视剧" && recResp.NumberOfSeasons == 0 && len(recResp.Seasons) == 0) || recResp.Poster == "" {
			apiType := "movie"
			if mtype == "电视剧" {
				apiType = "tv"
			}
			if detail, derr := host.GetTMDBMetadata(ctx, apiType, recResp.TMDBID, ""); derr == nil && detail != nil {
				rm := resolvedFromTMDB(detail, item.DoubanID, recResp.Season)
				return rm, false
			}
		}
		seasonCounts, maxS := parseSeasonEpCounts(recResp.Seasons)
		numSeasons := recResp.NumberOfSeasons
		if numSeasons <= 0 {
			numSeasons = maxS
		}
		return &resolvedMedia{
			Title:           recResp.Title,
			OriginalTitle:   recResp.OriginalTitle,
			Year:            recResp.Year,
			Type:            mtype,
			TMDBID:          recResp.TMDBID,
			IMDBID:          recResp.IMDBID,
			DoubanID:        item.DoubanID,
			Poster:          recResp.Poster,
			Backdrop:        recResp.Backdrop,
			Overview:        recResp.Overview,
			VoteAverage:     recResp.VoteAverage,
			BeginSeason:     recResp.Season,
			NumberOfSeasons: numSeasons,
			SeasonEpCounts:  seasonCounts,
			Genres:          recResp.Genres,
			GenreIDs:        recResp.GenreIDs,
		}, false
	}

	// 兜底：若 RecognizeMedia 仅解析了标题未命中 TMDB，再尝试一次 MatchTMDBMetadata
	candTitle := strings.TrimSpace(recResp.Title)
	if candTitle == "" {
		candTitle = item.Title
	}
	candYear := strings.TrimSpace(recResp.Year)
	if candYear == "" {
		candYear = item.Year
	}
	candType := normalizeMediaTypeCN(recResp.Type)
	if candType == "" {
		candType = hintType
	}
	if matched, merr := host.MatchTMDBMetadata(ctx, pluginsdk.TMDBMatchRequest{
		Name:      candTitle,
		Year:      candYear,
		MediaType: candType,
		Season:    recResp.Season,
	}); merr == nil && matched != nil && matched.TMDBID > 0 {
		return resolvedFromTMDB(matched, item.DoubanID, recResp.Season), false
	}
	return nil, false
}

func (p *DoubanRankPlusPlugin) matchTMDBFromDouban(ctx context.Context, host HostAPI, dbInfo *pluginsdk.DoubanMetadataResponse, mtype, year string) (*pluginsdk.TMDBMetadataResponse, *int) {
	// 先借宿主识别提取季号与中英文名，完全复刻原版 __get_tmdbinfo_by_doubanid 候选队列
	primaryTitle := strings.TrimSpace(dbInfo.Title)
	if primaryTitle == "" {
		primaryTitle = strings.TrimSpace(dbInfo.OriginalTitle)
	}
	var parsedSeason *int
	var cnName, enName string
	var recognizedPR *pluginsdk.MediaRecognizeResponse
	if primaryTitle != "" {
		if pr, err := host.RecognizeMedia(ctx, pluginsdk.MediaRecognizeRequest{
			Title:     primaryTitle,
			Year:      year,
			MediaType: mtype,
		}); err == nil && pr != nil {
			recognizedPR = pr
			parsedSeason = pr.Season
			cnName = strings.TrimSpace(pr.Title)
			enName = strings.TrimSpace(pr.EnTitle)
		}
	}

	seen := map[string]struct{}{}
	names := make([]string, 0, 4)
	addName := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		names = append(names, s)
	}
	addName(dbInfo.OriginalTitle)
	addName(dbInfo.Title)
	addName(cnName)
	addName(enName)

	beginSeason := parsedSeason
	matchedSeasonFromName := false
	for _, rawName := range names {
		name := rawName
		if matchedSeasonFromName {
			name = strings.TrimSpace(reTrailingDigits.ReplaceAllString(name, ""))
		} else if mtype == "电视剧" && beginSeason == nil {
			if m := reTrailingDigits.FindString(name); m != "" {
				if sv, err := strconv.Atoi(m); err == nil && sv > 0 && sv <= 50 {
					s := sv
					beginSeason = &s
					name = strings.TrimSpace(reTrailingDigits.ReplaceAllString(name, ""))
					matchedSeasonFromName = true
				}
			}
		}
		if name == "" {
			continue
		}
		matched, err := host.MatchTMDBMetadata(ctx, pluginsdk.TMDBMatchRequest{
			Name:      name,
			Year:      year,
			MediaType: mtype,
			Season:    beginSeason,
		})
		if err == nil && matched != nil && matched.TMDBID > 0 {
			return matched, beginSeason
		}
	}

	// 若逐名 MatchTMDBMetadata 未命中但前置 RecognizeMedia 已解析出有效 TMDBID，直接复用其结果避免误判未识别
	if recognizedPR != nil && recognizedPR.TMDBID > 0 {
		apiType := "movie"
		if normalizeMediaTypeCN(recognizedPR.Type) == "电视剧" || (recognizedPR.Type == "" && mtype == "电视剧") {
			apiType = "tv"
		}
		if detail, derr := host.GetTMDBMetadata(ctx, apiType, recognizedPR.TMDBID, ""); derr == nil && detail != nil && detail.TMDBID > 0 {
			return detail, beginSeason
		}
		return &pluginsdk.TMDBMetadataResponse{
			MediaType:       apiType,
			TMDBID:          recognizedPR.TMDBID,
			Title:           recognizedPR.Title,
			OriginalTitle:   recognizedPR.OriginalTitle,
			Year:            recognizedPR.Year,
			Overview:        recognizedPR.Overview,
			PosterPath:      recognizedPR.Poster,
			BackdropPath:    recognizedPR.Backdrop,
			VoteAverage:     recognizedPR.VoteAverage,
			IMDBID:          recognizedPR.IMDBID,
			Genres:          append([]string(nil), recognizedPR.Genres...),
			GenreIDs:        append([]int(nil), recognizedPR.GenreIDs...),
			NumberOfSeasons: recognizedPR.NumberOfSeasons,
			Seasons:         recognizedPR.Seasons,
		}, beginSeason
	}
	return nil, beginSeason
}

func resolvedFromTMDB(tmdb *pluginsdk.TMDBMetadataResponse, doubanID string, season *int) *resolvedMedia {
	mtype := normalizeMediaTypeCN(tmdb.MediaType)
	if mtype == "" {
		mtype = "电影"
	}
	seasonCounts, maxS := parseSeasonEpCounts(tmdb.Seasons)
	numSeasons := tmdb.NumberOfSeasons
	if numSeasons <= 0 {
		numSeasons = maxS
	}
	return &resolvedMedia{
		Title:           tmdb.Title,
		OriginalTitle:   tmdb.OriginalTitle,
		Year:            tmdb.Year,
		Type:            mtype,
		TMDBID:          tmdb.TMDBID,
		IMDBID:          tmdb.IMDBID,
		DoubanID:        doubanID,
		Poster:          tmdb.PosterPath,
		Backdrop:        tmdb.BackdropPath,
		Overview:        tmdb.Overview,
		VoteAverage:     tmdb.VoteAverage,
		BeginSeason:     season,
		NumberOfSeasons: numSeasons,
		SeasonEpCounts:  seasonCounts,
		Genres:          append([]string(nil), tmdb.Genres...),
		GenreIDs:        append([]int(nil), tmdb.GenreIDs...),
	}
}

func (p *DoubanRankPlusPlugin) checkLibraryExists(ctx context.Context, host HostAPI, media resolvedMedia) (bool, []int) {
	resp, err := host.CheckMediaExists(ctx, pluginsdk.MediaExistsRequest{
		Type:   media.Type,
		Title:  media.Title,
		Year:   media.Year,
		TMDBID: media.TMDBID,
		IMDBID: media.IMDBID,
		Season: media.BeginSeason,
	})
	if err != nil || resp == nil {
		return false, nil
	}
	if media.Type == "电影" {
		return resp.MovieExists, nil
	}

	// 电视剧：对比 TMDB 各正季总集数与媒体库已有集数，计算缺失季列表
	var seasonsToCheck []int
	if len(media.SeasonEpCounts) > 0 {
		for s := range media.SeasonEpCounts {
			if s > 0 {
				seasonsToCheck = append(seasonsToCheck, s)
			}
		}
		sort.Ints(seasonsToCheck)
	} else if media.NumberOfSeasons > 0 {
		for s := 1; s <= media.NumberOfSeasons; s++ {
			seasonsToCheck = append(seasonsToCheck, s)
		}
	} else if media.BeginSeason != nil && *media.BeginSeason > 0 {
		seasonsToCheck = []int{*media.BeginSeason}
	}

	if len(seasonsToCheck) == 0 {
		return len(resp.SeasonEpisodes) > 0, nil
	}

	missing := make([]int, 0, len(seasonsToCheck))
	for _, s := range seasonsToCheck {
		existing := len(resp.SeasonEpisodes[s])
		expected := media.SeasonEpCounts[s]
		if expected > 0 {
			if existing < expected {
				missing = append(missing, s)
			}
		} else if existing == 0 {
			missing = append(missing, s)
		}
	}
	if len(missing) == 0 {
		return true, nil
	}
	return false, missing
}

func intSliceContains(list []int, target int) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}

func (p *DoubanRankPlusPlugin) checkAndAddSubscribe(
	ctx context.Context,
	host HostAPI,
	cfg Config,
	media resolvedMedia,
	season *int,
	savePath string,
	isExistAll bool,
	missingSeasons []int,
	dryRun bool,
) string {
	if isExistAll {
		return StatusMediaExists
	}
	if len(missingSeasons) > 0 && season != nil && !intSliceContains(missingSeasons, *season) {
		return StatusMediaExists
	}

	// 上映年份过滤（大于等于 release_year 才订阅）
	if cfg.ReleaseYear > 0 {
		if my, err := strconv.Atoi(strings.TrimSpace(media.Year)); err == nil && my < cfg.ReleaseYear {
			return StatusYearNotMatch
		}
	}
	// 评分过滤（大于等于 vote 才订阅）
	if cfg.Vote > 0 && media.VoteAverage < cfg.Vote {
		return StatusRatingNotMatch
	}

	// 订阅查重（全局查重，不限定单用户，匹配 TMDBID + 类型 + 季号）
	var tmdbPtr *int
	if media.TMDBID > 0 {
		t := media.TMDBID
		tmdbPtr = &t
	}
	exists, err := host.UserHasSubscribe(ctx, pluginsdk.SubscribeExistsRequest{
		Type:     media.Type,
		TMDBID:   tmdbPtr,
		DoubanID: media.DoubanID,
		Season:   season,
	})
	if err == nil && exists {
		return StatusSubscriptionExists
	}

	if dryRun {
		return StatusSubscriptionAdded
	}

	username := strings.TrimSpace(cfg.SubscribeUsername)
	if username == "" {
		username = pluginName
	}
	vote := media.VoteAverage
	var totalEp *int
	if season != nil {
		if cnt := media.SeasonEpCounts[*season]; cnt > 0 {
			c := cnt
			totalEp = &c
		}
	}

	res, err := host.AddSubscribe(ctx, pluginsdk.AddSubscribeRequest{
		Title:         media.Title,
		Year:          media.Year,
		Type:          media.Type,
		TMDBID:        tmdbPtr,
		IMDBID:        media.IMDBID,
		DoubanID:      media.DoubanID,
		Season:        season,
		Poster:        normalizePosterURL(media.Poster),
		Backdrop:      normalizePosterURL(media.Backdrop),
		Vote:          &vote,
		Description:   media.Overview,
		TotalEpisode:  totalEp,
		SavePath:      strings.TrimSpace(savePath),
		Username:      username,
		ExistOK:       true,
		SkipIntercept: true,
	})
	if err != nil {
		pluginsdk.LogWarn("添加订阅失败", map[string]any{"title": media.titleYear(), "error": err.Error()})
		return StatusUncategorized
	}
	if res != nil {
		// ExistOK=true 时宿主可能返回 Success=true 且 Message 含"已存在"，需准确归类为订阅已存在
		if strings.Contains(res.Message, "已存在") {
			return StatusSubscriptionExists
		}
		if !res.Success {
			pluginsdk.LogWarn("宿主拒绝添加订阅", map[string]any{"title": media.titleYear(), "message": res.Message})
			return StatusUncategorized
		}
	}
	return StatusSubscriptionAdded
}

func (p *DoubanRankPlusPlugin) sleepRandom(ctx context.Context, minSec, maxSec int) error {
	if p.sleepFunc != nil {
		return p.sleepFunc(ctx, minSec, maxSec)
	}
	if maxSec <= 0 {
		return nil
	}
	delaySec := float64(minSec)
	if maxSec > minSec {
		delaySec = float64(minSec) + rand.Float64()*float64(maxSec-minSec)
	}
	d := time.Duration(delaySec * float64(time.Second))
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// MigrateFromOldMP 从旧版 Python MP（或另一台 Go MP）一键拉取 DoubanRankPlus 配置与历史记录。
func (p *DoubanRankPlusPlugin) MigrateFromOldMP(ctx context.Context, fromURL, apiToken string) MigrateResult {
	if !p.runLock.TryLock() {
		return MigrateResult{
			Success: false,
			Message: "当前有刷新任务正在运行，请停止或等待完成后再执行迁移",
		}
	}
	defer p.runLock.Unlock()
	cfg := p.getConfig()
	if strings.TrimSpace(fromURL) != "" {
		cfg.MigrateFromURL = strings.TrimRight(strings.TrimSpace(fromURL), "/")
	}
	if strings.TrimSpace(apiToken) != "" {
		cfg.MigrateAPIToken = strings.TrimSpace(apiToken)
	}
	host := p.getHost()
	if host == nil {
		return MigrateResult{Success: false, Message: "插件宿主未就绪"}
	}
	return p.executeMigrationLocked(ctx, cfg, host)
}

func (p *DoubanRankPlusPlugin) executeMigrationLocked(ctx context.Context, cfg Config, host HostAPI) MigrateResult {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.MigrateFromURL), "/")
	token := strings.TrimSpace(cfg.MigrateAPIToken)
	if baseURL == "" || token == "" {
		return MigrateResult{Success: false, Message: "请填写原 MP 地址和原 MP API Token"}
	}
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return MigrateResult{Success: false, Message: "原 MP 地址格式无效，需以 http:// 或 https:// 开头"}
	}
	if verr := validateDirectURL(parsed); verr != nil {
		return MigrateResult{Success: false, Message: "原 MP 地址被拒绝: " + verr.Error()}
	}

	fetchJSON := func(endpoint string) ([]byte, error) {
		// 依次兼容 Python 原版路径与 Go 版代理路径
		candidates := []string{
			fmt.Sprintf("%s/api/v1/plugin/%s/%s?migrate_api_token=%s", baseURL, pluginID, endpoint, url.QueryEscape(token)),
			fmt.Sprintf("%s/api/v1/plugin/%s/action/%s?migrate_api_token=%s&apikey=%s", baseURL, pluginID, endpoint, url.QueryEscape(token), url.QueryEscape(token)),
		}
		cli := newDirectHTTPClient(p.httpClient, 30*time.Second)
		var lastErr error
		for _, target := range candidates {
			req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if rerr != nil {
				lastErr = rerr
				continue
			}
			req.Header.Set("X-API-KEY", token)
			resp, derr := cli.Do(req)
			if derr != nil {
				lastErr = derr
				continue
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
			resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound {
				lastErr = fmt.Errorf("HTTP 404 (%s)", endpoint)
				continue
			}
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
				continue
			}
			// 检查是否返回了 {success: ..., data: ...} 标准包裹结构
			var probe map[string]any
			if json.Unmarshal(raw, &probe) == nil {
				if okv, hasSuccess := probe["success"]; hasSuccess {
					if !anyToBool(okv, true) {
						return nil, fmt.Errorf("原 MP 返回失败: %s", anyToString(probe["message"]))
					}
					data, hasData := probe["data"]
					if !hasData || data == nil {
						if endpoint == "migrate-history" {
							return []byte("[]"), nil
						}
						return []byte("{}"), nil
					}
					if db, merr := json.Marshal(data); merr == nil {
						return db, nil
					}
				}
			}
			return raw, nil
		}
		if lastErr == nil {
			lastErr = errors.New("未获取到原 MP 响应")
		}
		return nil, lastErr
	}

	rawCfg, err := fetchJSON("migrate-config")
	if err != nil {
		return MigrateResult{Success: false, Message: "拉取原 MP 配置失败: " + err.Error()}
	}
	var oldCfgMap map[string]any
	if err := json.Unmarshal(rawCfg, &oldCfgMap); err != nil || len(oldCfgMap) == 0 {
		return MigrateResult{Success: false, Message: "解析原 MP 配置 JSON 失败"}
	}

	rawHist, err := fetchJSON("migrate-history")
	if err != nil {
		return MigrateResult{Success: false, Message: "拉取原 MP 历史失败: " + err.Error()}
	}
	var oldHist []HistoryRecord
	if err := json.Unmarshal(rawHist, &oldHist); err != nil {
		return MigrateResult{Success: false, Message: "解析原 MP 历史 JSON 失败: " + err.Error()}
	}

	// 合并配置（保留原迁移地址/Token 但关闭 migrate_once 与一次性开关）
	newCfg := mergeConfigFromMap(cfg, oldCfgMap)
	newCfg.MigrateFromURL = baseURL
	newCfg.MigrateAPIToken = token
	newCfg.MigrateOnce = false
	newCfg.OnlyOnce = false
	newCfg.Clear = false
	newCfg.ClearUnrecognized = false

	// 合并去重历史记录（按 unique 去重，冲突取最新 TimeFull 且同时间优先保留本地记录）
	existing, _ := p.loadHistory(ctx)
	merged := mergeHistoryRecords(existing, oldHist)
	if err := p.saveHistory(ctx, merged); err != nil {
		return MigrateResult{Success: false, Message: "写入迁移历史失败: " + err.Error()}
	}

	p.mu.Lock()
	p.cfg = newCfg
	p.mu.Unlock()
	if err := host.ConfigSave(ctx, newCfg.toMap()); err != nil {
		return MigrateResult{Success: false, Message: "保存迁移配置失败: " + err.Error()}
	}
	pluginsdk.LogInfo("已从原 MP 完成配置与历史迁移", map[string]any{"history_count": len(oldHist), "merged_total": len(merged)})
	return MigrateResult{
		Success:        true,
		Message:        fmt.Sprintf("迁移完成：已导入配置与 %d 条历史记录（合并后共 %d 条）", len(oldHist), len(merged)),
		ConfigMigrated: true,
		HistoryCount:   len(oldHist),
	}
}

func mergeHistoryRecords(existing, incoming []HistoryRecord) []HistoryRecord {
	idxByUnique := make(map[string]int, len(existing)+len(incoming))
	out := make([]HistoryRecord, 0, len(existing)+len(incoming))

	add := func(h HistoryRecord, preferOnTie bool) {
		h.Poster = normalizePosterURL(h.Poster)
		if h.Unique == "" {
			out = append(out, h)
			return
		}
		if pos, exists := idxByUnique[h.Unique]; exists {
			cur := out[pos]
			if h.TimeFull > cur.TimeFull || (preferOnTie && h.TimeFull == cur.TimeFull) {
				out[pos] = h
			}
			return
		}
		idxByUnique[h.Unique] = len(out)
		out = append(out, h)
	}

	// 先载入现有本地记录，再合并迁移记录；冲突时保留 TimeFull 更新者，时间相同保留本地 existing
	for _, h := range existing {
		add(h, false)
	}
	for _, h := range incoming {
		add(h, false)
	}
	return sortAndCapHistory(out)
}
