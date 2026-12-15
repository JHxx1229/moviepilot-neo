package main

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	pluginID           = "DoubanRankPlus"
	pluginName         = "豆瓣榜单Plus"
	pluginVersion      = "2.0.0"
	pluginConfigPrefix = "doubanrankplus_"
	defaultCronExpr    = "0 8 * * *"
	defaultRSSHubHost  = "https://rsshub.app"
	historyKVKey       = "history"
)

// Status 定义历史处理状态常量（与原 Python 版 100% 一致，保障旧历史无缝迁移显示）。
const (
	StatusUnrecognized       = "未识别"
	StatusUncategorized      = "已识别未分类"
	StatusYearNotMatch       = "年份不符合"
	StatusRatingNotMatch     = "评分不符合"
	StatusMediaExists        = "媒体库已存在"
	StatusSubscriptionExists = "订阅已存在"
	StatusSubscriptionAdded  = "已添加订阅"
)

// HistoryDataType 定义数据面板历史展示视图类型（与原 Python 版一致）。
const (
	HistoryTypeStatistics   = "历史处理统计"
	HistoryTypeRecognized   = "已识别历史"
	HistoryTypeUnrecognized = "未识别历史"
	HistoryTypeAll          = "所有历史"
	HistoryTypeLatest       = "最新12条历史"
)

// PresetRank 描述一个内置豆瓣热门榜单 RSS 源。
type PresetRank struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Path  string `json:"path"`
	URL   string `json:"url"`
}

// PresetRanks 按原版顺序列出全部 8 个豆瓣热门榜单。
var PresetRanks = []PresetRank{
	{ID: "movie-ustop", Title: "电影北美票房榜", Path: "/douban/movie/ustop", URL: "https://rsshub.app/douban/movie/ustop"},
	{ID: "movie-weekly", Title: "一周口碑电影榜", Path: "/douban/movie/weekly", URL: "https://rsshub.app/douban/movie/weekly"},
	{ID: "movie-real-time", Title: "实时热门电影", Path: "/douban/movie/weekly/movie_real_time_hotest", URL: "https://rsshub.app/douban/movie/weekly/movie_real_time_hotest"},
	{ID: "show-domestic", Title: "热门综艺", Path: "/douban/movie/weekly/show_domestic", URL: "https://rsshub.app/douban/movie/weekly/show_domestic"},
	{ID: "movie-hot-gaia", Title: "热门电影", Path: "/douban/movie/weekly/movie_hot_gaia", URL: "https://rsshub.app/douban/movie/weekly/movie_hot_gaia"},
	{ID: "tv-hot", Title: "热门电视剧", Path: "/douban/movie/weekly/tv_hot", URL: "https://rsshub.app/douban/movie/weekly/tv_hot"},
	{ID: "movie-top250", Title: "电影TOP10", Path: "/douban/movie/weekly/movie_top250", URL: "https://rsshub.app/douban/movie/weekly/movie_top250"},
	{ID: "movie-top250-full", Title: "电影TOP250", Path: "/douban/list/movie_top250", URL: "https://rsshub.app/douban/list/movie_top250"},
}

func presetRankByID(id string) (PresetRank, bool) {
	for _, r := range PresetRanks {
		if r.ID == id {
			return r, true
		}
	}
	return PresetRank{}, false
}

// Config 定义 DoubanRankPlus 完整持久化配置（全部 JSON 键名与原 Python 版保持完全兼容）。
type Config struct {
	Enabled            bool     `json:"enabled"`
	Cron               string   `json:"cron"`
	OnlyOnce           bool     `json:"onlyonce"`
	Proxy              bool     `json:"proxy"`
	RSSHubHost         string   `json:"rsshub_host,omitempty"`
	Vote               float64  `json:"vote"`
	Ranks              []string `json:"ranks"`
	RSSAddrs           string   `json:"rss_addrs"`
	Clear              bool     `json:"clear"`
	ClearUnrecognized  bool     `json:"clear_unrecognized"`
	ReleaseYear        int      `json:"release_year"`
	SleepTime          string   `json:"sleep_time"`
	IsSeasonsAll       bool     `json:"is_seasons_all"`
	IsOnlyMovies       bool     `json:"is_only_movies"`
	HistoryType        string   `json:"history_type"`
	IsExitIPRateLimit  bool     `json:"is_exit_ip_rate_limit"`
	MigrateFromURL     string   `json:"migrate_from_url"`
	MigrateAPIToken    string   `json:"migrate_api_token"`
	MigrateOnce        bool     `json:"migrate_once"`
	SubscribeUsername  string   `json:"subscribe_username,omitempty"`
}

// DefaultConfig 返回默认配置（与原 Python 版默认行为一致）。
func DefaultConfig() Config {
	return Config{
		Enabled:           false,
		Cron:              "",
		OnlyOnce:          false,
		Proxy:             false,
		RSSHubHost:        "",
		Vote:              0.0,
		Ranks:             []string{},
		RSSAddrs:          "",
		Clear:             false,
		ClearUnrecognized: false,
		ReleaseYear:       0,
		SleepTime:         "3,10",
		IsSeasonsAll:      true,
		IsOnlyMovies:      false,
		HistoryType:       HistoryTypeLatest,
		IsExitIPRateLimit: false,
		MigrateFromURL:    "",
		MigrateAPIToken:   "",
		MigrateOnce:       false,
		SubscribeUsername: pluginName,
	}
}

// EffectiveCron 返回实际生效的 5 段 Cron 表达式（留空时沿用原版每天 08:00）。
func (c Config) EffectiveCron() string {
	expr := strings.TrimSpace(c.Cron)
	if expr == "" {
		return defaultCronExpr
	}
	return expr
}

// ValidateCronExpr 校验标准 5 段 Cron 表达式（允许留空以使用默认值）。
func ValidateCronExpr(expr string) error {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil
	}
	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return fmt.Errorf("需要 5 段字段（分 时 日 月 周），当前为 %d 段", len(fields))
	}
	bounds := [5][2]int{
		{0, 59}, // minute
		{0, 23}, // hour
		{1, 31}, // day of month
		{1, 12}, // month
		{0, 7},  // day of week
	}
	for i, field := range fields {
		minV, maxV := bounds[i][0], bounds[i][1]
		for _, part := range strings.Split(field, ",") {
			if part == "" {
				return fmt.Errorf("第 %d 段存在空项", i+1)
			}
			rangePart := part
			if strings.Contains(part, "/") {
				segs := strings.Split(part, "/")
				if len(segs) != 2 || segs[1] == "" {
					return fmt.Errorf("第 %d 段步长格式无效: %s", i+1, part)
				}
				step, err := strconv.Atoi(segs[1])
				if err != nil || step <= 0 {
					return fmt.Errorf("第 %d 段步长必须为正整数: %s", i+1, part)
				}
				rangePart = segs[0]
			}
			if rangePart == "*" {
				continue
			}
			if strings.Contains(rangePart, "-") {
				segs := strings.Split(rangePart, "-")
				if len(segs) != 2 {
					return fmt.Errorf("第 %d 段范围格式无效: %s", i+1, part)
				}
				start, err1 := strconv.Atoi(segs[0])
				end, err2 := strconv.Atoi(segs[1])
				if err1 != nil || err2 != nil || start < minV || end > maxV || start > end {
					return fmt.Errorf("第 %d 段范围越界(%d-%d): %s", i+1, minV, maxV, part)
				}
				continue
			}
			v, err := strconv.Atoi(rangePart)
			if err != nil || v < minV || v > maxV {
				return fmt.Errorf("第 %d 段数值越界(%d-%d): %s", i+1, minV, maxV, part)
			}
		}
	}
	return nil
}

// ParseSleepRange 解析随机休眠范围（兼容中英文逗号，非法时回退 3,10）。
func (c Config) ParseSleepRange() (int, int) {
	raw := strings.TrimSpace(c.SleepTime)
	if raw == "" {
		return 3, 10
	}
	raw = strings.ReplaceAll(raw, "，", ",")
	parts := strings.Split(raw, ",")
	if len(parts) != 2 {
		return 3, 10
	}
	minS, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
	maxS, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
	if err1 != nil || err2 != nil || minS < 0 || maxS < minS {
		return 3, 10
	}
	if maxS > 120 {
		maxS = 120
	}
	return minS, maxS
}

// ResolveFeedSpecs 合并自定义 rss_addrs 与内置勾选 ranks，输出完整待拉取清单。
func (c Config) ResolveFeedSpecs() []FeedSpec {
	host := strings.TrimRight(strings.TrimSpace(c.RSSHubHost), "/")
	if host == "" {
		host = defaultRSSHubHost
	}
	out := make([]FeedSpec, 0, len(c.Ranks)+4)
	for _, line := range strings.Split(c.RSSAddrs, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		spec := ParseFeedLine(trimmed)
		if spec.URL != "" {
			out = append(out, spec)
		}
	}
	for _, rankID := range c.Ranks {
		if r, ok := presetRankByID(strings.TrimSpace(rankID)); ok {
			out = append(out, FeedSpec{
				Raw:   host + r.Path,
				URL:   host + r.Path,
				Label: r.Title,
			})
		}
	}
	return out
}

// toMap 将 Config 转换为宿主持久化字典（键名对齐原 Python 版）。
func (c Config) toMap() map[string]any {
	ranks := c.Ranks
	if ranks == nil {
		ranks = []string{}
	}
	return map[string]any{
		"enabled":               c.Enabled,
		"cron":                  strings.TrimSpace(c.Cron),
		"onlyonce":              c.OnlyOnce,
		"proxy":                 c.Proxy,
		"rsshub_host":           strings.TrimRight(strings.TrimSpace(c.RSSHubHost), "/"),
		"vote":                  c.Vote,
		"ranks":                 ranks,
		"rss_addrs":             c.RSSAddrs,
		"clear":                 c.Clear,
		"clear_unrecognized":    c.ClearUnrecognized,
		"release_year":          c.ReleaseYear,
		"sleep_time":            c.SleepTime,
		"is_seasons_all":        c.IsSeasonsAll,
		"is_only_movies":        c.IsOnlyMovies,
		"history_type":          c.HistoryType,
		"is_exit_ip_rate_limit": c.IsExitIPRateLimit,
		"migrate_from_url":      strings.TrimRight(strings.TrimSpace(c.MigrateFromURL), "/"),
		"migrate_api_token":     strings.TrimSpace(c.MigrateAPIToken),
		"migrate_once":          c.MigrateOnce,
		"subscribe_username":    strings.TrimSpace(c.SubscribeUsername),
	}
}

// mergeConfigFromMap 宽容解析宿主/旧版 Python 配置（兼容字符串数字、数组/换行 rss_addrs 及旧版 _is_only_movies 拼写）。
func mergeConfigFromMap(base Config, raw map[string]any) Config {
	cfg := base
	if len(raw) == 0 {
		return cfg
	}
	if v, ok := raw["enabled"]; ok {
		cfg.Enabled = anyToBool(v, cfg.Enabled)
	}
	if v, ok := raw["cron"]; ok {
		cfg.Cron = strings.TrimSpace(anyToString(v))
	}
	if v, ok := raw["onlyonce"]; ok {
		cfg.OnlyOnce = anyToBool(v, cfg.OnlyOnce)
	}
	if v, ok := raw["proxy"]; ok {
		cfg.Proxy = anyToBool(v, cfg.Proxy)
	}
	if v, ok := raw["rsshub_host"]; ok {
		cfg.RSSHubHost = strings.TrimRight(strings.TrimSpace(anyToString(v)), "/")
	}
	if v, ok := raw["vote"]; ok {
		if f, fok := anyToFloat(v); fok && !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 {
			cfg.Vote = f
		}
	}
	if v, ok := raw["ranks"]; ok {
		cfg.Ranks = anyToStringSlice(v)
	}
	if v, ok := raw["rss_addrs"]; ok {
		switch arr := v.(type) {
		case string:
			cfg.RSSAddrs = arr
		case []any, []string:
			cfg.RSSAddrs = strings.Join(anyToStringSlice(arr), "\n")
		}
	}
	if v, ok := raw["clear"]; ok {
		cfg.Clear = anyToBool(v, cfg.Clear)
	}
	if v, ok := raw["clear_unrecognized"]; ok {
		cfg.ClearUnrecognized = anyToBool(v, cfg.ClearUnrecognized)
	}
	if v, ok := raw["release_year"]; ok {
		if iv, iok := anyToInt(v); iok && iv >= 0 {
			cfg.ReleaseYear = iv
		}
	}
	if v, ok := raw["sleep_time"]; ok {
		s := strings.TrimSpace(anyToString(v))
		if s != "" {
			cfg.SleepTime = s
		}
	}
	if v, ok := raw["is_seasons_all"]; ok {
		cfg.IsSeasonsAll = anyToBool(v, cfg.IsSeasonsAll)
	}
	if v, ok := raw["is_only_movies"]; ok {
		cfg.IsOnlyMovies = anyToBool(v, cfg.IsOnlyMovies)
	} else if v, ok := raw["_is_only_movies"]; ok {
		// 兼容原 Python 版 migrate-config 中的拼写差异
		cfg.IsOnlyMovies = anyToBool(v, cfg.IsOnlyMovies)
	}
	if v, ok := raw["history_type"]; ok {
		ht := strings.TrimSpace(anyToString(v))
		switch ht {
		case HistoryTypeLatest, HistoryTypeRecognized, HistoryTypeUnrecognized, HistoryTypeAll:
			cfg.HistoryType = ht
		}
	}
	if v, ok := raw["is_exit_ip_rate_limit"]; ok {
		cfg.IsExitIPRateLimit = anyToBool(v, cfg.IsExitIPRateLimit)
	}
	if v, ok := raw["migrate_from_url"]; ok {
		cfg.MigrateFromURL = strings.TrimRight(strings.TrimSpace(anyToString(v)), "/")
	}
	if v, ok := raw["migrate_api_token"]; ok {
		cfg.MigrateAPIToken = strings.TrimSpace(anyToString(v))
	}
	if v, ok := raw["migrate_once"]; ok {
		cfg.MigrateOnce = anyToBool(v, cfg.MigrateOnce)
	}
	if v, ok := raw["subscribe_username"]; ok {
		u := strings.TrimSpace(anyToString(v))
		if u != "" {
			cfg.SubscribeUsername = u
		}
	}
	if cfg.Ranks == nil {
		cfg.Ranks = []string{}
	}
	if cfg.HistoryType == "" {
		cfg.HistoryType = HistoryTypeLatest
	}
	if cfg.SleepTime == "" {
		cfg.SleepTime = "3,10"
	}
	if cfg.SubscribeUsername == "" {
		cfg.SubscribeUsername = pluginName
	}
	return cfg
}

func anyToString(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}

func anyToBool(v any, fallback bool) bool {
	if v == nil {
		return fallback
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		s := strings.ToLower(strings.TrimSpace(x))
		if s == "true" || s == "1" || s == "yes" || s == "on" {
			return true
		}
		if s == "false" || s == "0" || s == "no" || s == "off" || s == "" {
			return false
		}
		return fallback
	case float64:
		return x != 0
	case int:
		return x != 0
	case int64:
		return x != 0
	default:
		return fallback
	}
}

func anyToInt(v any) (int, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return int(i), true
		}
		if f, err := x.Float64(); err == nil {
			return int(f), true
		}
		return 0, false
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, true
		}
		if i, err := strconv.Atoi(s); err == nil {
			return i, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return int(f), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func anyToFloat(v any) (float64, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, true
		}
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func anyToStringSlice(v any) []string {
	if v == nil {
		return []string{}
	}
	switch x := v.(type) {
	case []string:
		out := make([]string, 0, len(x))
		for _, s := range x {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
		return out
	case []any:
		out := make([]string, 0, len(x))
		for _, item := range x {
			if t := strings.TrimSpace(anyToString(item)); t != "" {
				out = append(out, t)
			}
		}
		return out
	case string:
		parts := strings.Split(x, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if t := strings.TrimSpace(p); t != "" {
				out = append(out, t)
			}
		}
		return out
	default:
		return []string{}
	}
}
