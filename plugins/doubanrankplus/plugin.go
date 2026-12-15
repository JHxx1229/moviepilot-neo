package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

// DoubanRankPlusPlugin 实现豆瓣榜单Plus Go 外挂插件。
type DoubanRankPlusPlugin struct {
	mu         sync.RWMutex
	cfg        Config
	host       HostAPI
	runLock    sync.Mutex
	histMu     sync.Mutex
	wg         sync.WaitGroup
	cancelMu   sync.Mutex
	cancelRun  context.CancelFunc
	progress   RunProgress
	clearFlag  bool
	clearUnrec bool
	httpClient *http.Client
	nowFunc    func() time.Time
	sleepFunc  func(ctx context.Context, minSec, maxSec int) error
}

// NewPlugin 创建默认未启用的 DoubanRankPlus 插件实例。
func NewPlugin() *DoubanRankPlusPlugin {
	return &DoubanRankPlusPlugin{
		cfg: DefaultConfig(),
	}
}

func (p *DoubanRankPlusPlugin) now() time.Time {
	if p.nowFunc != nil {
		return p.nowFunc()
	}
	return time.Now()
}

func (p *DoubanRankPlusPlugin) getConfig() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.cfg
	cp.Ranks = append([]string(nil), p.cfg.Ranks...)
	return cp
}

func (p *DoubanRankPlusPlugin) getHost() HostAPI {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.host
}

func (p *DoubanRankPlusPlugin) setCancelFunc(fn context.CancelFunc) {
	p.cancelMu.Lock()
	p.cancelRun = fn
	p.cancelMu.Unlock()
}

func (p *DoubanRankPlusPlugin) cancelActiveRun() bool {
	p.cancelMu.Lock()
	fn := p.cancelRun
	p.cancelMu.Unlock()
	if fn != nil {
		fn()
		return true
	}
	return false
}

// startRefreshAsync 同步抢占运行锁并设置运行态与取消函数后再派发后台协程，杜绝并发竞态与 35s UDS 超时。
func (p *DoubanRankPlusPlugin) startRefreshAsync(dryRun bool) bool {
	if !p.runLock.TryLock() {
		return false
	}
	runCtx, cancel := context.WithCancel(context.Background())
	p.setCancelFunc(cancel)
	p.updateProgress(true, "", 0, 0, 0, 0)
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.runRefreshLocked(runCtx, cancel, dryRun)
	}()
	return true
}

func (p *DoubanRankPlusPlugin) updateProgress(running bool, feed string, feedIdx, feedsTotal, itemIdx, itemsTotal int) {
	p.mu.Lock()
	p.progress.Running = running
	p.progress.CurrentFeed = feed
	p.progress.FeedIndex = feedIdx
	p.progress.FeedsTotal = feedsTotal
	p.progress.ItemIndex = itemIdx
	p.progress.ItemsTotal = itemsTotal
	p.mu.Unlock()
}

func (p *DoubanRankPlusPlugin) finishProgress(stats RunStats) {
	cp := stats
	p.mu.Lock()
	p.progress.Running = false
	p.progress.CurrentFeed = ""
	p.progress.LastRun = &cp
	p.mu.Unlock()
}

func (p *DoubanRankPlusPlugin) getProgress() RunProgress {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.progress
	if p.progress.LastRun != nil {
		lr := *p.progress.LastRun
		cp.LastRun = &lr
	}
	return cp
}

func (p *DoubanRankPlusPlugin) consumeClearFlags() (bool, bool) {
	p.mu.Lock()
	a, b := p.clearFlag, p.clearUnrec
	p.clearFlag = false
	p.clearUnrec = false
	p.mu.Unlock()
	return a, b
}

func (p *DoubanRankPlusPlugin) Manifest() pluginsdk.Manifest {
	return pluginsdk.Manifest{
		APIVersion:       pluginsdk.CurrentAPIVersion,
		Runtime:          pluginsdk.RuntimeBinary,
		ID:               pluginID,
		StorageNamespace: pluginID,
		Name:             pluginName,
		Version:          pluginVersion,
		MinCoreVersion:   "2.0.0",
		Description:      "豆瓣热门榜单增强版（Go 原生移植）：支持 8 大热门榜与自定义 RSS 路径/类型分流、评分与年份过滤、豆瓣限流自动降级、Emby 缺季查重与旧 MP 一键迁移。",
		Author:           "boeto (Go port)",
		AuthorURL:        "https://github.com/boeto/MoviePilot-Plugins",
		Icon:             "icon.png",
		Label:            "豆瓣,榜单,自动订阅",
		Order:            30,
		AuthLevel:        1,
		Binary:           "doubanrankplus",
		Permissions: []string{
			pluginsdk.PermKVRead,
			pluginsdk.PermKVWrite,
			pluginsdk.PermConfigRead,
			pluginsdk.PermConfigWrite,
			pluginsdk.PermSubscribeRead,
			pluginsdk.PermSubscribeWrite,
			pluginsdk.PermMediaServerRead,
			pluginsdk.PermMediaRecognize,
			pluginsdk.PermMetadataRead,
			pluginsdk.PermUIESM,
		},
		Resources: pluginsdk.ResourcesSpec{MaxMemoryMB: 256},
		UI: pluginsdk.UISpec{
			Mode:          pluginsdk.RenderModeHybrid,
			ESMEntry:      "ui/dist/index.mjs",
			MountProtocol: pluginsdk.MountProtocolLegacyReact,
		},
	}
}

func (p *DoubanRankPlusPlugin) Init(ctx context.Context, host *pluginsdk.HostClient, req pluginsdk.InitRequest) (*pluginsdk.InitResponse, error) {
	cfg := mergeConfigFromMap(DefaultConfig(), req.Config)
	triggerOnce := cfg.OnlyOnce || cfg.MigrateOnce
	clearAll := cfg.Clear
	clearUnrec := cfg.ClearUnrecognized

	if clearAll || clearUnrec || cfg.OnlyOnce {
		cfg.Clear = false
		cfg.ClearUnrecognized = false
		cfg.OnlyOnce = false
	}

	p.mu.Lock()
	if host != nil {
		p.host = host
	}
	p.cfg = cfg
	p.clearFlag = clearAll
	p.clearUnrec = clearUnrec
	enabled := p.cfg.Enabled
	nav := p.sidebarNavLocked()
	crons := p.cronJobsLocked()
	p.mu.Unlock()

	if (clearAll || clearUnrec || triggerOnce) && host != nil && !cfg.MigrateOnce {
		_ = host.ConfigSave(ctx, cfg.toMap())
	}

	pluginsdk.LogInfo("DoubanRankPlus 插件已初始化", map[string]any{
		"enabled": enabled,
		"ranks":   len(cfg.Ranks),
		"feeds":   len(cfg.ResolveFeedSpecs()),
	})

	if triggerOnce {
		p.startRefreshAsync(false)
	}

	return &pluginsdk.InitResponse{
		OK:         true,
		Enabled:    enabled,
		SidebarNav: nav,
		CronJobs:   crons,
	}, nil
}

func (p *DoubanRankPlusPlugin) RuntimeStatus(_ context.Context) (bool, []pluginsdk.SidebarNavItem, []pluginsdk.CronJobSpec) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg.Enabled, p.sidebarNavLocked(), p.cronJobsLocked()
}

func (p *DoubanRankPlusPlugin) sidebarNavLocked() []pluginsdk.SidebarNavItem {
	if !p.cfg.Enabled {
		return nil
	}
	return []pluginsdk.SidebarNavItem{
		{
			NavKey:     "main",
			Title:      pluginName,
			Icon:       "sparkles",
			Section:    "automation",
			Permission: "manage",
			Order:      30,
		},
	}
}

func (p *DoubanRankPlusPlugin) cronJobsLocked() []pluginsdk.CronJobSpec {
	if !p.cfg.Enabled {
		return nil
	}
	return []pluginsdk.CronJobSpec{
		{
			ID:     pluginID,
			Name:   "豆瓣榜单Plus定时刷新",
			Expr:   p.cfg.EffectiveCron(),
			Action: "/run",
		},
	}
}

// OnCron 异步派发后台刷新，避免多榜单休眠超过宿主 UDS 35s RPC 超时窗口。
func (p *DoubanRankPlusPlugin) OnCron(_ context.Context, _ string) error {
	if !p.getConfig().Enabled {
		return nil
	}
	if !p.startRefreshAsync(false) {
		pluginsdk.LogInfo("豆瓣榜单Plus定时触发跳过：已有刷新任务正在运行")
	}
	return nil
}

func (p *DoubanRankPlusPlugin) Stop(ctx context.Context) error {
	p.cancelActiveRun()
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	waitCtx := ctx
	var cancel context.CancelFunc
	if waitCtx == nil {
		waitCtx, cancel = context.WithTimeout(context.Background(), 2500*time.Millisecond)
		defer cancel()
	} else if _, hasDeadline := waitCtx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(waitCtx, 2500*time.Millisecond)
		defer cancel()
	}
	select {
	case <-done:
	case <-waitCtx.Done():
	}
	pluginsdk.LogInfo("DoubanRankPlus 插件正在停止")
	return nil
}

func (p *DoubanRankPlusPlugin) loadHistory(ctx context.Context) ([]HistoryRecord, error) {
	p.histMu.Lock()
	defer p.histMu.Unlock()
	host := p.getHost()
	if host == nil {
		return []HistoryRecord{}, nil
	}
	var list []HistoryRecord
	found, err := host.KVGet(ctx, historyKVKey, &list)
	if err != nil {
		return nil, err
	}
	if !found || list == nil {
		return []HistoryRecord{}, nil
	}
	return list, nil
}

func (p *DoubanRankPlusPlugin) saveHistory(ctx context.Context, list []HistoryRecord) error {
	p.histMu.Lock()
	defer p.histMu.Unlock()
	host := p.getHost()
	if host == nil {
		return nil
	}
	if list == nil {
		list = []HistoryRecord{}
	}
	return host.KVSet(ctx, historyKVKey, list)
}

func (p *DoubanRankPlusPlugin) HandleAction(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	switch {
	case req.Action == "/config" && req.Method == http.MethodGet:
		return pluginsdk.OK(p.getConfig())
	case req.Action == "/config" && (req.Method == http.MethodPost || req.Method == http.MethodPut):
		return p.apiSaveConfig(ctx, req)
	case req.Action == "/overview" && req.Method == http.MethodGet:
		return p.apiOverview(ctx)
	case req.Action == "/status" && req.Method == http.MethodGet:
		return pluginsdk.OK(p.getProgress())
	case req.Action == "/ranks" && req.Method == http.MethodGet:
		return pluginsdk.OK(PresetRanks)
	case req.Action == "/run" && req.Method == http.MethodPost:
		return p.apiRun(ctx, req)
	case req.Action == "/stop" && req.Method == http.MethodPost:
		stopped := p.cancelActiveRun()
		msg := "已发送停止信号"
		if !stopped {
			msg = "当前没有正在运行的刷新任务"
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: msg, Data: map[string]any{"stopped": stopped}})
	case req.Action == "/history" && req.Method == http.MethodGet:
		return p.apiHistory(ctx, req)
	case req.Action == "/history" && req.Method == http.MethodDelete:
		return p.apiDeleteHistory(ctx, req)
	case req.Action == "/delete_history" && (req.Method == http.MethodGet || req.Method == http.MethodDelete):
		return p.apiDeleteHistory(ctx, req)
	case req.Action == "/migrate" && req.Method == http.MethodPost:
		return p.apiMigrate(ctx, req)
	case req.Action == "/migrate-config" && req.Method == http.MethodGet:
		cfgMap := p.getConfig().toMap()
		delete(cfgMap, "migrate_api_token")
		delete(cfgMap, "migrate_from_url")
		delete(cfgMap, "migrate_once")
		return pluginsdk.OK(cfgMap)
	case req.Action == "/migrate-history" && req.Method == http.MethodGet:
		list, err := p.loadHistory(ctx)
		if err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.OK(list)
	default:
		return nil
	}
}

func (p *DoubanRankPlusPlugin) apiSaveConfig(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var raw map[string]any
	if err := json.Unmarshal(req.Body, &raw); err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{Success: false, Message: "配置 JSON 解析失败: " + err.Error()})
	}
	next := mergeConfigFromMap(p.getConfig(), raw)
	if err := ValidateCronExpr(next.Cron); err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{Success: false, Message: "执行周期 Cron 表达式无效: " + err.Error()})
	}
	triggerOnce := next.OnlyOnce || next.MigrateOnce
	clearAll := next.Clear
	clearUnrec := next.ClearUnrecognized

	next.OnlyOnce = false
	next.Clear = false
	next.ClearUnrecognized = false

	p.mu.Lock()
	p.cfg = next
	if clearAll {
		p.clearFlag = true
	}
	if clearUnrec {
		p.clearUnrec = true
	}
	host := p.host
	p.mu.Unlock()

	if host != nil {
		if err := host.ConfigSave(ctx, next.toMap()); err != nil {
			return pluginsdk.Fail("持久化配置失败: " + err.Error())
		}
	}

	// 若用户仅勾选清理历史未勾选立即运行，在无运行中任务时立即执行清理；若有运行中任务则保留标志待下次刷新生效
	clearDeferred := false
	if (clearAll || clearUnrec) && !triggerOnce {
		if p.runLock.TryLock() {
			func() {
				defer p.runLock.Unlock()
				if clearAll {
					p.consumeClearFlags()
					_ = p.saveHistory(ctx, []HistoryRecord{})
				} else if clearUnrec {
					p.consumeClearFlags()
					if list, err := p.loadHistory(ctx); err == nil {
						filtered := make([]HistoryRecord, 0, len(list))
						for _, h := range list {
							if h.Status != StatusUnrecognized {
								filtered = append(filtered, h)
							}
						}
						_ = p.saveHistory(ctx, filtered)
					}
				}
			}()
		} else {
			clearDeferred = true
		}
	}

	triggered := false
	if triggerOnce {
		triggered = p.startRefreshAsync(false)
	}

	msg := "配置已保存"
	if triggerOnce {
		if triggered {
			msg = "配置已保存，已触发后台立即运行"
		} else {
			msg = "配置已保存（已有刷新任务正在运行，未重复启动）"
		}
	} else if clearDeferred {
		msg = "配置已保存（当前有刷新任务运行中，历史清理已延后至下次刷新执行）"
	}
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: msg, Data: next})
}

func (p *DoubanRankPlusPlugin) apiRun(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var body struct {
		DryRun bool `json:"dry_run"`
		Async  bool `json:"async"`
	}
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &body)
	}
	if body.Async {
		if !p.startRefreshAsync(body.DryRun) {
			return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: false, Message: "已有刷新任务正在运行中"})
		}
		msg := "已启动后台榜单刷新任务"
		if body.DryRun {
			msg = "已启动后台 Dry-Run 模拟任务"
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: msg})
	}
	res := p.RunRefresh(ctx, body.DryRun)
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: res.Success, Message: res.Message, Data: res})
}

func (p *DoubanRankPlusPlugin) apiMigrate(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var body struct {
		MigrateFromURL  string `json:"migrate_from_url"`
		MigrateAPIToken string `json:"migrate_api_token"`
	}
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &body)
	}
	res := p.MigrateFromOldMP(ctx, body.MigrateFromURL, body.MigrateAPIToken)
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: res.Success, Message: res.Message, Data: res})
}

func computeHistoryStats(list []HistoryRecord, feedsCount int) map[string]any {
	total := len(list)
	recognized := 0
	unrecognized := 0
	added := 0
	mediaExists := 0
	subExists := 0
	filtered := 0
	for _, h := range list {
		if h.Status == StatusUnrecognized {
			unrecognized++
		} else {
			recognized++
		}
		switch h.Status {
		case StatusSubscriptionAdded:
			added++
		case StatusMediaExists:
			mediaExists++
		case StatusSubscriptionExists:
			subExists++
		case StatusYearNotMatch, StatusRatingNotMatch:
			filtered++
		}
	}
	return map[string]any{
		"total":        total,
		"recognized":   recognized,
		"unrecognized": unrecognized,
		"added":        added,
		"media_exists": mediaExists,
		"sub_exists":   subExists,
		"filtered":     filtered,
		"feeds_count":  feedsCount,
	}
}

func sortHistoryDesc(list []HistoryRecord) []HistoryRecord {
	cp := append([]HistoryRecord(nil), list...)
	sort.SliceStable(cp, func(i, j int) bool {
		return cp[i].TimeFull > cp[j].TimeFull
	})
	return cp
}

func (p *DoubanRankPlusPlugin) apiOverview(ctx context.Context) *pluginsdk.ActionResponse {
	cfg := p.getConfig()
	list, err := p.loadHistory(ctx)
	if err != nil {
		list = []HistoryRecord{}
	}
	sorted := sortHistoryDesc(list)
	feeds := cfg.ResolveFeedSpecs()
	return pluginsdk.OK(map[string]any{
		"config":       cfg,
		"preset_ranks": PresetRanks,
		"feeds":        feeds,
		"stats":        computeHistoryStats(sorted, len(feeds)),
		"progress":     p.getProgress(),
		"history":      sorted,
	})
}

func (p *DoubanRankPlusPlugin) apiHistory(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	list, err := p.loadHistory(ctx)
	if err != nil {
		return pluginsdk.Fail(err.Error())
	}
	sorted := sortHistoryDesc(list)
	viewType := strings.TrimSpace(req.Query["type"])
	if viewType == "" {
		viewType = p.getConfig().HistoryType
	}
	statusFilter := strings.TrimSpace(req.Query["status"])
	search := strings.ToLower(strings.TrimSpace(req.Query["q"]))

	out := make([]HistoryRecord, 0, len(sorted))
	for _, h := range sorted {
		switch viewType {
		case HistoryTypeRecognized, "recognized":
			if h.Status == StatusUnrecognized {
				continue
			}
		case HistoryTypeUnrecognized, "unrecognized":
			if h.Status != StatusUnrecognized {
				continue
			}
		}
		if statusFilter != "" && statusFilter != "all" && h.Status != statusFilter {
			continue
		}
		if search != "" {
			if !strings.Contains(strings.ToLower(h.Title), search) &&
				!strings.Contains(strings.ToLower(h.DoubanID), search) &&
				!strings.Contains(strings.ToLower(h.TMDBID), search) {
				continue
			}
		}
		out = append(out, h)
	}
	if (viewType == HistoryTypeLatest || viewType == "latest") && len(out) > 12 {
		out = out[:12]
	}
	return pluginsdk.OK(map[string]any{
		"items": out,
		"stats": computeHistoryStats(sorted, len(p.getConfig().ResolveFeedSpecs())),
	})
}

func (p *DoubanRankPlusPlugin) apiDeleteHistory(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	if !p.runLock.TryLock() {
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: false,
			Message: "当前有刷新任务正在运行，请停止或等待完成后再清理历史",
		})
	}
	defer p.runLock.Unlock()

	key := strings.TrimSpace(req.Query["key"])
	mode := strings.TrimSpace(req.Query["mode"]) // all | unrecognized | single
	if key == "" && mode == "" && len(req.Body) > 0 {
		var body struct {
			Key  string `json:"key"`
			Mode string `json:"mode"`
		}
		_ = json.Unmarshal(req.Body, &body)
		key = strings.TrimSpace(body.Key)
		mode = strings.TrimSpace(body.Mode)
	}

	list, err := p.loadHistory(ctx)
	if err != nil {
		return pluginsdk.Fail(err.Error())
	}

	switch {
	case mode == "all":
		if err := p.saveHistory(ctx, []HistoryRecord{}); err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: fmt.Sprintf("已清空全部 %d 条历史记录", len(list))})
	case mode == "unrecognized":
		kept := make([]HistoryRecord, 0, len(list))
		deleted := 0
		for _, h := range list {
			if h.Status == StatusUnrecognized {
				deleted++
				continue
			}
			kept = append(kept, h)
		}
		if err := p.saveHistory(ctx, kept); err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: fmt.Sprintf("已清理 %d 条未识别历史", deleted)})
	case key != "":
		kept := make([]HistoryRecord, 0, len(list))
		deleted := 0
		for _, h := range list {
			if h.Unique == key {
				deleted++
				continue
			}
			kept = append(kept, h)
		}
		if deleted == 0 {
			return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: false, Message: "未找到对应历史记录"})
		}
		if err := p.saveHistory(ctx, kept); err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: "删除成功"})
	default:
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{Success: false, Message: "缺少 key 或 mode 参数"})
	}
}

// UISchema 提供标准声明式 JSON 降级视图（当 ESM 未就绪或命令行校验时仍可完整配置与运行）。
func (p *DoubanRankPlusPlugin) UISchema(ctx context.Context) (*pluginsdk.UISchema, error) {
	cfg := p.getConfig()
	list, _ := p.loadHistory(ctx)
	stats := computeHistoryStats(list, len(cfg.ResolveFeedSpecs()))
	rankOpts := make([]pluginsdk.UIOption, 0, len(PresetRanks))
	for _, r := range PresetRanks {
		rankOpts = append(rankOpts, pluginsdk.UIOption{Label: r.Title, Value: r.ID})
	}
	return &pluginsdk.UISchema{
		SchemaVersion: pluginsdk.UISchemaVersion,
		PluginID:      pluginID,
		Title:         pluginName,
		Subtitle:      "豆瓣热门榜单增强版（Go 原生移植）",
		RenderMode:    pluginsdk.RenderModeHybrid,
		ESMEntry:      "ui/dist/index.mjs",
		HeaderActions: []pluginsdk.UIActionButton{
			{ID: "run_now", Label: "立即刷新榜单", Variant: "primary", Action: "/run", Method: http.MethodPost, Payload: map[string]any{"async": true}},
			{ID: "dry_run", Label: "Dry-Run 模拟", Variant: "secondary", Action: "/run", Method: http.MethodPost, Payload: map[string]any{"dry_run": true, "async": true}},
		},
		KPIs: []pluginsdk.KPICard{
			{ID: "total", Label: "历史总计", Value: fmt.Sprintf("%v", stats["total"])},
			{ID: "recognized", Label: "已识别", Value: fmt.Sprintf("%v", stats["recognized"]), Tone: "success"},
			{ID: "unrecognized", Label: "未识别", Value: fmt.Sprintf("%v", stats["unrecognized"]), Tone: "warning"},
			{ID: "feeds", Label: "榜单数量", Value: fmt.Sprintf("%v", stats["feeds_count"]), Tone: "info"},
		},
		Tabs: []pluginsdk.UITab{
			{
				ID:    "settings",
				Label: "基础配置",
				Sections: []pluginsdk.UISection{
					{
						ID:           "base_form",
						Kind:         pluginsdk.SectionKindForm,
						Title:        "榜单与过滤策略",
						DataAction:   "/config",
						SubmitAction: "/config",
						SubmitMethod: http.MethodPost,
						Fields: []pluginsdk.UIFormField{
							{Key: "enabled", Label: "启用插件", Type: "boolean", Default: cfg.Enabled},
							{Key: "cron", Label: "执行周期 (Cron)", Type: "cron", Default: cfg.Cron, Placeholder: "留空默认每天 08:00 (0 8 * * *)"},
							{Key: "sleep_time", Label: "随机休眠范围 (秒)", Type: "text", Default: cfg.SleepTime, Placeholder: "3,10"},
							{Key: "vote", Label: "最低评分", Type: "number", Default: cfg.Vote},
							{Key: "release_year", Label: "最早年份", Type: "number", Default: cfg.ReleaseYear},
							{Key: "proxy", Label: "使用宿主代理抓 RSS", Type: "boolean", Default: cfg.Proxy},
							{Key: "is_seasons_all", Label: "订阅剧集全季度", Type: "boolean", Default: cfg.IsSeasonsAll},
							{Key: "is_only_movies", Label: "只订阅电影", Type: "boolean", Default: cfg.IsOnlyMovies},
							{Key: "is_exit_ip_rate_limit", Label: "豆瓣限流时立即结束", Type: "boolean", Default: cfg.IsExitIPRateLimit},
							{Key: "ranks", Label: "热门榜单", Type: "multiselect", Default: cfg.Ranks, Options: rankOpts, ColSpan: 2},
							{Key: "rsshub_host", Label: "自定义 RSSHub 域名", Type: "text", Default: cfg.RSSHubHost, Placeholder: "默认 https://rsshub.app", ColSpan: 2},
							{Key: "rss_addrs", Label: "自定义榜单地址", Type: "textarea", Default: cfg.RSSAddrs, ColSpan: 2},
						},
					},
				},
			},
		},
	}, nil
}
