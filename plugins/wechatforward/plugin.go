package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

const eventQueueCapacity = 256

// WeChatForwardPlugin 实现微信消息转发 Go 原生外挂插件。
type WeChatForwardPlugin struct {
	mu           sync.RWMutex
	configSaveMu sync.Mutex
	cfg          Config
	rules        *compiledRules
	host         HostAPI
	wecom        *WeComClient
	nowFunc      func() time.Time

	tokenMu     sync.Mutex
	tokenKVMu   sync.Mutex
	tokenAppMu  sync.Mutex
	tokenAppLks map[int]*sync.Mutex
	tokens      map[int]WeComTokenEntry

	histMu  sync.Mutex
	histSeq atomic.Uint64

	extraMu          sync.Mutex
	extraDedupLoaded bool
	extraDedup       map[string]string

	workerMu      sync.Mutex
	workerStarted bool
	workerStopped bool
	workerCtx     context.Context
	workerCancel  context.CancelFunc
	eventCh       chan NoticeInput
	workerWg      sync.WaitGroup
}

// NewPlugin 创建默认未启用的 WeChatForward 插件实例。
func NewPlugin() *WeChatForwardPlugin {
	def := DefaultConfig()
	rules, _ := CompileConfigRules(def)
	return &WeChatForwardPlugin{
		cfg:         def,
		rules:       rules,
		wecom:       &WeComClient{},
		tokens:      make(map[int]WeComTokenEntry),
		tokenAppLks: make(map[int]*sync.Mutex),
		extraDedup:  make(map[string]string),
		eventCh:     make(chan NoticeInput, eventQueueCapacity),
	}
}

func (p *WeChatForwardPlugin) appTokenLock(appID int) *sync.Mutex {
	p.tokenAppMu.Lock()
	defer p.tokenAppMu.Unlock()
	if p.tokenAppLks == nil {
		p.tokenAppLks = make(map[int]*sync.Mutex)
	}
	lk, ok := p.tokenAppLks[appID]
	if !ok {
		lk = &sync.Mutex{}
		p.tokenAppLks[appID] = lk
	}
	return lk
}

func (p *WeChatForwardPlugin) now() time.Time {
	if p.nowFunc != nil {
		return p.nowFunc()
	}
	return time.Now()
}

func (p *WeChatForwardPlugin) getConfig() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg.Clone()
}

func (p *WeChatForwardPlugin) getCompiledRules() *compiledRules {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.rules
}

func (p *WeChatForwardPlugin) getHost() HostAPI {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.host
}

func (p *WeChatForwardPlugin) ensureWorkerStarted() {
	p.workerMu.Lock()
	defer p.workerMu.Unlock()
	if p.workerStarted || p.workerStopped {
		return
	}
	if p.eventCh == nil {
		p.eventCh = make(chan NoticeInput, eventQueueCapacity)
	}
	p.workerCtx, p.workerCancel = context.WithCancel(context.Background())
	p.workerStarted = true
	p.workerWg.Add(1)
	go p.runEventWorker(p.workerCtx)
}

func (p *WeChatForwardPlugin) runEventWorker(ctx context.Context) {
	defer p.workerWg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case in := <-p.eventCh:
			evCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			p.ProcessNotice(evCtx, in)
			cancel()
		}
	}
}

func (p *WeChatForwardPlugin) triggerAsyncRebuildTokens(targetAppID int) {
	p.ensureWorkerStarted()
	p.workerMu.Lock()
	if p.workerStopped || p.workerCtx == nil {
		p.workerMu.Unlock()
		return
	}
	baseCtx := p.workerCtx
	p.workerWg.Add(1)
	p.workerMu.Unlock()

	go func() {
		defer p.workerWg.Done()
		rCtx, cancel := context.WithTimeout(baseCtx, 30*time.Second)
		defer cancel()
		p.RebuildTokens(rCtx, targetAppID)
	}()
}

func (p *WeChatForwardPlugin) Manifest() pluginsdk.Manifest {
	return pluginsdk.Manifest{
		APIVersion:       pluginsdk.CurrentAPIVersion,
		Runtime:          pluginsdk.RuntimeBinary,
		ID:               pluginID,
		StorageNamespace: pluginID,
		Name:             pluginName,
		Version:          pluginVersion,
		MinCoreVersion:   "2.0.0",
		Description:      "微信消息转发（Go 原生移植）：监听系统通知事件，按正则将消息精准转发至多个企业微信应用，支持忽略 userid、特定消息指定用户、自定义额外消息（防重复/订阅查重/订阅完成查历史）及规则推演测试。",
		Author:           "thsrite (Go port)",
		AuthorURL:        "https://github.com/thsrite/MoviePilot-Plugins",
		Icon:             "icon.png",
		Label:            "消息通知,企业微信,正则转发",
		Order:            16,
		AuthLevel:        1,
		Binary:           "wechatforward",
		Permissions: []string{
			pluginsdk.PermKVRead,
			pluginsdk.PermKVWrite,
			pluginsdk.PermConfigRead,
			pluginsdk.PermConfigWrite,
			pluginsdk.PermNotifyRead,
			pluginsdk.PermSubscribeRead,
			pluginsdk.PermUIESM,
		},
		Events:    []string{pluginsdk.EventNoticeMessage},
		Resources: pluginsdk.ResourcesSpec{MaxMemoryMB: 128},
		UI: pluginsdk.UISpec{
			Mode:          pluginsdk.RenderModeHybrid,
			ESMEntry:      "ui/dist/index.mjs",
			MountProtocol: pluginsdk.MountProtocolLegacyReact,
		},
	}
}

func (p *WeChatForwardPlugin) Init(ctx context.Context, host *pluginsdk.HostClient, req pluginsdk.InitRequest) (*pluginsdk.InitResponse, error) {
	p.configSaveMu.Lock()
	defer p.configSaveMu.Unlock()

	prevCfg := p.getConfig()
	cfg, err := mergeConfigFromMap(DefaultConfig(), req.Config)
	if err != nil {
		pluginsdk.LogWarn("解析持久化配置出现异常，已回退默认配置", map[string]any{"error": err.Error()})
		cfg = DefaultConfig()
	}
	// 兼容宿主热更新重入 Init 时携带脱敏哨兵 "******"
	_ = restoreMaskedSecrets(&cfg, prevCfg)

	// 启动加载采用单条容错编译：坏正则仅跳过该条并记录警告，不瘫痪其余合法应用的转发
	rules, warnings := CompileConfigRulesLenient(cfg)
	for _, w := range warnings {
		pluginsdk.LogWarn("启动加载跳过无效转发规则", map[string]any{"warning": w})
	}

	needRebuild := cfg.Rebuild
	if cfg.Rebuild {
		cfg.Rebuild = false
	}

	p.mu.Lock()
	if host != nil {
		p.host = host
	}
	p.cfg = cfg
	p.rules = rules
	enabled := p.cfg.Enabled
	nav := p.sidebarNavLocked()
	p.mu.Unlock()

	if needRebuild && host != nil {
		_ = host.ConfigSave(ctx, cfg.toMap())
	}

	// 启动阶段仅在内存 Token 缓存为空时从 KV 恢复（避免宿主重调 Init 时旧 KV 覆写热缓存），并按需异步重建
	p.loadTokensFromKVIfEmpty(ctx)
	p.pruneStaleTokens(prevCfg, cfg)
	p.ensureWorkerStarted()
	if enabled && needRebuild && len(cfg.WeChatConfs) > 0 {
		p.triggerAsyncRebuildTokens(0)
	}

	pluginsdk.LogInfo("WeChatForward 插件已初始化", map[string]any{
		"enabled":  enabled,
		"apps":     len(cfg.WeChatConfs),
		"warnings": len(warnings),
	})

	return &pluginsdk.InitResponse{
		OK:         true,
		Enabled:    enabled,
		SidebarNav: nav,
	}, nil
}

func (p *WeChatForwardPlugin) RuntimeStatus(_ context.Context) (bool, []pluginsdk.SidebarNavItem, []pluginsdk.CronJobSpec) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg.Enabled, p.sidebarNavLocked(), nil
}

func (p *WeChatForwardPlugin) sidebarNavLocked() []pluginsdk.SidebarNavItem {
	if !p.cfg.Enabled {
		return nil
	}
	return []pluginsdk.SidebarNavItem{
		{
			NavKey:     "main",
			Title:      pluginName,
			Icon:       "activity",
			Section:    "automation",
			Permission: "manage",
			Order:      32,
		},
	}
}

// OnEvent 接收宿主派发的 notice.message 通知事件并立即入队异步转发（<1ms 返回，绝不触发 2s 事件投递超时）。
func (p *WeChatForwardPlugin) OnEvent(_ context.Context, ev pluginsdk.PluginEvent) error {
	if ev.Type != pluginsdk.EventNoticeMessage {
		return nil
	}
	if !p.getConfig().Enabled {
		return nil
	}
	in := noticeInputFromPayload(ev.Payload)
	if strings.TrimSpace(in.Title) == "" {
		return nil
	}
	p.ensureWorkerStarted()

	p.workerMu.Lock()
	stopped := p.workerStopped
	ch := p.eventCh
	p.workerMu.Unlock()
	if stopped || ch == nil {
		return nil
	}
	select {
	case ch <- in:
	default:
		pluginsdk.LogWarn("微信转发内部事件队列已满，丢弃通知", map[string]any{"title": in.Title})
	}
	return nil
}

func (p *WeChatForwardPlugin) Stop(ctx context.Context) error {
	p.workerMu.Lock()
	p.workerStopped = true
	cancel := p.workerCancel
	p.workerMu.Unlock()
	if cancel != nil {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		p.workerWg.Wait()
		close(done)
	}()

	waitCtx := ctx
	var waitCancel context.CancelFunc
	if waitCtx == nil {
		waitCtx, waitCancel = context.WithTimeout(context.Background(), 2500*time.Millisecond)
		defer waitCancel()
	} else if _, hasDeadline := waitCtx.Deadline(); !hasDeadline {
		waitCtx, waitCancel = context.WithTimeout(waitCtx, 2500*time.Millisecond)
		defer waitCancel()
	}
	select {
	case <-done:
	case <-waitCtx.Done():
	}
	pluginsdk.LogInfo("WeChatForward 插件已停止")
	return nil
}

func noticeInputFromPayload(payload map[string]any) NoticeInput {
	if len(payload) == 0 {
		return NoticeInput{}
	}
	return NoticeInput{
		Channel:  strings.TrimSpace(anyToString(payload["channel"])),
		MType:    strings.TrimSpace(anyToString(payload["mtype"])),
		Title:    strings.TrimSpace(anyToString(payload["title"])),
		Text:     anyToString(payload["text"]),
		Image:    strings.TrimSpace(anyToString(payload["image"])),
		Link:     strings.TrimSpace(anyToString(payload["link"])),
		UserID:   strings.TrimSpace(anyToString(payload["userid"])),
		Username: strings.TrimSpace(anyToString(payload["username"])),
	}
}

func (p *WeChatForwardPlugin) loadTokensFromKVIfEmpty(ctx context.Context) {
	p.tokenMu.Lock()
	alreadyLoaded := len(p.tokens) > 0
	p.tokenMu.Unlock()
	if alreadyLoaded {
		return
	}
	host := p.getHost()
	if host == nil {
		return
	}
	var rawMap map[string]map[string]any
	found, err := host.KVGet(ctx, kvKeyWeChatTokens, &rawMap)
	if err != nil || !found || len(rawMap) == 0 {
		return
	}
	loaded := make(map[int]WeComTokenEntry, len(rawMap))
	for k, item := range rawMap {
		appID, err := strconv.Atoi(strings.TrimSpace(k))
		if err != nil || appID <= 0 {
			if iv, ok := anyToInt(item["appid"]); ok && iv > 0 {
				appID = iv
			} else {
				continue
			}
		}
		exp, _ := anyToInt(item["expires_in"])
		updated := strings.TrimSpace(anyToString(item["updated_at"]))
		if updated == "" {
			// 兼容原 Python 版 access_token_time 字段名
			updated = strings.TrimSpace(anyToString(item["access_token_time"]))
		}
		tok := strings.TrimSpace(anyToString(item["access_token"]))
		if tok == "" {
			continue
		}
		loaded[appID] = WeComTokenEntry{
			AppID:       appID,
			Remark:      strings.TrimSpace(anyToString(item["remark"])),
			CorpID:      strings.TrimSpace(anyToString(item["corpid"])),
			SecretHash:  strings.TrimSpace(anyToString(item["secret_hash"])),
			AccessToken: tok,
			ExpiresIn:   exp,
			UpdatedAt:   updated,
		}
	}
	p.tokenMu.Lock()
	if len(p.tokens) == 0 {
		p.tokens = loaded
	}
	p.tokenMu.Unlock()
}

// flushTokensToKV 串行化读取最新内存 Token 快照并落盘至 KV，彻底杜绝并发刷新乱序覆写。
func (p *WeChatForwardPlugin) flushTokensToKV() {
	host := p.getHost()
	if host == nil {
		return
	}
	p.tokenKVMu.Lock()
	defer p.tokenKVMu.Unlock()

	p.tokenMu.Lock()
	snapshot := cloneTokenMap(p.tokens)
	p.tokenMu.Unlock()

	out := make(map[string]WeComTokenEntry, len(snapshot))
	for id, entry := range snapshot {
		out[strconv.Itoa(id)] = entry
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = host.KVSet(flushCtx, kvKeyWeChatTokens, out)
}

func (p *WeChatForwardPlugin) loadHistory(ctx context.Context) ([]ForwardHistoryRecord, error) {
	p.histMu.Lock()
	defer p.histMu.Unlock()
	host := p.getHost()
	if host == nil {
		return []ForwardHistoryRecord{}, nil
	}
	var list []ForwardHistoryRecord
	found, err := host.KVGet(ctx, kvKeyForwardHistory, &list)
	if err != nil {
		return nil, err
	}
	if !found || list == nil {
		return []ForwardHistoryRecord{}, nil
	}
	return pruneAndSortHistory(list, p.now(), p.getConfig().EffectiveHistoryDays()), nil
}

// appendHistory 使用独立 flushCtx 执行 KVGet -> append -> KVSet；
// 若 KVGet 出错绝不覆写 KV，彻底杜绝事件超时/停机取消时清空存量历史记录。
func (p *WeChatForwardPlugin) appendHistory(cfg Config, rec ForwardHistoryRecord) {
	p.histMu.Lock()
	defer p.histMu.Unlock()
	host := p.getHost()
	if host == nil {
		return
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var list []ForwardHistoryRecord
	found, err := host.KVGet(flushCtx, kvKeyForwardHistory, &list)
	if err != nil {
		pluginsdk.LogWarn("读取转发历史失败，跳过本次历史写入以防覆盖存量数据", map[string]any{"error": err.Error()})
		return
	}
	if !found || list == nil {
		list = []ForwardHistoryRecord{}
	}
	list = append(list, rec)
	list = pruneAndSortHistory(list, p.now(), cfg.EffectiveHistoryDays())
	if err := host.KVSet(flushCtx, kvKeyForwardHistory, list); err != nil {
		pluginsdk.LogWarn("持久化转发历史失败", map[string]any{"error": err.Error()})
	}
}

func (p *WeChatForwardPlugin) HandleAction(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	switch {
	case req.Action == "/overview" && req.Method == http.MethodGet:
		return p.apiOverview(ctx)
	case req.Action == "/config" && req.Method == http.MethodGet:
		return p.apiGetConfig(req)
	case req.Action == "/config" && (req.Method == http.MethodPost || req.Method == http.MethodPut):
		return p.apiSaveConfig(ctx, req)
	case req.Action == "/rebuild-tokens" && req.Method == http.MethodPost:
		return p.apiRebuildTokens(ctx, req)
	case req.Action == "/test-send" && req.Method == http.MethodPost:
		return p.apiTestSend(ctx, req)
	case req.Action == "/history" && req.Method == http.MethodGet:
		return p.apiHistory(ctx, req)
	case req.Action == "/history" && req.Method == http.MethodDelete:
		return p.apiDeleteHistory(ctx, req)
	default:
		return nil
	}
}

func (p *WeChatForwardPlugin) apiGetConfig(req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	masked := p.getConfig().MaskedCopy()
	if strings.EqualFold(strings.TrimSpace(req.Query["format"]), "schema") {
		confsJSON, _ := json.MarshalIndent(masked.WeChatConfs, "", "  ")
		return pluginsdk.OK(map[string]any{
			"enabled":       masked.Enabled,
			"rebuild":       false,
			"wechat_proxy":  masked.EffectiveProxy(),
			"history_days":  masked.EffectiveHistoryDays(),
			"ignore_userid": masked.IgnoreUserID,
			"specify_confs": masked.SpecifyConfs,
			"wechat_confs":  string(confsJSON),
		})
	}
	return pluginsdk.OK(masked)
}

func computeStats(history []ForwardHistoryRecord, cfg Config, now time.Time, queueLen int) map[string]any {
	todayPrefix := now.Format("2006-01-02")
	total := len(history)
	today := 0
	successCnt := 0
	failedCnt := 0
	extraCnt := 0
	for _, h := range history {
		if strings.HasPrefix(h.Time, todayPrefix) {
			today++
		}
		if h.Success {
			successCnt++
		} else {
			failedCnt++
		}
		if h.Kind == "extra" {
			extraCnt++
		}
	}
	configuredApps := 0
	for _, app := range cfg.WeChatConfs {
		if app.AppID > 0 && strings.TrimSpace(app.CorpID) != "" && strings.TrimSpace(app.AppSecret) != "" {
			configuredApps++
		}
	}
	return map[string]any{
		"total":           total,
		"today":           today,
		"success":         successCnt,
		"failed":          failedCnt,
		"extra":           extraCnt,
		"apps_total":      len(cfg.WeChatConfs),
		"apps_configured": configuredApps,
		"queue_len":       queueLen,
	}
}

func (p *WeChatForwardPlugin) apiOverview(ctx context.Context) *pluginsdk.ActionResponse {
	cfg := p.getConfig()
	history, err := p.loadHistory(ctx)
	if err != nil {
		history = []ForwardHistoryRecord{}
	}
	p.workerMu.Lock()
	qLen := len(p.eventCh)
	p.workerMu.Unlock()

	return pluginsdk.OK(map[string]any{
		"config":         cfg.MaskedCopy(),
		"token_statuses": p.listTokenStatuses(),
		"stats":          computeStats(history, cfg, p.now(), qLen),
		"history":        history,
	})
}

func (p *WeChatForwardPlugin) apiSaveConfig(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var raw map[string]any
	if err := json.Unmarshal(req.Body, &raw); err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: "配置 JSON 解析失败: " + err.Error(),
		})
	}

	p.configSaveMu.Lock()
	defer p.configSaveMu.Unlock()

	existing := p.getConfig()
	next, err := mergeConfigFromMap(existing, raw)
	if err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: err.Error(),
		})
	}
	if err := restoreMaskedSecrets(&next, existing); err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: err.Error(),
		})
	}

	rules, rerr := CompileConfigRules(next)
	if rerr != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: rerr.Error(),
		})
	}

	needRebuild := next.Rebuild
	next.Rebuild = false

	host := p.getHost()
	if host != nil {
		if err := host.ConfigSave(ctx, next.toMap()); err != nil {
			return pluginsdk.Fail("持久化配置失败: " + err.Error())
		}
	}

	p.mu.Lock()
	p.cfg = next
	p.rules = rules
	p.mu.Unlock()

	// 清理已移除或 corpid/appsecret 发生变化的旧 Token 缓存
	p.pruneStaleTokens(existing, next)

	msg := "配置已保存"
	if needRebuild {
		rCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		statuses := p.RebuildTokens(rCtx, 0)
		cancel()
		okCount, failCount := 0, 0
		for _, st := range statuses {
			if st.Valid && st.Error == "" {
				okCount++
			} else {
				failCount++
			}
		}
		msg = fmt.Sprintf("配置已保存，Token 重建完成（成功 %d 个，失败 %d 个）", okCount, failCount)
	}
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
		Success: true,
		Message: msg,
		Data:    next.MaskedCopy(),
	})
}

func (p *WeChatForwardPlugin) pruneStaleTokens(oldCfg, newCfg Config) {
	oldSecretByApp := make(map[int]string, len(oldCfg.WeChatConfs))
	for _, a := range oldCfg.WeChatConfs {
		oldSecretByApp[a.AppID] = a.AppSecret
	}
	newByApp := make(map[int]WeChatAppConfig, len(newCfg.WeChatConfs))
	for _, a := range newCfg.WeChatConfs {
		newByApp[a.AppID] = a
	}

	p.tokenMu.Lock()
	changed := false
	for appID, tok := range p.tokens {
		na, exists := newByApp[appID]
		wantHash := appSecretFingerprint(na.CorpID, na.AppSecret)
		if !exists || na.CorpID != tok.CorpID || na.AppSecret != oldSecretByApp[appID] || (tok.SecretHash != "" && tok.SecretHash != wantHash) {
			delete(p.tokens, appID)
			changed = true
		}
	}
	p.tokenMu.Unlock()

	if changed {
		p.flushTokensToKV()
	}
}

func (p *WeChatForwardPlugin) apiRebuildTokens(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var body struct {
		AppID int `json:"appid"`
	}
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &body)
	}
	results := p.RebuildTokens(ctx, body.AppID)
	okCount := 0
	failCount := 0
	for _, r := range results {
		if r.Valid && r.Error == "" {
			okCount++
		} else {
			failCount++
		}
	}
	msg := fmt.Sprintf("Token 刷新完成：成功 %d 个，失败 %d 个", okCount, failCount)
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
		Success: failCount == 0 && okCount > 0,
		Message: msg,
		Data:    results,
	})
}

func (p *WeChatForwardPlugin) apiTestSend(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var body struct {
		DryRun   bool   `json:"dry_run"`
		AppID    int    `json:"appid"`
		Channel  string `json:"channel"`
		MType    string `json:"mtype"`
		Title    string `json:"title"`
		Text     string `json:"text"`
		Image    string `json:"image"`
		Link     string `json:"link"`
		UserID   string `json:"userid"`
		Username string `json:"username"`
	}
	if err := json.Unmarshal(req.Body, &body); err != nil {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: "测试请求参数无效: " + err.Error(),
		})
	}
	in := NoticeInput{
		Channel:  strings.TrimSpace(body.Channel),
		MType:    strings.TrimSpace(body.MType),
		Title:    strings.TrimSpace(body.Title),
		Text:     body.Text,
		Image:    strings.TrimSpace(body.Image),
		Link:     strings.TrimSpace(body.Link),
		UserID:   strings.TrimSpace(body.UserID),
		Username: strings.TrimSpace(body.Username),
	}
	if in.Title == "" {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: "测试消息标题不能为空",
		})
	}

	if body.DryRun {
		sim := p.SimulateNotice(in)
		msg := fmt.Sprintf("规则推演完成：命中 %d 条转发动作", len(sim.Matches))
		if sim.SkipReason != "" {
			msg = sim.SkipReason
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: true,
			Message: msg,
			Data:    sim,
		})
	}

	cfg := p.getConfig()
	if body.AppID > 0 {
		var target *WeChatAppConfig
		for i := range cfg.WeChatConfs {
			if cfg.WeChatConfs[i].AppID == body.AppID {
				target = &cfg.WeChatConfs[i]
				break
			}
		}
		if target == nil {
			return pluginsdk.JSON(http.StatusNotFound, pluginsdk.APIResponse{
				Success: false,
				Message: fmt.Sprintf("未找到 appid=%d 对应的微信应用配置", body.AppID),
			})
		}
		if strings.TrimSpace(target.CorpID) == "" || strings.TrimSpace(target.AppSecret) == "" {
			return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
				Success: false,
				Message: "该应用尚未填写 CorpID 或 AppSecret，请先保存后再测试",
			})
		}
		ok := p.deliverAppMessage(ctx, cfg, *target, in.Title, in.Text, in.Image, in.Link, in.UserID, "test")
		if !ok {
			return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
				Success: false,
				Message: "测试消息发送失败，请查看转发历史中的错误详情或插件日志",
			})
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: true,
			Message: fmt.Sprintf("已向应用 %d (%s) 发送测试消息", target.AppID, target.Remark),
		})
	}

	// 按当前正则与额外消息规则真实发送一次（与 Dry-Run 保持相同 channel 过滤语义，即使开关暂未开启也允许管理员测试路由）
	if in.Channel != "" && !isWeChatChannel(in.Channel) {
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: false,
			Message: fmt.Sprintf("渠道 %q 非企业微信通道，已按路由规则跳过发送", in.Channel),
		})
	}
	rules := p.getCompiledRules()
	if rules == nil || len(rules.Apps) == 0 {
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{
			Success: false,
			Message: "尚未配置任何企业微信应用",
		})
	}
	sent := p.dispatchWithRules(ctx, cfg, in, "test")
	if sent == 0 {
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: false,
			Message: "未命中任何已完整配置凭据的微信应用或额外消息规则（或发送失败）",
		})
	}
	return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
		Success: true,
		Message: fmt.Sprintf("测试转发完成，共成功发送 %d 条", sent),
		Data:    map[string]any{"sent": sent},
	})
}

func (p *WeChatForwardPlugin) apiHistory(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	list, err := p.loadHistory(ctx)
	if err != nil {
		return pluginsdk.Fail(err.Error())
	}
	appFilter := strings.TrimSpace(req.Query["appid"])
	statusFilter := strings.ToLower(strings.TrimSpace(req.Query["status"]))
	kindFilter := strings.ToLower(strings.TrimSpace(req.Query["kind"]))
	search := strings.ToLower(strings.TrimSpace(req.Query["q"]))

	out := make([]ForwardHistoryRecord, 0, len(list))
	for _, h := range list {
		if appFilter != "" && strconv.Itoa(h.AppID) != appFilter {
			continue
		}
		if statusFilter == "success" && !h.Success {
			continue
		}
		if statusFilter == "failed" && h.Success {
			continue
		}
		if kindFilter != "" && kindFilter != "all" && strings.ToLower(h.Kind) != kindFilter {
			continue
		}
		if search != "" {
			if !strings.Contains(strings.ToLower(h.Title), search) &&
				!strings.Contains(strings.ToLower(h.Text), search) &&
				!strings.Contains(strings.ToLower(h.UserID), search) &&
				!strings.Contains(strings.ToLower(h.Remark), search) &&
				!strings.Contains(strconv.Itoa(h.AppID), search) {
				continue
			}
		}
		out = append(out, h)
	}
	return pluginsdk.OK(map[string]any{
		"items": out,
		"total": len(out),
	})
}

func (p *WeChatForwardPlugin) apiDeleteHistory(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	mode := strings.TrimSpace(req.Query["mode"])
	id := strings.TrimSpace(req.Query["id"])
	if mode == "" && id == "" && len(req.Body) > 0 {
		var body struct {
			Mode string `json:"mode"`
			ID   string `json:"id"`
		}
		_ = json.Unmarshal(req.Body, &body)
		mode = strings.TrimSpace(body.Mode)
		id = strings.TrimSpace(body.ID)
	}

	p.histMu.Lock()
	defer p.histMu.Unlock()
	host := p.getHost()
	if host == nil {
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: "已清理"})
	}
	var list []ForwardHistoryRecord
	_, err := host.KVGet(ctx, kvKeyForwardHistory, &list)
	if err != nil {
		return pluginsdk.Fail("读取历史记录失败，已中止删除以防数据异常: " + err.Error())
	}

	switch {
	case mode == "all":
		if err := host.KVSet(ctx, kvKeyForwardHistory, []ForwardHistoryRecord{}); err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{
			Success: true,
			Message: fmt.Sprintf("已清空全部 %d 条转发历史", len(list)),
		})
	case id != "":
		kept := make([]ForwardHistoryRecord, 0, len(list))
		deleted := 0
		for _, h := range list {
			effID := h.ID
			if effID == "" {
				effID = fmt.Sprintf("%s-%d-%s", h.Time, h.AppID, h.Title)
			}
			if effID == id {
				deleted++
				continue
			}
			kept = append(kept, h)
		}
		if deleted == 0 {
			return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: false, Message: "未找到对应历史记录"})
		}
		if err := host.KVSet(ctx, kvKeyForwardHistory, kept); err != nil {
			return pluginsdk.Fail(err.Error())
		}
		return pluginsdk.JSON(http.StatusOK, pluginsdk.APIResponse{Success: true, Message: "删除成功"})
	default:
		return pluginsdk.JSON(http.StatusBadRequest, pluginsdk.APIResponse{Success: false, Message: "缺少 id 或 mode=all 参数"})
	}
}

// UISchema 提供标准声明式 JSON 降级视图（ESM 不可用或命令行校验时仍可完整配置与测试）。
func (p *WeChatForwardPlugin) UISchema(ctx context.Context) (*pluginsdk.UISchema, error) {
	cfg := p.getConfig().MaskedCopy()
	list, _ := p.loadHistory(ctx)
	stats := computeStats(list, cfg, p.now(), 0)
	confsJSON, _ := json.MarshalIndent(cfg.WeChatConfs, "", "  ")

	return &pluginsdk.UISchema{
		SchemaVersion: pluginsdk.UISchemaVersion,
		PluginID:      pluginID,
		Title:         pluginName,
		Subtitle:      "根据正则将通知消息精准转发至多个企业微信应用（Go 原生移植）",
		RenderMode:    pluginsdk.RenderModeHybrid,
		ESMEntry:      "ui/dist/index.mjs",
		HeaderActions: []pluginsdk.UIActionButton{
			{ID: "rebuild_tokens", Label: "重建 Token 缓存", Variant: "secondary", Action: "/rebuild-tokens", Method: http.MethodPost, Payload: map[string]any{}},
		},
		KPIs: []pluginsdk.KPICard{
			{ID: "total", Label: "转发历史", Value: fmt.Sprintf("%v", stats["total"])},
			{ID: "success", Label: "成功发送", Value: fmt.Sprintf("%v", stats["success"]), Tone: "success"},
			{ID: "failed", Label: "发送失败", Value: fmt.Sprintf("%v", stats["failed"]), Tone: "warning"},
			{ID: "apps", Label: "已配置应用", Value: fmt.Sprintf("%v/%v", stats["apps_configured"], stats["apps_total"]), Tone: "info"},
		},
		Tabs: []pluginsdk.UITab{
			{
				ID:    "settings",
				Label: "转发配置",
				Sections: []pluginsdk.UISection{
					{
						ID:           "base_form",
						Kind:         pluginsdk.SectionKindForm,
						Title:        "基础与企业微信转发规则",
						DataAction:   "/config?format=schema",
						SubmitAction: "/config",
						SubmitMethod: http.MethodPost,
						Fields: []pluginsdk.UIFormField{
							{Key: "enabled", Label: "开启转发", Type: "boolean", Default: cfg.Enabled},
							{Key: "rebuild", Label: "保存后重建 Token 缓存", Type: "boolean", Default: false},
							{Key: "history_days", Label: "保留历史天数", Type: "number", Default: cfg.HistoryDays},
							{Key: "wechat_proxy", Label: "微信代理地址", Type: "text", Default: cfg.EffectiveProxy(), Placeholder: defaultWeChatProxy},
							{Key: "ignore_userid", Label: "忽略 userid 正则", Type: "text", Default: cfg.IgnoreUserID, Placeholder: "开始下载|添加下载任务失败", ColSpan: 2},
							{Key: "specify_confs", Label: "特定消息指定用户 (title > text > userid)", Type: "textarea", Default: cfg.SpecifyConfs, ColSpan: 2},
							{Key: "wechat_confs", Label: "微信应用配置 JSON", Type: "textarea", Default: string(confsJSON), ColSpan: 2},
						},
					},
				},
			},
		},
	}, nil
}
