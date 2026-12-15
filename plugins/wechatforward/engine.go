package main

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

var (
	reExtractUserFrom   = regexp.MustCompile(`(?m)来自用户：([^\r\n]+)`)
	reExtractUserStar   = regexp.MustCompile(`(?m)\*用户\*：([^\r\n]+)`)
	reExtractUserPlain  = regexp.MustCompile(`(?m)用户：([^\r\n]+)`)
	reSeasonToken       = regexp.MustCompile(`S(\d{1,2})`)
	reEpisodeRangeToken = regexp.MustCompile(`E(\d{1,4})-E(\d{1,4})`)
	reEpisodeToken      = regexp.MustCompile(`E(\d{1,4})`)
	reSeasonOnlyToken   = regexp.MustCompile(`^S(\d{1,2})$`)
	reYearSuffix        = regexp.MustCompile(`\s*\((\d{4})\)\s*$`)
)

// HostAPI 抽象插件对宿主能力桥的全部依赖，便于单测与真实 UDS HostClient 切换。
type HostAPI interface {
	KVGet(ctx context.Context, key string, dst any) (bool, error)
	KVSet(ctx context.Context, key string, value any) error
	ConfigSave(ctx context.Context, cfg map[string]any) error
	ListSubscribes(ctx context.Context, username string) ([]pluginsdk.SubscribeItem, error)
	ListSubscribeHistory(ctx context.Context, limit int) ([]pluginsdk.SubscribeHistoryItem, error)
}

// NoticeInput 描述一条待评估/转发的系统通知事件载荷。
type NoticeInput struct {
	Channel  string `json:"channel,omitempty"`
	MType    string `json:"mtype,omitempty"`
	Title    string `json:"title"`
	Text     string `json:"text,omitempty"`
	Image    string `json:"image,omitempty"`
	Link     string `json:"link,omitempty"`
	UserID   string `json:"userid,omitempty"`
	Username string `json:"username,omitempty"`
}

// ForwardHistoryRecord 记录每次转发/额外消息/测试发送详情（兼容原 Python 字段并补充状态诊断）。
type ForwardHistoryRecord struct {
	ID      string `json:"id"`
	Time    string `json:"time"` // 2006-01-02 15:04:05
	AppID   int    `json:"appid"`
	Remark  string `json:"remark,omitempty"`
	UserID  string `json:"userid"`
	Title   string `json:"title"`
	Text    string `json:"text,omitempty"`
	Kind    string `json:"kind,omitempty"`     // forward | extra | test
	MsgType string `json:"msg_type,omitempty"` // text | news
	Success bool   `json:"success"`
	ErrMsg  string `json:"err_msg,omitempty"`
}

// SimulationMatch 描述单条规则推演命中的转发动作。
type SimulationMatch struct {
	AppID         int    `json:"appid"`
	Remark        string `json:"remark,omitempty"`
	Kind          string `json:"kind"` // forward | extra
	Pattern       string `json:"pattern"`
	ResolvedUser  string `json:"resolved_userid"`
	MsgType       string `json:"msg_type"`
	RenderedTitle string `json:"rendered_title"`
	Note          string `json:"note,omitempty"`
}

// SimulationResult 描述规则 Dry-Run 推演结果。
type SimulationResult struct {
	SkippedChannel bool              `json:"skipped_channel,omitempty"`
	SkipReason     string            `json:"skip_reason,omitempty"`
	ParsedTitle    string            `json:"parsed_title,omitempty"`
	Matches        []SimulationMatch `json:"matches"`
}

func isWeChatChannel(channel string) bool {
	s := strings.ToLower(strings.TrimSpace(channel))
	if s == "" {
		return true
	}
	return s == "wechat" || s == "wecom" ||
		strings.Contains(s, "wechat") || strings.Contains(s, "wecom") ||
		strings.Contains(s, "企业微信") || strings.Contains(s, "企微")
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isActionWordToken(tok string) bool {
	switch strings.TrimSpace(tok) {
	case "开始下载", "已添加订阅", "已完成订阅", "订阅完成", "入库完成", "已入库", "新媒体入库":
		return true
	default:
		return false
	}
}

func stripTitlePrefixes(title string) string {
	s := strings.TrimSpace(title)
	prefixes := []string{
		"📌", "✅", "🎬", "⚠️", "📥", "🔔", "🆕",
		"新增订阅：", "新增订阅:",
		"订阅完成：", "订阅完成:",
		"入库完成：", "入库完成:",
		"新媒体入库：", "新媒体入库:",
		"开始下载：", "开始下载:",
	}
	for {
		changed := false
		for _, pfx := range prefixes {
			if strings.HasPrefix(s, pfx) {
				s = strings.TrimSpace(strings.TrimPrefix(s, pfx))
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return s
}

// ParseMediaTitle 提取媒体展示名并格式化季集（完整对齐原版 __parse_tv_title 与 Go 通知前缀）。
func ParseMediaTitle(title string) string {
	s := stripTitlePrefixes(title)
	parts := strings.Fields(s)
	kept := make([]string, 0, len(parts))
	for _, tok := range parts {
		if isActionWordToken(tok) {
			continue
		}
		kept = append(kept, tok)
	}
	return ConvertSeasonEpisode(strings.TrimSpace(strings.Join(kept, " ")))
}

// ConvertSeasonEpisode 将 S02 E01-E22 / S02E01-E22 转换为「第2季 第01-22集」，
// 正确处理含连字符片名（如 Spider-Man）并避免误伤 PS5 / AE86 等普通词。
func ConvertSeasonEpisode(text string) string {
	// 1. 替换带词边界保护的季号 S01 -> 第1季（允许紧跟 E 如 S01E05，不允许紧跟其它字母或前置字母数字如 PS5）
	out := replaceWithBoundary(text, reSeasonToken, true, func(groups []string) string {
		n, err := strconv.Atoi(groups[1])
		if err != nil {
			return groups[0]
		}
		return fmt.Sprintf("第%d季", n)
	})
	// 2. 先替换集数范围 E01-E22 -> 第01-22集（不依赖 Count("-") == 1，兼容含连字符剧名）
	out = replaceWithBoundary(out, reEpisodeRangeToken, false, func(groups []string) string {
		a, err1 := strconv.Atoi(groups[1])
		b, err2 := strconv.Atoi(groups[2])
		if err1 != nil || err2 != nil {
			return groups[0]
		}
		return fmt.Sprintf("第%02d-%02d集", a, b)
	})
	// 3. 再替换剩余单集 E05 -> 第5集
	out = replaceWithBoundary(out, reEpisodeToken, false, func(groups []string) string {
		n, err := strconv.Atoi(groups[1])
		if err != nil {
			return groups[0]
		}
		return fmt.Sprintf("第%d集", n)
	})
	return out
}

func replaceWithBoundary(s string, re *regexp.Regexp, allowTrailingE bool, fn func(groups []string) string) string {
	locs := re.FindAllStringSubmatchIndex(s, -1)
	if len(locs) == 0 {
		return s
	}
	var sb strings.Builder
	last := 0
	for _, loc := range locs {
		start, end := loc[0], loc[1]
		// 检查左侧边界：不能紧贴 ASCII 字母/数字（如 PS5 / AE86）
		if start > 0 && isASCIIAlphaNum(s[start-1]) {
			continue
		}
		// 检查右侧边界：不能紧贴数字或其他字母（季号允许紧跟 E/e 如 S01E05）
		if end < len(s) {
			next := s[end]
			if next >= '0' && next <= '9' {
				continue
			}
			if (next >= 'a' && next <= 'z') || (next >= 'A' && next <= 'Z') {
				if !(allowTrailingE && (next == 'E' || next == 'e')) {
					continue
				}
			}
		}
		groups := make([]string, len(loc)/2)
		for i := 0; i < len(loc); i += 2 {
			if loc[i] >= 0 && loc[i+1] >= 0 {
				groups[i/2] = s[loc[i]:loc[i+1]]
			}
		}
		sb.WriteString(s[last:start])
		sb.WriteString(fn(groups))
		last = end
	}
	sb.WriteString(s[last:])
	return sb.String()
}

func extractUserFromNotice(text, fallbackUsername, fallbackUserID string) string {
	for _, re := range []*regexp.Regexp{reExtractUserFrom, reExtractUserStar, reExtractUserPlain} {
		if m := re.FindStringSubmatch(text); len(m) >= 2 {
			if u := strings.TrimSpace(m[1]); u != "" {
				return u
			}
		}
	}
	if u := strings.TrimSpace(fallbackUsername); u != "" {
		return u
	}
	return strings.TrimSpace(fallbackUserID)
}

func userInList(target string, list []string) bool {
	t := strings.TrimSpace(target)
	if t == "" {
		return false
	}
	for _, u := range list {
		if strings.TrimSpace(u) == t {
			return true
		}
	}
	return false
}

func isSubscribeCompleteTitle(title string) bool {
	return strings.Contains(title, "已完成订阅") || strings.Contains(title, "订阅完成")
}

// extractBaseMediaAndSeason 从通知标题提取规范片名（含可选年份）与季号，用于精确匹配订阅历史避免短片名子串误命中。
func extractBaseMediaAndSeason(title string) (baseName string, season int) {
	s := stripTitlePrefixes(title)
	parts := strings.Fields(s)
	kept := make([]string, 0, len(parts))
	for _, tok := range parts {
		if isActionWordToken(tok) {
			continue
		}
		if m := reSeasonOnlyToken.FindStringSubmatch(tok); len(m) == 2 {
			if sn, err := strconv.Atoi(m[1]); err == nil && sn > 0 {
				season = sn
				continue
			}
		}
		kept = append(kept, tok)
	}
	return strings.TrimSpace(strings.Join(kept, " ")), season
}

func normalizeCompareTitle(s string) string {
	var sb strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if unicode.IsSpace(r) {
			sb.WriteByte(' ')
			continue
		}
		sb.WriteRune(unicode.ToLower(r))
	}
	return strings.Join(strings.Fields(sb.String()), " ")
}

func matchSubscribeHistoryTitle(sub pluginsdk.SubscribeHistoryItem, title string) bool {
	name := strings.TrimSpace(sub.Name)
	year := strings.TrimSpace(sub.Year)
	if name == "" {
		return false
	}
	nameYear := name
	if year != "" {
		nameYear = fmt.Sprintf("%s (%s)", name, year)
	}
	if fmt.Sprintf("%s 已完成订阅", nameYear) == title {
		return true
	}
	if sub.Season > 0 && fmt.Sprintf("%s S%02d 已完成订阅", nameYear, sub.Season) == title {
		return true
	}

	// 规范化剥离前缀/动作词/季号后执行精确片名比对，杜绝短名子串误命中他人订阅
	parsedBase, parsedSeason := extractBaseMediaAndSeason(title)
	if parsedBase == "" {
		return false
	}
	if parsedSeason > 0 && sub.Season > 0 && parsedSeason != sub.Season {
		return false
	}
	normBase := normalizeCompareTitle(parsedBase)
	if normBase == normalizeCompareTitle(nameYear) {
		return true
	}
	// 当通知标题不含年份时，允许与不含年份的订阅名精确相等
	if year != "" && !reYearSuffix.MatchString(parsedBase) && normBase == normalizeCompareTitle(name) {
		return true
	}
	return false
}

func resolveSpecifyUserID(rules []compiledSpecifyRule, title, text, currentUserID string) (string, string) {
	for _, r := range rules {
		if r.TitleRe.MatchString(title) && (r.TextRe.MatchString(text) || r.TextRe.MatchString(title)) {
			return r.UserID, r.Raw
		}
	}
	return currentUserID, ""
}

// SimulateNotice 仅执行内存规则推演，不发出任何网络请求（供前端「规则推演」测试与单测复用）。
func (p *WeChatForwardPlugin) SimulateNotice(in NoticeInput) SimulationResult {
	res := SimulationResult{
		ParsedTitle: ParseMediaTitle(in.Title),
		Matches:     []SimulationMatch{},
	}
	if in.Channel != "" && !isWeChatChannel(in.Channel) {
		res.SkippedChannel = true
		res.SkipReason = fmt.Sprintf("渠道 %q 非企业微信通道，已跳过", in.Channel)
		return res
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		res.SkipReason = "消息标题为空，不会触发转发"
		return res
	}
	rules := p.getCompiledRules()
	if rules == nil || len(rules.Apps) == 0 {
		res.SkipReason = "尚未配置任何企业微信应用"
		return res
	}

	for _, car := range rules.Apps {
		if car.PatternRe != nil && car.PatternRe.MatchString(title) {
			targetUser := strings.TrimSpace(in.UserID)
			note := ""
			if rules.IgnoreUserIDRe != nil && rules.IgnoreUserIDRe.MatchString(title) {
				targetUser = ""
				note = "命中忽略 userid 正则，将发给 @all"
			} else if specUser, specRule := resolveSpecifyUserID(rules.SpecifyRules, title, in.Text, targetUser); specRule != "" {
				targetUser = specUser
				note = "命中指定用户规则: " + specRule
			}
			if targetUser == "" {
				targetUser = "@all"
			}
			msgType := "text"
			if strings.TrimSpace(in.Image) != "" {
				msgType = "news"
			}
			if strings.TrimSpace(car.App.CorpID) == "" || strings.TrimSpace(car.App.AppSecret) == "" {
				if note != "" {
					note += "；"
				}
				note += "警告：该应用尚未填写 CorpID/AppSecret，实际运行会跳过"
			}
			res.Matches = append(res.Matches, SimulationMatch{
				AppID:         car.App.AppID,
				Remark:        car.App.Remark,
				Kind:          "forward",
				Pattern:       car.App.Pattern,
				ResolvedUser:  targetUser,
				MsgType:       msgType,
				RenderedTitle: title,
				Note:          note,
			})
		}
		for _, ex := range car.Extras {
			if !ex.PatternRe.MatchString(title) {
				continue
			}
			rendered := strings.ReplaceAll(ex.Raw.Msg, "{name}", res.ParsedTitle)
			extractedUser := extractUserFromNotice(in.Text, in.Username, in.UserID)
			msgType := "text"
			previewTitle := rendered
			note := ""
			if isSubscribeCompleteTitle(title) {
				msgType = "news"
				previewTitle = title
				note = fmt.Sprintf("订阅完成额外消息（摘要：%s），运行时将查询订阅历史匹配订阅人及背景图", rendered)
			} else if extractedUser == "" {
				note = "未从正文中解析到用户，运行时将跳过"
			} else if !userInList(extractedUser, ex.UserIDs) {
				note = fmt.Sprintf("解析用户 %q 不在目标列表 [%s] 中，运行时将跳过", extractedUser, ex.Raw.UserID)
			} else {
				note = fmt.Sprintf("用户 %q 命中目标列表", extractedUser)
			}
			res.Matches = append(res.Matches, SimulationMatch{
				AppID:         car.App.AppID,
				Remark:        car.App.Remark,
				Kind:          "extra",
				Pattern:       ex.Raw.Pattern,
				ResolvedUser:  extractedUser,
				MsgType:       msgType,
				RenderedTitle: previewTitle,
				Note:          note,
			})
		}
	}
	return res
}

// ProcessNotice 执行真实消息正则匹配、Token 刷新、企业微信转发、额外消息派发与历史落盘。
func (p *WeChatForwardPlugin) ProcessNotice(ctx context.Context, in NoticeInput) int {
	cfg := p.getConfig()
	if !cfg.Enabled {
		return 0
	}
	return p.dispatchWithRules(ctx, cfg, in, "forward")
}

func (p *WeChatForwardPlugin) dispatchWithRules(ctx context.Context, cfg Config, in NoticeInput, primaryKind string) int {
	if in.Channel != "" && !isWeChatChannel(in.Channel) {
		return 0
	}
	title := strings.TrimSpace(in.Title)
	if title == "" {
		return 0
	}
	rules := p.getCompiledRules()
	if rules == nil || len(rules.Apps) == 0 {
		return 0
	}

	sentCount := 0
	for _, car := range rules.Apps {
		if ctx.Err() != nil {
			return sentCount
		}
		if strings.TrimSpace(car.App.CorpID) == "" || strings.TrimSpace(car.App.AppSecret) == "" {
			continue
		}

		// 1. 主规则正则匹配转发（每个应用独立计算 targetUserID，互不污染）
		if car.PatternRe != nil && car.PatternRe.MatchString(title) {
			targetUser := strings.TrimSpace(in.UserID)
			if rules.IgnoreUserIDRe != nil && rules.IgnoreUserIDRe.MatchString(title) {
				targetUser = ""
			} else {
				targetUser, _ = resolveSpecifyUserID(rules.SpecifyRules, title, in.Text, targetUser)
			}
			if p.deliverAppMessage(ctx, cfg, car.App, title, in.Text, in.Image, in.Link, targetUser, primaryKind) {
				sentCount++
			}
		}

		// 2. 额外消息规则
		if len(car.Extras) > 0 {
			sentCount += p.processExtraRules(ctx, cfg, car, in)
		}
	}
	return sentCount
}

func (p *WeChatForwardPlugin) ensureExtraDedupLoadedLocked(ctx context.Context, host HostAPI) bool {
	if p.extraDedupLoaded {
		return true
	}
	if p.extraDedup == nil {
		p.extraDedup = make(map[string]string)
	}
	if host == nil {
		p.extraDedupLoaded = true
		return true
	}
	loadCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var kvMap map[string]string
	found, err := host.KVGet(loadCtx, kvKeyExtraMsgDedup, &kvMap)
	if err != nil {
		pluginsdk.LogWarn("读取额外消息去重缓存失败，本次不覆盖 KV", map[string]any{"error": err.Error()})
		return false
	}
	if found && kvMap != nil {
		for k, v := range kvMap {
			if _, exists := p.extraDedup[k]; !exists {
				p.extraDedup[k] = v
			}
		}
	}
	p.extraDedupLoaded = true
	return true
}

func (p *WeChatForwardPlugin) tryReserveExtraDownload(ctx context.Context, host HostAPI, dedupKey string) (allowed bool, prevValue string, hadPrev bool) {
	now := p.now()
	p.extraMu.Lock()
	defer p.extraMu.Unlock()
	_ = p.ensureExtraDedupLoadedLocked(ctx, host)
	if p.extraDedup == nil {
		p.extraDedup = make(map[string]string)
	}
	if prevStr, ok := p.extraDedup[dedupKey]; ok && prevStr != "" {
		if prevTime, perr := time.ParseInLocation("2006-01-02 15:04:05", prevStr, now.Location()); perr == nil {
			if now.Sub(prevTime) < 10*time.Minute {
				return false, prevStr, true
			}
		}
		prevValue = prevStr
		hadPrev = true
	}
	p.extraDedup[dedupKey] = now.Format("2006-01-02 15:04:05")
	return true, prevValue, hadPrev
}

func (p *WeChatForwardPlugin) rollbackExtraDownloadReservation(dedupKey, prevValue string, hadPrev bool) {
	p.extraMu.Lock()
	defer p.extraMu.Unlock()
	if p.extraDedup == nil {
		return
	}
	if hadPrev {
		p.extraDedup[dedupKey] = prevValue
	} else {
		delete(p.extraDedup, dedupKey)
	}
}

func (p *WeChatForwardPlugin) flushExtraDedupToKV(host HostAPI) {
	if host == nil {
		return
	}
	now := p.now()
	cutoff := now.Add(-24 * time.Hour)
	p.extraMu.Lock()
	defer p.extraMu.Unlock()
	if !p.extraDedupLoaded || p.extraDedup == nil {
		return
	}
	for k, ts := range p.extraDedup {
		if t, err := time.ParseInLocation("2006-01-02 15:04:05", ts, now.Location()); err == nil && t.Before(cutoff) {
			delete(p.extraDedup, k)
		}
	}
	snapshot := make(map[string]string, len(p.extraDedup))
	for k, v := range p.extraDedup {
		snapshot[k] = v
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = host.KVSet(flushCtx, kvKeyExtraMsgDedup, snapshot)
}

func (p *WeChatForwardPlugin) processExtraRules(ctx context.Context, cfg Config, car compiledAppRule, in NoticeInput) int {
	title := strings.TrimSpace(in.Title)
	parsedTitle := ParseMediaTitle(title)
	host := p.getHost()

	var (
		sentCount    int
		subHistCache []pluginsdk.SubscribeHistoryItem
		subHistDone  bool
	)

	for _, ex := range car.Extras {
		if ctx.Err() != nil {
			break
		}
		if !ex.PatternRe.MatchString(title) {
			continue
		}
		extraMsg := strings.ReplaceAll(ex.Raw.Msg, "{name}", parsedTitle)
		if strings.TrimSpace(extraMsg) == "" {
			continue
		}

		if isSubscribeCompleteTitle(title) {
			if !subHistDone && host != nil {
				subHistDone = true
				if list, err := host.ListSubscribeHistory(ctx, 200); err == nil {
					subHistCache = list
				}
			}
			matchedUser := ""
			matchedImg := ""
			for _, sub := range subHistCache {
				if matchSubscribeHistoryTitle(sub, title) {
					matchedUser = strings.TrimSpace(sub.Username)
					matchedImg = strings.TrimSpace(sub.Backdrop)
					if matchedImg == "" {
						matchedImg = strings.TrimSpace(sub.Poster)
					}
					break
				}
			}
			if matchedUser == "" {
				matchedUser = extractUserFromNotice(in.Text, in.Username, in.UserID)
			}
			if matchedImg == "" {
				matchedImg = strings.TrimSpace(in.Image)
			}
			if matchedUser != "" && userInList(matchedUser, ex.UserIDs) {
				if p.deliverAppMessage(ctx, cfg, car.App, title, extraMsg, matchedImg, "", matchedUser, "extra") {
					sentCount++
				}
			}
			continue
		}

		userID := extractUserFromNotice(in.Text, in.Username, in.UserID)
		if userID == "" {
			pluginsdk.LogWarn("额外消息未提取到用户，跳过处理", map[string]any{"title": title, "appid": car.App.AppID})
			continue
		}
		if !userInList(userID, ex.UserIDs) {
			continue
		}

		isDownloadStart := strings.Contains(title, "开始下载")
		dedupKey := fmt.Sprintf("%s-%s", userID, parsedTitle)
		var (
			reserved   bool
			prevVal    string
			hadPrevVal bool
		)
		if isDownloadStart {
			// 若该用户存在运行中(state=R)的同剧集订阅，不再发送额外下载消息（对齐原版逻辑）
			if host != nil {
				if subs, serr := host.ListSubscribes(ctx, userID); serr == nil {
					alreadySubTV := false
					for _, sub := range subs {
						if !strings.EqualFold(strings.TrimSpace(sub.State), "R") {
							continue
						}
						if strings.TrimSpace(sub.Type) != "电视剧" && !strings.EqualFold(strings.TrimSpace(sub.Type), "tv") {
							continue
						}
						needle := strings.TrimSpace(sub.Name)
						if strings.TrimSpace(sub.Year) != "" {
							needle = fmt.Sprintf("%s (%s)", needle, strings.TrimSpace(sub.Year))
						}
						if needle != "" && strings.Contains(title, needle) {
							alreadySubTV = true
							break
						}
					}
					if alreadySubTV {
						pluginsdk.LogInfo("用户已订阅该剧集，跳过重复发送开始下载额外消息", map[string]any{
							"user":  userID,
							"title": parsedTitle,
						})
						continue
					}
				}
			}

			// 原子查重并预占位（彻底杜绝并发重复推送与读改写丢更新）
			allowed, pv, hp := p.tryReserveExtraDownload(ctx, host, dedupKey)
			if !allowed {
				pluginsdk.LogInfo("开始下载额外消息 10 分钟内防重复跳过", map[string]any{
					"user":  userID,
					"title": parsedTitle,
				})
				continue
			}
			reserved = true
			prevVal = pv
			hadPrevVal = hp
		}

		if p.deliverAppMessage(ctx, cfg, car.App, extraMsg, "", "", "", userID, "extra") {
			sentCount++
			if reserved {
				p.flushExtraDedupToKV(host)
			}
		} else if reserved {
			p.rollbackExtraDownloadReservation(dedupKey, prevVal, hadPrevVal)
		}
	}
	return sentCount
}

func (p *WeChatForwardPlugin) ensureAppAccessToken(ctx context.Context, cfg Config, app WeChatAppConfig, force bool) (string, error) {
	wantHash := appSecretFingerprint(app.CorpID, app.AppSecret)
	if !force {
		now := p.now()
		p.tokenMu.Lock()
		entry, ok := p.tokens[app.AppID]
		p.tokenMu.Unlock()
		if ok && entry.CorpID == app.CorpID && (entry.SecretHash == "" || entry.SecretHash == wantHash) {
			if valid, _ := entry.isValidAt(now); valid {
				return entry.AccessToken, nil
			}
		}
	}

	// 按 appid 串行化 Token 刷新，避免并发事件/测试/重建触发企业微信 gettoken 限流风暴
	appLock := p.appTokenLock(app.AppID)
	appLock.Lock()
	defer appLock.Unlock()

	// 二次检查缓存：等待锁期间若其他协程刚刷新成功则直接复用
	if !force {
		now := p.now()
		p.tokenMu.Lock()
		entry, ok := p.tokens[app.AppID]
		p.tokenMu.Unlock()
		if ok && entry.CorpID == app.CorpID && (entry.SecretHash == "" || entry.SecretHash == wantHash) {
			if valid, _ := entry.isValidAt(now); valid {
				return entry.AccessToken, nil
			}
		}
	}

	tok, exp, err := p.wecom.FetchAccessToken(ctx, cfg.EffectiveProxy(), app.CorpID, app.AppSecret)
	if err != nil {
		return "", err
	}

	// 写入前二次核验配置未在途变更/删除，防止旧凭据 Token 复活
	latestCfg := p.getConfig()
	stillValid := false
	for _, cur := range latestCfg.WeChatConfs {
		if cur.AppID == app.AppID && cur.CorpID == app.CorpID && appSecretFingerprint(cur.CorpID, cur.AppSecret) == wantHash {
			stillValid = true
			break
		}
	}
	if !stillValid {
		return tok, nil
	}

	entry := WeComTokenEntry{
		AppID:       app.AppID,
		Remark:      app.Remark,
		CorpID:      app.CorpID,
		SecretHash:  wantHash,
		AccessToken: tok,
		ExpiresIn:   exp,
		UpdatedAt:   p.now().Format("2006-01-02 15:04:05"),
	}
	p.tokenMu.Lock()
	if p.tokens == nil {
		p.tokens = make(map[int]WeComTokenEntry)
	}
	p.tokens[app.AppID] = entry
	p.tokenMu.Unlock()

	p.flushTokensToKV()
	return tok, nil
}

func (p *WeChatForwardPlugin) deliverAppMessage(
	ctx context.Context,
	cfg Config,
	app WeChatAppConfig,
	title, text, imageURL, link, userID, kind string,
) bool {
	toUser := strings.TrimSpace(userID)
	if toUser == "" {
		toUser = "@all"
	}
	msgType := "text"
	var payloads []map[string]any
	if strings.TrimSpace(imageURL) != "" {
		msgType = "news"
		payloads = []map[string]any{buildWeComNewsPayload(app.AppID, title, text, imageURL, link, toUser)}
	} else {
		payloads = buildWeComTextPayloads(app.AppID, title, text, toUser)
	}

	var lastErr string
	allSent := true
	for _, payload := range payloads {
		partOK := false
		for attempt := 0; attempt <= weComMaxTokenRetries; attempt++ {
			tok, terr := p.ensureAppAccessToken(ctx, cfg, app, attempt > 0)
			if terr != nil {
				lastErr = terr.Error()
				pluginsdk.LogError("获取企业微信 access_token 失败", map[string]any{
					"appid":  app.AppID,
					"remark": app.Remark,
					"error":  lastErr,
				})
				break
			}
			errCode, errMsg, perr := p.wecom.PostMessage(ctx, cfg.EffectiveProxy(), tok, payload)
			if perr != nil {
				lastErr = perr.Error()
				pluginsdk.LogError("转发企业微信消息请求异常", map[string]any{
					"appid": app.AppID,
					"title": title,
					"error": lastErr,
				})
				break
			}
			if errCode == 0 {
				partOK = true
				break
			}
			if errCode == 81013 {
				// 与原版一致：无效接收人（81013）静默失败不重试
				lastErr = fmt.Sprintf("errcode=81013 接收用户无效 (%s)", toUser)
				break
			}
			lastErr = fmt.Sprintf("errcode=%d %s", errCode, errMsg)
			if (errCode == 42001 || errCode == 40014) && attempt < weComMaxTokenRetries {
				pluginsdk.LogWarn("企业微信 access_token 已过期或无效，正在刷新重试", map[string]any{
					"appid":   app.AppID,
					"attempt": attempt + 1,
				})
				continue
			}
			pluginsdk.LogError("转发企业微信消息失败", map[string]any{
				"appid":   app.AppID,
				"title":   title,
				"errcode": errCode,
				"errmsg":  errMsg,
			})
			break
		}
		if !partOK {
			allSent = false
			break
		}
	}

	recID := fmt.Sprintf("%d-%d-%d", p.now().UnixNano(), app.AppID, p.histSeq.Add(1))
	if allSent {
		pluginsdk.LogInfo("转发企业微信消息成功", map[string]any{
			"appid":  app.AppID,
			"remark": app.Remark,
			"userid": toUser,
			"kind":   kind,
			"title":  title,
		})
		p.appendHistory(cfg, ForwardHistoryRecord{
			ID:      recID,
			Time:    p.now().Format("2006-01-02 15:04:05"),
			AppID:   app.AppID,
			Remark:  app.Remark,
			UserID:  toUser,
			Title:   title,
			Text:    text,
			Kind:    kind,
			MsgType: msgType,
			Success: true,
		})
		return true
	}

	p.appendHistory(cfg, ForwardHistoryRecord{
		ID:      recID,
		Time:    p.now().Format("2006-01-02 15:04:05"),
		AppID:   app.AppID,
		Remark:  app.Remark,
		UserID:  toUser,
		Title:   title,
		Text:    text,
		Kind:    kind,
		MsgType: msgType,
		Success: false,
		ErrMsg:  lastErr,
	})
	return false
}

// RebuildTokens 强制重新拉取全部（或指定 appid）企业微信应用的 access_token 并持久化至 KV。
func (p *WeChatForwardPlugin) RebuildTokens(ctx context.Context, targetAppID int) []WeComTokenStatus {
	cfg := p.getConfig()
	results := make([]WeComTokenStatus, 0, len(cfg.WeChatConfs))

	pruned := false
	p.tokenMu.Lock()
	if p.tokens == nil {
		p.tokens = make(map[int]WeComTokenEntry)
	}
	// 当全量重建时，清除已从配置移除的旧 appid 缓存并确保落盘
	if targetAppID == 0 {
		validIDs := make(map[int]struct{}, len(cfg.WeChatConfs))
		for _, app := range cfg.WeChatConfs {
			validIDs[app.AppID] = struct{}{}
		}
		for k := range p.tokens {
			if _, keep := validIDs[k]; !keep {
				delete(p.tokens, k)
				pruned = true
			}
		}
	}
	p.tokenMu.Unlock()
	if pruned {
		p.flushTokensToKV()
	}

	for _, app := range cfg.WeChatConfs {
		if targetAppID > 0 && app.AppID != targetAppID {
			continue
		}
		st := WeComTokenStatus{AppID: app.AppID, Remark: app.Remark}
		if strings.TrimSpace(app.CorpID) == "" || strings.TrimSpace(app.AppSecret) == "" {
			st.Error = "未配置 corpid 或 appsecret"
			results = append(results, st)
			continue
		}
		if _, err := p.ensureAppAccessToken(ctx, cfg, app, true); err != nil {
			st.Error = err.Error()
			results = append(results, st)
			continue
		}
		p.tokenMu.Lock()
		entry := p.tokens[app.AppID]
		p.tokenMu.Unlock()
		valid, expAt := entry.isValidAt(p.now())
		st.Valid = valid
		st.UpdatedAt = entry.UpdatedAt
		if !expAt.IsZero() {
			st.ExpiresAt = expAt.Format("2006-01-02 15:04:05")
		}
		results = append(results, st)
	}
	return results
}

func (p *WeChatForwardPlugin) listTokenStatuses() []WeComTokenStatus {
	cfg := p.getConfig()
	now := p.now()
	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()
	out := make([]WeComTokenStatus, 0, len(cfg.WeChatConfs))
	for _, app := range cfg.WeChatConfs {
		st := WeComTokenStatus{AppID: app.AppID, Remark: app.Remark}
		wantHash := appSecretFingerprint(app.CorpID, app.AppSecret)
		if entry, ok := p.tokens[app.AppID]; ok && entry.CorpID == app.CorpID && (entry.SecretHash == "" || entry.SecretHash == wantHash) {
			valid, expAt := entry.isValidAt(now)
			st.Valid = valid
			st.UpdatedAt = entry.UpdatedAt
			if !expAt.IsZero() {
				st.ExpiresAt = expAt.Format("2006-01-02 15:04:05")
			}
		}
		out = append(out, st)
	}
	return out
}

func pruneAndSortHistory(list []ForwardHistoryRecord, now time.Time, retentionDays int) []ForwardHistoryRecord {
	if retentionDays <= 0 {
		retentionDays = defaultHistoryDays
	}
	cutoff := now.Add(-time.Duration(retentionDays) * 24 * time.Hour)
	kept := make([]ForwardHistoryRecord, 0, len(list))
	loc := now.Location()
	if loc == nil {
		loc = time.Local
	}
	for _, r := range list {
		if t, err := time.ParseInLocation("2006-01-02 15:04:05", r.Time, loc); err == nil {
			if t.Before(cutoff) {
				continue
			}
		}
		// 兼容旧版 Python 历史缺少 success/kind/id 字段
		if r.Kind == "" {
			r.Kind = "forward"
			r.Success = true
		}
		if r.ID == "" {
			r.ID = fmt.Sprintf("%s-%d-%s", r.Time, r.AppID, r.Title)
		}
		kept = append(kept, r)
	}
	sort.SliceStable(kept, func(i, j int) bool {
		return kept[i].Time > kept[j].Time
	})
	if len(kept) > maxHistoryRecords {
		kept = kept[:maxHistoryRecords]
	}
	return kept
}

func cloneTokenMap(src map[int]WeComTokenEntry) map[int]WeComTokenEntry {
	out := make(map[int]WeComTokenEntry, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}
