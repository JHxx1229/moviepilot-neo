package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

const (
	pluginID            = "WeChatForward"
	pluginName          = "微信消息转发"
	pluginVersion       = "2.8.0"
	defaultWeChatProxy  = "https://qyapi.weixin.qq.com"
	defaultHistoryDays  = 7
	maxHistoryDays      = 365
	maxHistoryRecords   = 2000
	secretMaskSentinel  = "******"
	kvKeyWeChatTokens   = "wechat_confs"
	kvKeyForwardHistory = "history"
	kvKeyExtraMsgDedup  = "extra_msg"
)

var (
	reSpecifyDelimiter   = regexp.MustCompile(`\s+>\s+`)
	reNumericLegacyHost  = regexp.MustCompile(`^(?:0x[0-9a-fA-F]+|[0-9]+|0[0-7]+(?:\.[0-9a-fA-FxX]+)*)$`)
	blockedProxyPrefixes = []netip.Prefix{
		netip.MustParsePrefix("169.254.0.0/16"),
		netip.MustParsePrefix("100.100.100.200/32"), // 阿里云元数据
		netip.MustParsePrefix("fd00:ec2::254/128"),  // AWS IMDSv2 IPv6
		netip.MustParsePrefix("fe80::/10"),          // IPv6 链路本地
	}
)

// ExtraRuleConfig 描述单条自定义额外消息规则（如 开始下载 / 已添加订阅 / 已完成订阅）。
type ExtraRuleConfig struct {
	Pattern string `json:"pattern"`
	UserID  string `json:"userid"`
	Msg     string `json:"msg"`
}

// WeChatAppConfig 描述单个企业微信转发目标应用配置（100% 兼容原 Python 版 wechat_confs JSON 结构）。
type WeChatAppConfig struct {
	Remark     string            `json:"remark"`
	AppID      int               `json:"appid"`
	CorpID     string            `json:"corpid"`
	AppSecret  string            `json:"appsecret"`
	HasSecret  bool              `json:"has_secret,omitempty"`
	Pattern    string            `json:"pattern"`
	ExtraConfs []ExtraRuleConfig `json:"extra_confs"`
}

// UnmarshalJSON 兼容 appid 为整型或字符串（如 "1000001"）及 extra_confs 缺省或为 null；非数组格式显式报错。
func (w *WeChatAppConfig) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if v, ok := raw["remark"]; ok {
		_ = json.Unmarshal(v, &w.Remark)
	}
	if v, ok := raw["appid"]; ok {
		var iv int
		if err := json.Unmarshal(v, &iv); err == nil {
			w.AppID = iv
		} else {
			var sv string
			if err2 := json.Unmarshal(v, &sv); err2 == nil {
				if parsed, perr := strconv.Atoi(strings.TrimSpace(sv)); perr == nil {
					w.AppID = parsed
				}
			}
		}
	}
	if v, ok := raw["corpid"]; ok {
		_ = json.Unmarshal(v, &w.CorpID)
	}
	if v, ok := raw["appsecret"]; ok {
		_ = json.Unmarshal(v, &w.AppSecret)
	}
	if v, ok := raw["has_secret"]; ok {
		_ = json.Unmarshal(v, &w.HasSecret)
	}
	if v, ok := raw["pattern"]; ok {
		_ = json.Unmarshal(v, &w.Pattern)
	}
	if v, ok := raw["extra_confs"]; ok {
		trimmed := strings.TrimSpace(string(v))
		if trimmed != "" && trimmed != "null" {
			var extras []ExtraRuleConfig
			if err := json.Unmarshal(v, &extras); err != nil {
				return fmt.Errorf("extra_confs 格式无效（需为规则数组）: %w", err)
			}
			w.ExtraConfs = extras
		}
	}
	w.Remark = strings.TrimSpace(w.Remark)
	w.CorpID = strings.TrimSpace(w.CorpID)
	w.AppSecret = strings.TrimSpace(w.AppSecret)
	w.Pattern = strings.TrimSpace(w.Pattern)
	if w.ExtraConfs == nil {
		w.ExtraConfs = []ExtraRuleConfig{}
	}
	return nil
}

// ExampleWeChatConfs 与原 Python 版内置示例保持一致，开箱即可参考配置。
func ExampleWeChatConfs() []WeChatAppConfig {
	return []WeChatAppConfig{
		{
			Remark:     "入库消息",
			AppID:      1000001,
			CorpID:     "",
			AppSecret:  "",
			Pattern:    "已入库|入库完成",
			ExtraConfs: []ExtraRuleConfig{},
		},
		{
			Remark:     "站点签到数据统计",
			AppID:      1000002,
			CorpID:     "",
			AppSecret:  "",
			Pattern:    "自动签到|自动登录|数据统计|刷流任务",
			ExtraConfs: []ExtraRuleConfig{},
		},
	}
}

// Config 定义 WeChatForward 完整持久化配置（全部 JSON 键名 100% 兼容原 Python 版）。
type Config struct {
	Enabled      bool              `json:"enabled"`
	Rebuild      bool              `json:"rebuild"`
	WeChatProxy  string            `json:"wechat_proxy"`
	HistoryDays  int               `json:"history_days"`
	IgnoreUserID string            `json:"ignore_userid"`
	SpecifyConfs string            `json:"specify_confs"`
	WeChatConfs  []WeChatAppConfig `json:"wechat_confs"`
}

// DefaultConfig 返回默认配置（默认未启用）。
func DefaultConfig() Config {
	return Config{
		Enabled:      false,
		Rebuild:      false,
		WeChatProxy:  defaultWeChatProxy,
		HistoryDays:  defaultHistoryDays,
		IgnoreUserID: "",
		SpecifyConfs: "",
		WeChatConfs:  ExampleWeChatConfs(),
	}
}

// EffectiveProxy 返回归一化后的企业微信接口代理基址（去掉尾部斜杠）。
func (c Config) EffectiveProxy() string {
	p := strings.TrimRight(strings.TrimSpace(c.WeChatProxy), "/")
	if p == "" {
		return defaultWeChatProxy
	}
	return p
}

// EffectiveHistoryDays 返回合法的历史保留天数（1~365）。
func (c Config) EffectiveHistoryDays() int {
	if c.HistoryDays <= 0 {
		return defaultHistoryDays
	}
	if c.HistoryDays > maxHistoryDays {
		return maxHistoryDays
	}
	return c.HistoryDays
}

// Clone 深拷贝配置对象，避免并发共享切片。
func (c Config) Clone() Config {
	cp := c
	if c.WeChatConfs != nil {
		cp.WeChatConfs = make([]WeChatAppConfig, len(c.WeChatConfs))
		for i, app := range c.WeChatConfs {
			appCopy := app
			if app.ExtraConfs != nil {
				appCopy.ExtraConfs = append([]ExtraRuleConfig(nil), app.ExtraConfs...)
			} else {
				appCopy.ExtraConfs = []ExtraRuleConfig{}
			}
			cp.WeChatConfs[i] = appCopy
		}
	} else {
		cp.WeChatConfs = []WeChatAppConfig{}
	}
	return cp
}

// MaskedCopy 返回隐藏了真实 appsecret 的脱敏配置副本（供 GET /overview 与 GET /config 前端展示）。
func (c Config) MaskedCopy() Config {
	cp := c.Clone()
	for i := range cp.WeChatConfs {
		if strings.TrimSpace(cp.WeChatConfs[i].AppSecret) != "" {
			cp.WeChatConfs[i].HasSecret = true
			cp.WeChatConfs[i].AppSecret = secretMaskSentinel
		} else {
			cp.WeChatConfs[i].HasSecret = false
		}
	}
	return cp
}

// appSecretFingerprint 计算 (corpid, appsecret) 非敏感摘要用于 Token 缓存一致性校验。
func appSecretFingerprint(corpID, appSecret string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(corpID) + "\x00" + strings.TrimSpace(appSecret)))
	return hex.EncodeToString(sum[:8])
}

// restoreMaskedSecrets 当保存提交的 appsecret 为脱敏哨兵 "******" 时，按 (appid, corpid) 安全回填已保存的真实密钥；
// 若修改了 appid/corpid 或新增应用但仍残留 "******" 导致无法匹配，返回明确校验错误，杜绝静默清空或跨应用串密。
func restoreMaskedSecrets(next *Config, existing Config) error {
	if next == nil {
		return nil
	}
	type savedCred struct {
		corpID string
		secret string
	}
	oldByAppID := make(map[int]savedCred, len(existing.WeChatConfs))
	for _, old := range existing.WeChatConfs {
		if old.AppID > 0 && strings.TrimSpace(old.AppSecret) != "" {
			oldByAppID[old.AppID] = savedCred{
				corpID: strings.TrimSpace(old.CorpID),
				secret: strings.TrimSpace(old.AppSecret),
			}
		}
	}
	for i := range next.WeChatConfs {
		app := &next.WeChatConfs[i]
		sec := strings.TrimSpace(app.AppSecret)
		if sec == secretMaskSentinel || (sec == "" && app.HasSecret) {
			old, ok := oldByAppID[app.AppID]
			corpMatch := ok && (old.corpID == "" || strings.TrimSpace(app.CorpID) == "" || old.corpID == strings.TrimSpace(app.CorpID))
			if corpMatch {
				app.AppSecret = old.secret
			} else if sec == secretMaskSentinel {
				label := app.Remark
				if label == "" {
					label = fmt.Sprintf("应用 #%d", i+1)
				}
				return fmt.Errorf("微信应用 %s (appid=%d) 的 appsecret 为脱敏占位符，修改 appid/corpid 或新增应用时请重新填写完整 AppSecret", label, app.AppID)
			} else {
				app.AppSecret = ""
			}
		}
		app.HasSecret = strings.TrimSpace(app.AppSecret) != ""
	}
	return nil
}

func (c Config) toMap() map[string]any {
	confs := c.Clone().WeChatConfs
	for i := range confs {
		confs[i].HasSecret = false // 持久化时省略派生字段
	}
	return map[string]any{
		"enabled":       c.Enabled,
		"rebuild":       c.Rebuild,
		"wechat_proxy":  c.EffectiveProxy(),
		"history_days":  c.EffectiveHistoryDays(),
		"ignore_userid": c.IgnoreUserID,
		"specify_confs": c.SpecifyConfs,
		"wechat_confs":  confs,
	}
}

// mergeConfigFromMap 宽容解析宿主/旧版 Python 配置（兼容 wechat_confs 为 JSON 字符串或对象数组）。
func mergeConfigFromMap(base Config, raw map[string]any) (Config, error) {
	cfg := base.Clone()
	if len(raw) == 0 {
		return cfg, nil
	}
	if v, ok := raw["enabled"]; ok {
		cfg.Enabled = anyToBool(v, cfg.Enabled)
	}
	if v, ok := raw["rebuild"]; ok {
		cfg.Rebuild = anyToBool(v, cfg.Rebuild)
	}
	if v, ok := raw["wechat_proxy"]; ok {
		s := strings.TrimRight(strings.TrimSpace(anyToString(v)), "/")
		if s == "" {
			cfg.WeChatProxy = defaultWeChatProxy
		} else {
			cfg.WeChatProxy = s
		}
	}
	if v, ok := raw["history_days"]; ok {
		if iv, iok := anyToInt(v); iok && iv > 0 {
			if iv > maxHistoryDays {
				iv = maxHistoryDays
			}
			cfg.HistoryDays = iv
		}
	}
	if v, ok := raw["ignore_userid"]; ok {
		cfg.IgnoreUserID = strings.TrimSpace(anyToString(v))
	}
	if v, ok := raw["specify_confs"]; ok {
		cfg.SpecifyConfs = anyToString(v)
	}
	if v, ok := raw["wechat_confs"]; ok {
		parsed, err := parseWeChatConfsAny(v)
		if err != nil {
			return cfg, fmt.Errorf("wechat_confs 解析失败: %w", err)
		}
		cfg.WeChatConfs = parsed
	}
	if cfg.WeChatProxy == "" {
		cfg.WeChatProxy = defaultWeChatProxy
	}
	if cfg.HistoryDays <= 0 {
		cfg.HistoryDays = defaultHistoryDays
	}
	if cfg.WeChatConfs == nil {
		cfg.WeChatConfs = []WeChatAppConfig{}
	}
	return cfg, nil
}

func parseWeChatConfsAny(raw any) ([]WeChatAppConfig, error) {
	if raw == nil {
		return []WeChatAppConfig{}, nil
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return []WeChatAppConfig{}, nil
		}
		var list []WeChatAppConfig
		if err := json.Unmarshal([]byte(trimmed), &list); err != nil {
			return nil, err
		}
		if list == nil {
			list = []WeChatAppConfig{}
		}
		return list, nil
	case []WeChatAppConfig:
		return append([]WeChatAppConfig(nil), v...), nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		var list []WeChatAppConfig
		if err := json.Unmarshal(b, &list); err != nil {
			return nil, err
		}
		if list == nil {
			list = []WeChatAppConfig{}
		}
		return list, nil
	}
}

// isBlockedProxyIP 判断目标 IP 是否属于云元数据、链路本地、多播或未指定地址（允许 RFC1918 内网反代）。
func isBlockedProxyIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	clean := addr.WithZone("").Unmap()
	if clean.IsLinkLocalUnicast() || clean.IsLinkLocalMulticast() || clean.IsMulticast() || clean.IsUnspecified() {
		return true
	}
	for _, pfx := range blockedProxyPrefixes {
		if pfx.Contains(clean) {
			return true
		}
	}
	return false
}

// ValidateWeChatProxyURL 校验企业微信代理地址合法性（允许公网与内网自建反代；严禁凭据、query/fragment 注入、非 http/https、变形 IP、链路本地与云元数据地址）。
func ValidateWeChatProxyURL(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return errors.New("微信代理地址格式无效")
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return errors.New("微信代理地址仅支持 http 或 https 协议")
	}
	if u.User != nil {
		return errors.New("微信代理地址禁止内嵌用户名/密码凭据")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return errors.New("微信代理地址禁止包含查询参数 (?) 或锚点 (#)")
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return errors.New("微信代理地址缺少主机名")
	}
	if portStr := strings.TrimSpace(u.Port()); portStr != "" {
		portNum, perr := strconv.Atoi(portStr)
		if perr != nil || portNum <= 0 || portNum > 65535 {
			return fmt.Errorf("微信代理端口无效: %q", portStr)
		}
	}
	lowHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if lowHost == "metadata" || lowHost == "instance-data" || lowHost == "metadata.goog" || lowHost == "metadata.google.internal" || strings.HasSuffix(lowHost, ".internal") {
		return fmt.Errorf("禁止使用云元数据域名作为微信代理: %q", host)
	}
	if addr, perr := netip.ParseAddr(host); perr == nil {
		if isBlockedProxyIP(addr) {
			return fmt.Errorf("禁止使用链路本地、云元数据或未指定地址作为微信代理: %s", addr.String())
		}
		return nil
	}
	// 拦截非标准整数/八进制/十六进制变形 IPv4（如 2852039166 / 0xa9fea9fe / 0251.0376.0251.0376 / 0）
	if reNumericLegacyHost.MatchString(lowHost) {
		return fmt.Errorf("禁止使用非标准数值 IP 作为微信代理主机: %q", host)
	}
	return nil
}

// compiledSpecifyRule 预编译的特定消息指定用户规则（title > text|title > userid）。
type compiledSpecifyRule struct {
	Raw       string
	TitleExpr string
	TextExpr  string
	UserID    string
	TitleRe   *regexp.Regexp
	TextRe    *regexp.Regexp
}

type compiledExtraRule struct {
	Raw       ExtraRuleConfig
	PatternRe *regexp.Regexp
	UserIDs   []string
}

type compiledAppRule struct {
	App       WeChatAppConfig
	PatternRe *regexp.Regexp
	Extras    []compiledExtraRule
}

type compiledRules struct {
	IgnoreUserIDRe *regexp.Regexp
	SpecifyRules   []compiledSpecifyRule
	Apps           []compiledAppRule
}

// CompileConfigRules 严格校验配置全部 URL 与正则表达式并生成预编译规则集（供 POST /config 保存门禁使用）。
func CompileConfigRules(cfg Config) (*compiledRules, error) {
	rules, errs := compileConfigRulesInternal(cfg, true)
	if len(errs) > 0 {
		return nil, errors.New(errs[0])
	}
	return rules, nil
}

// CompileConfigRulesLenient 容错编译存量持久化配置（供 Init 启动使用）：跳过单条损坏正则或规则并输出告警，避免一颗坏规则瘫痪全部应用转发。
func CompileConfigRulesLenient(cfg Config) (*compiledRules, []string) {
	return compileConfigRulesInternal(cfg, false)
}

func compileConfigRulesInternal(cfg Config, strict bool) (*compiledRules, []string) {
	var warnings []string
	failOrWarn := func(msg string) bool {
		warnings = append(warnings, msg)
		return strict
	}

	if err := ValidateWeChatProxyURL(cfg.EffectiveProxy()); err != nil {
		if failOrWarn(err.Error()) {
			return nil, warnings
		}
	}
	out := &compiledRules{
		SpecifyRules: make([]compiledSpecifyRule, 0),
		Apps:         make([]compiledAppRule, 0, len(cfg.WeChatConfs)),
	}
	if expr := strings.TrimSpace(cfg.IgnoreUserID); expr != "" {
		re, err := regexp.Compile(expr)
		if err != nil {
			if failOrWarn(fmt.Sprintf("忽略 userid 正则无效 (%q): %v", expr, err)) {
				return nil, warnings
			}
		} else {
			out.IgnoreUserIDRe = re
		}
	}
	for lineNo, rawLine := range strings.Split(cfg.SpecifyConfs, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := reSpecifyDelimiter.Split(line, -1)
		if len(parts) != 3 {
			if failOrWarn(fmt.Sprintf("特定消息指定用户第 %d 行格式无效，需为「title正则 > text正则 > userid」", lineNo+1)) {
				return nil, warnings
			}
			continue
		}
		titleExpr := strings.TrimSpace(parts[0])
		textExpr := strings.TrimSpace(parts[1])
		targetUser := strings.TrimSpace(parts[2])
		if titleExpr == "" || textExpr == "" || targetUser == "" {
			if failOrWarn(fmt.Sprintf("特定消息指定用户第 %d 行存在空字段", lineNo+1)) {
				return nil, warnings
			}
			continue
		}
		tRe, err := regexp.Compile(titleExpr)
		if err != nil {
			if failOrWarn(fmt.Sprintf("特定消息指定用户第 %d 行 title 正则无效: %v", lineNo+1, err)) {
				return nil, warnings
			}
			continue
		}
		xRe, err := regexp.Compile(textExpr)
		if err != nil {
			if failOrWarn(fmt.Sprintf("特定消息指定用户第 %d 行 text 正则无效: %v", lineNo+1, err)) {
				return nil, warnings
			}
			continue
		}
		out.SpecifyRules = append(out.SpecifyRules, compiledSpecifyRule{
			Raw:       line,
			TitleExpr: titleExpr,
			TextExpr:  textExpr,
			UserID:    targetUser,
			TitleRe:   tRe,
			TextRe:    xRe,
		})
	}

	seenAppID := make(map[int]struct{}, len(cfg.WeChatConfs))
	for idx, app := range cfg.WeChatConfs {
		label := app.Remark
		if label == "" {
			label = fmt.Sprintf("应用 #%d", idx+1)
		}
		if app.AppID <= 0 {
			if failOrWarn(fmt.Sprintf("微信应用 %s 的 appid 必须为正整数", label)) {
				return nil, warnings
			}
			continue
		}
		if _, dup := seenAppID[app.AppID]; dup {
			if failOrWarn(fmt.Sprintf("微信应用 appid=%d 重复配置", app.AppID)) {
				return nil, warnings
			}
			continue
		}
		seenAppID[app.AppID] = struct{}{}

		car := compiledAppRule{
			App:    app,
			Extras: make([]compiledExtraRule, 0, len(app.ExtraConfs)),
		}
		if pExpr := strings.TrimSpace(app.Pattern); pExpr != "" {
			re, err := regexp.Compile(pExpr)
			if err != nil {
				if failOrWarn(fmt.Sprintf("微信应用 %s (appid=%d) 的 pattern 正则无效: %v", label, app.AppID, err)) {
					return nil, warnings
				}
			} else {
				car.PatternRe = re
			}
		}
		for j, ex := range app.ExtraConfs {
			ep := strings.TrimSpace(ex.Pattern)
			if ep == "" {
				continue
			}
			if strings.TrimSpace(ex.Msg) == "" {
				if failOrWarn(fmt.Sprintf("微信应用 %s 的第 %d 条额外消息文案 (msg) 不能为空", label, j+1)) {
					return nil, warnings
				}
				continue
			}
			re, err := regexp.Compile(ep)
			if err != nil {
				if failOrWarn(fmt.Sprintf("微信应用 %s 的第 %d 条额外消息 pattern 正则无效: %v", label, j+1, err)) {
					return nil, warnings
				}
				continue
			}
			var users []string
			for _, u := range strings.Split(ex.UserID, ",") {
				if tu := strings.TrimSpace(u); tu != "" {
					users = append(users, tu)
				}
			}
			car.Extras = append(car.Extras, compiledExtraRule{
				Raw:       ex,
				PatternRe: re,
				UserIDs:   users,
			})
		}
		out.Apps = append(out.Apps, car)
	}
	return out, warnings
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
	switch x := v.(type) {
	case int:
		return x, true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	case json.Number:
		n, err := x.Int64()
		return int(n), err == nil
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, false
		}
		n, err := strconv.Atoi(s)
		return n, err == nil
	default:
		return 0, false
	}
}
