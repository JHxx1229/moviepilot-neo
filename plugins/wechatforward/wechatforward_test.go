package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

type fakeWeChatHost struct {
	mu           sync.Mutex
	kv           map[string][]byte
	kvGetErr     error
	savedConfigs []map[string]any
	saveErr      error
	subscribes   []pluginsdk.SubscribeItem
	subHistory   []pluginsdk.SubscribeHistoryItem
}

func newFakeWeChatHost() *fakeWeChatHost {
	return &fakeWeChatHost{
		kv: make(map[string][]byte),
	}
}

func (f *fakeWeChatHost) KVGet(_ context.Context, key string, dst any) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kvGetErr != nil {
		return false, f.kvGetErr
	}
	raw, ok := f.kv[key]
	if !ok {
		return false, nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, err
	}
	return true, nil
}

func (f *fakeWeChatHost) KVSet(_ context.Context, key string, value any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	f.kv[key] = b
	return nil
}

func (f *fakeWeChatHost) ConfigSave(_ context.Context, cfg map[string]any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return f.saveErr
	}
	f.savedConfigs = append(f.savedConfigs, cfg)
	return nil
}

func (f *fakeWeChatHost) ListSubscribes(_ context.Context, username string) ([]pluginsdk.SubscribeItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.TrimSpace(username) == "" {
		return append([]pluginsdk.SubscribeItem(nil), f.subscribes...), nil
	}
	var out []pluginsdk.SubscribeItem
	for _, it := range f.subscribes {
		if strings.TrimSpace(it.Username) == strings.TrimSpace(username) {
			out = append(out, it)
		}
	}
	return out, nil
}

func (f *fakeWeChatHost) ListSubscribeHistory(_ context.Context, limit int) ([]pluginsdk.SubscribeHistoryItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if limit > 0 && len(f.subHistory) > limit {
		return append([]pluginsdk.SubscribeHistoryItem(nil), f.subHistory[:limit]...), nil
	}
	return append([]pluginsdk.SubscribeHistoryItem(nil), f.subHistory...), nil
}

func TestManifestYAMLValidAndAligned(t *testing.T) {
	m, err := pluginsdk.LoadManifestFile(filepath.Join(".", "manifest.yaml"))
	if err != nil {
		t.Fatalf("加载 manifest.yaml 失败: %v", err)
	}
	if m.ID != pluginID {
		t.Fatalf("manifest.ID=%q, want %q", m.ID, pluginID)
	}
	if m.Binary != "wechatforward" {
		t.Fatalf("manifest.Binary=%q, want wechatforward", m.Binary)
	}
	if !m.HasPermission(pluginsdk.PermNotifyRead) {
		t.Fatalf("manifest.yaml 必须声明 %s 权限", pluginsdk.PermNotifyRead)
	}
	hasEvent := false
	for _, ev := range m.Events {
		if ev == pluginsdk.EventNoticeMessage {
			hasEvent = true
			break
		}
	}
	if !hasEvent {
		t.Fatalf("manifest.Events=%v 缺少 %s", m.Events, pluginsdk.EventNoticeMessage)
	}
	p := NewPlugin()
	pm := p.Manifest()
	if pm.ID != m.ID || !pm.HasPermission(pluginsdk.PermNotifyRead) {
		t.Fatalf("插件 Manifest() 与 manifest.yaml 不一致: %+v", pm)
	}
}

func TestConfigCompatMaskedSecretsAndSSRF(t *testing.T) {
	// 1. 兼容原 Python 版字符串化的 wechat_confs + 字符串 appid + 多空格 specify_confs
	raw := map[string]any{
		"enabled":       "true",
		"history_days":  "30",
		"wechat_proxy":  "http://192.168.1.20:8080/",
		"ignore_userid": "开始下载|失败",
		"specify_confs": "入库   >   4K  >  alice\n# comment\n签到 > .* > bob",
		"wechat_confs":  `[{"remark":"测试应用","appid":"1000010","corpid":"ww123","appsecret":"sec-top-secret","pattern":"已入库|入库完成","extra_confs":[{"pattern":"开始下载","userid":"alice,bob","msg":"下载中 {name}"}]}]`,
	}
	cfg, err := mergeConfigFromMap(DefaultConfig(), raw)
	if err != nil {
		t.Fatalf("mergeConfigFromMap 失败: %v", err)
	}
	if !cfg.Enabled || cfg.HistoryDays != 30 || cfg.WeChatProxy != "http://192.168.1.20:8080" {
		t.Fatalf("基础字段解析异常: %+v", cfg)
	}
	if len(cfg.WeChatConfs) != 1 || cfg.WeChatConfs[0].AppID != 1000010 || cfg.WeChatConfs[0].AppSecret != "sec-top-secret" {
		t.Fatalf("wechat_confs 字符串反序列化失败: %+v", cfg.WeChatConfs)
	}
	if _, err := CompileConfigRules(cfg); err != nil {
		t.Fatalf("CompileConfigRules 校验合法配置失败: %v", err)
	}

	// 2. MaskedCopy 脱敏 & restoreMaskedSecrets 按 (appid, corpid) 安全回填与防误清空/串密
	masked := cfg.MaskedCopy()
	if masked.WeChatConfs[0].AppSecret != secretMaskSentinel || !masked.WeChatConfs[0].HasSecret {
		t.Fatalf("MaskedCopy 脱敏异常: %+v", masked.WeChatConfs[0])
	}
	// 场景 A：未改 appid/corpid 提交 "******" 自动回填旧密钥
	subA := masked.Clone()
	if err := restoreMaskedSecrets(&subA, cfg); err != nil || subA.WeChatConfs[0].AppSecret != "sec-top-secret" {
		t.Fatalf("提交哨兵 ****** 未回填原密钥: err=%v got=%q", err, subA.WeChatConfs[0].AppSecret)
	}
	// 场景 B：提交空字符串 + has_secret=true 自动回填旧密钥
	var appB WeChatAppConfig
	if err := json.Unmarshal([]byte(`{"appid":1000010,"corpid":"ww123","appsecret":"","has_secret":true}`), &appB); err != nil {
		t.Fatalf("UnmarshalJSON 失败: %v", err)
	}
	subB := cfg.Clone()
	subB.WeChatConfs = []WeChatAppConfig{appB}
	if err := restoreMaskedSecrets(&subB, cfg); err != nil || subB.WeChatConfs[0].AppSecret != "sec-top-secret" {
		t.Fatalf("空串+has_secret=true 未回填原密钥: err=%v got=%q", err, subB.WeChatConfs[0].AppSecret)
	}
	// 场景 C：修改 appid 或 corpid 但仍保留 "******" 必须显式报错，严禁静默清空或串密
	subBadID := masked.Clone()
	subBadID.WeChatConfs[0].AppID = 1000099
	if err := restoreMaskedSecrets(&subBadID, cfg); err == nil {
		t.Fatal("修改 appid 后残留 ****** 必须返回错误，禁止静默清空")
	}
	subBadCorp := masked.Clone()
	subBadCorp.WeChatConfs[0].CorpID = "ww_other"
	if err := restoreMaskedSecrets(&subBadCorp, cfg); err == nil {
		t.Fatal("修改 corpid 后残留 ****** 必须返回错误，禁止跨企业串密")
	}
	// 场景 D：显式清空（appsecret="" 且 has_secret=false）
	subD := cfg.Clone()
	subD.WeChatConfs[0].AppSecret = ""
	subD.WeChatConfs[0].HasSecret = false
	if err := restoreMaskedSecrets(&subD, cfg); err != nil || subD.WeChatConfs[0].AppSecret != "" || subD.WeChatConfs[0].HasSecret {
		t.Fatalf("显式清空密钥失败: err=%v app=%+v", err, subD.WeChatConfs[0])
	}

	// 3. SSRF、IPv6 Zone ID、云元数据专有 IP、变形 IPv4、Query/Fragment 注入校验
	allowedURLs := []string{
		"",
		"https://qyapi.weixin.qq.com",
		"http://192.168.1.10:8080",
		"http://10.0.0.8:3000/wechat",
		"https://wx-proxy.example.com/prefix",
	}
	for _, u := range allowedURLs {
		if err := ValidateWeChatProxyURL(u); err != nil {
			t.Fatalf("合法代理地址 %q 被误拦: %v", u, err)
		}
	}
	blockedURLs := []string{
		"http://169.254.169.254/latest/meta-data",
		"http://[::ffff:169.254.169.254]/",
		"http://[fe80::1%25eth0]/",
		"http://100.100.100.200/latest/meta-data",
		"http://[fd00:ec2::254]/latest/meta-data",
		"http://metadata.google.internal/computeMetadata/v1",
		"http://metadata.goog/",
		"http://metadata/",
		"http://instance-data/",
		"http://0.0.0.0:8080",
		"http://2852039166/",
		"http://0xa9fea9fe/",
		"http://0251.0376.0251.0376/",
		"https://user:pass@qyapi.weixin.qq.com",
		"https://proxy.example.com/hook?foo=bar",
		"https://proxy.example.com/hook#frag",
		"file:///etc/passwd",
		"gopher://127.0.0.1:6379",
	}
	for _, u := range blockedURLs {
		if err := ValidateWeChatProxyURL(u); err == nil {
			t.Fatalf("危险代理地址 %q 未被拦截", u)
		}
	}

	// 4. 非法正则、非法 specify_confs、空 extra msg、非数组 extra_confs 拒绝
	badCfg := cfg.Clone()
	badCfg.IgnoreUserID = "[unclosed"
	if _, err := CompileConfigRules(badCfg); err == nil {
		t.Fatal("非法 ignore_userid 正则应返回错误")
	}
	badSpec := cfg.Clone()
	badSpec.SpecifyConfs = "only-two > parts"
	if _, err := CompileConfigRules(badSpec); err == nil {
		t.Fatal("非法 specify_confs 格式应返回错误")
	}
	badExtra := cfg.Clone()
	badExtra.WeChatConfs[0].ExtraConfs = []ExtraRuleConfig{{Pattern: "开始下载", UserID: "alice", Msg: "   "}}
	if _, err := CompileConfigRules(badExtra); err == nil {
		t.Fatal("空 extra_confs msg 应返回错误")
	}
	var badExtraType WeChatAppConfig
	if err := json.Unmarshal([]byte(`{"appid":1001,"extra_confs":"not-array"}`), &badExtraType); err == nil {
		t.Fatal("非数组 extra_confs 应返回错误")
	}
}

func TestWeComClientForbidsRedirectsAndChunksLongText(t *testing.T) {
	// 1. 严禁跟随 HTTP 重定向（杜绝 Referer 泄露 corpsecret / access_token）
	var evilHit atomic.Int32
	evilSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		evilHit.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer evilSrv.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, evilSrv.URL+"/steal", http.StatusFound)
	}))
	defer redirSrv.Close()

	cli := &WeComClient{httpClient: redirSrv.Client()}
	if _, _, err := cli.FetchAccessToken(context.Background(), redirSrv.URL, "ww1", "SUPER_SECRET_123"); err == nil {
		t.Fatal("gettoken 重定向必须被拦截")
	}
	if _, _, err := cli.PostMessage(context.Background(), redirSrv.URL, "SUPER_TOKEN_456", map[string]any{"msgtype": "text"}); err == nil {
		t.Fatal("message/send 重定向必须被拦截")
	}
	if evilHit.Load() != 0 {
		t.Fatalf("严禁跟随跳转至第三方服务，实际请求了 %d 次", evilHit.Load())
	}

	// 2. 长文本按 <=2000 字节 UTF-8 安全分段（防企微 40058）
	longBody := strings.Repeat("站点签到成功：测试PT站点已获取魔力值 +100\n", 100) // ~6000 bytes
	payloads := buildWeComTextPayloads(1001, "每日签到汇总", longBody, "@all")
	if len(payloads) < 3 {
		t.Fatalf("长文本应自动分段发送，实际段数 %d", len(payloads))
	}
	for i, pl := range payloads {
		txt := pl["text"].(map[string]any)["content"].(string)
		if len(txt) > weComTextChunkMaxBytes {
			t.Fatalf("第 %d 段超出字节上限: len=%d", i, len(txt))
		}
		if !utf8.ValidString(txt) {
			t.Fatalf("第 %d 段截断破坏了 UTF-8 编码", i)
		}
	}
}

func TestParseMediaTitleSeasonEpisodeAndExactHistoryMatch(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"时光代理人 (2021) S02 E01-E22 开始下载", "时光代理人 (2021) 第2季 第01-22集"},
		{"Spider-Man (2024) S01 E01-E12 开始下载", "Spider-Man (2024) 第1季 第01-12集"},
		{"Re-Zero (2024) S02E05", "Re-Zero (2024) 第2季第5集"},
		{"葬送的芙莉莲 (2023) S01 E05 开始下载", "葬送的芙莉莲 (2023) 第1季 第5集"},
		{"沙丘2 (2024) 已添加订阅", "沙丘2 (2024)"},
		{"📌 新增订阅：追风者 (2024)", "追风者 (2024)"},
		{"📥 开始下载：沙丘2 (2024)", "沙丘2 (2024)"},
		{"新媒体入库：PS5 纪录片 AE86 (2024)", "PS5 纪录片 AE86 (2024)"},
		{"✅ 订阅完成：庆余年 (2019) S02", "庆余年 (2019) 第2季"},
	}
	for _, tc := range cases {
		if got := ParseMediaTitle(tc.in); got != tc.want {
			t.Errorf("ParseMediaTitle(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// 多行正文中提取「来自用户：」（非末行）
	if u := extractUserFromNotice("来自用户：charlie\n简介：这是一段很长的剧集简介", "", ""); u != "charlie" {
		t.Fatalf("多行正文提取来自用户失败: got=%q", u)
	}

	// 订阅历史精确匹配：短剧名「家」不得误命中「我的家 (2024)」
	shortSub := pluginsdk.SubscribeHistoryItem{Name: "家", Year: "2024", Username: "wrong_user"}
	realSub := pluginsdk.SubscribeHistoryItem{Name: "我的家", Year: "2024", Username: "right_user"}
	if matchSubscribeHistoryTitle(shortSub, "✅ 订阅完成：我的家 (2024)") {
		t.Fatal("短片名「家」不应子串误命中「我的家 (2024)」")
	}
	if !matchSubscribeHistoryTitle(realSub, "✅ 订阅完成：我的家 (2024)") {
		t.Fatal("精确片名「我的家 (2024)」应命中")
	}

	// isWeChatChannel 支持「企业微信-*」「企微」别名
	for _, ch := range []string{"", "wechat", "wecom", "企业微信", "企业微信-主力", "企微推送"} {
		if !isWeChatChannel(ch) {
			t.Fatalf("isWeChatChannel(%q) 应返回 true", ch)
		}
	}
	if isWeChatChannel("telegram") {
		t.Fatal("isWeChatChannel(telegram) 应返回 false")
	}
}

type recordedWeComSend struct {
	Token   string
	Payload map[string]any
}

func TestProcessNoticeMultiAppTokenRefreshAndExtraMessages(t *testing.T) {
	var (
		mu              sync.Mutex
		tokenCalls      int
		sentReqs        []recordedWeComSend
		expireFirstSend atomic.Bool
		fail81013       atomic.Bool
	)
	expireFirstSend.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cgi-bin/gettoken":
			mu.Lock()
			tokenCalls++
			n := tokenCalls
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errcode":      0,
				"errmsg":       "ok",
				"access_token": fmt.Sprintf("tok-v%d", n),
				"expires_in":   7200,
			})
		case "/cgi-bin/message/send":
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			tok := r.URL.Query().Get("access_token")
			if fail81013.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 81013, "errmsg": "invalid userid"})
				return
			}
			// 首次发送返回 42001 验证强制刷新 access_token 并自动重试
			if expireFirstSend.CompareAndSwap(true, false) {
				_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 42001, "errmsg": "access_token expired"})
				return
			}
			mu.Lock()
			sentReqs = append(sentReqs, recordedWeComSend{Token: tok, Payload: payload})
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 0, "errmsg": "ok"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	baseTime := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	curTime := baseTime
	host := newFakeWeChatHost()
	host.subHistory = []pluginsdk.SubscribeHistoryItem{
		{
			ID:       10,
			Name:     "庆余年",
			Year:     "2019",
			Type:     "电视剧",
			Season:   2,
			Username: "alice",
			Backdrop: "https://img.example.com/qyn-backdrop.jpg",
		},
	}

	p := NewPlugin()
	p.host = host
	p.wecom = &WeComClient{httpClient: srv.Client()}
	p.nowFunc = func() time.Time { return curTime }

	cfg := Config{
		Enabled:      true,
		WeChatProxy:  srv.URL,
		HistoryDays:  7,
		IgnoreUserID: "全局广播",
		SpecifyConfs: "入库 > 4K > vip_user",
		WeChatConfs: []WeChatAppConfig{
			{
				Remark:    "应用一",
				AppID:     1000001,
				CorpID:    "ww_corp",
				AppSecret: "very-secret-key-1",
				Pattern:   "入库|开始下载|全局广播|已完成订阅|订阅完成",
				ExtraConfs: []ExtraRuleConfig{
					{Pattern: "开始下载", UserID: "alice,bob", Msg: "正在为你下载 {name}"},
					{Pattern: "已完成订阅|订阅完成", UserID: "alice", Msg: "你的订阅 {name} 已完结"},
				},
			},
			{
				Remark:    "应用二",
				AppID:     1000002,
				CorpID:    "ww_corp",
				AppSecret: "very-secret-key-2",
				Pattern:   "入库|全局广播",
			},
		},
	}
	rules, err := CompileConfigRules(cfg)
	if err != nil {
		t.Fatalf("CompileConfigRules 失败: %v", err)
	}
	p.cfg = cfg
	p.rules = rules

	// 1. 非企业微信渠道应被跳过
	if got := p.ProcessNotice(context.Background(), NoticeInput{
		Channel: "telegram",
		Title:   "沙丘2 (2024) 已入库",
	}); got != 0 {
		t.Fatalf("telegram 渠道应跳过，实际发送 %d", got)
	}

	// 2. 图文消息 + specify_confs 覆盖用户 + 首次 42001 过期自动刷新重试 + 应用二隔离互不污染
	got := p.ProcessNotice(context.Background(), NoticeInput{
		Channel: "wechat",
		Title:   "沙丘2 (2024) 已入库",
		Text:    "画质: 4K REMUX",
		Image:   "https://img.example.com/dune2.jpg",
		Link:    "https://mp.example.com/item/1",
		UserID:  "normal_user",
	})
	if got != 2 {
		t.Fatalf("两应用入库消息应成功 2 条，实际 %d", got)
	}
	mu.Lock()
	if tokenCalls != 3 { // app1 首次 + 42001 刷新 + app2 首次
		t.Fatalf("预期 tokenCalls=3，实际 %d", tokenCalls)
	}
	if len(sentReqs) != 2 {
		t.Fatalf("预期 sentReqs=2，实际 %d", len(sentReqs))
	}
	if sentReqs[0].Payload["msgtype"] != "news" || sentReqs[0].Payload["touser"] != "vip_user" {
		t.Fatalf("应用一图文与指定用户不符: %+v", sentReqs[0].Payload)
	}
	if sentReqs[1].Payload["msgtype"] != "news" || sentReqs[1].Payload["touser"] != "vip_user" {
		t.Fatalf("应用二图文与指定用户不符: %+v", sentReqs[1].Payload)
	}
	sentReqs = nil
	mu.Unlock()

	// 3. 再次发送应复用缓存 Token，不额外调用 gettoken，且 ignore_userid 仅将 touser 置为 @all
	got = p.ProcessNotice(context.Background(), NoticeInput{
		Title:  "全局广播 维护通知",
		Text:   "今晚 02:00 重启",
		UserID: "alice",
	})
	if got != 2 {
		t.Fatalf("全局广播应发送 2 条，实际 %d", got)
	}
	mu.Lock()
	if tokenCalls != 3 {
		t.Fatalf("Token 缓存未命中，tokenCalls 应保持 3，实际 %d", tokenCalls)
	}
	if sentReqs[0].Payload["touser"] != "@all" || sentReqs[1].Payload["touser"] != "@all" {
		t.Fatalf("ignore_userid 未将 touser 转为 @all: %+v", sentReqs)
	}
	sentReqs = nil
	mu.Unlock()

	// 4. 额外消息：「开始下载」提取用户、格式化季集、10 分钟内去重
	dlNotice := NoticeInput{
		Title: "时光代理人 (2021) S02 E01-E22 开始下载",
		Text:  "大小: 12GB\n用户：alice",
	}
	if n := p.ProcessNotice(context.Background(), dlNotice); n != 2 { // 1 主转发 + 1 额外消息
		t.Fatalf("首次开始下载应发 2 条（主+额外），实际 %d", n)
	}
	mu.Lock()
	if len(sentReqs) != 2 {
		t.Fatalf("首次开始下载 sentReqs=%d", len(sentReqs))
	}
	extraTextObj, _ := sentReqs[1].Payload["text"].(map[string]any)
	if sentReqs[1].Payload["touser"] != "alice" || extraTextObj["content"] != "正在为你下载 时光代理人 (2021) 第2季 第01-22集" {
		t.Fatalf("开始下载额外消息内容异常: %+v", sentReqs[1].Payload)
	}
	sentReqs = nil
	mu.Unlock()

	// 验证固定时钟下两条记录 ID 仍唯一（不碰撞）
	histAfterDL, _ := p.loadHistory(context.Background())
	idSet := map[string]bool{}
	for _, r := range histAfterDL {
		if idSet[r.ID] {
			t.Fatalf("固定时钟下历史记录 ID 发生碰撞: %s", r.ID)
		}
		idSet[r.ID] = true
	}

	// 5 分钟后重复通知：主转发仍发，额外消息因 10 分钟防重被抑制
	curTime = curTime.Add(5 * time.Minute)
	if n := p.ProcessNotice(context.Background(), dlNotice); n != 1 {
		t.Fatalf("10 分钟内重复开始下载应跳过额外消息(仅主转发=1)，实际 %d", n)
	}
	mu.Lock()
	sentReqs = nil
	mu.Unlock()

	// 15 分钟后，但用户 alice 已有运行中(state=R)同剧集订阅 -> 抑制额外下载消息
	curTime = curTime.Add(10 * time.Minute)
	host.subscribes = []pluginsdk.SubscribeItem{
		{ID: 1, Name: "时光代理人", Year: "2021", Type: "电视剧", State: "R", Username: "alice"},
	}
	if n := p.ProcessNotice(context.Background(), dlNotice); n != 1 {
		t.Fatalf("存在活跃剧集订阅时应抑制开始下载额外消息(仅主转发=1)，实际 %d", n)
	}
	mu.Lock()
	sentReqs = nil
	mu.Unlock()

	// 5. 额外消息：「订阅完成」查 subscribehistory 找到订阅人 alice 和 backdrop 并以 news 发送
	if n := p.ProcessNotice(context.Background(), NoticeInput{
		Title: "✅ 订阅完成：庆余年 (2019) S02",
		Text:  "全部剧集已入库",
	}); n != 2 {
		t.Fatalf("订阅完成应发 2 条（主+额外图文），实际 %d", n)
	}
	mu.Lock()
	if len(sentReqs) != 2 || sentReqs[1].Payload["msgtype"] != "news" || sentReqs[1].Payload["touser"] != "alice" {
		t.Fatalf("订阅完成额外图文消息不符: %+v", sentReqs)
	}
	newsObj, _ := sentReqs[1].Payload["news"].(map[string]any)
	articles, _ := newsObj["articles"].([]any)
	art0, _ := articles[0].(map[string]any)
	if art0["picurl"] != "https://img.example.com/qyn-backdrop.jpg" || art0["description"] != "你的订阅 庆余年 (2019) 第2季 已完结" {
		t.Fatalf("订阅完成额外图文字段不符: %+v", art0)
	}
	sentReqs = nil
	mu.Unlock()

	// 6. 自动路由测试 (/test-send appid=0)：强制过滤 telegram 且覆盖 extra_confs
	tgResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/test-send",
		Method: http.MethodPost,
		Body:   []byte(`{"dry_run":false,"channel":"telegram","title":"沙丘2 (2024) 已入库"}`),
	})
	if !strings.Contains(string(tgResp.Body), `"success":false`) {
		t.Fatalf("自动路由真实测试应跳过 telegram 渠道: %s", string(tgResp.Body))
	}

	// 7. errcode 81013 不重试、不触发额外 gettoken，并写入失败历史
	fail81013.Store(true)
	if n := p.ProcessNotice(context.Background(), NoticeInput{
		Title:  "沙丘2 (2024) 已入库",
		UserID: "ghost_user",
	}); n != 0 {
		t.Fatalf("81013 应发送失败返回 0，实际 %d", n)
	}
	mu.Lock()
	if tokenCalls != 3 {
		t.Fatalf("81013 不应触发刷新 Token，实际 tokenCalls=%d", tokenCalls)
	}
	mu.Unlock()

	// 8. 检查 /overview 绝不泄露真实 appsecret 或 access_token
	ovResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/overview",
		Method: http.MethodGet,
	})
	if ovResp == nil || ovResp.StatusCode != http.StatusOK {
		t.Fatalf("/overview 返回异常: %+v", ovResp)
	}
	bodyStr := string(ovResp.Body)
	for _, leak := range []string{"very-secret-key-1", "very-secret-key-2", "tok-v1", "tok-v2", "tok-v3"} {
		if strings.Contains(bodyStr, leak) {
			t.Fatalf("/overview 响应泄露敏感凭据 %q", leak)
		}
	}
}

func TestTokenSingleflightRebuildPruneAndLenientInit(t *testing.T) {
	var tokenFetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/cgi-bin/gettoken" {
			time.Sleep(25 * time.Millisecond)
			n := tokenFetches.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errcode":      0,
				"access_token": fmt.Sprintf("sf-tok-%d", n),
				"expires_in":   7200,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 0, "errmsg": "ok"})
	}))
	defer srv.Close()

	host := newFakeWeChatHost()
	p := NewPlugin()
	p.host = host
	p.wecom = &WeComClient{httpClient: srv.Client()}

	// 1. Lenient Init：应用 1 正则损坏，应用 2 合法 -> 应用 2 仍照常编译生效，不瘫痪全插件
	_, err := p.Init(context.Background(), nil, pluginsdk.InitRequest{
		Config: map[string]any{
			"enabled":      true,
			"wechat_proxy": srv.URL,
			"wechat_confs": []WeChatAppConfig{
				{Remark: "坏正则应用", AppID: 1001, CorpID: "ww", AppSecret: "s1", Pattern: "[broken"},
				{Remark: "正常应用", AppID: 1002, CorpID: "ww", AppSecret: "s2", Pattern: "已入库"},
			},
		},
	})
	if err != nil {
		t.Fatalf("Init 失败: %v", err)
	}
	defer p.Stop(context.Background())

	sim := p.SimulateNotice(NoticeInput{Title: "沙丘2 已入库"})
	if len(sim.Matches) != 1 || sim.Matches[0].AppID != 1002 {
		t.Fatalf("Lenient Init 应保留合法应用 1002，实际 matches=%+v", sim.Matches)
	}

	// 2. 10 并发请求同一过期 appid 的 Token -> 经 per-appid 串行锁仅触发 1 次 gettoken
	cfg := p.getConfig()
	app2 := cfg.WeChatConfs[1]
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, terr := p.ensureAppAccessToken(context.Background(), cfg, app2, false)
			if terr != nil || tok == "" {
				t.Errorf("ensureAppAccessToken 并发失败: tok=%q err=%v", tok, terr)
			}
		}()
	}
	wg.Wait()
	if tokenFetches.Load() != 1 {
		t.Fatalf("并发刷新同一 appid 应合并为 1 次 gettoken，实际 %d", tokenFetches.Load())
	}

	// 3. 配置移除所有应用后 RebuildTokens(0) 必须把清理后的空缓存落盘至 KV
	p.mu.Lock()
	p.cfg.WeChatConfs = []WeChatAppConfig{}
	p.mu.Unlock()
	p.RebuildTokens(context.Background(), 0)
	var persisted map[string]WeComTokenEntry
	_, _ = host.KVGet(context.Background(), kvKeyWeChatTokens, &persisted)
	if len(persisted) != 0 {
		t.Fatalf("RebuildTokens(0) 应清理废弃 appid 并落盘 KV，实际残留 %+v", persisted)
	}
}

func TestHistorySafeOnKVReadErrorAndSchemaConfigFormat(t *testing.T) {
	host := newFakeWeChatHost()
	p := NewPlugin()
	p.host = host
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p.nowFunc = func() time.Time { return now }

	// 预置 2 条历史记录
	seed := []ForwardHistoryRecord{
		{ID: "h1", Time: "2026-12-15 10:00:00", AppID: 1001, Title: "历史一", Kind: "forward", Success: true},
		{ID: "h2", Time: "2026-12-15 11:00:00", AppID: 1001, Title: "历史二", Kind: "forward", Success: true},
	}
	_ = host.KVSet(context.Background(), kvKeyForwardHistory, seed)

	// 模拟 KVGet 瞬时错误：appendHistory 绝不可用单条新记录覆写清空存量历史
	host.kvGetErr = errors.New("uds temporary error")
	p.appendHistory(DefaultConfig(), ForwardHistoryRecord{
		ID: "h3", Time: "2026-12-15 11:30:00", AppID: 1001, Title: "新失败", Kind: "forward", Success: false,
	})
	delResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/history", Method: http.MethodDelete, Query: map[string]string{"id": "h1"},
	})
	if !strings.Contains(string(delResp.Body), `"success":false`) {
		t.Fatalf("KVGet 报错时 DELETE /history 应中止并返回失败: %s", string(delResp.Body))
	}

	// 恢复 KVGet 后验证原 2 条历史毫发无损
	host.kvGetErr = nil
	list, err := p.loadHistory(context.Background())
	if err != nil || len(list) != 2 {
		t.Fatalf("KVGet 失败不应清空存量历史，期望 2 条实际 %d (err=%v)", len(list), err)
	}

	// 验证 GET /config?format=schema 返回字符串化的 wechat_confs（防 DeclarativeRenderer 渲染 [object Object]）
	schemaCfgResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/config",
		Method: http.MethodGet,
		Query:  map[string]string{"format": "schema"},
	})
	var parsed struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(schemaCfgResp.Body, &parsed); err != nil {
		t.Fatalf("解析 schema 配置响应失败: %v", err)
	}
	if _, isStr := parsed.Data["wechat_confs"].(string); !isStr {
		t.Fatalf("format=schema 的 wechat_confs 必须为字符串，实际类型 %T", parsed.Data["wechat_confs"])
	}
}

func TestActionsSaveConfigDryRunHistoryDeleteAndZeroSecretLeakError(t *testing.T) {
	// 1. 构造立即关闭的连接，验证 WeComClient 错误绝不泄露 corpsecret 或 access_token
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	cli := &WeComClient{}
	_, _, err := cli.FetchAccessToken(context.Background(), deadURL, "ww_corp_xyz", "ULTRA_SECRET_CORP_999")
	if err == nil {
		t.Fatal("预期连接关闭返回错误")
	}
	if strings.Contains(err.Error(), "ULTRA_SECRET_CORP_999") {
		t.Fatalf("FetchAccessToken 错误泄露了 corpsecret: %v", err)
	}
	_, _, err = cli.PostMessage(context.Background(), deadURL, "ULTRA_SECRET_TOKEN_888", map[string]any{"msgtype": "text"})
	if err == nil {
		t.Fatal("预期 PostMessage 连接关闭返回错误")
	}
	if strings.Contains(err.Error(), "ULTRA_SECRET_TOKEN_888") {
		t.Fatalf("PostMessage 错误泄露了 access_token: %v", err)
	}

	// 2. 验证 ConfigSave 失败时不污染内存状态
	host := newFakeWeChatHost()
	p := NewPlugin()
	p.host = host
	host.saveErr = errors.New("disk full")

	saveBody, _ := json.Marshal(map[string]any{
		"enabled":      true,
		"wechat_confs": []WeChatAppConfig{{Remark: "A", AppID: 1001, CorpID: "ww", AppSecret: "sec", Pattern: "入库"}},
	})
	resp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/config",
		Method: http.MethodPost,
		Body:   saveBody,
	})
	if !strings.Contains(string(resp.Body), `"success":false`) {
		t.Fatalf("ConfigSave 报错时应返回 success=false: %s", string(resp.Body))
	}
	if p.getConfig().Enabled {
		t.Fatal("ConfigSave 失败后内存配置被意外污染")
	}

	// 恢复保存成功
	host.saveErr = nil
	resp = p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/config",
		Method: http.MethodPost,
		Body:   saveBody,
	})
	if resp.StatusCode != http.StatusOK || !p.getConfig().Enabled {
		t.Fatalf("保存配置失败: status=%d body=%s", resp.StatusCode, string(resp.Body))
	}

	// 3. Dry-Run 规则推演
	dryResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/test-send",
		Method: http.MethodPost,
		Body:   []byte(`{"dry_run":true,"title":"沙丘2 (2024) 已入库","text":"4K","userid":"u1"}`),
	})
	if dryResp.StatusCode != http.StatusOK || !strings.Contains(string(dryResp.Body), `"resolved_userid":"u1"`) {
		t.Fatalf("Dry-Run 推演结果异常: status=%d body=%s", dryResp.StatusCode, string(dryResp.Body))
	}

	// 4. 历史保留天数剪裁 + 兼容旧版缺失 ID 的历史单条删除 & 清空
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p.nowFunc = func() time.Time { return now }
	_ = host.KVSet(context.Background(), kvKeyForwardHistory, []ForwardHistoryRecord{
		{Time: "2026-12-01 09:00:00", AppID: 1001, Title: "过期记录"}, // > 7天
		{Time: "2026-12-15 11:00:00", AppID: 1001, Title: "旧版无ID记录"},
		{ID: "rec-new", Time: "2026-12-15 11:30:00", AppID: 1001, Title: "新版记录", Kind: "forward", Success: true},
	})
	list, err := p.loadHistory(context.Background())
	if err != nil || len(list) != 2 || list[0].ID != "rec-new" {
		t.Fatalf("历史剪裁排序异常: err=%v list=%+v", err, list)
	}
	legacyID := list[1].ID
	delResp := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/history",
		Method: http.MethodDelete,
		Query:  map[string]string{"id": legacyID},
	})
	if delResp.StatusCode != http.StatusOK || !strings.Contains(string(delResp.Body), `"success":true`) {
		t.Fatalf("删除旧版无ID记录失败: %s", string(delResp.Body))
	}
	delAll := p.HandleAction(context.Background(), &pluginsdk.ActionRequest{
		Action: "/history",
		Method: http.MethodDelete,
		Query:  map[string]string{"mode": "all"},
	})
	if delAll.StatusCode != http.StatusOK || !strings.Contains(string(delAll.Body), `"success":true`) {
		t.Fatalf("清空历史失败: %s", string(delAll.Body))
	}

	// 5. UISchema 降级视图指向 /config?format=schema
	schema, err := p.UISchema(context.Background())
	if err != nil || schema == nil || schema.PluginID != pluginID || schema.Tabs[0].Sections[0].DataAction != "/config?format=schema" {
		t.Fatalf("UISchema 异常: err=%v schema=%+v", err, schema)
	}
}

func TestOnEventAsyncDeliveryAndStopRaceFree(t *testing.T) {
	var delivered atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cgi-bin/gettoken":
			_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 0, "access_token": "race-tok", "expires_in": 7200})
		case "/cgi-bin/message/send":
			delivered.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 0, "errmsg": "ok"})
		}
	}))
	defer srv.Close()

	p := NewPlugin()
	p.host = newFakeWeChatHost()
	p.wecom = &WeComClient{httpClient: srv.Client()}

	initResp, err := p.Init(context.Background(), nil, pluginsdk.InitRequest{
		Config: map[string]any{
			"enabled":      true,
			"wechat_proxy": srv.URL,
			"wechat_confs": []WeChatAppConfig{
				{Remark: "并发测试", AppID: 1000099, CorpID: "ww_race", AppSecret: "sec_race", Pattern: "入库"},
			},
		},
	})
	if err != nil || !initResp.OK || !initResp.Enabled {
		t.Fatalf("Init 失败: err=%v resp=%+v", err, initResp)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = p.OnEvent(context.Background(), pluginsdk.PluginEvent{
				Type: pluginsdk.EventNoticeMessage,
				Payload: map[string]any{
					"channel": "wechat",
					"title":   fmt.Sprintf("影片-%d 已入库", idx),
					"text":    "测试正文",
				},
			})
		}(i)
	}
	wg.Wait()

	deadline := time.Now().Add(3 * time.Second)
	for delivered.Load() < 8 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if delivered.Load() != 8 {
		t.Fatalf("异步事件投递未全部完成: got=%d want=8", delivered.Load())
	}

	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("Stop 失败: %v", err)
	}
	// Stop 后再发事件不应 panic
	_ = p.OnEvent(context.Background(), pluginsdk.PluginEvent{
		Type:    pluginsdk.EventNoticeMessage,
		Payload: map[string]any{"title": "已入库"},
	})
}
