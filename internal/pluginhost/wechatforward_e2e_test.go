package pluginhost_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/eventbus"
	"github.com/4Nest/moviepilot-neo-go/internal/notify"
	"github.com/4Nest/moviepilot-neo-go/internal/pluginhost"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

type fakeWeChatSubGateway struct {
	mu      sync.Mutex
	subs    []pluginsdk.SubscribeItem
	history []pluginsdk.SubscribeHistoryItem
	histReq int
}

func (f *fakeWeChatSubGateway) ListSubscribes(_ context.Context, _ string) ([]pluginsdk.SubscribeItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pluginsdk.SubscribeItem(nil), f.subs...), nil
}
func (f *fakeWeChatSubGateway) UserHasSubscribe(_ context.Context, _ pluginsdk.SubscribeExistsRequest) (bool, error) {
	return false, nil
}
func (f *fakeWeChatSubGateway) AddSubscribe(_ context.Context, _ pluginsdk.AddSubscribeRequest) (*pluginsdk.AddSubscribeResponse, error) {
	return &pluginsdk.AddSubscribeResponse{Success: true}, nil
}
func (f *fakeWeChatSubGateway) AddSubscribeHistory(_ context.Context, _ pluginsdk.AddSubscribeRequest) error {
	return nil
}
func (f *fakeWeChatSubGateway) DeleteUserSubscribes(_ context.Context, _ string) (*pluginsdk.DeleteUserSubscribesResponse, error) {
	return &pluginsdk.DeleteUserSubscribesResponse{}, nil
}
func (f *fakeWeChatSubGateway) ListSubscribeHistory(_ context.Context, _ int) ([]pluginsdk.SubscribeHistoryItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.histReq++
	return append([]pluginsdk.SubscribeHistoryItem(nil), f.history...), nil
}

func TestWeChatForwardRealSubprocessEventBusE2E(t *testing.T) {
	ctx := context.Background()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()
	pluginDir := filepath.Join(tmpDir, "plugins", "WeChatForward")
	if err := os.MkdirAll(filepath.Join(pluginDir, "ui", "dist"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 编译真实 WeChatForward 子进程二进制
	binOut := filepath.Join(pluginDir, "wechatforward")
	cmd := exec.Command("go", "build", "-o", binOut, "./plugins/wechatforward")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("编译 WeChatForward 二进制失败: %v\n%s", err, string(out))
	}
	for _, fname := range []string{"manifest.yaml", "icon.png"} {
		data, err := os.ReadFile(filepath.Join(repoRoot, "plugins", "wechatforward", fname))
		if err != nil {
			t.Fatalf("读取 %s 失败: %v", fname, err)
		}
		if err := os.WriteFile(filepath.Join(pluginDir, fname), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "ui", "dist", "index.mjs"), []byte("export default function(){return null}"), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		wecomMu   sync.Mutex
		wecomSent []map[string]any
	)
	wecomSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cgi-bin/gettoken":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errcode":      0,
				"errmsg":       "ok",
				"access_token": "e2e-access-token",
				"expires_in":   7200,
			})
		case "/cgi-bin/message/send":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			wecomMu.Lock()
			wecomSent = append(wecomSent, body)
			wecomMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"errcode": 0, "errmsg": "ok"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer wecomSrv.Close()

	store := newMemKVConfigStore()
	subGW := &fakeWeChatSubGateway{
		history: []pluginsdk.SubscribeHistoryItem{
			{
				ID:       42,
				Name:     "庆余年",
				Year:     "2019",
				Type:     "电视剧",
				Season:   2,
				Username: "alice",
				Backdrop: "https://img.example.com/qyn-s2.jpg",
			},
		},
	}

	mgr, err := pluginhost.NewManager(pluginhost.Config{
		PluginsDir:   filepath.Join(tmpDir, "plugins"),
		ConfigDir:    tmpDir,
		StartTimeout: 10 * time.Second,
	}, pluginhost.Capabilities{
		KV:         store,
		Config:     store,
		Subscribes: subGW,
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	if err := mgr.StartAll(ctx); err != nil {
		t.Fatalf("StartAll 失败: %v", err)
	}

	// 1. 绑定 EventBus 与 notify.Dispatcher.SetOnDispatch（与 cmd/mp-neo/app.go 生产链路完全一致）
	bus := eventbus.New(64)
	defer bus.Close()
	unbind := mgr.BindEventBus(bus)
	defer unbind()

	notifier := notify.NewDispatcher(notify.QueueOptions{
		Capacity:       16,
		MaxRetries:     0,
		BaseRetryDelay: time.Millisecond,
		DrainTimeout:   time.Second,
	})
	notifier.SetOnDispatch(func(msg domain.NotificationMessage) {
		bus.Publish(context.Background(), domain.EventNoticeMessage, map[string]any{
			"channel":  msg.Channel,
			"mtype":    msg.MType,
			"title":    msg.Title,
			"text":     msg.Text,
			"image":    msg.Image,
			"link":     msg.Link,
			"userid":   msg.UserID,
			"username": msg.Username,
		})
	})

	// 2. 通过宿主 /config 动作启用 WeChatForward 并配置主规则 + 订阅完成额外规则
	cfgBody, _ := json.Marshal(map[string]any{
		"enabled":      true,
		"wechat_proxy": wecomSrv.URL,
		"wechat_confs": []map[string]any{
			{
				"remark":    "E2E转发",
				"appid":     1000088,
				"corpid":    "ww_e2e",
				"appsecret": "sec_e2e",
				"pattern":   "已入库|订阅完成",
				"extra_confs": []map[string]any{
					{"pattern": "订阅完成", "userid": "alice", "msg": "完结通知：{name}"},
				},
			},
		},
	})
	st, body, _, err := mgr.InvokeAction(ctx, "WeChatForward", "/config", http.MethodPost, cfgBody, nil)
	if err != nil || st != http.StatusOK {
		t.Fatalf("保存 WeChatForward 配置失败: st=%d err=%v body=%s", st, err, string(body))
	}

	// 3. 触发无主渠道通知（Enqueue -> EventBus -> PluginHost(notify:read门禁) -> UDS WeChatForward -> /host/v1/subscribes/history -> WeCom）
	// 同时夹带一条无 title/text 的空事件（应被宿主丢弃）和一条超大正文（应被安全截断）
	bus.Publish(ctx, domain.EventNoticeMessage, map[string]any{"source": "empty_noise"})
	_ = notifier.Enqueue(domain.NotificationMessage{
		MType: "订阅",
		Title: "✅ 订阅完成：庆余年 (2019) S02",
		Text:  "已全部下载整理完成 " + strings.Repeat("字", 9000),
	})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		wecomMu.Lock()
		n := len(wecomSent)
		wecomMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	wecomMu.Lock()
	sentCopy := append([]map[string]any(nil), wecomSent...)
	wecomMu.Unlock()
	if len(sentCopy) < 2 {
		t.Fatalf("期望至少收到 2 条企业微信发送请求（主转发分段 + 订阅完成额外图文），实际 %d: %+v", len(sentCopy), sentCopy)
	}
	foundNews := false
	for _, m := range sentCopy {
		if m["msgtype"] == "news" && m["touser"] == "alice" {
			foundNews = true
		}
		if m["msgtype"] == "text" {
			txtObj, _ := m["text"].(map[string]any)
			content, _ := txtObj["content"].(string)
			if !utf8.ValidString(content) || len(content) > 2048 {
				t.Fatalf("文本分段长度或 UTF-8 异常: len=%d", len(content))
			}
		}
	}
	if !foundNews {
		t.Fatalf("订阅完成额外消息未命中订阅历史或未发图文: %+v", sentCopy)
	}
	subGW.mu.Lock()
	histHits := subGW.histReq
	subGW.mu.Unlock()
	if histHits < 1 {
		t.Fatalf("插件应通过 UDS 宿主能力桥查询 /host/v1/subscribes/history，实际 histHits=%d", histHits)
	}

	// 4. 验证 UISchema 与静态资产分发
	schema, err := mgr.GetPluginUISchema(ctx, "WeChatForward")
	if err != nil || schema["plugin_id"] != "WeChatForward" {
		t.Fatalf("GetPluginUISchema 失败: err=%v schema=%+v", err, schema)
	}
	rec := httptest.NewRecorder()
	mgr.ServeAsset(rec, httptest.NewRequest(http.MethodGet, "/api/v1/plugin/assets/WeChatForward/ui/dist/index.mjs", nil), "WeChatForward", "ui/dist/index.mjs")
	if rec.Code != http.StatusOK {
		t.Fatalf("ServeAsset index.mjs 失败: %d", rec.Code)
	}
}

func TestNoticeMessageHostBridgeSecurityGates(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store := newMemKVConfigStore()
	subGW := &fakeWeChatSubGateway{
		history: []pluginsdk.SubscribeHistoryItem{{ID: 1, Name: "Test", Year: "2024"}},
	}
	bus := eventbus.New(32)
	defer bus.Close()

	mgr, err := pluginhost.NewManager(pluginhost.Config{
		PluginsDir:   filepath.Join(tmpDir, "plugins"),
		ConfigDir:    tmpDir,
		StartTimeout: 5 * time.Second,
	}, pluginhost.Capabilities{
		KV:         store,
		Config:     store,
		Subscribes: subGW,
		Events:     bus,
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Shutdown(ctx)

	// 启动一个仅带 event:emit + subscribe:read（无 subscribe:write、无 notify:read）的模拟插件以校验宿主桥安全门禁
	pluginDir := filepath.Join(tmpDir, "plugins", "LowPrivProbe")
	if err := os.MkdirAll(pluginDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestYAML := `api_version: 1
runtime: binary
id: LowPrivProbe
name: LowPrivProbe
version: 1.0.0
binary: probe
permissions:
  - event:emit
  - subscribe:read
events:
  - notice.message
`
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// 编译一个极简探测插件，把收到的事件数和 UDS 桥调用结果通过 /probe 暴露出来
	probeSrc := `package main
import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)
type probePlugin struct {
	host *pluginsdk.HostClient
	evCount atomic.Int32
}
func (p *probePlugin) Manifest() pluginsdk.Manifest {
	return pluginsdk.Manifest{
		APIVersion: 1, Runtime: "binary", ID: "LowPrivProbe", Name: "LowPrivProbe", Version: "1.0.0", Binary: "probe",
		Permissions: []string{pluginsdk.PermEventEmit, pluginsdk.PermSubscribeRead},
		Events: []string{pluginsdk.EventNoticeMessage},
	}
}
func (p *probePlugin) Init(_ context.Context, h *pluginsdk.HostClient, _ pluginsdk.InitRequest) (*pluginsdk.InitResponse, error) {
	p.host = h
	return &pluginsdk.InitResponse{OK: true, Enabled: true}, nil
}
func (p *probePlugin) OnEvent(_ context.Context, _ pluginsdk.PluginEvent) error {
	p.evCount.Add(1)
	return nil
}
func (p *probePlugin) HandleAction(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	switch req.Action {
	case "/emit-forged":
		err := p.host.EmitEvent(ctx, pluginsdk.EventNoticeMessage, map[string]any{"title": "forged"})
		errStr := ""
		if err != nil {
			errStr = err.Error()
		}
		return pluginsdk.OK(map[string]any{"err": errStr})
	case "/bad-limit":
		sock := os.Getenv(pluginsdk.EnvHostSocket)
		httpCli := &http.Client{
			Transport: &http.Transport{
				DialContext: func(c context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(c, "unix", sock)
				},
			},
		}
		r1, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://host/host/v1/subscribes/history?limit=abc", nil)
		r1.Header.Set(pluginsdk.HeaderPluginToken, os.Getenv(pluginsdk.EnvHostToken))
		resp1, err1 := httpCli.Do(r1)
		st1 := 0
		if err1 == nil { st1 = resp1.StatusCode; io.Copy(io.Discard, resp1.Body); resp1.Body.Close() }
		postErr := p.host.AddSubscribeHistory(ctx, pluginsdk.AddSubscribeRequest{Title: "hack"})
		postErrStr := ""
		if postErr != nil {
			postErrStr = postErr.Error()
		}
		return pluginsdk.OK(map[string]any{"bad_limit_status": st1, "post_err": postErrStr, "ev_count": p.evCount.Load()})
	default:
		return pluginsdk.OK(map[string]any{"ev_count": p.evCount.Load()})
	}
}
func (p *probePlugin) Stop(_ context.Context) error { return nil }
func main() { _ = pluginsdk.Serve(&probePlugin{}) }
`
	repoRoot, _ := filepath.Abs(filepath.Join("..", ".."))
	probeBuildDir := filepath.Join(tmpDir, "probe-src")
	_ = os.MkdirAll(probeBuildDir, 0o755)
	_ = os.WriteFile(filepath.Join(probeBuildDir, "main.go"), []byte(probeSrc), 0o644)
	buildCmd := exec.Command("go", "build", "-o", filepath.Join(pluginDir, "probe"), filepath.Join(probeBuildDir, "main.go"))
	buildCmd.Dir = repoRoot
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("编译探测插件失败: %v\n%s", err, string(out))
	}

	if _, err := mgr.Discover(ctx); err != nil {
		t.Fatalf("Discover 失败: %v", err)
	}
	if _, err := mgr.UpdatePluginGrants(ctx, "LowPrivProbe", []string{pluginsdk.PermEventEmit, pluginsdk.PermSubscribeRead}, "admin"); err != nil {
		t.Fatalf("UpdatePluginGrants 失败: %v", err)
	}
	if err := mgr.StartPlugin(ctx, "LowPrivProbe"); err != nil {
		t.Fatalf("StartPlugin 失败: %v", err)
	}
	unbind := mgr.BindEventBus(bus)
	defer unbind()

	// 1. 发布真实 notice.message：LowPrivProbe 未持 notify:read，绝不能收到事件
	bus.Publish(ctx, domain.EventNoticeMessage, map[string]any{"title": "机密通知", "text": "内部数据"})
	time.Sleep(150 * time.Millisecond)

	// 2. LowPrivProbe 尝试通过 /host/v1/events/emit 伪造 notice.message 必须被 403 拦截
	_, emitBody, _, err := mgr.InvokeAction(ctx, "LowPrivProbe", "/emit-forged", http.MethodPost, nil, nil)
	if err != nil {
		t.Fatalf("调用 /emit-forged 失败: %v", err)
	}
	if !strings.Contains(string(emitBody), "403") && !strings.Contains(string(emitBody), "禁止") {
		t.Fatalf("伪造发布 notice.message 必须被 403 拒绝，实际响应: %s", string(emitBody))
	}

	// 3. 验证 /host/v1/subscribes/history?limit=abc 返回 400、POST 缺 subscribe:write 返回 403、且未偷听到任何 notice.message
	_, probeBody, _, err := mgr.InvokeAction(ctx, "LowPrivProbe", "/bad-limit", http.MethodGet, nil, nil)
	if err != nil {
		t.Fatalf("调用 /bad-limit 失败: %v", err)
	}
	var res struct {
		Data struct {
			BadLimitStatus int    `json:"bad_limit_status"`
			PostErr        string `json:"post_err"`
			EvCount        int    `json:"ev_count"`
		} `json:"data"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(probeBody), &res); err != nil {
		t.Fatalf("解析 /bad-limit 失败: %v body=%s", err, string(probeBody))
	}
	if res.Data.BadLimitStatus != http.StatusBadRequest {
		t.Fatalf("limit=abc 期望 400，实际 %d", res.Data.BadLimitStatus)
	}
	if !strings.Contains(res.Data.PostErr, "403") && !strings.Contains(res.Data.PostErr, "权限") && !strings.Contains(res.Data.PostErr, "subscribe:write") {
		t.Fatalf("仅 subscribe:read 调 POST subscribes/history 应被 403 拒绝，实际 post_err=%q", res.Data.PostErr)
	}
	if res.Data.EvCount != 0 {
		t.Fatalf("无 notify:read 权限插件绝不能窃听 notice.message，实际收到 %d 条", res.Data.EvCount)
	}
}
