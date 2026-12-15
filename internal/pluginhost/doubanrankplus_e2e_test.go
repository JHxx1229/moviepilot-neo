package pluginhost_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/pluginhost"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

type fakeDoubanRankHostMeta struct {
	mu          sync.Mutex
	rssHits     int
	doubanHits  int
	tmdbMatches int
}

func (f *fakeDoubanRankHostMeta) GetTMDB(_ context.Context, mediaType string, tmdbID int, _ string) (*pluginsdk.TMDBMetadataResponse, error) {
	return &pluginsdk.TMDBMetadataResponse{
		MediaType:   mediaType,
		TMDBID:      tmdbID,
		Title:       "沙丘2",
		Year:        "2024",
		VoteAverage: 8.4,
		PosterPath:  "/dune2.jpg",
	}, nil
}

func (f *fakeDoubanRankHostMeta) GetDouban(_ context.Context, doubanID string, _ string) (*pluginsdk.DoubanMetadataResponse, error) {
	f.mu.Lock()
	f.doubanHits++
	f.mu.Unlock()
	return &pluginsdk.DoubanMetadataResponse{
		DoubanID:  doubanID,
		Title:     "沙丘2",
		Year:      "2024",
		MediaType: "movie",
	}, nil
}

func (f *fakeDoubanRankHostMeta) MatchTMDB(_ context.Context, req pluginsdk.TMDBMatchRequest) (*pluginsdk.TMDBMetadataResponse, error) {
	f.mu.Lock()
	f.tmdbMatches++
	f.mu.Unlock()
	return &pluginsdk.TMDBMetadataResponse{
		MediaType:   "movie",
		TMDBID:      693134,
		Title:       req.Name,
		Year:        "2024",
		VoteAverage: 8.4,
		PosterPath:  "/dune2.jpg",
		Overview:    "Dune Part Two",
	}, nil
}

func (f *fakeDoubanRankHostMeta) FetchRSS(_ context.Context, req pluginsdk.RSSFetchRequest) (*pluginsdk.RSSFetchResponse, error) {
	f.mu.Lock()
	f.rssHits++
	f.mu.Unlock()
	resp, err := http.Get(req.URL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	buf := make([]byte, 0, 1024)
	tmp := make([]byte, 512)
	for {
		n, rerr := resp.Body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if rerr != nil {
			break
		}
	}
	return &pluginsdk.RSSFetchResponse{StatusCode: resp.StatusCode, Body: string(buf)}, nil
}

type fakePresenceGateway struct {
	mu    sync.Mutex
	calls int
}

func (f *fakePresenceGateway) CheckMediaExists(_ context.Context, _ pluginsdk.MediaExistsRequest) (*pluginsdk.MediaExistsResponse, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	return &pluginsdk.MediaExistsResponse{MovieExists: false, SeasonEpisodes: map[int][]int{}}, nil
}

type fakeSubRecordGateway struct {
	mu    sync.Mutex
	added []pluginsdk.AddSubscribeRequest
}

func (f *fakeSubRecordGateway) ListSubscribes(_ context.Context, _ string) ([]pluginsdk.SubscribeItem, error) {
	return nil, nil
}
func (f *fakeSubRecordGateway) UserHasSubscribe(_ context.Context, _ pluginsdk.SubscribeExistsRequest) (bool, error) {
	return false, nil
}
func (f *fakeSubRecordGateway) AddSubscribe(_ context.Context, req pluginsdk.AddSubscribeRequest) (*pluginsdk.AddSubscribeResponse, error) {
	f.mu.Lock()
	f.added = append(f.added, req)
	f.mu.Unlock()
	return &pluginsdk.AddSubscribeResponse{Success: true, SubscribeID: int64(len(f.added))}, nil
}
func (f *fakeSubRecordGateway) AddSubscribeHistory(_ context.Context, _ pluginsdk.AddSubscribeRequest) error {
	return nil
}
func (f *fakeSubRecordGateway) DeleteUserSubscribes(_ context.Context, _ string) (*pluginsdk.DeleteUserSubscribesResponse, error) {
	return &pluginsdk.DeleteUserSubscribesResponse{}, nil
}

type memKVConfigStore struct {
	mu   sync.Mutex
	kv   map[string]any
	cfgs map[string]map[string]any
}

func newMemKVConfigStore() *memKVConfigStore {
	return &memKVConfigStore{kv: map[string]any{}, cfgs: map[string]map[string]any{}}
}

func (m *memKVConfigStore) GetPluginData(_ context.Context, pid, key string) (any, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.kv[pid+":"+key]
	return v, ok, nil
}
func (m *memKVConfigStore) SetPluginData(_ context.Context, pid, key string, val any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.kv[pid+":"+key] = val
	return nil
}
func (m *memKVConfigStore) DeletePluginData(_ context.Context, pid, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.kv, pid+":"+key)
	return nil
}
func (m *memKVConfigStore) DeleteAllPluginData(_ context.Context, _ string) error { return nil }
func (m *memKVConfigStore) GetPluginConfig(_ context.Context, pid string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cfgs[pid], nil
}
func (m *memKVConfigStore) SavePluginConfig(_ context.Context, pid string, cfg map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cfgs[pid] = cfg
	return nil
}
func (m *memKVConfigStore) DeletePluginConfig(_ context.Context, pid string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.cfgs, pid)
	return nil
}

type fakeRecognizeGateway struct{}

func (fakeRecognizeGateway) Recognize(_ context.Context, req pluginsdk.MediaRecognizeRequest) (*pluginsdk.MediaRecognizeResponse, error) {
	return &pluginsdk.MediaRecognizeResponse{Title: req.Title, Year: req.Year, Type: req.MediaType}, nil
}

func TestDoubanRankPlusRealSubprocessE2E(t *testing.T) {
	ctx := context.Background()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()
	pluginDir := filepath.Join(tmpDir, "plugins", "DoubanRankPlus")
	if err := os.MkdirAll(filepath.Join(pluginDir, "ui", "dist"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 编译真实 DoubanRankPlus 子进程二进制
	binOut := filepath.Join(pluginDir, "doubanrankplus")
	cmd := exec.Command("go", "build", "-o", binOut, "./plugins/doubanrankplus")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("编译 DoubanRankPlus 二进制失败: %v\n%s", err, string(out))
	}
	for _, fname := range []string{"manifest.yaml", "icon.png"} {
		data, err := os.ReadFile(filepath.Join(repoRoot, "plugins", "doubanrankplus", fname))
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

	rssSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><rss version="2.0"><channel><item><title>沙丘2</title><link>https://movie.douban.com/subject/35295960/</link><year>2024</year><type>movie</type></item></channel></rss>`))
	}))
	defer rssSrv.Close()

	store := newMemKVConfigStore()
	metaGW := &fakeDoubanRankHostMeta{}
	presGW := &fakePresenceGateway{}
	subGW := &fakeSubRecordGateway{}

	mgr, err := pluginhost.NewManager(pluginhost.Config{
		PluginsDir:   filepath.Join(tmpDir, "plugins"),
		ConfigDir:    tmpDir,
		StartTimeout: 10 * time.Second,
	}, pluginhost.Capabilities{
		KV:             store,
		Config:         store,
		Metadata:       metaGW,
		MediaRecognize: fakeRecognizeGateway{},
		MediaPresence:  presGW,
		Subscribes:     subGW,
	})
	if err != nil {
		t.Fatalf("NewManager 失败: %v", err)
	}
	defer mgr.Shutdown(context.Background())

	if err := mgr.StartAll(ctx); err != nil {
		t.Fatalf("StartAll 失败: %v", err)
	}

	// 1. 保存配置（开启 proxy=true 验证宿主 FetchRSS 能力桥、sleep_time=0,0 加速单测、自定义保存路径）
	cfgBody, _ := json.Marshal(map[string]any{
		"enabled":    true,
		"proxy":      true,
		"sleep_time": "0,0",
		"vote":       7.0,
		"rss_addrs":  rssSrv.URL + ";/media/movies",
	})
	st, body, _, err := mgr.InvokeAction(ctx, "DoubanRankPlus", "/config", http.MethodPost, cfgBody, nil)
	if err != nil || st != http.StatusOK {
		t.Fatalf("保存 DoubanRankPlus 配置失败: st=%d err=%v body=%s", st, err, string(body))
	}

	// 2. 同步执行 /run 验证完整 UDS 能力桥闭环（FetchRSS -> GetDouban -> MatchTMDB -> CheckMediaExists -> AddSubscribe）
	st, runBody, _, err := mgr.InvokeAction(ctx, "DoubanRankPlus", "/run", http.MethodPost, []byte(`{"dry_run":false}`), nil)
	if err != nil || st != http.StatusOK {
		t.Fatalf("执行 /run 失败: st=%d err=%v body=%s", st, err, string(runBody))
	}
	if metaGW.rssHits != 1 || metaGW.doubanHits != 1 || metaGW.tmdbMatches != 1 || presGW.calls != 1 {
		t.Fatalf("宿主能力桥调用计数异常: rss=%d douban=%d tmdb=%d presence=%d body=%s",
			metaGW.rssHits, metaGW.doubanHits, metaGW.tmdbMatches, presGW.calls, string(runBody))
	}
	subGW.mu.Lock()
	addedCount := len(subGW.added)
	var firstSub pluginsdk.AddSubscribeRequest
	if addedCount > 0 {
		firstSub = subGW.added[0]
	}
	subGW.mu.Unlock()
	if addedCount != 1 || firstSub.SavePath != "/media/movies" || firstSub.TMDBID == nil || *firstSub.TMDBID != 693134 {
		t.Fatalf("订阅写入校验失败: count=%d first=%+v", addedCount, firstSub)
	}

	// 3. 验证 UI Schema 与静态资产分发
	schema, err := mgr.GetPluginUISchema(ctx, "DoubanRankPlus")
	if err != nil || schema["plugin_id"] != "DoubanRankPlus" {
		t.Fatalf("GetPluginUISchema 失败: err=%v schema=%+v", err, schema)
	}
	rec := httptest.NewRecorder()
	mgr.ServeAsset(rec, httptest.NewRequest(http.MethodGet, "/api/v1/plugin/assets/DoubanRankPlus/ui/dist/index.mjs", nil), "DoubanRankPlus", "ui/dist/index.mjs")
	if rec.Code != http.StatusOK {
		t.Fatalf("ServeAsset index.mjs 失败: %d", rec.Code)
	}
}
