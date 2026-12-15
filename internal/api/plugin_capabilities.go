package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/chain"
	"github.com/4Nest/moviepilot-neo-go/internal/cloud115"
	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/downloader"
	"github.com/4Nest/moviepilot-neo-go/internal/logging"
	"github.com/4Nest/moviepilot-neo-go/internal/mcp"
	"github.com/4Nest/moviepilot-neo-go/internal/mediaserver"
	"github.com/4Nest/moviepilot-neo-go/internal/metadata"
	"github.com/4Nest/moviepilot-neo-go/internal/notify"
	"github.com/4Nest/moviepilot-neo-go/internal/pluginhost"
	"github.com/4Nest/moviepilot-neo-go/internal/strm"
	"github.com/4Nest/moviepilot-neo-go/internal/workflow"
	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"golang.org/x/net/http/httpproxy"
)

const pluginStorageStreamTTL = 5 * time.Minute

// PluginCapabilitiesDeps 汇总阶段 A + 阶段 B 装配 pluginhost.Capabilities 所需的全部宿主组件。
type PluginCapabilitiesDeps struct {
	DB                     *db.DB
	Logs                   *logging.Manager
	Bus                    domain.EventBus
	Downloader             *downloader.MultiManager
	MediaServer            *mediaserver.Manager
	SubscribeChain         *chain.SubscribeChain
	SubscribeRepo          *chain.DBSubscribeRepository
	Notifier               domain.NotificationSender
	Cloud115               *cloud115.Client
	StrmWriter             *strm.Writer
	Recognizer             domain.MediaRecognizer
	MediaChain             *chain.MediaChain
	TMDB                   *metadata.TMDBClient
	Douban                 *metadata.DoubanClient
	DefaultMediaRoot       string
	DefaultStrmRoot        string
	DefaultRedirectBaseURL string
	StreamSignSecret       string
	HTTPClient             *http.Client
}

// NewFullPluginCapabilities 构建涵盖阶段 A + 阶段 B 全部海拉鲁级能力桥的 pluginhost.Capabilities。
// 严格遵循架构铁律：插件零直连 DB，所有密钥/Cookie/Token/API Key 永不出宿主。
func NewFullPluginCapabilities(deps PluginCapabilitiesDeps) pluginhost.Capabilities {
	caps := NewPluginCapabilities(
		deps.DB,
		deps.Logs,
		deps.Bus,
		deps.Downloader,
		deps.MediaServer,
		deps.SubscribeChain,
		deps.SubscribeRepo,
		deps.Notifier,
	)
	caps.SystemConfig = deps.DB
	caps.EventBus = deps.Bus
	caps.Directories = &pluginDirectoryAdapter{
		db:                     deps.DB,
		defaultMediaRoot:       deps.DefaultMediaRoot,
		defaultStrmRoot:        deps.DefaultStrmRoot,
		defaultRedirectBaseURL: deps.DefaultRedirectBaseURL,
	}
	caps.Storage = &pluginStorageAdapter{
		db:                     deps.DB,
		cloud115:               deps.Cloud115,
		strmWriter:             deps.StrmWriter,
		defaultStrmRoot:        deps.DefaultStrmRoot,
		defaultRedirectBaseURL: deps.DefaultRedirectBaseURL,
		signSecret:             deps.StreamSignSecret,
		httpClient:             deps.HTTPClient,
	}
	caps.MediaRecognize = &pluginMediaRecognizeAdapter{
		recognizer: deps.Recognizer,
		mediaChain: deps.MediaChain,
		tmdb:       deps.TMDB,
		douban:     deps.Douban,
	}
	caps.MediaPresence = &pluginMediaPresenceAdapter{
		db: deps.DB,
		ms: deps.MediaServer,
	}
	caps.Metadata = &pluginMetadataAdapter{
		tmdb:       deps.TMDB,
		douban:     deps.Douban,
		db:         deps.DB,
		httpClient: deps.HTTPClient,
	}
	caps.TransferHistory = &pluginTransferHistoryAdapter{
		db: deps.DB,
	}
	caps.Sites = &pluginSiteAdapter{
		db: deps.DB,
	}
	caps.MediaServerRefresh = &pluginMediaServerRefreshAdapter{
		ms: deps.MediaServer,
		db: deps.DB,
	}
	caps.WorkflowRefs = &pluginWorkflowRefAdapter{
		db: deps.DB,
	}
	return caps
}

// ==================== 1. 目录映射目录适配器 ====================

type pluginDirectoryAdapter struct {
	db                     *db.DB
	defaultMediaRoot       string
	defaultStrmRoot        string
	defaultRedirectBaseURL string
}

func (a *pluginDirectoryAdapter) ListDirectories(ctx context.Context) ([]pluginsdk.DirectoryMapping, error) {
	out := make([]pluginsdk.DirectoryMapping, 0)
	var defaultStrmDir string
	if a.db != nil {
		strmCfg := LoadStrmRuntimeConfig(ctx, a.db, a.defaultStrmRoot, a.defaultRedirectBaseURL)
		defaultStrmDir = strings.TrimSpace(strmCfg.StrmOutputDir)
	} else {
		defaultStrmDir = strings.TrimSpace(a.defaultStrmRoot)
	}

	if a.db != nil {
		raw, ok, err := a.db.GetConfig(ctx, "Directories")
		if err != nil {
			return nil, err
		}
		if ok && raw != nil {
			arr, _ := raw.([]any)
			if arr == nil {
				if b, mErr := json.Marshal(raw); mErr == nil {
					_ = json.Unmarshal(b, &arr)
				}
			}
			for _, it := range arr {
				m, ok := it.(map[string]any)
				if !ok {
					continue
				}
				dlStorage := strings.ToLower(strings.TrimSpace(firstNonEmptyMapStr(m, "storage", "download_storage")))
				if dlStorage == "" {
					dlStorage = "local"
				}
				libStorage := strings.ToLower(strings.TrimSpace(firstNonEmptyMapStr(m, "library_storage", "dir_dest_storage")))
				if libStorage == "" {
					libStorage = dlStorage
				}
				dlPath := strings.TrimSpace(firstNonEmptyMapStr(m, "download_path", "dir_src_path"))
				libPath := strings.TrimSpace(firstNonEmptyMapStr(m, "library_path", "dir_dest_path"))
				strmPath := strings.TrimSpace(firstNonEmptyMapStr(m, "strm_dir", "strm_path", "dir_strm_path"))
				if strmPath == "" && (libStorage == "u115" || libStorage == "115") && defaultStrmDir != "" {
					strmPath = defaultStrmDir
				}
				out = append(out, pluginsdk.DirectoryMapping{
					Name:           strings.TrimSpace(firstNonEmptyMapStr(m, "name")),
					Storage:        dlStorage,
					LibraryStorage: libStorage,
					DownloadPath:   dlPath,
					LibraryPath:    libPath,
					StrmPath:       strmPath,
					MediaType:      strings.TrimSpace(firstNonEmptyMapStr(m, "media_type")),
					MediaCategory:  strings.TrimSpace(firstNonEmptyMapStr(m, "media_category")),
					MonitorType:    strings.TrimSpace(firstNonEmptyMapStr(m, "monitor_type")),
					TransferType:   strings.TrimSpace(firstNonEmptyMapStr(m, "transfer_type")),
				})
			}
		}
	}

	// 若用户尚未在 Directories 中显式配置，但存在默认本地媒体库 / STRM 目录，补充只读默认根以便开箱即用
	if len(out) == 0 && (strings.TrimSpace(a.defaultMediaRoot) != "" || defaultStrmDir != "") {
		out = append(out, pluginsdk.DirectoryMapping{
			Name:           "default",
			Storage:        "local",
			LibraryStorage: "local",
			LibraryPath:    strings.TrimSpace(a.defaultMediaRoot),
			StrmPath:       defaultStrmDir,
		})
	} else if defaultStrmDir != "" {
		hasStrm := false
		for _, d := range out {
			if strings.TrimSpace(d.StrmPath) != "" {
				hasStrm = true
				break
			}
		}
		if !hasStrm {
			out = append(out, pluginsdk.DirectoryMapping{
				Name:           "default-strm",
				Storage:        "u115",
				LibraryStorage: "u115",
				StrmPath:       defaultStrmDir,
			})
		}
	}
	return out, nil
}

// ==================== 2. 受控存储读写 + 115 5 分钟短时 Range 流适配器 ====================

type pluginStorageStreamClaims struct {
	Storage  string `json:"s"`
	PickCode string `json:"pc,omitempty"`
	Path     string `json:"p,omitempty"`
	Name     string `json:"n,omitempty"`
	Exp      int64  `json:"exp"`
}

// SignPluginStorageStreamToken 签发有效期不超过 5 分钟的 115 Range 流代理令牌（零 Cookie 泄露）。
func SignPluginStorageStreamToken(secret, storage, pickCode, cloudPath, name string, ttl time.Duration) (token string, expiresAt int64, err error) {
	if strings.TrimSpace(secret) == "" {
		return "", 0, errors.New("未配置资源签名密钥")
	}
	if ttl <= 0 || ttl > pluginStorageStreamTTL {
		ttl = pluginStorageStreamTTL
	}
	exp := time.Now().Add(ttl).Unix()
	claims := pluginStorageStreamClaims{
		Storage:  strings.TrimSpace(storage),
		PickCode: strings.TrimSpace(pickCode),
		Path:     strings.TrimSpace(cloudPath),
		Name:     strings.TrimSpace(name),
		Exp:      exp,
	}
	raw, err := json.Marshal(claims)
	if err != nil {
		return "", 0, err
	}
	b64 := base64.RawURLEncoding.EncodeToString(raw)
	mac := computeStorageStreamHMAC(secret, b64)
	return b64 + "." + mac, exp, nil
}

// VerifyPluginStorageStreamToken 校验短时存储流代理令牌是否合法且未过期。
func VerifyPluginStorageStreamToken(secret, token string) (*pluginStorageStreamClaims, bool) {
	if strings.TrimSpace(secret) == "" {
		return nil, false
	}
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 2 {
		return nil, false
	}
	expected := computeStorageStreamHMAC(secret, parts[0])
	if !hmac.Equal([]byte(expected), []byte(parts[1])) {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, false
	}
	var claims pluginStorageStreamClaims
	if err := json.Unmarshal(raw, &claims); err != nil {
		return nil, false
	}
	if time.Now().Unix() > claims.Exp {
		return nil, false
	}
	return &claims, true
}

func computeStorageStreamHMAC(secret, payload string) string {
	h := hmac.New(sha256.New, []byte(secret))
	_, _ = h.Write([]byte("mp-plugin-storage-stream:"))
	_, _ = h.Write([]byte(payload))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

type pluginStorageAdapter struct {
	db                     *db.DB
	cloud115               *cloud115.Client
	strmWriter             *strm.Writer
	defaultStrmRoot        string
	defaultRedirectBaseURL string
	signSecret             string
	httpClient             *http.Client
}

func isCloud115Slug(storage string) bool {
	s := strings.ToLower(strings.TrimSpace(storage))
	return s == "u115" || s == "115" || s == "cloud115"
}

func (a *pluginStorageAdapter) ListFiles(ctx context.Context, storage, dirPath string) ([]pluginsdk.StorageEntry, error) {
	storage = strings.ToLower(strings.TrimSpace(storage))
	if storage == "" || storage == "local" {
		entries, err := os.ReadDir(dirPath)
		if err != nil {
			return nil, err
		}
		out := make([]pluginsdk.StorageEntry, 0, len(entries))
		for _, e := range entries {
			info, iErr := e.Info()
			if iErr != nil {
				continue
			}
			// 跳过符号链接防止目录越权探测
			if info.Mode()&os.ModeSymlink != 0 {
				continue
			}
			out = append(out, pluginsdk.StorageEntry{
				Name:    e.Name(),
				Path:    filepath.Join(dirPath, e.Name()),
				IsDir:   e.IsDir(),
				Size:    info.Size(),
				ModTime: info.ModTime().Unix(),
				Storage: "local",
			})
		}
		return out, nil
	}

	if isCloud115Slug(storage) {
		if a.cloud115 == nil {
			return nil, errors.New("115 网盘客户端未配置")
		}
		cleanDir := path.Clean("/" + strings.TrimSpace(dirPath))
		cid := "0"
		if cleanDir != "/" {
			item, err := a.cloud115.GetItemStrict(ctx, cleanDir)
			if err != nil {
				return nil, fmt.Errorf("定位 115 目录 %s 失败: %w", cleanDir, err)
			}
			if item == nil {
				return nil, fmt.Errorf("115 目录不存在: %s", cleanDir)
			}
			if !item.IsDir {
				return nil, fmt.Errorf("115 路径不是目录: %s", cleanDir)
			}
			cid = item.FileID
		}
		items, err := a.cloud115.ListDir(ctx, domain.QoSP2Backfill, cid, cleanDir)
		if err != nil {
			return nil, err
		}
		out := make([]pluginsdk.StorageEntry, 0, len(items))
		for _, it := range items {
			out = append(out, pluginsdk.StorageEntry{
				Name:     it.Name,
				Path:     it.Path,
				IsDir:    it.IsDir,
				Size:     it.Size,
				ModTime:  it.ModifyTime,
				Storage:  "u115",
				FileID:   it.FileID,
				PickCode: it.PickCode,
			})
		}
		return out, nil
	}

	return nil, fmt.Errorf("不支持的存储类型: %s", storage)
}

func (a *pluginStorageAdapter) OpenRead(ctx context.Context, req pluginhost.StorageReadRequest) (*pluginhost.StorageReadResult, error) {
	storage := strings.ToLower(strings.TrimSpace(req.Storage))
	if storage == "" || storage == "local" {
		f, err := os.Open(req.Path)
		if err != nil {
			return nil, err
		}
		st, sErr := f.Stat()
		if sErr != nil {
			_ = f.Close()
			return nil, sErr
		}
		if st.IsDir() {
			_ = f.Close()
			return nil, errors.New("目标路径为目录，不能按文件读取")
		}
		return &pluginhost.StorageReadResult{
			Stream:  f,
			Name:    st.Name(),
			Size:    st.Size(),
			ModTime: st.ModTime(),
		}, nil
	}

	if !isCloud115Slug(storage) {
		return nil, fmt.Errorf("不支持的存储读取类型: %s", storage)
	}
	if a.cloud115 == nil {
		return nil, errors.New("115 网盘客户端未配置")
	}

	pickCode := strings.TrimSpace(req.PickCode)
	cloudPath := strings.TrimSpace(req.Path)
	var fileName string
	var fileSize int64

	if pickCode == "" && cloudPath != "" {
		// 先查本地 strm_record 索引加速定位 pick_code，未命中再实时查 115 目录树
		if a.db != nil {
			if rec, _ := a.db.GetStrmByPath(ctx, cloudPath); rec != nil && rec.PickCode != "" {
				pickCode = rec.PickCode
				fileSize = rec.FileSize
				if rec.CloudPath != "" {
					cloudPath = rec.CloudPath
				}
			} else if rec, _ := a.db.GetStrmByRelPath(ctx, strings.TrimPrefix(cloudPath, "/")); rec != nil && rec.PickCode != "" {
				pickCode = rec.PickCode
				fileSize = rec.FileSize
				if rec.CloudPath != "" {
					cloudPath = rec.CloudPath
				}
			}
		}
		if pickCode == "" {
			item, err := a.cloud115.GetItemStrict(ctx, cloudPath)
			if err != nil {
				return nil, fmt.Errorf("定位 115 文件失败: %w", err)
			}
			if item == nil || item.IsDir {
				return nil, fmt.Errorf("115 文件不存在或为目录: %s", cloudPath)
			}
			pickCode = item.PickCode
			fileName = item.Name
			fileSize = item.Size
		}
	}
	if fileName == "" && cloudPath != "" {
		fileName = path.Base(cloudPath)
	}
	if pickCode == "" {
		return nil, errors.New("115 存储读取缺少有效的 pick_code 或可定位路径")
	}

	// mode=url：签发 5 分钟短时 Range 流 URL（经宿主/Neo-Warp 转发，不含 115 Cookie/Token）
	if strings.EqualFold(strings.TrimSpace(req.Mode), "url") {
		tok, exp, err := SignPluginStorageStreamToken(a.signSecret, "u115", pickCode, cloudPath, fileName, pluginStorageStreamTTL)
		if err != nil {
			return nil, err
		}
		origin := a.resolveStreamOrigin(ctx)
		streamURL := fmt.Sprintf("%s/api/v1/plugin/storage-stream?token=%s", origin, url.QueryEscape(tok))
		return &pluginhost.StorageReadResult{
			ShortURL: &pluginsdk.StorageReadURLResponse{
				URL:       streamURL,
				ExpiresAt: exp,
				Size:      fileSize,
				Storage:   "u115",
			},
		}, nil
	}

	// mode=stream：宿主内部代请求 115 直链并流式透传（透传 Range 请求头，115 Cookie 永不出宿主）
	link, err := a.cloud115.ResolveDirectLink(ctx, domain.CloudLinkRequest{
		StorageSlug: "u115",
		PickCode:    pickCode,
		CloudPath:   cloudPath,
		Priority:    domain.QoSP1Transfer,
	})
	if err != nil {
		return nil, fmt.Errorf("解析 115 读取直链失败: %w", err)
	}
	return proxyCloudDirectLinkStream(ctx, a.httpClient, link, req.RangeHeader, fileName)
}

func (a *pluginStorageAdapter) resolveStreamOrigin(ctx context.Context) string {
	var raw string
	if a.strmWriter != nil {
		raw = strings.TrimSpace(a.strmWriter.RedirectBaseURL())
	}
	if raw == "" && a.db != nil {
		raw = LoadStrmRuntimeConfig(ctx, a.db, a.defaultStrmRoot, a.defaultRedirectBaseURL).EffectiveRedirectURL
	}
	if raw == "" {
		raw = strings.TrimSpace(a.defaultRedirectBaseURL)
	}
	if u, err := url.Parse(raw); err == nil && u.Scheme != "" && u.Host != "" {
		return u.Scheme + "://" + u.Host
	}
	return ""
}

func proxyCloudDirectLinkStream(ctx context.Context, cli *http.Client, link *domain.CloudDirectLink, rangeHeader, fallbackName string) (*pluginhost.StorageReadResult, error) {
	if link == nil || strings.TrimSpace(link.URL) == "" {
		return nil, errors.New("云端直链为空")
	}
	upstreamReq, err := http.NewRequestWithContext(ctx, http.MethodGet, link.URL, nil)
	if err != nil {
		return nil, err
	}
	for k, v := range link.Headers {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			upstreamReq.Header.Set(k, v)
		}
	}
	if strings.TrimSpace(rangeHeader) != "" {
		upstreamReq.Header.Set("Range", strings.TrimSpace(rangeHeader))
	}
	httpCli := cli
	if httpCli == nil {
		httpCli = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := httpCli.Do(upstreamReq)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("上游存储流返回 HTTP %d", resp.StatusCode)
	}
	return &pluginhost.StorageReadResult{
		Stream:       resp.Body,
		Name:         fallbackName,
		Size:         resp.ContentLength,
		ContentType:  resp.Header.Get("Content-Type"),
		StatusCode:   resp.StatusCode,
		ContentRange: resp.Header.Get("Content-Range"),
	}, nil
}

func (a *pluginStorageAdapter) WriteFile(ctx context.Context, req pluginhost.StorageWriteFileRequest, content io.Reader) (*pluginsdk.StorageWriteResponse, error) {
	switch req.Target {
	case pluginsdk.StorageWriteTargetLibraryLocal, pluginsdk.StorageWriteTargetStrmDir:
		if !req.Overwrite {
			if _, err := os.Stat(req.Path); err == nil {
				return nil, fmt.Errorf("目标文件已存在且未开启 overwrite: %s", req.Path)
			}
		}
		dir := filepath.Dir(req.Path)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		tmpF, err := os.CreateTemp(dir, ".mp-plugin-write-*")
		if err != nil {
			return nil, err
		}
		tmpPath := tmpF.Name()
		n, copyErr := io.Copy(tmpF, content)
		closeErr := tmpF.Close()
		if copyErr != nil || closeErr != nil {
			_ = os.Remove(tmpPath)
			if copyErr != nil {
				return nil, copyErr
			}
			return nil, closeErr
		}
		if err := os.Chmod(tmpPath, 0o644); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		if err := os.Rename(tmpPath, req.Path); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		return &pluginsdk.StorageWriteResponse{
			Success: true,
			Path:    req.Path,
			Target:  req.Target,
			Size:    n,
		}, nil

	case pluginsdk.StorageWriteTargetCloud:
		if a.cloud115 == nil {
			return nil, errors.New("115 云端上传网关未配置")
		}
		cleanCloudPath := path.Clean("/" + strings.TrimSpace(req.Path))
		cloudDir := path.Dir(cleanCloudPath)
		fileName := path.Base(cleanCloudPath)
		if fileName == "" || fileName == "." || fileName == "/" {
			return nil, errors.New("无效的云端目标文件名")
		}
		if !req.Overwrite {
			if existing, err := a.cloud115.GetItemStrict(ctx, cleanCloudPath); err == nil && existing != nil {
				return nil, fmt.Errorf("115 云端文件已存在且未开启 overwrite: %s", cleanCloudPath)
			}
		}
		tmpF, err := os.CreateTemp("", "mp-plugin-cloud-up-*")
		if err != nil {
			return nil, err
		}
		tmpPath := tmpF.Name()
		defer os.Remove(tmpPath)
		n, copyErr := io.Copy(tmpF, content)
		closeErr := tmpF.Close()
		if copyErr != nil || closeErr != nil {
			if copyErr != nil {
				return nil, copyErr
			}
			return nil, closeErr
		}
		targetDir, err := a.cloud115.EnsureFolder(ctx, cloudDir)
		if err != nil {
			return nil, fmt.Errorf("准备 115 目标目录 %s 失败: %w", cloudDir, err)
		}
		// 若开启 overwrite 且目标已存在，先删除旧文件再走 115 限速队列上传
		if req.Overwrite {
			if existing, err := a.cloud115.GetItemStrict(ctx, cleanCloudPath); err == nil && existing != nil {
				_ = a.cloud115.Delete(ctx, *existing)
			}
		}
		// 走 115 客户端内置 QoS 限速队列与秒传/分片上传
		outcome, err := a.cloud115.UploadWithOptions(ctx, *targetDir, tmpPath, fileName, cloud115.UploadOptions{})
		if err != nil {
			return nil, fmt.Errorf("上传文件至 115 失败: %w", err)
		}
		finalPath := cleanCloudPath
		if outcome != nil && outcome.Item != nil && outcome.Item.Path != "" {
			finalPath = outcome.Item.Path
		}
		return &pluginsdk.StorageWriteResponse{
			Success: true,
			Path:    finalPath,
			Target:  req.Target,
			Size:    n,
			Message: "已通过 115 限速队列写入云端",
		}, nil

	default:
		return nil, fmt.Errorf("不支持的写入目标: %s", req.Target)
	}
}

// ==================== 3. NeoLex v2 识别适配器 ====================

type pluginMediaRecognizeAdapter struct {
	recognizer domain.MediaRecognizer
	mediaChain *chain.MediaChain
	tmdb       *metadata.TMDBClient
	douban     *metadata.DoubanClient
}

func formatPluginSeasons(sm map[int][]int) ([]map[string]any, int) {
	if len(sm) == 0 {
		return nil, 0
	}
	keys := make([]int, 0, len(sm))
	posCount := 0
	for k := range sm {
		keys = append(keys, k)
		if k > 0 {
			posCount++
		}
	}
	sort.Ints(keys)
	seasons := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		seasons = append(seasons, map[string]any{
			"season_number": k,
			"episodes":      sm[k],
			"episode_count": len(sm[k]),
		})
	}
	return seasons, posCount
}

func (a *pluginMediaRecognizeAdapter) Recognize(ctx context.Context, req pluginsdk.MediaRecognizeRequest) (*pluginsdk.MediaRecognizeResponse, error) {
	if a.recognizer == nil && a.mediaChain == nil && a.tmdb == nil && a.douban == nil {
		return nil, errors.New("媒体识别引擎未初始化")
	}
	title := strings.TrimSpace(req.Title)
	yearHint := strings.TrimSpace(req.Year)
	doubanID := strings.TrimSpace(req.DoubanID)
	reqMediaType := domain.NormalizeMediaType(req.MediaType)
	dirChain := append([]string(nil), req.DirChain...)
	isFile := req.IsFile
	if req.Path != "" {
		clean := filepath.ToSlash(strings.TrimSpace(req.Path))
		if title == "" {
			title = path.Base(clean)
		}
		if len(dirChain) == 0 {
			dirPart := path.Dir(clean)
			for _, seg := range strings.Split(dirPart, "/") {
				if seg != "" && seg != "." {
					dirChain = append(dirChain, seg)
				}
			}
		}
		isFile = true
	}
	if title == "" && req.TMDBID <= 0 && doubanID == "" {
		return nil, errors.New("title 与 path 不能同时为空")
	}

	var parsed *domain.ParsedMedia
	var mediaInfo *domain.MediaInfo
	var err error

	// 若仅传入 DoubanID，先借助宿主豆瓣客户端回填标题/年份/类型，避免空输入静默返回空结果
	if title == "" && req.TMDBID <= 0 && doubanID != "" {
		if a.douban == nil {
			return nil, errors.New("未配置豆瓣客户端，无法仅通过 douban_id 识别")
		}
		dInfo, derr := a.douban.GetSubject(ctx, metadata.ExtractDoubanID(doubanID))
		if derr != nil {
			return nil, derr
		}
		if dInfo == nil || strings.TrimSpace(dInfo.Title) == "" {
			return nil, fmt.Errorf("未找到豆瓣条目: %s", doubanID)
		}
		title = strings.TrimSpace(dInfo.Title)
		if yearHint == "" {
			yearHint = strings.TrimSpace(dInfo.Year)
		}
		if reqMediaType == domain.MediaTypeUnknown && dInfo.Type != domain.MediaTypeUnknown {
			reqMediaType = dInfo.Type
		}
	}

	// 若调用方显式指定了 TMDBID，直接查 TMDB 详情（未指定类型时优先电影、失败回退剧集），仅此时预先 Parse 保留季号
	if req.TMDBID > 0 && a.tmdb != nil {
		if title != "" && a.recognizer != nil {
			parsed, _ = a.recognizer.Parse(ctx, title, req.Subtitle, dirChain, isFile)
		}
		mt := reqMediaType
		if mt == domain.MediaTypeUnknown && parsed != nil {
			mt = parsed.Type
		}
		var mi *domain.MediaInfo
		var derr error
		if mt == domain.MediaTypeUnknown {
			detail, err1 := a.tmdb.GetDetail(ctx, domain.MediaTypeMovie, req.TMDBID, 0, "")
			if err1 == nil && detail != nil {
				m := detail.Media
				mi = &m
			} else {
				tvDetail, err2 := a.tmdb.GetDetail(ctx, domain.MediaTypeTV, req.TMDBID, 0, "")
				if err2 == nil && tvDetail != nil {
					m := tvDetail.Media
					mi = &m
				} else {
					derr = err1
				}
			}
		} else {
			detail, err1 := a.tmdb.GetDetail(ctx, mt, req.TMDBID, 0, "")
			if err1 == nil && detail != nil {
				m := detail.Media
				mi = &m
			} else {
				derr = err1
			}
		}
		if mi != nil {
			mediaInfo = mi
		} else if title == "" && derr != nil {
			err = derr
		}
	}

	if mediaInfo == nil && a.mediaChain != nil && title != "" {
		recTitle := title
		if yearHint != "" && !strings.Contains(recTitle, yearHint) {
			recTitle = recTitle + " (" + yearHint + ")"
		}
		rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		p2, mi2, rerr := a.mediaChain.Recognize(rCtx, recTitle, req.Subtitle, dirChain, isFile)
		cancel()
		if p2 != nil {
			parsed = p2
		}
		mediaInfo = mi2
		err = rerr
	}
	if parsed == nil && a.recognizer != nil && title != "" {
		parsed, err = a.recognizer.Parse(ctx, title, req.Subtitle, dirChain, isFile)
	}
	if err != nil && parsed == nil && mediaInfo == nil {
		return nil, err
	}

	res := &pluginsdk.MediaRecognizeResponse{
		Title:    title,
		Year:     yearHint,
		Season:   req.Season,
		DoubanID: doubanID,
	}
	if reqMediaType != domain.MediaTypeUnknown {
		res.Type = string(reqMediaType)
	}
	if parsed != nil {
		if parsed.Title != "" {
			res.Title = parsed.Title
		}
		res.EnTitle = parsed.ENName
		if parsed.Year != "" {
			res.Year = parsed.Year
		}
		if parsed.Type != "" && parsed.Type != domain.MediaTypeUnknown {
			res.Type = string(parsed.Type)
		}
		if parsed.BeginSeason != nil {
			res.Season = parsed.BeginSeason
		}
		res.Episode = parsed.BeginEpisode
		res.EpisodeEnd = parsed.EndEpisode
		res.Resolution = parsed.ResourcePix
		res.VideoCodec = parsed.VideoEncode
		res.AudioCodec = parsed.AudioEncode
		res.ReleaseGroup = parsed.ResourceTeam
	}
	if mediaInfo != nil {
		if mediaInfo.Title != "" {
			res.Title = mediaInfo.Title
		}
		if mediaInfo.OriginalTitle != "" {
			res.OriginalTitle = mediaInfo.OriginalTitle
		}
		if mediaInfo.EnTitle != "" && res.EnTitle == "" {
			res.EnTitle = mediaInfo.EnTitle
		}
		if mediaInfo.Year != "" {
			res.Year = mediaInfo.Year
		}
		if mediaInfo.TMDBID > 0 {
			res.TMDBID = mediaInfo.TMDBID
		}
		if mediaInfo.IMDBID != "" {
			res.IMDBID = mediaInfo.IMDBID
		}
		if mediaInfo.DoubanID != "" {
			res.DoubanID = mediaInfo.DoubanID
		}
		if mediaInfo.Type != "" && mediaInfo.Type != domain.MediaTypeUnknown {
			res.Type = string(mediaInfo.Type)
		}
		res.Poster = mediaInfo.PosterPath
		res.Backdrop = mediaInfo.BackdropPath
		res.Overview = mediaInfo.Overview
		res.VoteAverage = mediaInfo.VoteAverage
		res.Category = mediaInfo.Category
		res.Genres = append([]string(nil), mediaInfo.Genres...)
		res.GenreIDs = append([]int(nil), mediaInfo.GenreIDs...)
		seasons, posSeasons := formatPluginSeasons(mediaInfo.Seasons)
		res.Seasons = seasons
		if mediaInfo.NumberOfSeasons > 0 {
			res.NumberOfSeasons = mediaInfo.NumberOfSeasons
		} else {
			res.NumberOfSeasons = posSeasons
		}
	}
	return res, nil
}

// ==================== 3b. 媒体库存在性查询适配器（Emby/Jellyfin 实时 + 本地快照 + 近期整理） ====================

type pluginMediaPresenceAdapter struct {
	db *db.DB
	ms *mediaserver.Manager
}

func mergePluginSeasonEpisodes(dst, src map[int][]int) {
	if dst == nil || len(src) == 0 {
		return
	}
	for s, eps := range src {
		if len(eps) == 0 {
			continue
		}
		set := make(map[int]struct{}, len(dst[s])+len(eps))
		for _, e := range dst[s] {
			if e > 0 {
				set[e] = struct{}{}
			}
		}
		for _, e := range eps {
			if e > 0 {
				set[e] = struct{}{}
			}
		}
		merged := make([]int, 0, len(set))
		for e := range set {
			merged = append(merged, e)
		}
		sort.Ints(merged)
		dst[s] = merged
	}
}

func (a *pluginMediaPresenceAdapter) CheckMediaExists(ctx context.Context, req pluginsdk.MediaExistsRequest) (*pluginsdk.MediaExistsResponse, error) {
	out := &pluginsdk.MediaExistsResponse{
		SeasonEpisodes: make(map[int][]int),
	}
	mtype := domain.NormalizeMediaType(req.Type)
	if mtype == domain.MediaTypeUnknown {
		mtype = domain.MediaTypeMovie
	}
	title := strings.TrimSpace(req.Title)
	year := strings.TrimSpace(req.Year)
	imdbID := strings.TrimSpace(req.IMDBID)

	liveQueried := false
	if a.ms != nil {
		live := a.ms.FindMediaPresence(ctx, mtype, req.TMDBID, imdbID, title, year)
		if live.QueriedAny {
			liveQueried = true
			out.QueriedLive = true
			if live.MovieExists {
				out.MovieExists = true
			}
			mergePluginSeasonEpisodes(out.SeasonEpisodes, live.SeasonEpisodes)
		}
	}

	if !liveQueried && a.db != nil {
		if dbPres, err := a.db.QueryMediaServerPresence(ctx, mtype, req.TMDBID, imdbID, title, year); err == nil {
			if dbPres.MovieExists {
				out.MovieExists = true
			}
			mergePluginSeasonEpisodes(out.SeasonEpisodes, dbPres.SeasonEpisodes)
		}
	}

	if a.db != nil && req.TMDBID > 0 {
		window := 48 * time.Hour
		if liveQueried {
			window = 2 * time.Hour
		}
		if tfPres, err := a.db.QueryRecentTransferPresence(ctx, mtype, req.TMDBID, time.Now().Add(-window)); err == nil {
			if tfPres.MovieExists {
				out.MovieExists = true
			}
			mergePluginSeasonEpisodes(out.SeasonEpisodes, tfPres.SeasonEpisodes)
		}
	}
	return out, nil
}

// ==================== 4. TMDB / 豆瓣元数据与 RSS 代理抓取适配器（凭据永不出宿主） ====================

type pluginMetadataAdapter struct {
	tmdb        *metadata.TMDBClient
	douban      *metadata.DoubanClient
	db          *db.DB
	httpClient  *http.Client
	transportMu sync.Mutex
	transports  map[string]*http.Transport
}

func buildTMDBMetadataResponse(mtype domain.MediaType, m domain.MediaInfo) *pluginsdk.TMDBMetadataResponse {
	seasons, posSeasons := formatPluginSeasons(m.Seasons)
	numSeasons := m.NumberOfSeasons
	if numSeasons <= 0 {
		numSeasons = posSeasons
	}
	normType := "movie"
	if mtype == domain.MediaTypeTV || m.Type == domain.MediaTypeTV {
		normType = "tv"
	}
	return &pluginsdk.TMDBMetadataResponse{
		MediaType:       normType,
		TMDBID:          m.TMDBID,
		Title:           m.Title,
		OriginalTitle:   m.OriginalTitle,
		Year:            m.Year,
		Overview:        m.Overview,
		PosterPath:      m.PosterPath,
		BackdropPath:    m.BackdropPath,
		VoteAverage:     m.VoteAverage,
		IMDBID:          m.IMDBID,
		Genres:          append([]string(nil), m.Genres...),
		GenreIDs:        append([]int(nil), m.GenreIDs...),
		NumberOfSeasons: numSeasons,
		Seasons:         seasons,
	}
}

func (a *pluginMetadataAdapter) GetTMDB(ctx context.Context, mediaType string, tmdbID int, _ string) (*pluginsdk.TMDBMetadataResponse, error) {
	if a.tmdb == nil {
		return nil, errors.New("TMDB 元数据客户端未初始化")
	}
	mtype := domain.MediaTypeMovie
	if strings.EqualFold(mediaType, "tv") || mediaType == string(domain.MediaTypeTV) {
		mtype = domain.MediaTypeTV
	}
	detail, err := a.tmdb.GetDetail(ctx, mtype, tmdbID, 0, "")
	if err != nil {
		return nil, err
	}
	if detail == nil {
		return nil, fmt.Errorf("未找到 TMDB %s/%d", mediaType, tmdbID)
	}
	return buildTMDBMetadataResponse(mtype, detail.Media), nil
}

func (a *pluginMetadataAdapter) MatchTMDB(ctx context.Context, req pluginsdk.TMDBMatchRequest) (*pluginsdk.TMDBMetadataResponse, error) {
	if a.tmdb == nil {
		return nil, errors.New("TMDB 元数据客户端未初始化")
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return nil, errors.New("匹配名称不能为空")
	}
	mtype := domain.NormalizeMediaType(req.MediaType)
	year := strings.TrimSpace(req.Year)
	isLaterTVSeason := mtype == domain.MediaTypeTV && req.Season != nil && *req.Season > 1

	searchYear := year
	if isLaterTVSeason {
		// 续季剧集的豆瓣年份是当前季播出年份，而 TMDB 仅记录首季 first_air_date_year
		searchYear = ""
	}
	items, err := a.tmdb.Search(ctx, name, mtype, searchYear, 1)
	if (err != nil || len(items) == 0) && searchYear != "" {
		// 豆瓣与 TMDB 上映年份偶有 ±1 年偏差，带年份无命中时降级不带年份再试
		items, err = a.tmdb.Search(ctx, name, mtype, "", 1)
	}
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}

	pickBest := func(cands []metadata.DiscoverItem) *metadata.DiscoverItem {
		wantName := strings.ToLower(strings.TrimSpace(name))
		wantYear, _ := strconv.Atoi(year)
		bestIdx := -1
		bestScore := math.MinInt
		for i := range cands {
			it := cands[i]
			if it.TMDBID <= 0 {
				continue
			}
			// 严格遵守调用方指定的 MediaType，绝不跨类型误配
			if mtype != domain.MediaTypeUnknown && it.Type != domain.MediaTypeUnknown && it.Type != mtype {
				continue
			}
			candType := it.Type
			if candType == domain.MediaTypeUnknown {
				candType = mtype
			}
			score := 1
			if strings.EqualFold(strings.TrimSpace(it.Title), wantName) ||
				strings.EqualFold(strings.TrimSpace(it.OriginalTitle), wantName) ||
				strings.EqualFold(strings.TrimSpace(it.EnTitle), wantName) {
				score += 10
			}
			if wantYear > 0 && it.Year != "" {
				if iy, yerr := strconv.Atoi(strings.TrimSpace(it.Year)); yerr == nil {
					if isLaterTVSeason {
						// 续季首播年份理应早于或等于当前季，仅惩罚明显晚于当前季的候选
						if iy > wantYear+1 {
							score -= 5
						} else if iy <= wantYear {
							score += 2
						}
					} else {
						diff := iy - wantYear
						if diff < 0 {
							diff = -diff
						}
						// 电影明确指定年份时限制最大误差 <= 3 年，避免新片误配同名老片
						if candType == domain.MediaTypeMovie && diff > 3 {
							continue
						}
						if diff == 0 {
							score += 8
						} else if diff == 1 {
							score += 4
						} else if diff > 2 {
							score -= 5
						}
					}
				}
			}
			if score > bestScore {
				bestScore = score
				bestIdx = i
			}
		}
		if bestIdx < 0 {
			return nil
		}
		return &cands[bestIdx]
	}

	best := pickBest(items)
	if best == nil || best.TMDBID <= 0 {
		return nil, nil
	}
	resolvedType := best.Type
	if resolvedType == domain.MediaTypeUnknown {
		resolvedType = mtype
	}
	if resolvedType == domain.MediaTypeUnknown {
		resolvedType = domain.MediaTypeMovie
	}
	normType := "movie"
	if resolvedType == domain.MediaTypeTV {
		normType = "tv"
	}
	if detail, derr := a.GetTMDB(ctx, normType, best.TMDBID, ""); derr == nil && detail != nil {
		return detail, nil
	}
	return &pluginsdk.TMDBMetadataResponse{
		MediaType:     normType,
		TMDBID:        best.TMDBID,
		Title:         best.Title,
		OriginalTitle: best.OriginalTitle,
		Year:          best.Year,
		Overview:      best.Overview,
		PosterPath:    best.PosterPath,
		BackdropPath:  best.BackdropPath,
		VoteAverage:   best.VoteAverage,
		IMDBID:        best.IMDBID,
		Genres:        append([]string(nil), best.Genres...),
		GenreIDs:      append([]int(nil), best.GenreIDs...),
	}, nil
}

func isDoubanRateLimitErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, metadata.ErrDoubanRateLimited) {
		return true
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "subject_ip_rate_limit") ||
		strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "http 403") ||
		strings.Contains(low, "http 429") ||
		strings.Contains(low, "1309")
}

func (a *pluginMetadataAdapter) GetDouban(ctx context.Context, doubanID string, mediaType string) (*pluginsdk.DoubanMetadataResponse, error) {
	if a.douban == nil {
		return nil, errors.New("豆瓣元数据客户端未初始化")
	}
	id := metadata.ExtractDoubanID(doubanID)
	if id == "" {
		return nil, errors.New("无效的豆瓣条目 ID")
	}
	info, err := a.douban.GetSubject(ctx, id)
	if err != nil {
		if isDoubanRateLimitErr(err) {
			return &pluginsdk.DoubanMetadataResponse{
				DoubanID:    id,
				RateLimited: true,
				Error:       err.Error(),
			}, nil
		}
		return &pluginsdk.DoubanMetadataResponse{
			DoubanID: id,
			Error:    err.Error(),
		}, nil
	}
	if info == nil {
		return &pluginsdk.DoubanMetadataResponse{DoubanID: id}, nil
	}
	mt := ""
	switch info.Type {
	case domain.MediaTypeTV:
		mt = "tv"
	case domain.MediaTypeMovie:
		mt = "movie"
	default:
		switch domain.NormalizeMediaType(mediaType) {
		case domain.MediaTypeTV:
			mt = "tv"
		case domain.MediaTypeMovie:
			mt = "movie"
		}
	}
	return &pluginsdk.DoubanMetadataResponse{
		DoubanID:      id,
		Title:         info.Title,
		OriginalTitle: info.OriginalTitle,
		Year:          info.Year,
		MediaType:     mt,
		PosterPath:    info.PosterPath,
		Overview:      info.Overview,
		VoteAverage:   info.VoteAverage,
		IMDBID:        info.IMDBID,
		Genres:        append([]string(nil), info.Genres...),
	}, nil
}

// resolveProxySettingsFromDB 读取代理与 NO_PROXY 配置；当 Env:PROXY_HOST 存在且为空时显式停用代理，不再回落旧键。
func (a *pluginMetadataAdapter) resolveProxySettingsFromDB(ctx context.Context) (proxyURL *url.URL, noProxy string, explicitEmpty bool) {
	if a.db == nil {
		return nil, strings.TrimSpace(firstNonEmptyStr(os.Getenv("NO_PROXY"), os.Getenv("no_proxy"))), false
	}
	readKey := func(primary, fallback string) (val string, present bool) {
		if raw, ok, err := a.db.GetConfig(ctx, primary); err == nil && ok {
			if raw == nil {
				return "", true
			}
			s := strings.TrimSpace(fmt.Sprint(raw))
			if s == "<nil>" {
				s = ""
			}
			return s, true
		}
		if fallback != "" {
			if raw, ok, err := a.db.GetConfig(ctx, fallback); err == nil && ok {
				if raw == nil {
					return "", true
				}
				s := strings.TrimSpace(fmt.Sprint(raw))
				if s == "<nil>" {
					s = ""
				}
				return s, true
			}
		}
		return "", false
	}

	rawNoProxy, _ := readKey("Env:NO_PROXY", "NO_PROXY")
	envNoProxy := strings.TrimSpace(firstNonEmptyStr(os.Getenv("NO_PROXY"), os.Getenv("no_proxy")))
	switch {
	case rawNoProxy != "" && envNoProxy != "":
		noProxy = rawNoProxy + "," + envNoProxy
	case rawNoProxy != "":
		noProxy = rawNoProxy
	default:
		noProxy = envNoProxy
	}

	rawProxy, present := readKey("Env:PROXY_HOST", "PROXY_HOST")
	if present && rawProxy == "" {
		return nil, noProxy, true
	}
	if rawProxy == "" {
		return nil, noProxy, false
	}
	if !strings.Contains(rawProxy, "://") {
		rawProxy = "http://" + rawProxy
	}
	u, err := url.Parse(rawProxy)
	if err != nil || u.Host == "" {
		return nil, noProxy, false
	}
	return u, noProxy, false
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func validateRSSURLBase(u *url.URL) error {
	if u == nil {
		return errors.New("仅支持有效的 http/https RSS 地址")
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%w: 仅支持 http/https 协议", notify.ErrSSRFBlocked)
	}
	if u.User != nil {
		return fmt.Errorf("%w: 禁止 URL 内嵌用户名/密码凭据", notify.ErrSSRFBlocked)
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return fmt.Errorf("%w: 缺少主机名", notify.ErrSSRFBlocked)
	}
	lowHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if strings.HasSuffix(lowHost, ".internal") || lowHost == "metadata.goog" || lowHost == "metadata.google.internal" {
		return fmt.Errorf("%w: 禁止访问内网或云元数据域名 %q", notify.ErrSSRFBlocked, host)
	}
	if ip := net.ParseIP(host); ip != nil && (ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()) {
		return fmt.Errorf("%w: 禁止访问链路本地或未指定地址 %s", notify.ErrSSRFBlocked, ip.String())
	}
	return nil
}

func isBlockedRSSIP(ctx context.Context, ip net.IP) bool {
	if !notify.IsRestrictedIP(ip) {
		return false
	}
	// 复用 notify 的 IMAGE_PROXY_ALLOWED_PRIVATE_RANGES 白名单校验（零网络 IO）
	return notify.ValidateExternalURL(ctx, "http://"+net.JoinHostPort(ip.String(), "80"), false) != nil
}

func canonicalProxyHostPort(u *url.URL) string {
	if u == nil || u.Host == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(u.Host); err == nil {
		return u.Host
	}
	port := "80"
	switch strings.ToLower(u.Scheme) {
	case "https":
		port = "443"
	case "socks5", "socks5h", "socks4":
		port = "1080"
	}
	return net.JoinHostPort(u.Hostname(), port)
}

func (a *pluginMetadataAdapter) getOrCreateRSSTransport(useProxy bool, proxyURL *url.URL, noProxy string, explicitEmpty bool) *http.Transport {
	key := "direct"
	if useProxy {
		if proxyURL != nil {
			key = "proxy:" + proxyURL.String() + "|np:" + noProxy
		} else if !explicitEmpty {
			key = "env|np:" + noProxy
		}
	}

	a.transportMu.Lock()
	defer a.transportMu.Unlock()
	if a.transports == nil {
		a.transports = make(map[string]*http.Transport)
	}
	if tr, ok := a.transports[key]; ok && tr != nil {
		return tr
	}
	if len(a.transports) >= 8 {
		for k, old := range a.transports {
			old.CloseIdleConnections()
			delete(a.transports, k)
		}
	}

	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	allowedProxyAddrs := make(map[string]struct{})
	var proxyFn func(*http.Request) (*url.URL, error)

	if useProxy {
		if proxyURL != nil {
			if hp := canonicalProxyHostPort(proxyURL); hp != "" {
				allowedProxyAddrs[strings.ToLower(hp)] = struct{}{}
			}
			cfg := &httpproxy.Config{
				HTTPProxy:  proxyURL.String(),
				HTTPSProxy: proxyURL.String(),
				NoProxy:    noProxy,
			}
			pf := cfg.ProxyFunc()
			proxyFn = func(r *http.Request) (*url.URL, error) {
				if r == nil || r.URL == nil {
					return nil, nil
				}
				h := strings.ToLower(strings.Trim(r.URL.Hostname(), "[]"))
				if h == "localhost" || h == "127.0.0.1" || h == "::1" {
					return nil, nil
				}
				return pf(r.URL)
			}
		} else if !explicitEmpty {
			envCfg := httpproxy.FromEnvironment()
			for _, raw := range []string{envCfg.HTTPProxy, envCfg.HTTPSProxy} {
				if strings.TrimSpace(raw) == "" {
					continue
				}
				if !strings.Contains(raw, "://") {
					raw = "http://" + raw
				}
				if pu, err := url.Parse(raw); err == nil {
					if hp := canonicalProxyHostPort(pu); hp != "" {
						allowedProxyAddrs[strings.ToLower(hp)] = struct{}{}
					}
				}
			}
			proxyFn = http.ProxyFromEnvironment
		}
	}

	tr := &http.Transport{
		Proxy:               proxyFn,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 15 * time.Second,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if _, ok := allowedProxyAddrs[strings.ToLower(addr)]; ok {
				return dialer.DialContext(ctx, network, addr)
			}
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			if ip := net.ParseIP(host); ip != nil {
				if isBlockedRSSIP(ctx, ip) {
					return nil, fmt.Errorf("%w: 拒绝连接受限 IP %s", notify.ErrSSRFBlocked, ip.String())
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			var safeIP net.IP
			for _, item := range ips {
				if isBlockedRSSIP(ctx, item.IP) {
					return nil, fmt.Errorf("%w: 域名解析包含受限地址", notify.ErrSSRFBlocked)
				}
				if safeIP == nil {
					safeIP = item.IP
				}
			}
			if safeIP == nil {
				return nil, fmt.Errorf("%w: 无可用公网 IP", notify.ErrSSRFBlocked)
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(safeIP.String(), port))
		},
	}
	a.transports[key] = tr
	return tr
}

func sanitizeFetchRSSError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, notify.ErrSSRFBlocked) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("RSS 请求超时")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return errors.New("RSS 请求超时")
	}
	raw := err.Error()
	low := strings.ToLower(raw)
	if strings.Contains(low, "proxyconnect") || strings.Contains(low, "proxy") {
		return errors.New("通过代理连接 RSS 源失败")
	}
	if strings.Contains(raw, "重定向次数过多") {
		return errors.New("RSS 重定向次数过多")
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		inner := ue.Err.Error()
		if strings.Contains(inner, "://") || strings.Contains(inner, "@") {
			return errors.New("RSS 网络请求失败")
		}
		return fmt.Errorf("RSS 请求失败: %s", inner)
	}
	if strings.Contains(raw, "://") || strings.Contains(raw, "@") {
		return errors.New("RSS 网络请求失败")
	}
	return fmt.Errorf("RSS 请求失败: %s", raw)
}

func (a *pluginMetadataAdapter) FetchRSS(ctx context.Context, req pluginsdk.RSSFetchRequest) (*pluginsdk.RSSFetchResponse, error) {
	rawURL := strings.TrimSpace(req.URL)
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, errors.New("仅支持有效的 http/https RSS 地址")
	}
	if err := validateRSSURLBase(parsed); err != nil {
		return nil, err
	}
	if a.httpClient == nil {
		if err := notify.ValidateExternalURL(ctx, rawURL, false); err != nil {
			return nil, err
		}
	}

	timeoutSec := req.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = 60
	}
	if timeoutSec > 240 {
		timeoutSec = 240
	}

	var cli *http.Client
	if a.httpClient != nil {
		c := *a.httpClient
		c.Timeout = time.Duration(timeoutSec) * time.Second
		origCheck := a.httpClient.CheckRedirect
		c.CheckRedirect = func(r *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("重定向次数过多")
			}
			if err := validateRSSURLBase(r.URL); err != nil {
				return err
			}
			if origCheck != nil {
				return origCheck(r, via)
			}
			return nil
		}
		cli = &c
	} else {
		var proxyURL *url.URL
		var noProxy string
		var explicitEmpty bool
		if req.UseProxy {
			proxyURL, noProxy, explicitEmpty = a.resolveProxySettingsFromDB(ctx)
		}
		tr := a.getOrCreateRSSTransport(req.UseProxy, proxyURL, noProxy, explicitEmpty)
		cli = &http.Client{
			Transport: tr,
			Timeout:   time.Duration(timeoutSec) * time.Second,
			CheckRedirect: func(r *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return errors.New("重定向次数过多")
				}
				if err := validateRSSURLBase(r.URL); err != nil {
					return err
				}
				return notify.ValidateExternalURL(r.Context(), r.URL.String(), false)
			},
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, sanitizeFetchRSSError(err)
	}
	httpReq.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/126.0 Safari/537.36")
	httpReq.Header.Set("Accept", "application/rss+xml, application/xml, text/xml;q=0.9, */*;q=0.8")

	resp, err := cli.Do(httpReq)
	if err != nil {
		return nil, sanitizeFetchRSSError(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, sanitizeFetchRSSError(err)
	}
	return &pluginsdk.RSSFetchResponse{
		StatusCode:  resp.StatusCode,
		ContentType: resp.Header.Get("Content-Type"),
		Body:        string(body),
	}, nil
}

// ==================== 5. TransferHistory 游标分页查询适配器（零改表只读 SQL） ====================

type pluginTransferHistoryAdapter struct {
	db *db.DB
}

func (a *pluginTransferHistoryAdapter) ListTransferHistorySince(ctx context.Context, sinceID int64, limit int) ([]pluginsdk.TransferHistoryEntry, bool, error) {
	if a.db == nil {
		return []pluginsdk.TransferHistoryEntry{}, false, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	querySQL := `SELECT
		t.id,
		COALESCE(t.src, ''),
		COALESCE(t.src_storage, ''),
		COALESCE(t.dest, ''),
		COALESCE(t.dest_storage, ''),
		COALESCE(t.mode, ''),
		COALESCE(t.type, ''),
		COALESCE(t.title, ''),
		COALESCE(t.year, ''),
		COALESCE(t.tmdbid, 0),
		COALESCE(t.imdbid, ''),
		COALESCE(t.seasons, ''),
		COALESCE(t.episodes, ''),
		t.status,
		COALESCE(t.errmsg, ''),
		COALESCE(t.date, ''),
		COALESCE(t.download_hash, ''),
		COALESCE((SELECT s.strm_path FROM strm_record s WHERE s.transfer_id = t.id ORDER BY s.id ASC LIMIT 1), ''),
		COALESCE((SELECT s.cloud_path FROM strm_record s WHERE s.transfer_id = t.id ORDER BY s.id ASC LIMIT 1), ''),
		(SELECT s.cloud_uploaded FROM strm_record s WHERE s.transfer_id = t.id ORDER BY s.id ASC LIMIT 1)
	FROM transferhistory t
	WHERE t.id > ?
	ORDER BY t.id ASC
	LIMIT ?`

	rows, err := a.db.Query(ctx, querySQL, sinceID, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	items := make([]pluginsdk.TransferHistoryEntry, 0, limit)
	hasMore := false
	for rows.Next() {
		var it pluginsdk.TransferHistoryEntry
		var statusBool, uploadedBool sql.NullBool
		if err := rows.Scan(
			&it.ID,
			&it.SrcPath,
			&it.SrcStorage,
			&it.DestPath,
			&it.DestStorage,
			&it.Mode,
			&it.Type,
			&it.Title,
			&it.Year,
			&it.TMDBID,
			&it.IMDBID,
			&it.Season,
			&it.Episode,
			&statusBool,
			&it.ErrMsg,
			&it.Date,
			&it.DownloadHash,
			&it.StrmPath,
			&it.CloudPath,
			&uploadedBool,
		); err != nil {
			return nil, false, err
		}
		it.Status = statusBool.Valid && statusBool.Bool
		it.CloudUploaded = uploadedBool.Valid && uploadedBool.Bool
		if len(items) == limit {
			hasMore = true
			break
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return items, hasMore, nil
}

// ==================== 6. 站点脱敏列表适配器（结构级杜绝 Cookie/UA/Token 泄露） ====================

type pluginSiteAdapter struct {
	db *db.DB
}

func (a *pluginSiteAdapter) ListSites(ctx context.Context) ([]pluginsdk.SiteSummary, error) {
	if a.db == nil {
		return []pluginsdk.SiteSummary{}, nil
	}
	rows, err := a.db.ListSites(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]pluginsdk.SiteSummary, 0, len(rows))
	for _, r := range rows {
		out = append(out, pluginsdk.SiteSummary{
			ID:      r.ID,
			Name:    r.Name,
			Domain:  r.Domain,
			Enabled: r.IsActive,
			Public:  r.Public != 0,
			RSS:     strings.TrimSpace(r.RSS) != "",
		})
	}
	return out, nil
}

// ==================== 7. MediaServer 刷新适配器（by_path / item / library / scheduled_task） ====================

type pluginMediaServerRefreshAdapter struct {
	ms *mediaserver.Manager
	db *db.DB
}

func (a *pluginMediaServerRefreshAdapter) Refresh(ctx context.Context, req pluginsdk.MediaServerRefreshRequest) (*pluginsdk.MediaServerRefreshResponse, error) {
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		switch {
		case strings.TrimSpace(req.ItemID) != "":
			mode = pluginsdk.RefreshModeItem
		case strings.TrimSpace(req.TaskName) != "":
			mode = pluginsdk.RefreshModeScheduledTask
		case strings.TrimSpace(req.Path) != "":
			mode = pluginsdk.RefreshModeByPath
		default:
			mode = pluginsdk.RefreshModeLibrary
		}
	}

	targetServer := strings.TrimSpace(req.Server)
	embyHelper := &pluginEmbyUserAdapter{ms: a.ms, db: a.db}

	switch mode {
	case pluginsdk.RefreshModeByPath:
		p := strings.TrimSpace(req.Path)
		if p == "" {
			return nil, errors.New("by_path 模式必须提供 path")
		}
		if a.ms == nil {
			return nil, errors.New("媒体服务器管理器未初始化")
		}
		names := a.resolveTargetServers(targetServer)
		if len(names) == 0 {
			return nil, errors.New("当前没有已启用的媒体服务器")
		}
		mtype := domain.NormalizeMediaType(req.MediaType)
		var firstErr error
		for _, n := range names {
			if err := a.ms.ScheduleRefresh(ctx, n, p, mtype); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return &pluginsdk.MediaServerRefreshResponse{
			Success: true,
			Server:  strings.Join(names, ","),
			Mode:    mode,
			Message: fmt.Sprintf("已提交局部路径刷新: %s", p),
		}, nil

	case pluginsdk.RefreshModeLibrary:
		if a.ms == nil {
			return nil, errors.New("媒体服务器管理器未初始化")
		}
		names := a.resolveTargetServers(targetServer)
		if len(names) == 0 {
			return nil, errors.New("当前没有已启用的媒体服务器")
		}
		var firstErr error
		for _, n := range names {
			cli, err := a.ms.GetClient(n)
			if err != nil || cli == nil {
				continue
			}
			if err := cli.RefreshRoot(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return &pluginsdk.MediaServerRefreshResponse{
			Success: true,
			Server:  strings.Join(names, ","),
			Mode:    mode,
			Message: "已触发媒体库刷新",
		}, nil

	case pluginsdk.RefreshModeItem:
		itemID := strings.TrimSpace(req.ItemID)
		if itemID == "" {
			return nil, errors.New("item 模式必须提供 item_id")
		}
		svName, cfg, err := embyHelper.resolveEmbyServer(ctx, targetServer)
		if err != nil {
			return nil, err
		}
		apiPath := "/Items/" + url.PathEscape(itemID) + "/Refresh?Recursive=true&MetadataRefreshMode=Default&ImageRefreshMode=Default&ReplaceAllMetadata=false&ReplaceAllImages=false"
		if err := embyHelper.doEmbyAdminJSON(ctx, cfg, http.MethodPost, apiPath, nil, nil); err != nil {
			return nil, err
		}
		return &pluginsdk.MediaServerRefreshResponse{
			Success: true,
			Server:  svName,
			Mode:    mode,
			Message: fmt.Sprintf("已触发媒体条目 %s 刷新", itemID),
		}, nil

	case pluginsdk.RefreshModeScheduledTask:
		taskName := strings.TrimSpace(req.TaskName)
		if taskName == "" {
			return nil, errors.New("scheduled_task 模式必须提供 task_name")
		}
		svName, cfg, err := embyHelper.resolveEmbyServer(ctx, targetServer)
		if err != nil {
			return nil, err
		}
		var tasks []struct {
			ID   string `json:"Id"`
			Key  string `json:"Key"`
			Name string `json:"Name"`
		}
		if err := embyHelper.doEmbyAdminJSON(ctx, cfg, http.MethodGet, "/ScheduledTasks", nil, &tasks); err != nil {
			return nil, err
		}
		matchedID := ""
		matchedName := ""
		for _, t := range tasks {
			if strings.EqualFold(t.Key, taskName) || strings.EqualFold(t.Name, taskName) || strings.EqualFold(t.ID, taskName) {
				matchedID = t.ID
				matchedName = t.Name
				break
			}
		}
		if matchedID == "" {
			return nil, fmt.Errorf("媒体服 %s 中未找到计划任务 %q", svName, taskName)
		}
		if err := embyHelper.doEmbyAdminJSON(ctx, cfg, http.MethodPost, "/ScheduledTasks/Running/"+url.PathEscape(matchedID), nil, nil); err != nil {
			return nil, err
		}
		return &pluginsdk.MediaServerRefreshResponse{
			Success: true,
			Server:  svName,
			Mode:    mode,
			Message: fmt.Sprintf("已触发媒体服计划任务 %s (%s)", matchedName, matchedID),
		}, nil

	default:
		return nil, fmt.Errorf("不支持的媒体服刷新模式: %s", mode)
	}
}

func (a *pluginMediaServerRefreshAdapter) resolveTargetServers(server string) []string {
	if a.ms == nil {
		return nil
	}
	if server != "" {
		if _, err := a.ms.GetClient(server); err == nil {
			return []string{server}
		}
		return nil
	}
	return a.ms.ListNames()
}

// ==================== 8. 工作流引用检测适配器（卸载前预警） ====================

type pluginWorkflowRefAdapter struct {
	db *db.DB
}

func (a *pluginWorkflowRefAdapter) FindPluginWorkflowRefs(ctx context.Context, pluginID string) ([]pluginhost.WorkflowReference, error) {
	if a.db == nil || strings.TrimSpace(pluginID) == "" {
		return nil, nil
	}
	list, err := a.db.ListWorkflowActionRefs(ctx)
	if err != nil {
		return nil, err
	}
	prefix := "plugin." + strings.TrimSpace(pluginID) + "."
	var refs []pluginhost.WorkflowReference
	for _, wf := range list {
		for _, rawAct := range wf.Actions {
			m, ok := rawAct.(map[string]any)
			if !ok {
				continue
			}
			actType := strings.TrimSpace(firstNonEmptyMapStr(m, "type", "action"))
			nodeID := strings.TrimSpace(firstNonEmptyMapStr(m, "id"))
			if strings.HasPrefix(actType, prefix) {
				refs = append(refs, pluginhost.WorkflowReference{
					WorkflowID:   wf.ID,
					WorkflowName: wf.Name,
					NodeID:       nodeID,
					ActionType:   actType,
				})
				continue
			}
			if actType == "InvokePluginAction" {
				if dataMap, ok := m["data"].(map[string]any); ok {
					if strings.EqualFold(strings.TrimSpace(fmt.Sprint(dataMap["plugin_id"])), pluginID) {
						refs = append(refs, pluginhost.WorkflowReference{
							WorkflowID:   wf.ID,
							WorkflowName: wf.Name,
							NodeID:       nodeID,
							ActionType:   actType,
						})
					}
				}
			}
		}
	}
	return refs, nil
}

// ==================== 9. D2 工作流插件动作网关适配器（L4 -> L3 窄接口） ====================

type workflowPluginActionAdapter struct {
	pm *pluginhost.Manager
}

// NewWorkflowPluginActionAdapter 将 pluginhost.Manager 适配为 L3 workflow.PluginActionGateway（不破坏 L3 DAG）。
func NewWorkflowPluginActionAdapter(pm *pluginhost.Manager) workflow.PluginActionGateway {
	if pm == nil {
		return nil
	}
	return &workflowPluginActionAdapter{pm: pm}
}

func (a *workflowPluginActionAdapter) ListPluginActions() []workflow.PluginActionSpec {
	if a == nil || a.pm == nil {
		return nil
	}
	registered := a.pm.ListWorkflowActions()
	out := make([]workflow.PluginActionSpec, 0, len(registered))
	for _, r := range registered {
		out = append(out, workflow.PluginActionSpec{
			Type:        r.Type,
			PluginID:    r.PluginID,
			PluginName:  r.PluginName,
			ActionID:    r.Spec.ID,
			Name:        r.Spec.Name,
			Description: r.Spec.Description,
			InputSchema: r.Spec.InputSchema,
			Enabled:     r.Enabled,
			Running:     r.Running,
		})
	}
	return out
}

func (a *workflowPluginActionAdapter) InvokePluginAction(ctx context.Context, pluginID, actionID string, params map[string]any, wfCtx map[string]any) (map[string]any, error) {
	if a == nil || a.pm == nil {
		return nil, fmt.Errorf("插件 %s 未启用", pluginID)
	}
	return a.pm.InvokeWorkflowAction(ctx, pluginID, actionID, params, wfCtx)
}

// ==================== 10. D3 MCP 动态插件工具适配器（L4 -> MCP 窄接口） ====================

type mcpPluginToolAdapter struct {
	pm *pluginhost.Manager
}

// NewMCPPluginToolAdapter 将 pluginhost.Manager 适配为 mcp.PluginToolBackend。
func NewMCPPluginToolAdapter(pm *pluginhost.Manager) mcp.PluginToolBackend {
	if pm == nil {
		return nil
	}
	return &mcpPluginToolAdapter{pm: pm}
}

func (a *mcpPluginToolAdapter) ListTools() []mcp.PluginToolSpec {
	if a == nil || a.pm == nil {
		return nil
	}
	list := a.pm.ListMCPTools()
	out := make([]mcp.PluginToolSpec, 0, len(list))
	for _, it := range list {
		out = append(out, mcp.PluginToolSpec{
			FullName:       it.FullName,
			PluginID:       it.PluginID,
			ToolName:       it.Spec.Name,
			Description:    it.Spec.Description,
			ReadOnly:       it.ReadOnly,
			AllowedForUser: it.AllowedForUser,
			InputSchema:    it.Spec.InputSchema,
		})
	}
	return out
}

func (a *mcpPluginToolAdapter) InvokeTool(ctx context.Context, pluginID, toolName string, args map[string]any, principal *mcp.Principal) (any, error) {
	if a == nil || a.pm == nil {
		return nil, fmt.Errorf("插件 %s 未启用", pluginID)
	}
	actor := ""
	isSuper := false
	if principal != nil {
		actor = principal.Username
		isSuper = principal.IsAdmin
	}
	role := "user"
	if isSuper {
		role = "admin"
	}
	return a.pm.InvokeMCPTool(ctx, pluginID, toolName, args, pluginhost.ProxyActor{
		Username:    actor,
		Role:        role,
		IsSuperuser: isSuper,
		TraceID:     logging.TraceIDFromContext(ctx),
	})
}

// parseBoolQuery 辅助解析布尔型 query / form 参数。
func parseBoolFlag(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return false
	}
	if b, err := strconv.ParseBool(s); err == nil {
		return b
	}
	return s == "yes" || s == "on"
}
