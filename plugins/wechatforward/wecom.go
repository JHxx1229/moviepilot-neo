package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	weComHTTPTimeout       = 15 * time.Second
	weComTokenRefreshAhead = 120 * time.Second
	weComMaxTokenRetries   = 3
	weComTextChunkMaxBytes = 2000 // 企业微信 text.content 上限 2048 字节，预留安全余量
)

// WeComTokenEntry 持久化单个企业微信应用的 access_token 缓存（不持久化明文 appsecret，仅存摘要用于失效判定）。
type WeComTokenEntry struct {
	AppID       int    `json:"appid"`
	Remark      string `json:"remark,omitempty"`
	CorpID      string `json:"corpid"`
	SecretHash  string `json:"secret_hash,omitempty"`
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	UpdatedAt   string `json:"updated_at"` // 2006-01-02 15:04:05
}

// WeComTokenStatus 向前端展示的非敏感 Token 状态摘要（绝不暴露 access_token）。
type WeComTokenStatus struct {
	AppID     int    `json:"appid"`
	Remark    string `json:"remark,omitempty"`
	Valid     bool   `json:"valid"`
	UpdatedAt string `json:"updated_at,omitempty"`
	ExpiresAt string `json:"expires_at,omitempty"`
	Error     string `json:"error,omitempty"`
}

func (e WeComTokenEntry) isValidAt(now time.Time) (bool, time.Time) {
	if strings.TrimSpace(e.AccessToken) == "" || e.ExpiresIn <= 0 || strings.TrimSpace(e.UpdatedAt) == "" {
		return false, time.Time{}
	}
	loc := now.Location()
	if loc == nil {
		loc = time.Local
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05", e.UpdatedAt, loc)
	if err != nil {
		t, err = time.Parse(time.RFC3339, e.UpdatedAt)
		if err != nil {
			return false, time.Time{}
		}
	}
	ttl := time.Duration(e.ExpiresIn) * time.Second
	expiresAt := t.Add(ttl)
	effectiveTTL := ttl
	if effectiveTTL > weComTokenRefreshAhead {
		effectiveTTL -= weComTokenRefreshAhead
	}
	return now.Before(t.Add(effectiveTTL)), expiresAt
}

// WeComClient 封装对企业微信 /cgi-bin/gettoken 与 /cgi-bin/message/send 的安全请求：
//   - 严禁跟随 HTTP 重定向（杜绝 Referer 泄露 query 中的 corpsecret / access_token）；
//   - 建连期对 DNS 解析后的全部真实 IP 二次执行 SSRF 黑名单校验（防 DNS Rebinding / 云元数据）；
//   - 复用单例 Transport 连接池，零凭据错误回显。
type WeComClient struct {
	httpClient *http.Client

	initOnce    sync.Once
	pooledCli   *http.Client
	safeDialErr error
}

func forbidWeComRedirect(_ *http.Request, _ []*http.Request) error {
	return errors.New("企业微信接口禁止重定向")
}

func safeWeComDialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, errors.New("无效的企业微信代理目标地址")
	}
	dialer := &net.Dialer{
		Timeout:   8 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	if ipAddr, perr := netip.ParseAddr(host); perr == nil {
		if isBlockedProxyIP(ipAddr) {
			return nil, fmt.Errorf("禁止连接链路本地或云元数据地址: %s", ipAddr.String())
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.String(), port))
	}

	resolved, rerr := net.DefaultResolver.LookupIPAddr(ctx, host)
	if rerr != nil || len(resolved) == 0 {
		return nil, errors.New("解析企业微信代理主机失败")
	}
	var allowed []netip.Addr
	for _, r := range resolved {
		if a, ok := netip.AddrFromSlice(r.IP); ok {
			if isBlockedProxyIP(a) {
				return nil, fmt.Errorf("企业微信代理域名解析至受限地址: %s", a.Unmap().String())
			}
			allowed = append(allowed, a.Unmap())
		}
	}
	if len(allowed) == 0 {
		return nil, errors.New("企业微信代理主机无可用连接地址")
	}
	var lastErr error
	for _, a := range allowed {
		conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(a.String(), port))
		if derr == nil {
			return conn, nil
		}
		lastErr = derr
	}
	return nil, lastErr
}

func (c *WeComClient) client() *http.Client {
	c.initOnce.Do(func() {
		if c.httpClient != nil {
			cli := *c.httpClient
			if cli.Timeout <= 0 {
				cli.Timeout = weComHTTPTimeout
			}
			cli.CheckRedirect = forbidWeComRedirect
			c.pooledCli = &cli
			return
		}
		tr := &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			DialContext:           safeWeComDialContext,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
			IdleConnTimeout:       60 * time.Second,
			TLSHandshakeTimeout:   8 * time.Second,
			ResponseHeaderTimeout: 12 * time.Second,
		}
		c.pooledCli = &http.Client{
			Transport:     tr,
			Timeout:       weComHTTPTimeout,
			CheckRedirect: forbidWeComRedirect,
		}
	})
	return c.pooledCli
}

func buildWeComEndpoint(proxyBase, subPath string, query url.Values) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(proxyBase), "/")
	if base == "" {
		base = defaultWeChatProxy
	}
	if err := ValidateWeChatProxyURL(base); err != nil {
		return "", err
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", errors.New("企业微信代理地址无效")
	}
	u.Path = strings.TrimRight(u.Path, "/") + subPath
	u.RawPath = ""
	u.RawQuery = query.Encode()
	u.Fragment = ""
	return u.String(), nil
}

// FetchAccessToken 获取企业微信应用 access_token，严禁在错误中暴露 corpsecret。
func (c *WeComClient) FetchAccessToken(ctx context.Context, proxyBase, corpID, appSecret string) (string, int, error) {
	corpID = strings.TrimSpace(corpID)
	appSecret = strings.TrimSpace(appSecret)
	if corpID == "" || appSecret == "" {
		return "", 0, errors.New("企业微信 corpid 或 appsecret 未配置")
	}

	q := url.Values{}
	q.Set("corpid", corpID)
	q.Set("corpsecret", appSecret)
	endpoint, err := buildWeComEndpoint(proxyBase, "/cgi-bin/gettoken", q)
	if err != nil {
		return "", 0, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", 0, errors.New("构造企业微信 gettoken 请求失败")
	}
	resp, err := c.client().Do(req)
	if err != nil {
		// 严禁返回含 corpsecret query 参数的 *url.Error
		if errors.Is(err, context.Canceled) {
			return "", 0, context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "", 0, errors.New("获取企业微信 access_token 超时")
		}
		if strings.Contains(err.Error(), "禁止重定向") {
			return "", 0, errors.New("企业微信 gettoken 触发重定向已被安全拦截")
		}
		if strings.Contains(err.Error(), "受限地址") || strings.Contains(err.Error(), "云元数据") {
			return "", 0, errors.New("企业微信代理目标命中安全拦截规则")
		}
		return "", 0, errors.New("获取企业微信 access_token 网络请求失败")
	}
	defer resp.Body.Close()

	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if rerr != nil {
		return "", 0, errors.New("读取企业微信 gettoken 响应失败")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("企业微信 gettoken 返回 HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		ErrCode     int    `json:"errcode"`
		ErrMsg      string `json:"errmsg"`
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", 0, errors.New("解析企业微信 gettoken JSON 失败")
	}
	if parsed.ErrCode != 0 || strings.TrimSpace(parsed.AccessToken) == "" {
		return "", 0, fmt.Errorf("企业微信 gettoken 失败: errcode=%d %s", parsed.ErrCode, strings.TrimSpace(parsed.ErrMsg))
	}
	exp := parsed.ExpiresIn
	if exp <= 0 {
		exp = 7200
	}
	return strings.TrimSpace(parsed.AccessToken), exp, nil
}

// PostMessage 向企业微信 /cgi-bin/message/send 发送应用消息，严禁在错误中暴露 access_token。
func (c *WeComClient) PostMessage(ctx context.Context, proxyBase, accessToken string, payload map[string]any) (int, string, error) {
	tok := strings.TrimSpace(accessToken)
	if tok == "" {
		return -1, "", errors.New("缺少有效的 access_token")
	}
	q := url.Values{}
	q.Set("access_token", tok)
	endpoint, err := buildWeComEndpoint(proxyBase, "/cgi-bin/message/send", q)
	if err != nil {
		return -1, "", err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return -1, "", errors.New("企业微信消息体序列化失败")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return -1, "", errors.New("构造企业微信发送请求失败")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := c.client().Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return -1, "", context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return -1, "", errors.New("发送企业微信消息超时")
		}
		if strings.Contains(err.Error(), "禁止重定向") {
			return -1, "", errors.New("企业微信发送接口触发重定向已被安全拦截")
		}
		if strings.Contains(err.Error(), "受限地址") || strings.Contains(err.Error(), "云元数据") {
			return -1, "", errors.New("企业微信代理目标命中安全拦截规则")
		}
		return -1, "", errors.New("发送企业微信消息网络请求失败")
	}
	defer resp.Body.Close()

	raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if rerr != nil {
		return -1, "", errors.New("读取企业微信发送响应失败")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return -1, "", fmt.Errorf("企业微信发送接口返回 HTTP %d", resp.StatusCode)
	}

	var parsed struct {
		ErrCode int    `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return -1, "", errors.New("解析企业微信发送响应 JSON 失败")
	}
	return parsed.ErrCode, strings.TrimSpace(parsed.ErrMsg), nil
}

// splitWeComTextChunks 按企业微信 2048 字节上限安全切分长文本，优先在换行符处断开，绝不截断 UTF-8 字符。
func splitWeComTextChunks(content string, maxBytes int) []string {
	if maxBytes <= 0 {
		maxBytes = weComTextChunkMaxBytes
	}
	if len(content) <= maxBytes {
		return []string{content}
	}
	var chunks []string
	rem := content
	for len(rem) > maxBytes {
		cut := maxBytes
		// 回退到合法 UTF-8 rune 边界
		for cut > 0 && !utf8.RuneStart(rem[cut]) {
			cut--
		}
		if cut == 0 {
			_, sz := utf8.DecodeRuneInString(rem)
			cut = sz
		}
		// 若后半段存在换行符，优先在换行处断开以保持阅读整洁
		if nl := strings.LastIndexByte(rem[:cut], '\n'); nl > cut/2 {
			cut = nl + 1
		}
		chunks = append(chunks, strings.TrimRight(rem[:cut], "\n"))
		rem = strings.TrimLeft(rem[cut:], "\n")
	}
	if rem != "" {
		chunks = append(chunks, rem)
	}
	return chunks
}

func buildWeComTextPayloads(appID int, title, text, userID string) []map[string]any {
	toUser := strings.TrimSpace(userID)
	if toUser == "" {
		toUser = "@all"
	}
	cleanText := strings.ReplaceAll(text, "\n\n", "\n")
	content := strings.TrimSpace(title)
	if strings.TrimSpace(cleanText) != "" {
		if content != "" {
			content = content + "\n" + cleanText
		} else {
			content = cleanText
		}
	}
	chunks := splitWeComTextChunks(content, weComTextChunkMaxBytes)
	out := make([]map[string]any, 0, len(chunks))
	for _, chunk := range chunks {
		out = append(out, map[string]any{
			"touser":  toUser,
			"msgtype": "text",
			"agentid": appID,
			"text": map[string]any{
				"content": chunk,
			},
			"safe":                   0,
			"enable_id_trans":        0,
			"enable_duplicate_check": 0,
		})
	}
	return out
}

func buildWeComNewsPayload(appID int, title, text, imageURL, link, userID string) map[string]any {
	toUser := strings.TrimSpace(userID)
	if toUser == "" {
		toUser = "@all"
	}
	cleanText := strings.ReplaceAll(text, "\n\n", "\n")
	return map[string]any{
		"touser":  toUser,
		"msgtype": "news",
		"agentid": appID,
		"news": map[string]any{
			"articles": []map[string]any{
				{
					"title":       title,
					"description": cleanText,
					"picurl":      strings.TrimSpace(imageURL),
					"url":         strings.TrimSpace(link),
				},
			},
		},
	}
}
