// Package notify 提供 MoviePilot-Neo-Go L2 通知中心、1000 容量有界异步队列、
// Telegram Rich HTML 卡片与双向交互、企业微信、AppPush 通用推送及通知模板安全沙箱。
package notify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

const (
	// DefaultQueueCapacity 默认有界异步队列容量（复用 NesutoMediaSys 1000 规格）。
	DefaultQueueCapacity = 1000
	// DefaultDrainTimeout 停机默认优雅排空预算（5s）。
	DefaultDrainTimeout = 5 * time.Second
	// DefaultMaxRetries 网络/5xx/429 默认最大重试次数（不含首次尝试）。
	DefaultMaxRetries = 3
	// DefaultBaseRetryDelay 指数退避初始等待时长。
	DefaultBaseRetryDelay = 1 * time.Second
	// DefaultMaxRetryDelay 单次重试等待上限。
	DefaultMaxRetryDelay = 30 * time.Second
)

var (
	// ErrQueueFull 表示异步通知队列已满（非阻塞入队被丢弃）。
	ErrQueueFull = errors.New("通知队列已满")
	// ErrDispatcherClosed 表示分发器正在关闭或已停止接受新消息。
	ErrDispatcherClosed = errors.New("通知分发器已关闭")
	// ErrChannelNotFound 表示目标通知渠道未注册。
	ErrChannelNotFound = errors.New("通知渠道未注册")
)

// HTTPStatusError 表示通知上游返回非 2xx HTTP 状态码（供队列精确区分 4xx/429/5xx 重试策略）。
type HTTPStatusError struct {
	Channel    string
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

func (e *HTTPStatusError) Error() string {
	prefix := "HTTP"
	if e.Channel != "" {
		prefix = fmt.Sprintf("[%s] HTTP", e.Channel)
	}
	if strings.TrimSpace(e.Body) != "" {
		return fmt.Sprintf("%s %d: %s", prefix, e.StatusCode, strings.TrimSpace(e.Body))
	}
	return fmt.Sprintf("%s %d", prefix, e.StatusCode)
}

// ParseRetryAfter 解析 HTTP Retry-After 响应头（兼容纯秒数与 RFC1123 HTTP-Date）。
func ParseRetryAfter(headerVal string, now time.Time) time.Duration {
	v := strings.TrimSpace(headerVal)
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil && secs > 0 {
		return time.Duration(math.Ceil(secs * float64(time.Second)))
	}
	if t, err := http.ParseTime(v); err == nil {
		if now.IsZero() {
			now = time.Now()
		}
		if d := t.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

// ChannelDriver 定义单个通知渠道的同步发送与原地编辑驱动契约。
type ChannelDriver interface {
	Name() string
	Send(ctx context.Context, msg domain.NotificationMessage) (string, error)
	Edit(ctx context.Context, msg domain.NotificationMessage) error
}

// QueueOptions 配置通知分发队列容量、重试策略与错误回调。
type QueueOptions struct {
	Capacity       int
	MaxRetries     int
	BaseRetryDelay time.Duration
	MaxRetryDelay  time.Duration
	DrainTimeout   time.Duration
	OnError        func(channel string, msg domain.NotificationMessage, err error)
	OnDispatch     func(msg domain.NotificationMessage)
	Logger         *slog.Logger
}

type queuedTask struct {
	msg domain.NotificationMessage
}

type channelWorker struct {
	key     string
	queue   chan queuedTask
	running bool
	stopCh  chan struct{}
	doneCh  chan struct{}
	cancel  context.CancelFunc
}

// ChannelRegistration 封装通知驱动及其允许接收的业务分类开关（switchs 为空表示接收全部分类）。
type ChannelRegistration struct {
	Driver   ChannelDriver
	Type     string   // telegram | wechat | apppush | webhook ...
	Switches []string // 如 ["资源下载", "整理入库", "订阅"]；为空表示接收全部
}

type workerHandle struct {
	stopCh     chan struct{}
	doneCh     chan struct{}
	cancel     context.CancelFunc
	stopClosed bool
}

// Dispatcher 实现 domain.NotificationSender 窄接口、多渠道分发与按渠道隔离的有界异步重试队列。
type Dispatcher struct {
	opts QueueOptions

	mu             sync.RWMutex
	channels       map[string]ChannelDriver
	channelTypes   map[string]string
	channelSwitchs map[string]map[string]bool
	globalSwitchs  map[string]bool // 显式配置为关闭（false）的分类
	workers        map[string]*channelWorker
	detached       []workerHandle
	running        bool
	closed         bool
	baseCtx        context.Context
}

// 编译期断言 Dispatcher 满足 L0 domain.NotificationSender 窄接口。
var _ domain.NotificationSender = (*Dispatcher)(nil)

// NewDispatcher 创建多渠道通知分发器（每渠道独立有界队列与独立 worker，故障隔离零队头阻塞）。
func NewDispatcher(opts QueueOptions) *Dispatcher {
	if opts.Capacity <= 0 {
		opts.Capacity = DefaultQueueCapacity
	}
	if opts.MaxRetries < 0 {
		opts.MaxRetries = 0
	}
	if opts.MaxRetries == 0 && opts.BaseRetryDelay == 0 {
		opts.MaxRetries = DefaultMaxRetries
	}
	if opts.BaseRetryDelay <= 0 {
		opts.BaseRetryDelay = DefaultBaseRetryDelay
	}
	if opts.MaxRetryDelay <= 0 {
		opts.MaxRetryDelay = DefaultMaxRetryDelay
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = DefaultDrainTimeout
	}
	return &Dispatcher{
		opts:           opts,
		channels:       make(map[string]ChannelDriver),
		channelTypes:   make(map[string]string),
		channelSwitchs: make(map[string]map[string]bool),
		globalSwitchs:  make(map[string]bool),
		workers:        make(map[string]*channelWorker),
	}
}

// SetLogger 注入消息通知板块结构化日志记录器（由 L4 装配 ScopeNotification）。
func (d *Dispatcher) SetLogger(l *slog.Logger) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.opts.Logger = l
	d.mu.Unlock()
}

// SetOnDispatch 注入通知分发观察回调（每条消息在 Enqueue / Send 时至多触发一次，用于发布 notice.message 事件供插件转发）。
func (d *Dispatcher) SetOnDispatch(fn func(msg domain.NotificationMessage)) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.opts.OnDispatch = fn
	d.mu.Unlock()
}

// EmitDispatch 在未配置主通知渠道但存在观察者（如 WeChatForward 插件）时，按全局分类开关安全广播通知事件。
func (d *Dispatcher) EmitDispatch(msg domain.NotificationMessage) {
	if d == nil || msg.SkipDispatchHook {
		return
	}
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return
	}
	normCat := normalizeNotificationCategory(msg.MType)
	if normCat != "" && d.globalSwitchs[normCat] {
		d.mu.RUnlock()
		return
	}
	cb := d.opts.OnDispatch
	dispatchMsg := d.prepareDispatchMsgLocked(msg)
	d.mu.RUnlock()
	if cb != nil {
		cb(dispatchMsg)
	}
}

func (d *Dispatcher) activeLogger() *slog.Logger {
	d.mu.RLock()
	l := d.opts.Logger
	d.mu.RUnlock()
	return l
}

func (d *Dispatcher) ensureWorkerLocked(key string) *channelWorker {
	if d.workers == nil {
		d.workers = make(map[string]*channelWorker)
	}
	cw, ok := d.workers[key]
	if !ok {
		cw = &channelWorker{
			key:   key,
			queue: make(chan queuedTask, d.opts.Capacity),
		}
		d.workers[key] = cw
	}
	if d.running && !d.closed && !cw.running {
		d.startChannelWorkerLocked(cw)
	}
	return cw
}

func (d *Dispatcher) startChannelWorkerLocked(cw *channelWorker) {
	parent := d.baseCtx
	if parent == nil {
		parent = context.Background()
	}
	wCtx, wCancel := context.WithCancel(parent)
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	cw.running = true
	cw.stopCh = stopCh
	cw.doneCh = doneCh
	cw.cancel = wCancel
	go d.runChannelWorker(wCtx, cw.key, cw.queue, stopCh, doneCh)
}

// Register 注册通知渠道驱动（按小写渠道名索引）。
func (d *Dispatcher) Register(driver ChannelDriver) {
	if driver == nil {
		return
	}
	key := strings.ToLower(strings.TrimSpace(driver.Name()))
	if key == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.channels[key] = driver
	d.ensureWorkerLocked(key)
}

func (d *Dispatcher) detachWorkerLocked(cw *channelWorker) (workerHandle, bool) {
	if cw == nil || !cw.running {
		return workerHandle{}, false
	}
	h := workerHandle{
		stopCh:     cw.stopCh,
		doneCh:     cw.doneCh,
		cancel:     cw.cancel,
		stopClosed: true,
	}
	cw.running = false
	cw.stopCh = nil
	cw.doneCh = nil
	cw.cancel = nil
	// 顺带清理已退出的历史 detached worker，防止高频热重载无限累积
	kept := d.detached[:0]
	for _, old := range d.detached {
		select {
		case <-old.doneCh:
		default:
			kept = append(kept, old)
		}
	}
	d.detached = append(kept, h)
	return h, true
}

func stopDetachedHandle(h workerHandle) {
	if h.stopCh != nil {
		close(h.stopCh)
	}
	if h.cancel != nil {
		h.cancel()
	}
}

// Unregister 注销指定名称的通知渠道。
func (d *Dispatcher) Unregister(name string) {
	key := strings.ToLower(strings.TrimSpace(name))
	var (
		detached workerHandle
		hasDet   bool
	)
	d.mu.Lock()
	delete(d.channels, key)
	delete(d.channelTypes, key)
	delete(d.channelSwitchs, key)
	if cw, ok := d.workers[key]; ok {
		delete(d.workers, key)
		detached, hasDet = d.detachWorkerLocked(cw)
	}
	d.mu.Unlock()
	if hasDet {
		stopDetachedHandle(detached)
	}
}

// ReplaceAll 原子替换全部已注册通知渠道（用于配置热更新，零空窗期）。
func (d *Dispatcher) ReplaceAll(drivers []ChannelDriver) {
	regs := make([]ChannelRegistration, 0, len(drivers))
	for _, drv := range drivers {
		if drv != nil {
			regs = append(regs, ChannelRegistration{Driver: drv})
		}
	}
	d.ReplaceAllWithMeta(regs, nil)
}

// ReplaceAllWithMeta 原子替换全部渠道驱动、渠道级 switchs 及全局分类开关（globalDisabled 为 true 表示该分类全局关闭）。
func (d *Dispatcher) ReplaceAllWithMeta(regs []ChannelRegistration, globalDisabled map[string]bool) {
	next := make(map[string]ChannelDriver, len(regs))
	nextTypes := make(map[string]string, len(regs))
	nextSwitches := make(map[string]map[string]bool, len(regs))
	for _, reg := range regs {
		if reg.Driver == nil {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(reg.Driver.Name()))
		if key == "" {
			continue
		}
		next[key] = reg.Driver
		if tp := strings.ToLower(strings.TrimSpace(reg.Type)); tp != "" {
			nextTypes[key] = tp
		}
		if len(reg.Switches) > 0 {
			swSet := make(map[string]bool, len(reg.Switches))
			for _, sw := range reg.Switches {
				if norm := normalizeNotificationCategory(sw); norm != "" {
					swSet[norm] = true
				}
			}
			if len(swSet) > 0 {
				nextSwitches[key] = swSet
			}
		}
	}
	nextGlobal := make(map[string]bool)
	for cat, disabled := range globalDisabled {
		if disabled {
			if norm := normalizeNotificationCategory(cat); norm != "" {
				nextGlobal[norm] = true
			}
		}
	}
	var removed []workerHandle
	d.mu.Lock()
	d.channels = next
	d.channelTypes = nextTypes
	d.channelSwitchs = nextSwitches
	d.globalSwitchs = nextGlobal
	for k, cw := range d.workers {
		if _, keep := next[k]; !keep {
			delete(d.workers, k)
			if h, ok := d.detachWorkerLocked(cw); ok {
				removed = append(removed, h)
			}
		}
	}
	for k := range next {
		d.ensureWorkerLocked(k)
	}
	d.mu.Unlock()
	for _, h := range removed {
		stopDetachedHandle(h)
	}
}

// normalizeNotificationCategory 归一化通知分类别名，确保 "整理"/"整理入库"、"下载"/"资源下载" 等完全互通。
func normalizeNotificationCategory(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	switch strings.ToLower(s) {
	case "下载", "资源下载", "download", "downloadadded":
		return "资源下载"
	case "整理", "整理入库", "入库", "organize", "organizesuccess":
		return "整理入库"
	case "订阅", "subscribe", "subscribeadded", "subscribecomplete":
		return "订阅"
	case "站点", "site", "sitemessage":
		return "站点"
	case "媒体服务器", "mediaserver":
		return "媒体服务器"
	case "手动处理", "manual":
		return "手动处理"
	case "插件", "plugin":
		return "插件"
	case "其它", "其他", "other":
		return "其它"
	default:
		return s
	}
}

// Channels 返回已注册渠道名列表。
func (d *Dispatcher) Channels() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.channels))
	for k := range d.channels {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Start 启动所有已注册渠道的独立后台异步发送 worker（幂等）。
func (d *Dispatcher) Start(ctx context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.running {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d.baseCtx = ctx
	d.running = true
	d.closed = false
	for k := range d.channels {
		d.ensureWorkerLocked(k)
	}
	for _, cw := range d.workers {
		if !cw.running {
			d.startChannelWorkerLocked(cw)
		}
	}
}

// Close 停止接收新入队消息，并在 ctx 期限内（默认 5s）并发排空所有渠道的独立队列（单渠道故障绝不拖累健康渠道排空）。
func (d *Dispatcher) Close(ctx context.Context) error {
	d.mu.Lock()
	d.closed = true
	wasRunning := d.running
	d.running = false
	snapshot := make([]workerHandle, 0, len(d.workers)+len(d.detached))
	if wasRunning {
		for _, cw := range d.workers {
			if cw != nil && cw.running {
				snapshot = append(snapshot, workerHandle{
					stopCh: cw.stopCh,
					doneCh: cw.doneCh,
					cancel: cw.cancel,
				})
				cw.running = false
				cw.stopCh = nil
				cw.doneCh = nil
				cw.cancel = nil
			}
		}
	}
	if len(d.detached) > 0 {
		snapshot = append(snapshot, d.detached...)
		d.detached = nil
	}
	d.mu.Unlock()

	if len(snapshot) == 0 {
		return nil
	}

	for _, h := range snapshot {
		if !h.stopClosed && h.stopCh != nil {
			close(h.stopCh)
		}
	}

	drainCtx := ctx
	var cancel context.CancelFunc
	if drainCtx == nil {
		drainCtx, cancel = context.WithTimeout(context.Background(), d.opts.DrainTimeout)
		defer cancel()
	} else if _, hasDeadline := drainCtx.Deadline(); !hasDeadline {
		drainCtx, cancel = context.WithTimeout(drainCtx, d.opts.DrainTimeout)
		defer cancel()
	}

	allDone := make(chan struct{})
	go func() {
		for _, h := range snapshot {
			if h.doneCh != nil {
				<-h.doneCh
			}
		}
		close(allDone)
	}()

	select {
	case <-allDone:
		for _, h := range snapshot {
			if h.cancel != nil {
				h.cancel()
			}
		}
		return nil
	case <-drainCtx.Done():
		for _, h := range snapshot {
			if h.cancel != nil {
				h.cancel()
			}
		}
		<-allDone
		return fmt.Errorf("通知队列排空超时，剩余 %d 条: %w", d.QueueLen(), drainCtx.Err())
	}
}

// QueueLen 返回所有渠道独立队列中待处理消息总数。
func (d *Dispatcher) QueueLen() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	total := 0
	for _, cw := range d.workers {
		total += len(cw.queue)
	}
	return total
}

func (d *Dispatcher) prepareDispatchMsgLocked(msg domain.NotificationMessage) domain.NotificationMessage {
	ch := strings.ToLower(strings.TrimSpace(msg.Channel))
	if ch == "" {
		return msg
	}
	if tp := strings.TrimSpace(d.channelTypes[ch]); tp != "" {
		msg.Channel = tp
	}
	return msg
}

func shouldDispatchNotice(msg domain.NotificationMessage, resolveErr error, globallyDisabled bool) bool {
	if msg.SkipDispatchHook || globallyDisabled {
		return false
	}
	if resolveErr == nil {
		return true
	}
	if errors.Is(resolveErr, ErrChannelNotFound) {
		ch := strings.ToLower(strings.TrimSpace(msg.Channel))
		return ch == "" || ch == "wechat" || ch == "wecom"
	}
	return false
}

// Enqueue 非阻塞按目标渠道拆路压入各自独立有界队列；单渠道慢/故障绝不阻塞其他健康渠道。
func (d *Dispatcher) Enqueue(msg domain.NotificationMessage) error {
	type fullDrop struct {
		key  string
		qLen int
		qCap int
	}
	var (
		enqueued     int
		fullDrops    []fullDrop
		logger       *slog.Logger
		onDispatch   func(domain.NotificationMessage)
		onError      func(string, domain.NotificationMessage, error)
		dispatchMsg  domain.NotificationMessage
		fireDispatch bool
	)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrDispatcherClosed
	}
	onDispatch = d.opts.OnDispatch
	onError = d.opts.OnError
	targetKeys, globallyDisabled, err := d.resolveTargetKeysLocked(msg.Channel, msg.MType)
	dispatchMsg = d.prepareDispatchMsgLocked(msg)
	fireDispatch = onDispatch != nil && shouldDispatchNotice(dispatchMsg, err, globallyDisabled)
	if err != nil {
		d.mu.Unlock()
		if fireDispatch {
			onDispatch(dispatchMsg)
		}
		if onError != nil {
			onError(msg.Channel, msg, err)
		}
		return nil
	}
	if len(targetKeys) == 0 {
		d.mu.Unlock()
		if fireDispatch {
			onDispatch(dispatchMsg)
		}
		return nil
	}
	logger = d.opts.Logger
	// 在持锁临界区内执行非阻塞 select 入队，杜绝与 Close/Unregister/ReplaceAllWithMeta 的竞态遗漏
	for _, k := range targetKeys {
		cw := d.ensureWorkerLocked(k)
		select {
		case cw.queue <- queuedTask{msg: msg}:
			enqueued++
		default:
			fullDrops = append(fullDrops, fullDrop{
				key:  cw.key,
				qLen: len(cw.queue),
				qCap: cap(cw.queue),
			})
		}
	}
	d.mu.Unlock()

	if logger != nil {
		for _, fd := range fullDrops {
			logger.Warn("异步通知队列已满，消息被丢弃",
				"channel", fd.key,
				"mtype", msg.MType,
				"title", msg.Title,
				"queue_len", fd.qLen,
				"capacity", fd.qCap,
				"reason", "queue_full",
			)
		}
	}
	// 单主渠道队满不应拖累外部通知插件观察者
	if fireDispatch {
		onDispatch(dispatchMsg)
	}
	if enqueued == 0 {
		return ErrQueueFull
	}
	return nil
}

// Send 同步发送通知消息（含 4xx 不重试、网络/5xx/429 退避重试），实现 domain.NotificationSender。
func (d *Dispatcher) Send(ctx context.Context, msg domain.NotificationMessage) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}

	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return "", ErrDispatcherClosed
	}
	onDispatch := d.opts.OnDispatch
	onError := d.opts.OnError
	targetKeys, globallyDisabled, err := d.resolveTargetKeysLocked(msg.Channel, msg.MType)
	dispatchMsg := d.prepareDispatchMsgLocked(msg)
	fireDispatch := onDispatch != nil && shouldDispatchNotice(dispatchMsg, err, globallyDisabled)
	var targets []ChannelDriver
	if err == nil && len(targetKeys) > 0 {
		targets = make([]ChannelDriver, 0, len(targetKeys))
		for _, k := range targetKeys {
			if drv, ok := d.channels[k]; ok {
				targets = append(targets, drv)
			}
		}
	}
	d.mu.RUnlock()

	if err != nil {
		if fireDispatch {
			onDispatch(dispatchMsg)
		}
		return "", err
	}
	if len(targets) == 0 {
		if fireDispatch {
			onDispatch(dispatchMsg)
		}
		return "", nil
	}
	if fireDispatch {
		onDispatch(dispatchMsg)
	}
	if len(targets) == 1 {
		return d.sendWithRetry(ctx, targets[0], msg)
	}

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		firstID   string
		firstErr  error
		succeeded int
	)
	for _, drv := range targets {
		wg.Add(1)
		go func(driver ChannelDriver) {
			defer wg.Done()
			id, serr := d.sendWithRetry(ctx, driver, msg)
			if serr != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = serr
				}
				mu.Unlock()
				if onError != nil {
					onError(driver.Name(), msg, serr)
				}
				return
			}
			mu.Lock()
			succeeded++
			if firstID == "" && id != "" {
				firstID = id
			}
			mu.Unlock()
		}(drv)
	}
	wg.Wait()

	if succeeded == 0 && firstErr != nil {
		return "", firstErr
	}
	return firstID, nil
}

// Edit 原地更新已发送消息（实现 domain.NotificationSender）。
func (d *Dispatcher) Edit(ctx context.Context, msg domain.NotificationMessage) error {
	targets, err := d.resolveTargets(msg.Channel)
	if err != nil {
		return err
	}
	var firstErr error
	for _, drv := range targets {
		if err := d.editWithRetry(ctx, drv, msg); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (d *Dispatcher) resolveTargetKeysLocked(channel, mtype string) ([]string, bool, error) {
	normCat := normalizeNotificationCategory(mtype)
	if normCat != "" && d.globalSwitchs[normCat] {
		return nil, true, nil
	}

	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch != "" {
		if _, ok := d.channels[ch]; ok {
			if normCat != "" {
				if swSet := d.channelSwitchs[ch]; len(swSet) > 0 && !swSet[normCat] {
					return nil, false, nil
				}
			}
			return []string{ch}, false, nil
		}
		names := make([]string, 0)
		matchedByType := false
		for k, tp := range d.channelTypes {
			if strings.EqualFold(strings.TrimSpace(tp), ch) {
				matchedByType = true
				names = append(names, k)
			}
		}
		if matchedByType {
			sort.Strings(names)
			out := make([]string, 0, len(names))
			for _, k := range names {
				if normCat != "" {
					if swSet := d.channelSwitchs[k]; len(swSet) > 0 && !swSet[normCat] {
						continue
					}
				}
				if _, ok := d.channels[k]; ok {
					out = append(out, k)
				}
			}
			return out, false, nil
		}
		return nil, false, fmt.Errorf("%w: %s", ErrChannelNotFound, channel)
	}
	if len(d.channels) == 0 {
		return nil, false, ErrChannelNotFound
	}
	names := make([]string, 0, len(d.channels))
	for k := range d.channels {
		names = append(names, k)
	}
	sort.Strings(names)
	out := make([]string, 0, len(names))
	for _, k := range names {
		if normCat != "" {
			if swSet := d.channelSwitchs[k]; len(swSet) > 0 && !swSet[normCat] {
				continue
			}
		}
		out = append(out, k)
	}
	return out, false, nil
}

func (d *Dispatcher) resolveTargetsForMessage(channel, mtype string) ([]ChannelDriver, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	keys, _, err := d.resolveTargetKeysLocked(channel, mtype)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	out := make([]ChannelDriver, 0, len(keys))
	for _, k := range keys {
		if drv, ok := d.channels[k]; ok {
			out = append(out, drv)
		}
	}
	return out, nil
}

func (d *Dispatcher) resolveTargets(channel string) ([]ChannelDriver, error) {
	return d.resolveTargetsForMessage(channel, "")
}

func (d *Dispatcher) runChannelWorker(ctx context.Context, channelKey string, queue <-chan queuedTask, stopCh <-chan struct{}, doneCh chan<- struct{}) {
	defer close(doneCh)

	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			// 停机优雅排空：清空当前渠道队列中全部存量消息，直至队空或上层 drainCtx 超时取消 ctx
			for {
				if ctx.Err() != nil {
					return
				}
				select {
				case <-ctx.Done():
					return
				case task := <-queue:
					d.processChannelTask(ctx, channelKey, task)
				default:
					return
				}
			}
		case task := <-queue:
			d.processChannelTask(ctx, channelKey, task)
		}
	}
}

func (d *Dispatcher) processChannelTask(ctx context.Context, channelKey string, task queuedTask) {
	d.mu.RLock()
	drv := d.channels[channelKey]
	d.mu.RUnlock()
	if drv == nil {
		return
	}
	if _, err := d.sendWithRetry(ctx, drv, task.msg); err != nil && d.opts.OnError != nil {
		d.opts.OnError(drv.Name(), task.msg, err)
	}
}

func (d *Dispatcher) sendWithRetry(ctx context.Context, driver ChannelDriver, msg domain.NotificationMessage) (string, error) {
	startAt := time.Now()
	logger := d.activeLogger()
	var lastErr error
	for attempt := 0; attempt <= d.opts.MaxRetries; attempt++ {
		id, err := driver.Send(ctx, msg)
		if err == nil {
			if logger != nil {
				logger.InfoContext(ctx, fmt.Sprintf("通知发送成功[%s]：%s", driver.Name(), msg.Title),
					"channel", driver.Name(),
					"mtype", msg.MType,
					"title", msg.Title,
					"attempts", attempt+1,
					"span_ms", time.Since(startAt).Milliseconds(),
				)
			}
			return id, nil
		}
		lastErr = err
		retry, wait := d.classifyRetry(err, attempt)
		if !retry || attempt >= d.opts.MaxRetries {
			if logger != nil {
				logger.ErrorContext(ctx, fmt.Sprintf("通知发送失败[%s]：%s", driver.Name(), msg.Title),
					"channel", driver.Name(),
					"mtype", msg.MType,
					"title", msg.Title,
					"attempts", attempt+1,
					"span_ms", time.Since(startAt).Milliseconds(),
					"error", err.Error(),
				)
			}
			return "", err
		}
		if logger != nil {
			logger.WarnContext(ctx, fmt.Sprintf("通知渠道[%s]发送异常，准备重试（第 %d 次）", driver.Name(), attempt+1),
				"channel", driver.Name(),
				"title", msg.Title,
				"attempt", attempt+1,
				"retry_in_ms", wait.Milliseconds(),
				"error", err.Error(),
			)
		}
		if err := sleepWithContext(ctx, wait); err != nil {
			return "", err
		}
	}
	return "", lastErr
}

func (d *Dispatcher) editWithRetry(ctx context.Context, driver ChannelDriver, msg domain.NotificationMessage) error {
	startAt := time.Now()
	logger := d.activeLogger()
	var lastErr error
	for attempt := 0; attempt <= d.opts.MaxRetries; attempt++ {
		err := driver.Edit(ctx, msg)
		if err == nil {
			if logger != nil {
				logger.DebugContext(ctx, fmt.Sprintf("通知消息原地更新成功[%s]", driver.Name()),
					"channel", driver.Name(), "title", msg.Title, "span_ms", time.Since(startAt).Milliseconds())
			}
			return nil
		}
		lastErr = err
		retry, wait := d.classifyRetry(err, attempt)
		if !retry || attempt >= d.opts.MaxRetries {
			if logger != nil {
				logger.WarnContext(ctx, fmt.Sprintf("通知消息原地更新失败[%s]：%s", driver.Name(), msg.Title),
					"channel", driver.Name(), "title", msg.Title, "attempts", attempt+1,
					"span_ms", time.Since(startAt).Milliseconds(), "error", err.Error())
			}
			return err
		}
		if err := sleepWithContext(ctx, wait); err != nil {
			return err
		}
	}
	return lastErr
}

// classifyRetry 按铁律判定：4xx（除 429）绝不重试；429 严格尊重 Retry-After；网络错误与 5xx 指数退避重试。
func (d *Dispatcher) classifyRetry(err error, attempt int) (bool, time.Duration) {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false, 0
	}

	backoff := d.opts.BaseRetryDelay * time.Duration(1<<min(attempt, 6))
	if backoff > d.opts.MaxRetryDelay {
		backoff = d.opts.MaxRetryDelay
	}

	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) {
		switch {
		case statusErr.StatusCode == http.StatusTooManyRequests:
			wait := statusErr.RetryAfter
			if wait <= 0 {
				wait = backoff
			}
			if wait > d.opts.MaxRetryDelay {
				wait = d.opts.MaxRetryDelay
			}
			return true, wait
		case statusErr.StatusCode >= 400 && statusErr.StatusCode < 500:
			// 4xx 客户端错误绝不重试
			return false, 0
		case statusErr.StatusCode >= 500:
			return true, backoff
		default:
			return false, 0
		}
	}
	// 非 HTTP 状态类错误（如连接重置、超时、DNS 抖动）执行退避重试
	return true, backoff
}

func sleepWithContext(ctx context.Context, wait time.Duration) error {
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
