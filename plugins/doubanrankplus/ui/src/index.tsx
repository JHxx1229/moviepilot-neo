import { useEffect, useMemo, useState } from 'react'

interface PluginPanelProps {
  pluginId: string
  sdk: any
}

interface PresetRank {
  id: string
  title: string
  path: string
  url: string
}

interface HistoryRecord {
  title: string
  type: string
  year: string
  poster: string
  overview: string
  tmdbid: string
  doubanid: string
  unique: string
  time: string
  time_full: string
  vote: number
  status: string
}

interface RunStats {
  success: boolean
  dry_run?: boolean
  message: string
  started_at?: string
  finished_at?: string
  feeds_total?: number
  items_scanned?: number
  added?: number
  media_exists?: number
  sub_exists?: number
  year_filtered?: number
  rating_filtered?: number
  unrecognized?: number
  rate_limit_hits?: number
  canceled?: boolean
  errors?: string[]
}

interface RunProgress {
  running: boolean
  current_feed?: string
  feed_index?: number
  feeds_total?: number
  item_index?: number
  items_total?: number
  last_run?: RunStats | null
}

interface PluginConfig {
  enabled: boolean
  cron: string
  onlyonce: boolean
  proxy: boolean
  rsshub_host?: string
  vote: number
  ranks: string[]
  rss_addrs: string
  clear: boolean
  clear_unrecognized: boolean
  release_year: number
  sleep_time: string
  is_seasons_all: boolean
  is_only_movies: boolean
  history_type: string
  is_exit_ip_rate_limit: boolean
  migrate_from_url: string
  migrate_api_token: string
  migrate_once: boolean
  subscribe_username?: string
}

const DEFAULT_CONFIG: PluginConfig = {
  enabled: false,
  cron: '',
  onlyonce: false,
  proxy: false,
  rsshub_host: '',
  vote: 0,
  ranks: [],
  rss_addrs: '',
  clear: false,
  clear_unrecognized: false,
  release_year: 0,
  sleep_time: '3,10',
  is_seasons_all: true,
  is_only_movies: false,
  history_type: '最新12条历史',
  is_exit_ip_rate_limit: false,
  migrate_from_url: '',
  migrate_api_token: '',
  migrate_once: false,
  subscribe_username: '豆瓣榜单Plus',
}

const CRON_PRESETS = [
  { label: '每天 08:00 (默认)', value: '0 8 * * *' },
  { label: '每 6 小时', value: '0 */6 * * *' },
  { label: '每 12 小时', value: '0 */12 * * *' },
  { label: '每天 20:00', value: '0 20 * * *' },
]

const HISTORY_VIEW_OPTIONS = [
  { label: '最新12条历史', value: '最新12条历史' },
  { label: '已识别历史', value: '已识别历史' },
  { label: '未识别历史', value: '未识别历史' },
  { label: '所有历史', value: '所有历史' },
]

const STATUS_FILTERS = ['全部', '已添加订阅', '媒体库已存在', '订阅已存在', '评分不符合', '年份不符合', '未识别']

function statusTone(status: string): 'ok' | 'info' | 'warn' | 'err' | 'neutral' {
  switch (status) {
    case '已添加订阅':
      return 'ok'
    case '媒体库已存在':
    case '订阅已存在':
      return 'info'
    case '评分不符合':
    case '年份不符合':
    case '已识别未分类':
      return 'warn'
    case '未识别':
      return 'err'
    default:
      return 'neutral'
  }
}

function buildItemHref(item: HistoryRecord): string | null {
  if (item.tmdbid && item.tmdbid !== '0') {
    const kind = item.type === '电影' ? 'movie' : 'tv'
    return `https://www.themoviedb.org/${kind}/${encodeURIComponent(item.tmdbid)}`
  }
  if (item.doubanid && item.doubanid !== '0') {
    return `https://movie.douban.com/subject/${encodeURIComponent(item.doubanid)}`
  }
  return null
}

/**
 * DoubanRankPlus 豆瓣榜单Plus Go 原生插件面板（零独立 React 打包，复用主站 Quiet Workbench 原语）。
 */
export default function DoubanRankPlusPanel({ pluginId = 'DoubanRankPlus', sdk }: PluginPanelProps) {
  const { ui, api, toast, lucide, openLogModal } = sdk
  const {
    Surface,
    Button,
    Badge,
    StatusDot,
    Input,
    NumberInput,
    SearchInput,
    Select,
    Textarea,
    Label,
    Switch,
    InlineNote,
    ConfirmDialog,
    Tabs,
    TabsList,
    TabsTrigger,
    TabsContent,
    EmptyState,
  } = ui
  const {
    Sparkles,
    Play,
    Pause,
    FlaskConical,
    RefreshCw,
    Save,
    Trash2,
    ExternalLink,
    ScrollText,
    Download,
    Film,
    X,
    Check,
  } = lucide

  const base = `plugin/${encodeURIComponent(pluginId)}/action`

  const [config, setConfig] = useState<PluginConfig>(DEFAULT_CONFIG)
  const [presetRanks, setPresetRanks] = useState<PresetRank[]>([])
  const [history, setHistory] = useState<HistoryRecord[]>([])
  const [stats, setStats] = useState<any>({
    total: 0,
    recognized: 0,
    unrecognized: 0,
    added: 0,
    feeds_count: 0,
  })
  const [progress, setProgress] = useState<RunProgress>({ running: false })
  const [viewMode, setViewMode] = useState<string>('最新12条历史')
  const [statusFilter, setStatusFilter] = useState<string>('全部')
  const [searchQuery, setSearchQuery] = useState<string>('')
  const [busy, setBusy] = useState<string | null>(null)
  const [confirmClearMode, setConfirmClearMode] = useState<'all' | 'unrecognized' | null>(null)
  const [migrateMsg, setMigrateMsg] = useState<{ ok: boolean; text: string } | null>(null)
  const [failedPosters, setFailedPosters] = useState<Record<string, boolean>>({})

  const loadOverview = async (silent = false) => {
    if (!silent) setBusy('load')
    try {
      const res = await api.get(`${base}/overview`)
      const data = res?.data || {}
      // 静默轮询刷新仅更新运行态/统计/历史，不覆盖用户正在表单中编辑的未保存配置
      if (!silent && data.config && typeof data.config === 'object') {
        setConfig(prev => ({ ...prev, ...data.config }))
        if (data.config.history_type) {
          setViewMode(data.config.history_type)
        }
      }
      if (Array.isArray(data.preset_ranks)) setPresetRanks(data.preset_ranks)
      if (Array.isArray(data.history)) setHistory(data.history)
      if (data.stats) setStats(data.stats)
      if (data.progress) setProgress(data.progress)
    } catch (err: any) {
      if (!silent) toast.error(err?.message || '加载豆瓣榜单Plus 数据失败')
    } finally {
      if (!silent) setBusy(null)
    }
  }

  useEffect(() => {
    void loadOverview(false)
  }, [])

  // 运行中每 2 秒轮询进度（带防重入与卸载取消保护），完成后静默刷新统计与历史
  useEffect(() => {
    if (!progress.running) return
    let cancelled = false
    let inFlight = false
    const timer = window.setInterval(async () => {
      if (cancelled || inFlight) return
      inFlight = true
      try {
        const res = await api.get(`${base}/status`)
        if (cancelled) return
        const p: RunProgress = res?.data || { running: false }
        setProgress(p)
        if (!p.running) {
          void loadOverview(true)
          if (p.last_run?.message) {
            if (p.last_run.success) toast.success(p.last_run.message)
            else toast.warning(p.last_run.message)
          }
        }
      } catch {
        // 忽略瞬态轮询失败
      } finally {
        inFlight = false
      }
    }, 2000)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [progress.running, base])

  const saveConfig = async (runNow = false) => {
    setBusy(runNow ? 'save_run' : 'save')
    try {
      const payload = {
        ...config,
        vote: Number(config.vote) || 0,
        release_year: Number(config.release_year) || 0,
        onlyonce: runNow,
      }
      const res = await api.post(`${base}/config`, payload)
      if (res?.success === false) {
        toast.error(res?.message || '保存失败')
        return
      }
      if (res?.data) setConfig(prev => ({ ...prev, ...res.data }))
      toast.success(res?.message || '配置已保存')
      if (runNow) {
        setProgress(prev => ({ ...prev, running: true }))
      } else {
        void loadOverview(true)
      }
    } catch (err: any) {
      toast.error(err?.message || '保存配置失败')
    } finally {
      setBusy(null)
    }
  }

  const triggerRun = async (dryRun: boolean) => {
    setBusy(dryRun ? 'dry' : 'run')
    try {
      // Dry-Run 与真实刷新统一走异步模式，避免多榜单超过 35s UDS RPC 超时
      const res = await api.post(`${base}/run`, { dry_run: dryRun, async: true })
      if (res?.success === false) {
        toast.warning(res?.message || '执行失败')
        return
      }
      toast.success(res?.message || (dryRun ? '已启动 Dry-Run 模拟任务' : '已启动榜单刷新'))
      setProgress(prev => ({ ...prev, running: true }))
    } catch (err: any) {
      toast.error(err?.message || '触发运行失败')
    } finally {
      setBusy(null)
    }
  }

  const triggerStop = async () => {
    setBusy('stop')
    try {
      const res = await api.post(`${base}/stop`, {})
      toast.info(res?.message || '已发送停止信号')
      void loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '停止失败')
    } finally {
      setBusy(null)
    }
  }

  const deleteSingleHistory = async (unique: string) => {
    if (progress.running) {
      toast.warning('当前有刷新任务正在运行，请停止或等待完成后再删除历史')
      return
    }
    try {
      const res = await api.delete(`${base}/history?key=${encodeURIComponent(unique)}`)
      if (res?.success === false) {
        toast.error(res?.message || '删除失败')
        return
      }
      setHistory(prev => prev.filter(h => h.unique !== unique))
      toast.success('已删除该条历史记录')
      void loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '删除失败')
    }
  }

  const clearHistoryByMode = async (mode: 'all' | 'unrecognized') => {
    setBusy('clear')
    try {
      const res = await api.delete(`${base}/history?mode=${mode}`)
      if (res?.success === false) {
        toast.error(res?.message || '清理失败')
        return
      }
      toast.success(res?.message || '历史清理完成')
      void loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '清理失败')
    } finally {
      setBusy(null)
      setConfirmClearMode(null)
    }
  }

  const runMigration = async () => {
    if (progress.running) {
      toast.warning('当前有刷新任务正在运行，请停止或等待完成后再执行迁移')
      return
    }
    if (!config.migrate_from_url.trim() || !config.migrate_api_token.trim()) {
      toast.warning('请先填写原 MP 地址与原 MP API Token')
      return
    }
    setBusy('migrate')
    setMigrateMsg(null)
    try {
      const res = await api.post(`${base}/migrate`, {
        migrate_from_url: config.migrate_from_url.trim(),
        migrate_api_token: config.migrate_api_token.trim(),
      })
      const ok = res?.success !== false
      const msg = res?.message || (ok ? '迁移完成' : '迁移失败')
      setMigrateMsg({ ok, text: msg })
      if (ok) {
        toast.success(msg)
        void loadOverview(false)
      } else {
        toast.error(msg)
      }
    } catch (err: any) {
      const msg = err?.message || '迁移请求失败'
      setMigrateMsg({ ok: false, text: msg })
      toast.error(msg)
    } finally {
      setBusy(null)
    }
  }

  const toggleRank = (rankId: string) => {
    setConfig(prev => {
      const cur = Array.isArray(prev.ranks) ? prev.ranks : []
      const next = cur.includes(rankId) ? cur.filter(id => id !== rankId) : [...cur, rankId]
      return { ...prev, ranks: next }
    })
  }

  const displayedHistory = useMemo(() => {
    const q = searchQuery.trim().toLowerCase()
    let list = history
    if (viewMode === '已识别历史') {
      list = list.filter(h => h.status !== '未识别')
    } else if (viewMode === '未识别历史') {
      list = list.filter(h => h.status === '未识别')
    }
    if (statusFilter !== '全部') {
      list = list.filter(h => h.status === statusFilter)
    }
    if (q) {
      list = list.filter(
        h =>
          (h.title || '').toLowerCase().includes(q) ||
          (h.doubanid || '').toLowerCase().includes(q) ||
          (h.tmdbid || '').toLowerCase().includes(q),
      )
    }
    if (viewMode === '最新12条历史') {
      return list.slice(0, 12)
    }
    return list
  }, [history, viewMode, statusFilter, searchQuery])

  return (
    <div className="space-y-4">
      {/* 顶部状态与快捷操作栏 */}
      <Surface padding="sm" className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2 min-w-0">
          <span className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-md bg-[var(--tile-bg)] text-xs font-medium text-[var(--fg-primary)]">
            <StatusDot status={progress.running ? 'warn' : config.enabled ? 'ok' : 'idle'} pulse={progress.running} />
            <Sparkles className="h-3.5 w-3.5 text-[var(--accent-primary)]" />
            {progress.running
              ? `刷新中 (${progress.feed_index || 0}/${progress.feeds_total || 0}) ${progress.current_feed || ''}`
              : config.enabled
                ? `已启用 · Cron ${config.cron || '0 8 * * *'}`
                : '未启用定时刷新'}
          </span>
          {progress.running && (progress.items_total || 0) > 0 && (
            <Badge tone="info">
              条目 {progress.item_index}/{progress.items_total}
            </Badge>
          )}
          {!progress.running && progress.last_run?.message && (
            <span className="text-xs text-[var(--fg-secondary)] truncate max-w-[420px]">
              {progress.last_run.message}
            </span>
          )}
        </div>

        <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
          {progress.running ? (
            <Button size="xs" variant="danger" loading={busy === 'stop'} onClick={() => void triggerStop()}>
              <Pause className="h-3.5 w-3.5" /> 停止任务
            </Button>
          ) : (
            <>
              <Button size="xs" variant="tonal" loading={busy === 'dry'} onClick={() => void triggerRun(true)}>
                <FlaskConical className="h-3.5 w-3.5" /> Dry-Run 模拟
              </Button>
              <Button size="xs" variant="primary" loading={busy === 'run'} onClick={() => void triggerRun(false)}>
                <Play className="h-3.5 w-3.5" /> 立即刷新榜单
              </Button>
            </>
          )}
          <Button
            size="xs"
            variant="ghost"
            onClick={() => openLogModal?.({ scope: `plugin:${pluginId}` })}
            title="查看插件日志"
          >
            <ScrollText className="h-3.5 w-3.5" /> 日志
          </Button>
          <Button
            size="icon"
            variant="ghost"
            className="h-7 w-7"
            loading={busy === 'load'}
            onClick={() => void loadOverview(false)}
            title="刷新面板"
          >
            <RefreshCw className="h-3.5 w-3.5" />
          </Button>
        </div>
      </Surface>

      {/* 4 项统计 KPI 卡片 */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">历史总计数量</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--fg-primary)]">
            {stats.total ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">
            已添加订阅 {stats.added ?? 0} · 库已有 {stats.media_exists ?? 0}
          </div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">已识别数量</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--status-ok)]">
            {stats.recognized ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">
            订阅已有 {stats.sub_exists ?? 0} · 条件过滤 {stats.filtered ?? 0}
          </div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">未识别数量</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--status-warn)]">
            {stats.unrecognized ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">清理未识别后可触发重新识别</div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">已配置榜单数量</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--accent-primary)]">
            {stats.feeds_count ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">
            内置 {(config.ranks || []).length} 个 + 自定义 RSS
          </div>
        </Surface>
      </div>

      {/* 3 个主功能分段 Tab */}
      <Tabs defaultValue="history" className="space-y-3.5">
        <TabsList variant="segmented">
          <TabsTrigger value="history" variant="segmented">
            数据面板 ({history.length})
          </TabsTrigger>
          <TabsTrigger value="config" variant="segmented">
            榜单与过滤配置
          </TabsTrigger>
          <TabsTrigger value="migrate" variant="segmented">
            从旧 MP 迁移
          </TabsTrigger>
        </TabsList>

        {/* Tab 1: 数据面板 */}
        <TabsContent value="history">
          <Surface padding="md" className="space-y-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2.5">
              <div className="flex flex-wrap items-center gap-1.5">
                {HISTORY_VIEW_OPTIONS.map(opt => (
                  <button
                    key={opt.value}
                    type="button"
                    onClick={() => setViewMode(opt.value)}
                    className={`h-7 px-2.5 rounded-md text-xs font-medium transition-colors ${
                      viewMode === opt.value
                        ? 'bg-[var(--accent-primary)] text-white'
                        : 'bg-[var(--tile-bg)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]'
                    }`}
                  >
                    {opt.label}
                  </button>
                ))}
              </div>

              <div className="flex items-center gap-2 flex-wrap">
                <div className="w-48">
                  <SearchInput
                    value={searchQuery}
                    onValueChange={setSearchQuery}
                    placeholder="搜索标题 / TMDB / 豆瓣ID"
                  />
                </div>
                <Button
                  size="xs"
                  variant="tonal"
                  disabled={!stats.unrecognized || progress.running}
                  onClick={() => setConfirmClearMode('unrecognized')}
                >
                  <Trash2 className="h-3.5 w-3.5" /> 清未识别
                </Button>
                <Button
                  size="xs"
                  variant="ghost"
                  disabled={!history.length || progress.running}
                  onClick={() => setConfirmClearMode('all')}
                >
                  清空全部
                </Button>
              </div>
            </div>

            <div className="flex flex-wrap items-center gap-1.5">
              {STATUS_FILTERS.map(st => (
                <button
                  key={st}
                  type="button"
                  onClick={() => setStatusFilter(st)}
                  className={`h-6 px-2 rounded text-[11px] transition-colors border ${
                    statusFilter === st
                      ? 'border-[var(--accent-primary)] bg-[var(--accent-soft)] text-[var(--accent-primary)] font-medium'
                      : 'border-[var(--border-hairline)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]'
                  }`}
                >
                  {st}
                </button>
              ))}
            </div>

            {displayedHistory.length === 0 ? (
              <EmptyState
                icon={<Film className="h-8 w-8 opacity-40" />}
                title="暂无匹配的历史记录"
                description="在「榜单与过滤配置」勾选热门榜单或填写自定义 RSS 后点击「立即刷新榜单」。"
              />
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-3">
                {displayedHistory.map(item => {
                  const href = buildItemHref(item)
                  const posterKey = item.unique || item.poster || `${item.title}-${item.time_full}`
                  const showPoster = Boolean(item.poster) && !failedPosters[posterKey]
                  return (
                    <div
                      key={item.unique || `${item.title}-${item.time_full}`}
                      className="relative flex gap-3 p-2.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--tile-bg)] hover:border-[var(--border-subtle)] transition-colors"
                    >
                      <button
                        type="button"
                        disabled={progress.running}
                        onClick={() => void deleteSingleHistory(item.unique)}
                        title={progress.running ? '刷新任务运行期间不可删除历史' : '删除该条历史（下次刷新将重新处理）'}
                        className="absolute top-2 right-2 p-1 rounded text-[var(--fg-muted)] hover:text-[var(--status-err)] hover:bg-[var(--tile-hover-bg)] disabled:opacity-40 disabled:pointer-events-none"
                      >
                        <X className="h-3.5 w-3.5" />
                      </button>

                      <div
                        style={{ width: 74, height: 110 }}
                        className="w-[74px] h-[110px] shrink-0 rounded overflow-hidden bg-[var(--surface-recessed)] flex items-center justify-center"
                      >
                        {showPoster ? (
                          <img
                            src={item.poster}
                            alt={item.title}
                            loading="lazy"
                            referrerPolicy="no-referrer"
                            onError={() =>
                              setFailedPosters(prev => (prev[posterKey] ? prev : { ...prev, [posterKey]: true }))
                            }
                            className="w-full h-full object-cover"
                          />
                        ) : (
                          <Film className="h-6 w-6 text-[var(--fg-muted)] opacity-50" />
                        )}
                      </div>

                      <div className="min-w-0 flex-1 pr-5 flex flex-col justify-between">
                        <div>
                          <div className="flex items-center gap-1.5 min-w-0">
                            {href ? (
                              <a
                                href={href}
                                target="_blank"
                                rel="noreferrer"
                                className="text-sm font-medium text-[var(--fg-primary)] hover:text-[var(--accent-primary)] truncate inline-flex items-center gap-1"
                              >
                                <span className="truncate">{item.title}</span>
                                <ExternalLink className="h-3 w-3 shrink-0 opacity-60" />
                              </a>
                            ) : (
                              <span className="text-sm font-medium text-[var(--fg-primary)] truncate">
                                {item.title}
                              </span>
                            )}
                          </div>
                          <div className="mt-1 flex flex-wrap items-center gap-1.5 text-[11px] text-[var(--fg-secondary)]">
                            <span>{item.type || '未知'}</span>
                            <span>·</span>
                            <span className="font-mono">{item.year || '-'}</span>
                            <span>·</span>
                            <span className="font-mono text-[var(--status-warn)]">
                              ★ {Number(item.vote || 0).toFixed(1)}
                            </span>
                          </div>
                        </div>

                        <div className="mt-2 flex items-center justify-between gap-2">
                          <Badge tone={statusTone(item.status)}>{item.status}</Badge>
                          <span className="text-[11px] font-mono text-[var(--fg-muted)]">{item.time}</span>
                        </div>
                      </div>
                    </div>
                  )
                })}
              </div>
            )}
          </Surface>
        </TabsContent>

        {/* Tab 2: 榜单与过滤配置 */}
        <TabsContent value="config">
          <Surface padding="md" className="space-y-5">
            {/* 开关网格 */}
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5">
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px]">
                <span className="text-xs text-[var(--fg-primary)]">启用定时刷新</span>
                <Switch
                  checked={Boolean(config.enabled)}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, enabled: v }))}
                />
              </div>
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px]">
                <span className="text-xs text-[var(--fg-primary)]">使用宿主代理抓 RSS</span>
                <Switch
                  checked={Boolean(config.proxy)}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, proxy: v }))}
                />
              </div>
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px]">
                <span className="text-xs text-[var(--fg-primary)]">订阅剧集全季度</span>
                <Switch
                  checked={config.is_seasons_all !== false}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, is_seasons_all: v }))}
                />
              </div>
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px]">
                <span className="text-xs text-[var(--fg-primary)]">只订阅电影</span>
                <Switch
                  checked={Boolean(config.is_only_movies)}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, is_only_movies: v }))}
                />
              </div>
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px]">
                <span className="text-xs text-[var(--fg-primary)]">豆瓣限流时立即结束</span>
                <Switch
                  checked={Boolean(config.is_exit_ip_rate_limit)}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, is_exit_ip_rate_limit: v }))}
                />
              </div>
            </div>

            {/* 参数输入网格 */}
            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-3.5">
              <div className="space-y-1.5">
                <Label>执行周期 (5 位 Cron)</Label>
                <Input
                  value={config.cron}
                  onChange={(e: any) => setConfig(p => ({ ...p, cron: e.target.value }))}
                  placeholder="留空默认 0 8 * * *（每天 08:00）"
                />
                <div className="flex flex-wrap gap-1 pt-0.5">
                  {CRON_PRESETS.map(pr => (
                    <button
                      key={pr.value}
                      type="button"
                      onClick={() => setConfig(p => ({ ...p, cron: pr.value }))}
                      className="text-[11px] px-1.5 py-0.5 rounded bg-[var(--tile-bg)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]"
                    >
                      {pr.label}
                    </button>
                  ))}
                </div>
              </div>

              <div className="space-y-1.5">
                <Label>随机休眠范围 (秒)</Label>
                <Input
                  value={config.sleep_time}
                  onChange={(e: any) => setConfig(p => ({ ...p, sleep_time: e.target.value }))}
                  placeholder="默认 3,10（降低豆瓣访问频率）"
                />
              </div>

              <div className="space-y-1.5">
                <Label>最低评分过滤</Label>
                <NumberInput
                  min={0}
                  max={10}
                  step={0.1}
                  value={Number(config.vote ?? 0)}
                  onValueChange={(v: number) => setConfig(p => ({ ...p, vote: Number.isFinite(v) ? v : 0 }))}
                  placeholder="评分大于等于该值才订阅（0 不限）"
                />
              </div>

              <div className="space-y-1.5">
                <Label>最早上映年份</Label>
                <NumberInput
                  min={0}
                  max={2099}
                  step={1}
                  value={Number(config.release_year ?? 0)}
                  onValueChange={(v: number) =>
                    setConfig(p => ({ ...p, release_year: Number.isFinite(v) ? Math.trunc(v) : 0 }))
                  }
                  placeholder="年份大于等于该值才订阅（0 不限）"
                />
              </div>

              <div className="space-y-1.5">
                <Label>自定义 RSSHub 域名（可选）</Label>
                <Input
                  value={config.rsshub_host || ''}
                  onChange={(e: any) => setConfig(p => ({ ...p, rsshub_host: e.target.value }))}
                  placeholder="默认 https://rsshub.app（支持自建如 http://192.168.1.10:1200）"
                />
              </div>

              <div className="space-y-1.5">
                <Label>默认数据面板视图</Label>
                <Select
                  value={config.history_type}
                  onValueChange={(val: string) => setConfig(p => ({ ...p, history_type: val }))}
                  options={HISTORY_VIEW_OPTIONS}
                />
              </div>
            </div>

            {/* 8 大豆瓣热门榜单多选 */}
            <div className="space-y-2">
              <Label>内置豆瓣热门榜单（点击多选）</Label>
              <div className="flex flex-wrap gap-2">
                {presetRanks.map(rank => {
                  const selected = (config.ranks || []).includes(rank.id)
                  return (
                    <button
                      key={rank.id}
                      type="button"
                      onClick={() => toggleRank(rank.id)}
                      className={`inline-flex items-center gap-1.5 h-8 px-3 rounded-md text-xs border transition-colors ${
                        selected
                          ? 'border-[var(--accent-primary)] bg-[var(--accent-soft)] text-[var(--accent-primary)] font-medium'
                          : 'border-[var(--border-hairline)] bg-[var(--tile-bg)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]'
                      }`}
                    >
                      {selected && <Check className="h-3.5 w-3.5" />}
                      {rank.title}
                    </button>
                  )
                })}
              </div>
            </div>

            {/* 自定义 RSS 地址 */}
            <div className="space-y-2">
              <Label>自定义榜单 RSS 地址（每行一条）</Label>
              <Textarea
                rows={5}
                value={config.rss_addrs}
                onChange={(e: any) => setConfig(p => ({ ...p, rss_addrs: e.target.value }))}
                placeholder={`https://rsshub.app/douban/movie/ustop\nhttps://rsshub.app/douban/doulist/44852852;/movies#/tv#/anime;@movies@`}
              />
              <InlineNote tone="info">
                每行一个地址，完全兼容原版分号语法：第一个分号后为下载保存路径（可用 <code>#</code> 按 <code>电影#电视剧#动漫</code> 分流），第二个分号后可用 <code>@movies@</code> 或 <code>@tv@</code> 限定订阅类型（如 <code>url;;@tv@</code>）。
              </InlineNote>
            </div>

            <div className="flex items-center justify-end gap-2 pt-2 border-t border-[var(--border-hairline)]">
              <Button size="sm" variant="tonal" loading={busy === 'save_run'} onClick={() => void saveConfig(true)}>
                <Play className="h-3.5 w-3.5" /> 保存并立即运行
              </Button>
              <Button size="sm" variant="primary" loading={busy === 'save'} onClick={() => void saveConfig(false)}>
                <Save className="h-3.5 w-3.5" /> 保存配置
              </Button>
            </div>
          </Surface>
        </TabsContent>

        {/* Tab 3: 从旧 MP 迁移 */}
        <TabsContent value="migrate">
          <Surface padding="md" className="space-y-4">
            <InlineNote tone="info">
              可从旧版 Python MoviePilot（v1/v2）或另一台 Go 版实例直接迁移「豆瓣榜单Plus」的全部配置与历史去重记录。请确保原 MP 已安装并启用 <code>DoubanRankPlus</code> 插件。
            </InlineNote>

            <div className="grid grid-cols-1 md:grid-cols-2 gap-3.5">
              <div className="space-y-1.5">
                <Label>原 MP 地址</Label>
                <Input
                  value={config.migrate_from_url}
                  onChange={(e: any) => setConfig(p => ({ ...p, migrate_from_url: e.target.value }))}
                  placeholder="例如 http://192.168.1.10:3000"
                />
              </div>
              <div className="space-y-1.5">
                <Label>原 MP API Token</Label>
                <Input
                  type="text"
                  autoComplete="off"
                  className="font-mono text-xs mp-privacy"
                  value={config.migrate_api_token}
                  onChange={(e: any) => setConfig(p => ({ ...p, migrate_api_token: e.target.value }))}
                  placeholder="原 MP 的 API_TOKEN"
                />
              </div>
            </div>

            {migrateMsg && (
              <InlineNote tone={migrateMsg.ok ? 'ok' : 'err'}>{migrateMsg.text}</InlineNote>
            )}

            <div className="flex items-center justify-end gap-2">
              <Button
                size="sm"
                variant="primary"
                disabled={progress.running}
                loading={busy === 'migrate'}
                onClick={() => void runMigration()}
              >
                <Download className="h-3.5 w-3.5" /> 立即迁移配置与历史
              </Button>
            </div>
          </Surface>
        </TabsContent>
      </Tabs>

      {/* 清理历史确认弹窗 */}
      <ConfirmDialog
        open={confirmClearMode !== null}
        onOpenChange={(open: boolean) => {
          if (!open) setConfirmClearMode(null)
        }}
        title={confirmClearMode === 'all' ? '清空全部历史记录？' : '清理未识别历史记录？'}
        description={
          confirmClearMode === 'all'
            ? '清空后，下次刷新榜单时将重新识别并评估榜单中的所有条目（已存在的媒体库影片与订阅会自动跳过）。'
            : '仅删除状态为「未识别」的历史记录，方便下次刷新时重新尝试匹配识别。'
        }
        confirmText="确认清理"
        tone="danger"
        loading={busy === 'clear'}
        onConfirm={() => {
          if (confirmClearMode) void clearHistoryByMode(confirmClearMode)
        }}
      />
    </div>
  )
}
