import { useEffect, useMemo, useRef, useState } from 'react'

interface PluginPanelProps {
  pluginId: string
  sdk: any
}

interface ExtraRuleConfig {
  _eid?: string
  pattern: string
  userid: string
  msg: string
}

interface WeChatAppConfig {
  _uid?: string
  remark: string
  appid: number
  corpid: string
  appsecret: string
  has_secret?: boolean
  pattern: string
  extra_confs: ExtraRuleConfig[]
}

interface PluginConfig {
  enabled: boolean
  rebuild: boolean
  wechat_proxy: string
  history_days: number
  ignore_userid: string
  specify_confs: string
  wechat_confs: WeChatAppConfig[]
}

interface TokenStatus {
  appid: number
  remark?: string
  valid: boolean
  updated_at?: string
  expires_at?: string
  error?: string
}

interface ForwardHistoryRecord {
  id: string
  time: string
  appid: number
  remark?: string
  userid: string
  title: string
  text?: string
  kind?: string
  msg_type?: string
  success: boolean
  err_msg?: string
}

interface SimulationMatch {
  appid: number
  remark?: string
  kind: string
  pattern: string
  resolved_userid: string
  msg_type: string
  rendered_title: string
  note?: string
}

interface SimulationResult {
  skipped_channel?: boolean
  skip_reason?: string
  parsed_title?: string
  matches: SimulationMatch[]
}

const DEFAULT_EXAMPLE_APPS: WeChatAppConfig[] = [
  {
    remark: '入库消息',
    appid: 1000001,
    corpid: '',
    appsecret: '',
    pattern: '已入库|入库完成',
    extra_confs: [],
  },
  {
    remark: '站点签到数据统计',
    appid: 1000002,
    corpid: '',
    appsecret: '',
    pattern: '自动签到|自动登录|数据统计|刷流任务',
    extra_confs: [],
  },
]

const DEFAULT_CONFIG: PluginConfig = {
  enabled: false,
  rebuild: false,
  wechat_proxy: 'https://qyapi.weixin.qq.com',
  history_days: 7,
  ignore_userid: '',
  specify_confs: '',
  wechat_confs: DEFAULT_EXAMPLE_APPS,
}

const TEST_PRESETS = [
  {
    label: '模拟入库通知',
    title: '沙丘2 (2024) 已入库',
    text: '类型：电影\n大小：24.5 GB\n用户：alice',
    userid: 'alice',
    username: 'alice',
    image: '',
    channel: '',
  },
  {
    label: '模拟开始下载',
    title: '电视剧 追风者 (2024) S01 E01-E04 开始下载',
    text: '站点：TestPT\n大小：8.2 GB\n用户：alice\n来自下载器 qBittorrent',
    userid: 'alice',
    username: 'alice',
    image: '',
    channel: 'wechat',
  },
  {
    label: '模拟订阅完成',
    title: '追风者 (2024) S01 已完成订阅',
    text: '已集齐 38 集并归档完成',
    userid: '',
    username: 'alice',
    image: '',
    channel: '',
  },
  {
    label: '模拟站点签到',
    title: '站点自动签到汇总',
    text: '成功 12 个站点，失败 0 个站点',
    userid: '',
    username: '',
    image: '',
    channel: '',
  },
]

const CHANNEL_OPTIONS = [
  { label: '默认广播（空渠道）', value: '' },
  { label: '企业微信 (wechat)', value: 'wechat' },
  { label: 'Telegram (应被跳过)', value: 'telegram' },
]

function kindLabel(kind?: string): string {
  switch (kind) {
    case 'extra':
      return '额外消息'
    case 'test':
      return '测试发送'
    default:
      return '正则转发'
  }
}

function kindTone(kind?: string): 'ok' | 'info' | 'warn' | 'err' | 'neutral' {
  switch (kind) {
    case 'extra':
      return 'warn'
    case 'test':
      return 'neutral'
    default:
      return 'info'
  }
}

function stripAppsClientFields(apps: WeChatAppConfig[]) {
  return (apps || []).map(({ _uid: _u, has_secret: _hs, ...rest }) => ({
    ...rest,
    extra_confs: (Array.isArray(rest.extra_confs) ? rest.extra_confs : []).map(({ _eid: _e, ...exRest }) => exRest),
  }))
}

function serializeConfigComparable(cfg: PluginConfig, rawJsonMode: boolean, rawAppsJson: string): string {
  return JSON.stringify({
    enabled: Boolean(cfg.enabled),
    wechat_proxy: String(cfg.wechat_proxy || '').trim(),
    history_days: Number(cfg.history_days) || 7,
    ignore_userid: String(cfg.ignore_userid || ''),
    specify_confs: String(cfg.specify_confs || ''),
    wechat_confs: rawJsonMode ? rawAppsJson.trim() : JSON.stringify(stripAppsClientFields(cfg.wechat_confs)),
  })
}

/**
 * WeChatForward 微信消息转发 Go 原生插件面板（零独立 React 打包，复用主站 Quiet Workbench 设计系统）。
 */
export default function WeChatForwardPanel({ pluginId = 'WeChatForward', sdk }: PluginPanelProps) {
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
    UnsavedChangesBar,
    Tabs,
    TabsList,
    TabsTrigger,
    TabsContent,
    EmptyState,
  } = ui
  const {
    Activity,
    CheckCircle2,
    Edit3,
    FlaskConical,
    KeyRound,
    Play,
    Plus,
    RefreshCw,
    RotateCcw,
    Save,
    ScrollText,
    Trash2,
    X,
    XCircle,
    Zap,
  } = lucide

  const base = `plugin/${encodeURIComponent(pluginId)}/action`
  const uidCounterRef = useRef<number>(1)

  const nextUid = (prefix: string) => {
    const id = uidCounterRef.current++
    return `${prefix}-${id}`
  }

  const hydrateApps = (rawApps: any[]): WeChatAppConfig[] =>
    (Array.isArray(rawApps) ? rawApps : []).map((item: any) => ({
      _uid: typeof item?._uid === 'string' && item._uid ? item._uid : nextUid('app'),
      remark: String(item?.remark || ''),
      appid: Number(item?.appid) || 0,
      corpid: String(item?.corpid || ''),
      appsecret: String(item?.appsecret || ''),
      has_secret: Boolean(item?.has_secret || String(item?.appsecret || '') === '******'),
      pattern: String(item?.pattern || ''),
      extra_confs: (Array.isArray(item?.extra_confs) ? item.extra_confs : []).map((ex: any) => ({
        _eid: typeof ex?._eid === 'string' && ex._eid ? ex._eid : nextUid('ex'),
        pattern: String(ex?.pattern || ''),
        userid: String(ex?.userid || ''),
        msg: String(ex?.msg || ''),
      })),
    }))

  const [config, setConfig] = useState<PluginConfig>(() => ({
    ...DEFAULT_CONFIG,
    wechat_confs: hydrateApps(DEFAULT_EXAMPLE_APPS),
  }))
  const [savedConfig, setSavedConfig] = useState<PluginConfig | null>(null)
  const [rawJsonMode, setRawJsonMode] = useState<boolean>(false)
  const [rawAppsJson, setRawAppsJson] = useState<string>(() => JSON.stringify(DEFAULT_EXAMPLE_APPS, null, 2))
  const [tokenStatuses, setTokenStatuses] = useState<TokenStatus[]>([])
  const [history, setHistory] = useState<ForwardHistoryRecord[]>([])
  const [expandedHistoryIDs, setExpandedHistoryIDs] = useState<Record<string, boolean>>({})
  const [stats, setStats] = useState<any>({
    total: 0,
    today: 0,
    success: 0,
    failed: 0,
    extra: 0,
    apps_total: 0,
    apps_configured: 0,
    queue_len: 0,
  })
  const [busy, setBusy] = useState<string | null>(null)
  const [confirmClearAll, setConfirmClearAll] = useState<boolean>(false)
  const [confirmReloadDiscard, setConfirmReloadDiscard] = useState<boolean>(false)

  // 历史筛选状态
  const [appFilter, setAppFilter] = useState<string>('all')
  const [statusFilter, setStatusFilter] = useState<string>('all')
  const [kindFilter, setKindFilter] = useState<string>('all')
  const [searchQuery, setSearchQuery] = useState<string>('')

  // 规则推演与测试表单状态
  const [testTitle, setTestTitle] = useState<string>(TEST_PRESETS[0].title)
  const [testText, setTestText] = useState<string>(TEST_PRESETS[0].text)
  const [testUserID, setTestUserID] = useState<string>(TEST_PRESETS[0].userid)
  const [testUsername, setTestUsername] = useState<string>(TEST_PRESETS[0].username)
  const [testImage, setTestImage] = useState<string>('')
  const [testChannel, setTestChannel] = useState<string>('')
  const [testTargetApp, setTestTargetApp] = useState<string>('auto')
  const [simResult, setSimResult] = useState<SimulationResult | null>(null)

  const syncJsonFromApps = (apps: WeChatAppConfig[]) => {
    setRawAppsJson(JSON.stringify(stripAppsClientFields(apps), null, 2))
  }

  const isDirty = useMemo(() => {
    if (!savedConfig) return false
    const savedRaw = JSON.stringify(stripAppsClientFields(savedConfig.wechat_confs), null, 2)
    return (
      serializeConfigComparable(config, rawJsonMode, rawAppsJson) !==
      serializeConfigComparable(savedConfig, rawJsonMode, savedRaw)
    )
  }, [config, savedConfig, rawJsonMode, rawAppsJson])

  const savedAppIDSet = useMemo(() => {
    const s = new Set<number>()
    for (const app of savedConfig?.wechat_confs || []) {
      if (app.appid > 0) s.add(app.appid)
    }
    return s
  }, [savedConfig])

  const loadOverview = async (silent = false) => {
    if (!silent) setBusy('load')
    try {
      const res = await api.get(`${base}/overview`)
      if (res?.success === false) {
        if (!silent) toast.error(res?.message || '加载微信消息转发数据失败')
        return
      }
      const data = res?.data || {}
      if (!silent && data.config && typeof data.config === 'object') {
        const hydrated = hydrateApps(data.config.wechat_confs)
        const nextCfg: PluginConfig = {
          ...DEFAULT_CONFIG,
          ...data.config,
          wechat_confs: hydrated,
        }
        setConfig(nextCfg)
        setSavedConfig(nextCfg)
        syncJsonFromApps(hydrated)
      }
      if (Array.isArray(data.token_statuses)) setTokenStatuses(data.token_statuses)
      if (Array.isArray(data.history)) setHistory(data.history)
      if (data.stats) setStats(data.stats)
    } catch (err: any) {
      if (!silent) toast.error(err?.message || '加载微信消息转发数据失败')
    } finally {
      if (!silent) setBusy(null)
    }
  }

  useEffect(() => {
    void loadOverview(false)
  }, [])

  const tokenByAppID = useMemo(() => {
    const map: Record<number, TokenStatus> = {}
    for (const st of tokenStatuses) {
      map[st.appid] = st
    }
    return map
  }, [tokenStatuses])

  const appFilterOptions = useMemo(() => {
    const opts = [{ label: '全部应用', value: 'all' }]
    const seen = new Set<number>()
    for (const app of config.wechat_confs || []) {
      if (app.appid > 0 && !seen.has(app.appid)) {
        seen.add(app.appid)
        opts.push({ label: app.remark ? `${app.appid} (${app.remark})` : String(app.appid), value: String(app.appid) })
      }
    }
    for (const h of history) {
      if (h.appid > 0 && !seen.has(h.appid)) {
        seen.add(h.appid)
        opts.push({ label: h.remark ? `${h.appid} (${h.remark})` : String(h.appid), value: String(h.appid) })
      }
    }
    return opts
  }, [config.wechat_confs, history])

  const testAppOptions = useMemo(() => {
    const opts = [{ label: '按正则自动路由转发', value: 'auto' }]
    const seen = new Set<number>()
    for (const app of config.wechat_confs || []) {
      if (app.appid > 0 && !seen.has(app.appid)) {
        seen.add(app.appid)
        opts.push({
          label: app.remark ? `直发 ${app.appid} (${app.remark})` : `直发 ${app.appid}`,
          value: String(app.appid),
        })
      }
    }
    return opts
  }, [config.wechat_confs])

  useEffect(() => {
    if (testTargetApp === 'auto') return
    if (!testAppOptions.some(o => o.value === testTargetApp)) {
      setTestTargetApp('auto')
    }
  }, [testAppOptions, testTargetApp])

  const displayedHistory = useMemo(() => {
    const q = searchQuery.trim().toLowerCase()
    return history.filter(h => {
      if (appFilter !== 'all' && String(h.appid) !== appFilter) return false
      if (statusFilter === 'success' && !h.success) return false
      if (statusFilter === 'failed' && h.success) return false
      if (kindFilter !== 'all' && (h.kind || 'forward') !== kindFilter) return false
      if (q) {
        const hay = `${h.title || ''} ${h.text || ''} ${h.userid || ''} ${h.remark || ''} ${h.appid} ${h.err_msg || ''}`.toLowerCase()
        if (!hay.includes(q)) return false
      }
      return true
    })
  }, [history, appFilter, statusFilter, kindFilter, searchQuery])

  const switchEditorMode = (toRaw: boolean) => {
    if (toRaw === rawJsonMode) return
    if (toRaw) {
      syncJsonFromApps(config.wechat_confs || [])
      setRawJsonMode(true)
      return
    }
    try {
      const parsed = JSON.parse(rawAppsJson.trim() || '[]')
      if (!Array.isArray(parsed)) {
        toast.error('JSON 根节点必须为数组 []')
        return
      }
      const normalized = hydrateApps(parsed)
      setConfig(prev => ({ ...prev, wechat_confs: normalized }))
      setRawJsonMode(false)
    } catch (err: any) {
      toast.error(`JSON 格式错误，无法切换可视化模式: ${err?.message || ''}`)
    }
  }

  const discardDraft = () => {
    if (!savedConfig) return
    const cloned = hydrateApps(savedConfig.wechat_confs)
    setConfig({ ...savedConfig, wechat_confs: cloned })
    syncJsonFromApps(cloned)
    toast.info('已放弃未保存的更改')
  }

  const updateAppAt = (index: number, patch: Partial<WeChatAppConfig>) => {
    setConfig(prev => {
      const list = [...(prev.wechat_confs || [])]
      list[index] = { ...list[index], ...patch }
      return { ...prev, wechat_confs: list }
    })
  }

  const addNewApp = () => {
    setConfig(prev => {
      const cur = prev.wechat_confs || []
      const maxID = cur.reduce((acc, a) => (a.appid > acc ? a.appid : acc), 1000000)
      const next: WeChatAppConfig = {
        _uid: nextUid('app'),
        remark: `应用 ${cur.length + 1}`,
        appid: maxID + 1,
        corpid: '',
        appsecret: '',
        has_secret: false,
        pattern: '',
        extra_confs: [],
      }
      return { ...prev, wechat_confs: [...cur, next] }
    })
  }

  const removeAppAt = (index: number) => {
    setConfig(prev => ({
      ...prev,
      wechat_confs: (prev.wechat_confs || []).filter((_, i) => i !== index),
    }))
  }

  const addExtraRule = (appIdx: number) => {
    setConfig(prev => {
      const list = [...(prev.wechat_confs || [])]
      const target = list[appIdx]
      if (!target) return prev
      const extras = [
        ...(target.extra_confs || []),
        { _eid: nextUid('ex'), pattern: '开始下载', userid: '', msg: '{name} 后台下载任务已提交，请耐心等候入库通知。' },
      ]
      list[appIdx] = { ...target, extra_confs: extras }
      return { ...prev, wechat_confs: list }
    })
  }

  const updateExtraRule = (appIdx: number, exIdx: number, patch: Partial<ExtraRuleConfig>) => {
    setConfig(prev => {
      const list = [...(prev.wechat_confs || [])]
      const target = list[appIdx]
      if (!target) return prev
      const extras = [...(target.extra_confs || [])]
      extras[exIdx] = { ...extras[exIdx], ...patch }
      list[appIdx] = { ...target, extra_confs: extras }
      return { ...prev, wechat_confs: list }
    })
  }

  const removeExtraRule = (appIdx: number, exIdx: number) => {
    setConfig(prev => {
      const list = [...(prev.wechat_confs || [])]
      const target = list[appIdx]
      if (!target) return prev
      list[appIdx] = { ...target, extra_confs: (target.extra_confs || []).filter((_, i) => i !== exIdx) }
      return { ...prev, wechat_confs: list }
    })
  }

  const saveConfig = async (rebuildTokens = false) => {
    let appsPayload: any = stripAppsClientFields(config.wechat_confs)
    if (rawJsonMode) {
      try {
        const parsed = JSON.parse(rawAppsJson.trim() || '[]')
        if (!Array.isArray(parsed)) {
          toast.error('微信应用配置 JSON 必须为数组')
          return
        }
        appsPayload = parsed
      } catch (err: any) {
        toast.error(`微信应用配置 JSON 解析失败: ${err?.message || ''}`)
        return
      }
    }

    setBusy(rebuildTokens ? 'save_rebuild' : 'save')
    try {
      const payload = {
        ...config,
        history_days: Number(config.history_days) || 7,
        rebuild: rebuildTokens,
        wechat_confs: appsPayload,
      }
      const res = await api.post(`${base}/config`, payload)
      if (res?.success === false) {
        toast.error(res?.message || '保存配置失败')
        return
      }
      if (res?.data && typeof res.data === 'object') {
        const hydrated = hydrateApps(res.data.wechat_confs)
        const saved: PluginConfig = {
          ...DEFAULT_CONFIG,
          ...res.data,
          wechat_confs: hydrated,
        }
        setConfig(saved)
        setSavedConfig(saved)
        syncJsonFromApps(hydrated)
      }
      toast.success(res?.message || '配置已保存')
      await loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '保存配置失败')
    } finally {
      setBusy(null)
    }
  }

  const triggerRebuildTokens = async (appid = 0) => {
    if (isDirty) {
      toast.warning('当前配置存在未保存更改，请先保存后再刷新 Token')
      return
    }
    setBusy(appid > 0 ? `rebuild_${appid}` : 'rebuild')
    try {
      const res = await api.post(`${base}/rebuild-tokens`, { appid })
      if (res?.success === false) {
        toast.warning(res?.message || '部分或全部 Token 刷新失败')
      } else {
        toast.success(res?.message || 'Token 缓存已刷新')
      }
      await loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '刷新 Token 失败')
    } finally {
      setBusy(null)
    }
  }

  const runTestAction = async (dryRun: boolean) => {
    if (!testTitle.trim()) {
      toast.warning('请填写测试消息标题')
      return
    }
    setBusy(dryRun ? 'sim' : 'send')
    try {
      const res = await api.post(`${base}/test-send`, {
        dry_run: dryRun,
        appid: !dryRun && testTargetApp !== 'auto' ? Number(testTargetApp) || 0 : 0,
        channel: testChannel,
        title: testTitle.trim(),
        text: testText,
        image: testImage.trim(),
        userid: testUserID.trim(),
        username: testUsername.trim(),
      })
      if (dryRun) {
        if (res?.success === false) {
          toast.error(res?.message || '规则推演失败')
          return
        }
        setSimResult(res?.data || null)
        toast.info(res?.message || '规则推演完成')
      } else {
        if (res?.success === false) {
          toast.error(res?.message || '测试发送失败')
        } else {
          toast.success(res?.message || '测试消息已发送')
        }
        await loadOverview(true)
      }
    } catch (err: any) {
      toast.error(err?.message || (dryRun ? '规则推演失败' : '测试发送失败'))
    } finally {
      setBusy(null)
    }
  }

  const deleteHistoryItem = async (id: string) => {
    try {
      const res = await api.delete(`${base}/history?id=${encodeURIComponent(id)}`)
      if (res?.success === false) {
        toast.error(res?.message || '删除失败')
        return
      }
      setHistory(prev => prev.filter(h => h.id !== id))
      toast.success('已删除该条转发历史')
      void loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '删除失败')
    }
  }

  const clearAllHistory = async () => {
    setBusy('clear')
    try {
      const res = await api.delete(`${base}/history?mode=all`)
      if (res?.success === false) {
        toast.error(res?.message || '清空失败')
        return
      }
      toast.success(res?.message || '已清空转发历史')
      await loadOverview(true)
    } catch (err: any) {
      toast.error(err?.message || '清空失败')
    } finally {
      setBusy(null)
      setConfirmClearAll(false)
    }
  }

  const handleRefreshClick = () => {
    if (isDirty) {
      setConfirmReloadDiscard(true)
      return
    }
    void loadOverview(false)
  }

  return (
    <div className="space-y-4">
      {/* 顶部状态与快捷操作栏 */}
      <Surface padding="sm" className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2 min-w-0">
          <span className="inline-flex items-center gap-1.5 h-7 px-2.5 rounded-md bg-[var(--tile-bg)] text-xs font-medium text-[var(--fg-primary)]">
            <StatusDot status={config.enabled ? 'ok' : 'idle'} />
            <Activity className="h-3.5 w-3.5 text-[var(--accent-text)]" />
            {config.enabled ? '正在监听 notice.message 通知事件' : '未启用微信消息转发'}
          </span>
          <Badge tone="info" className="mp-privacy">
            代理 {config.wechat_proxy || 'https://qyapi.weixin.qq.com'}
          </Badge>
          {(stats.queue_len || 0) > 0 && <Badge tone="warn">排队中 {stats.queue_len}</Badge>}
        </div>

        <div className="flex items-center gap-1.5 shrink-0 flex-wrap">
          <Button
            size="xs"
            variant="tonal"
            disabled={busy !== null || isDirty}
            loading={busy === 'rebuild'}
            onClick={() => void triggerRebuildTokens(0)}
            title={isDirty ? '请先保存当前配置更改后再重建 Token' : '强制刷新全部应用的 access_token'}
          >
            <KeyRound className="h-3.5 w-3.5" /> 重建 Token 缓存
          </Button>
          <Button
            size="xs"
            variant="ghost"
            onClick={() => openLogModal?.({ scope: `plugin:${pluginId}` })}
            title="查看插件日志"
            aria-label="查看插件日志"
          >
            <ScrollText className="h-3.5 w-3.5" /> 日志
          </Button>
          <Button
            size="icon"
            variant="ghost"
            className="h-7 w-7"
            disabled={busy !== null}
            loading={busy === 'load'}
            onClick={handleRefreshClick}
            title="刷新面板"
            aria-label="刷新面板"
          >
            <RefreshCw className="h-3.5 w-3.5" />
          </Button>
        </div>
      </Surface>

      {/* 4 项统计 KPI 卡片 */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">转发历史总计</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--fg-primary)]">
            {stats.total ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">
            今日 {stats.today ?? 0} 条 · 保留 {config.history_days || 7} 天
          </div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">转发成功</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--status-ok)]">
            {stats.success ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">含额外消息 {stats.extra ?? 0} 条</div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">转发失败</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--status-warn)]">
            {stats.failed ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">Token 过期时自动刷新重试 3 次</div>
        </Surface>
        <Surface padding="md">
          <div className="text-xs text-[var(--fg-muted)]">企业微信应用</div>
          <div className="mt-1 text-2xl font-semibold font-mono tabular-nums text-[var(--accent-text)]">
            {stats.apps_configured ?? 0}/{stats.apps_total ?? 0}
          </div>
          <div className="mt-0.5 text-[11px] text-[var(--fg-secondary)]">已填写 CorpID + AppSecret</div>
        </Surface>
      </div>

      {/* 3 个主分段 Tab */}
      <Tabs defaultValue="history" className="space-y-3.5">
        <TabsList variant="segmented">
          <TabsTrigger value="history" variant="segmented">
            转发历史 ({history.length})
          </TabsTrigger>
          <TabsTrigger value="config" variant="segmented">
            转发规则与微信应用{isDirty ? ' *' : ''}
          </TabsTrigger>
          <TabsTrigger value="test" variant="segmented">
            规则推演与测试
          </TabsTrigger>
        </TabsList>

        {/* Tab 1: 转发历史 */}
        <TabsContent value="history">
          <Surface padding="md" className="space-y-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2.5">
              <div className="flex flex-wrap items-center gap-2">
                <div className="w-44">
                  <Select value={appFilter} onValueChange={setAppFilter} options={appFilterOptions} size="sm" />
                </div>
                <div className="flex items-center gap-1" role="group" aria-label="按发送状态筛选">
                  {[
                    { label: '全部状态', value: 'all' },
                    { label: '成功', value: 'success' },
                    { label: '失败', value: 'failed' },
                  ].map(st => (
                    <button
                      key={st.value}
                      type="button"
                      aria-pressed={statusFilter === st.value}
                      onClick={() => setStatusFilter(st.value)}
                      className={`h-7 px-2.5 rounded-md text-xs transition-colors ${
                        statusFilter === st.value
                          ? 'bg-[var(--accent-primary)] text-[var(--accent-fg)] font-medium'
                          : 'bg-[var(--tile-bg)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]'
                      }`}
                    >
                      {st.label}
                    </button>
                  ))}
                </div>
                <div className="flex items-center gap-1" role="group" aria-label="按消息类型筛选">
                  {[
                    { label: '全部类型', value: 'all' },
                    { label: '正则转发', value: 'forward' },
                    { label: '额外消息', value: 'extra' },
                    { label: '测试', value: 'test' },
                  ].map(k => (
                    <button
                      key={k.value}
                      type="button"
                      aria-pressed={kindFilter === k.value}
                      onClick={() => setKindFilter(k.value)}
                      className={`h-6 px-2 rounded text-[11px] border transition-colors ${
                        kindFilter === k.value
                          ? 'border-[var(--accent-primary)] bg-[var(--accent-soft)] text-[var(--accent-text)] font-medium'
                          : 'border-[var(--border-hairline)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)]'
                      }`}
                    >
                      {k.label}
                    </button>
                  ))}
                </div>
              </div>

              <div className="flex items-center gap-2">
                <div className="w-48">
                  <SearchInput
                    value={searchQuery}
                    onValueChange={setSearchQuery}
                    placeholder="搜索标题 / 正文 / 用户"
                  />
                </div>
                <Button
                  size="xs"
                  variant="ghost"
                  disabled={!history.length || busy !== null}
                  onClick={() => setConfirmClearAll(true)}
                >
                  <Trash2 className="h-3.5 w-3.5" /> 清空历史
                </Button>
              </div>
            </div>

            {displayedHistory.length === 0 ? (
              <EmptyState
                icon={<Activity className="h-8 w-8 opacity-40" />}
                title="暂无转发历史记录"
                description="在「转发规则与微信应用」配置企业微信应用与匹配正则并开启转发后，系统通知将自动记录在此。"
              />
            ) : (
              <div className="space-y-2">
                {displayedHistory.map(item => {
                  const isExpanded = Boolean(expandedHistoryIDs[item.id])
                  const isLongText = Boolean(item.text && (item.text.length > 140 || item.text.split('\n').length > 3))
                  return (
                    <div
                      key={item.id}
                      className="relative p-3 rounded-lg border border-[var(--border-hairline)] bg-[var(--tile-bg)] hover:border-[var(--border-subtle)] transition-colors"
                    >
                      <button
                        type="button"
                        onClick={() => void deleteHistoryItem(item.id)}
                        title="删除此条记录"
                        aria-label={`删除转发历史 ${item.title}`}
                        className="absolute top-2.5 right-2.5 p-1 rounded text-[var(--fg-muted)] hover:text-[var(--status-err)] hover:bg-[var(--tile-hover-bg)]"
                      >
                        <X className="h-3.5 w-3.5" />
                      </button>

                      <div className="flex flex-wrap items-center gap-2 pr-7">
                        <Badge tone={item.success ? 'ok' : 'err'}>{item.success ? '成功' : '失败'}</Badge>
                        <Badge tone={kindTone(item.kind)}>{kindLabel(item.kind)}</Badge>
                        <span className="text-xs font-mono text-[var(--fg-secondary)]">
                          AppID {item.appid}
                          {item.remark ? ` (${item.remark})` : ''}
                        </span>
                        <span className="text-xs text-[var(--fg-muted)]">→</span>
                        <span className="text-xs font-mono text-[var(--fg-primary)]">{item.userid || '@all'}</span>
                        <span className="text-[11px] font-mono text-[var(--fg-muted)] ml-auto">{item.time}</span>
                      </div>

                      <div className="mt-1.5 text-sm font-medium text-[var(--fg-primary)] break-words">
                        {item.title}
                      </div>
                      {item.text && (
                        <div className="mt-1">
                          <div
                            className={`text-xs text-[var(--fg-secondary)] whitespace-pre-wrap break-words ${
                              isExpanded ? '' : 'line-clamp-3'
                            }`}
                          >
                            {item.text}
                          </div>
                          {isLongText && (
                            <button
                              type="button"
                              onClick={() =>
                                setExpandedHistoryIDs(prev => ({ ...prev, [item.id]: !prev[item.id] }))
                              }
                              className="mt-1 text-[11px] text-[var(--accent-text)] hover:underline"
                            >
                              {isExpanded ? '收起正文' : '展开全文'}
                            </button>
                          )}
                        </div>
                      )}
                      {!item.success && item.err_msg && (
                        <div className="mt-1.5 text-xs font-mono text-[var(--status-err)] bg-[var(--surface-recessed)] px-2 py-1 rounded">
                          {item.err_msg}
                        </div>
                      )}
                    </div>
                  )
                })}
              </div>
            )}
          </Surface>
        </TabsContent>

        {/* Tab 2: 转发规则与微信应用 */}
        <TabsContent value="config">
          <Surface padding="md" className="space-y-5">
            {/* 基础开关与全局参数 */}
            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-3.5">
              <div className="mp-switch-card flex items-center justify-between gap-2 min-h-[40px] self-end">
                <span id="wcf-enabled-label" className="text-xs font-medium text-[var(--fg-primary)]">
                  开启微信消息转发
                </span>
                <Switch
                  aria-labelledby="wcf-enabled-label"
                  checked={Boolean(config.enabled)}
                  onCheckedChange={(v: boolean) => setConfig(p => ({ ...p, enabled: v }))}
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="wcf-history-days">保留历史天数 (1-365)</Label>
                <NumberInput
                  id="wcf-history-days"
                  min={1}
                  max={365}
                  step={1}
                  value={Number(config.history_days || 7)}
                  onValueChange={(v: number) =>
                    setConfig(p => ({ ...p, history_days: Number.isFinite(v) ? Math.max(1, Math.trunc(v)) : 7 }))
                  }
                />
              </div>

              <div className="space-y-1.5 lg:col-span-2">
                <Label htmlFor="wcf-proxy">企业微信 API 代理地址</Label>
                <Input
                  id="wcf-proxy"
                  className="mp-privacy"
                  value={config.wechat_proxy}
                  onChange={(e: any) => setConfig(p => ({ ...p, wechat_proxy: e.target.value }))}
                  placeholder="https://qyapi.weixin.qq.com（支持自建内网反代）"
                />
              </div>
            </div>

            <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
              <div className="space-y-1.5">
                <Label htmlFor="wcf-ignore-userid">忽略 userid 正则（匹配标题时强制发给 @all）</Label>
                <Input
                  id="wcf-ignore-userid"
                  value={config.ignore_userid}
                  onChange={(e: any) => setConfig(p => ({ ...p, ignore_userid: e.target.value }))}
                  placeholder="例如：开始下载|添加下载任务失败"
                />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="wcf-specify-confs">特定消息指定用户（每行一条：title正则 &gt; text或title正则 &gt; userid）</Label>
                <Textarea
                  id="wcf-specify-confs"
                  rows={2}
                  value={config.specify_confs}
                  onChange={(e: any) => setConfig(p => ({ ...p, specify_confs: e.target.value }))}
                  placeholder={`# 以 # 开头的行为注释\n开始下载 > 动漫 > alice`}
                />
              </div>
            </div>

            {/* 微信应用配置区（支持可视化卡片与 JSON 源码双向切换） */}
            <div className="space-y-3 pt-2 border-t border-[var(--border-hairline)]">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div className="text-sm font-medium text-[var(--fg-primary)]">企业微信应用与正则映射 (wechat_confs)</div>
                  <div className="text-xs text-[var(--fg-muted)]">
                    支持多个企业微信应用独立匹配标题正则与自定义额外消息；AppSecret 仅存储于服务端配置库，前端仅展示脱敏占位。
                  </div>
                </div>
                <div className="flex items-center gap-1.5 flex-wrap">
                  <Button
                    size="xs"
                    variant={rawJsonMode ? 'ghost' : 'tonal'}
                    onClick={() => switchEditorMode(false)}
                  >
                    <Edit3 className="h-3.5 w-3.5" /> 可视化编辑
                  </Button>
                  <Button
                    size="xs"
                    variant={rawJsonMode ? 'tonal' : 'ghost'}
                    onClick={() => switchEditorMode(true)}
                  >
                    JSON 源码
                  </Button>
                  {!rawJsonMode && (
                    <Button size="xs" variant="primary" onClick={addNewApp}>
                      <Plus className="h-3.5 w-3.5" /> 新增应用
                    </Button>
                  )}
                </div>
              </div>

              {rawJsonMode ? (
                <div className="space-y-2">
                  <Textarea
                    aria-label="企业微信应用配置 JSON 源码"
                    rows={16}
                    className="font-mono text-xs mp-privacy"
                    value={rawAppsJson}
                    onChange={(e: any) => setRawAppsJson(e.target.value)}
                    placeholder={JSON.stringify(DEFAULT_EXAMPLE_APPS, null, 2)}
                  />
                  <InlineNote tone="info">
                    兼容直接粘贴原 Python 版 <code>wechat_confs</code> JSON 数组；保持未变更应用的{' '}
                    <code>"appsecret": "******"</code> 将自动保留已保存的真实密钥（修改 appid 或 corpid 需重填密钥）。
                  </InlineNote>
                </div>
              ) : (
                <div className="space-y-3">
                  {(config.wechat_confs || []).length === 0 ? (
                    <EmptyState
                      icon={<Zap className="h-7 w-7 opacity-40" />}
                      title="暂未添加企业微信应用"
                      description="点击右上角「新增应用」添加一个企业微信应用目标。"
                    />
                  ) : (
                    (config.wechat_confs || []).map((app, idx) => {
                      const appKey = app._uid || `app-fallback-${idx}`
                      const tk = tokenByAppID[app.appid]
                      const canRebuildSingle =
                        !isDirty &&
                        savedAppIDSet.has(app.appid) &&
                        Boolean(app.appid && app.corpid && app.appsecret) &&
                        busy === null
                      return (
                        <div
                          key={appKey}
                          className="p-3.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--tile-bg)] space-y-3"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex items-center gap-2 flex-wrap">
                              <span className="text-xs font-semibold text-[var(--fg-primary)]">
                                #{idx + 1} {app.remark || `应用 ${app.appid}`}
                              </span>
                              {tk?.valid ? (
                                <Badge tone="ok">Token 有效 · 至 {tk.expires_at}</Badge>
                              ) : (
                                <Badge tone="neutral">Token 未缓存</Badge>
                              )}
                            </div>
                            <div className="flex items-center gap-1.5">
                              <Button
                                size="xs"
                                variant="ghost"
                                disabled={!canRebuildSingle}
                                loading={busy === `rebuild_${app.appid}`}
                                onClick={() => void triggerRebuildTokens(app.appid)}
                                title={
                                  isDirty || !savedAppIDSet.has(app.appid)
                                    ? '请先保存配置后再刷新该应用 Token'
                                    : '刷新当前应用 access_token'
                                }
                              >
                                <RotateCcw className="h-3 w-3" /> 刷新 Token
                              </Button>
                              <Button
                                size="xs"
                                variant="ghost"
                                onClick={() => removeAppAt(idx)}
                                title={`删除应用 ${app.remark || app.appid}`}
                                aria-label={`删除应用 ${app.remark || app.appid}`}
                              >
                                <Trash2 className="h-3.5 w-3.5 text-[var(--status-err)]" />
                              </Button>
                            </div>
                          </div>

                          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-3">
                            <div className="space-y-1">
                              <Label htmlFor={`${appKey}-remark`}>备注名称 (remark)</Label>
                              <Input
                                id={`${appKey}-remark`}
                                value={app.remark}
                                onChange={(e: any) => updateAppAt(idx, { remark: e.target.value })}
                                placeholder="例如：入库消息"
                              />
                            </div>
                            <div className="space-y-1">
                              <Label htmlFor={`${appKey}-appid`}>应用 AgentID (appid)</Label>
                              <NumberInput
                                id={`${appKey}-appid`}
                                min={1}
                                step={1}
                                value={Number(app.appid || 0)}
                                onValueChange={(v: number) =>
                                  updateAppAt(idx, { appid: Number.isFinite(v) ? Math.trunc(v) : 0 })
                                }
                              />
                            </div>
                            <div className="space-y-1">
                              <Label htmlFor={`${appKey}-corpid`}>企业 ID (corpid)</Label>
                              <Input
                                id={`${appKey}-corpid`}
                                type="text"
                                autoComplete="off"
                                className="font-mono text-xs mp-privacy"
                                value={app.corpid}
                                onChange={(e: any) => updateAppAt(idx, { corpid: e.target.value })}
                                placeholder="wwxxxxxxxxxxxxxxxx"
                              />
                            </div>
                            <div className="space-y-1">
                              <Label htmlFor={`${appKey}-secret`}>应用 Secret (appsecret)</Label>
                              <Input
                                id={`${appKey}-secret`}
                                type="text"
                                autoComplete="off"
                                className="font-mono text-xs mp-privacy"
                                value={app.appsecret}
                                onChange={(e: any) =>
                                  updateAppAt(idx, { appsecret: e.target.value, has_secret: e.target.value !== '' })
                                }
                                placeholder={app.has_secret ? '已保存（留 ****** 保持不变）' : '填写企业微信应用 Secret'}
                              />
                            </div>
                          </div>

                          <div className="space-y-1">
                            <Label htmlFor={`${appKey}-pattern`}>标题匹配正则 (pattern)</Label>
                            <Input
                              id={`${appKey}-pattern`}
                              className="font-mono text-xs"
                              value={app.pattern}
                              onChange={(e: any) => updateAppAt(idx, { pattern: e.target.value })}
                              placeholder="例如：已入库|入库完成|自动签到"
                            />
                          </div>

                          {/* 额外消息规则列表 */}
                          <div className="space-y-2 pt-2 border-t border-[var(--border-hairline)]">
                            <div className="flex items-center justify-between gap-2">
                              <span className="text-xs font-medium text-[var(--fg-secondary)]">
                                自定义额外消息 (extra_confs, {(app.extra_confs || []).length} 条)
                              </span>
                              <Button size="xs" variant="ghost" onClick={() => addExtraRule(idx)}>
                                <Plus className="h-3 w-3" /> 添加额外消息
                              </Button>
                            </div>
                            {(app.extra_confs || []).map((ex, exIdx) => {
                              const exKey = ex._eid || `${appKey}-ex-${exIdx}`
                              return (
                                <div
                                  key={exKey}
                                  className="grid grid-cols-1 md:grid-cols-12 gap-2 items-end p-2 rounded bg-[var(--surface-recessed)]"
                                >
                                  <div className="md:col-span-3 space-y-1">
                                    <Label htmlFor={`${exKey}-pat`}>触发正则 (pattern)</Label>
                                    <Input
                                      id={`${exKey}-pat`}
                                      className="font-mono text-xs"
                                      value={ex.pattern}
                                      onChange={(e: any) => updateExtraRule(idx, exIdx, { pattern: e.target.value })}
                                      placeholder="开始下载 / 已完成订阅"
                                    />
                                  </div>
                                  <div className="md:col-span-3 space-y-1">
                                    <Label htmlFor={`${exKey}-user`}>目标用户 (逗号分隔)</Label>
                                    <Input
                                      id={`${exKey}-user`}
                                      value={ex.userid}
                                      onChange={(e: any) => updateExtraRule(idx, exIdx, { userid: e.target.value })}
                                      placeholder="alice,bob"
                                    />
                                  </div>
                                  <div className="md:col-span-5 space-y-1">
                                    <Label htmlFor={`${exKey}-msg`}>额外消息内容（支持 {'{name}'}）</Label>
                                    <Input
                                      id={`${exKey}-msg`}
                                      value={ex.msg}
                                      onChange={(e: any) => updateExtraRule(idx, exIdx, { msg: e.target.value })}
                                      placeholder="{name} 后台下载任务已提交，请耐心等候入库通知。"
                                    />
                                  </div>
                                  <div className="md:col-span-1 flex justify-end">
                                    <Button
                                      size="xs"
                                      variant="ghost"
                                      onClick={() => removeExtraRule(idx, exIdx)}
                                      title="删除该条额外消息规则"
                                      aria-label={`删除第 ${exIdx + 1} 条额外消息规则`}
                                    >
                                      <X className="h-3.5 w-3.5 text-[var(--status-err)]" />
                                    </Button>
                                  </div>
                                </div>
                              )
                            })}
                          </div>
                        </div>
                      )
                    })
                  )}
                </div>
              )}
            </div>

            <div className="flex items-center justify-end gap-2 pt-2 border-t border-[var(--border-hairline)]">
              <Button
                size="sm"
                variant="tonal"
                disabled={busy !== null}
                loading={busy === 'save_rebuild'}
                onClick={() => void saveConfig(true)}
              >
                <KeyRound className="h-3.5 w-3.5" /> 保存并重建 Token
              </Button>
              <Button
                size="sm"
                variant="primary"
                disabled={busy !== null}
                loading={busy === 'save'}
                onClick={() => void saveConfig(false)}
              >
                <Save className="h-3.5 w-3.5" /> 保存配置
              </Button>
            </div>
          </Surface>

          {UnsavedChangesBar && (
            <UnsavedChangesBar
              visible={isDirty}
              saving={busy === 'save' || busy === 'save_rebuild'}
              saveDisabled={busy !== null}
              onSave={() => void saveConfig(false)}
              onDiscard={discardDraft}
              saveText="保存配置"
              discardText="放弃更改"
            />
          )}
        </TabsContent>

        {/* Tab 3: 规则推演与测试 */}
        <TabsContent value="test">
          <Surface padding="md" className="space-y-4">
            {isDirty && (
              <InlineNote tone="warn">
                当前「转发规则与微信应用」存在尚未保存的草稿修改；下方规则推演与测试发送均按服务端已保存规则执行，建议先保存配置。
              </InlineNote>
            )}

            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-xs text-[var(--fg-muted)] mr-1">快捷样例：</span>
              {TEST_PRESETS.map(pr => (
                <button
                  key={pr.label}
                  type="button"
                  onClick={() => {
                    setTestTitle(pr.title)
                    setTestText(pr.text)
                    setTestUserID(pr.userid)
                    setTestUsername(pr.username)
                    setTestImage(pr.image)
                    setTestChannel(pr.channel)
                  }}
                  className="h-6 px-2 rounded text-[11px] bg-[var(--tile-bg)] text-[var(--fg-secondary)] hover:text-[var(--fg-primary)] hover:bg-[var(--tile-hover-bg)] transition-colors"
                >
                  {pr.label}
                </button>
              ))}
            </div>

            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-3.5">
              <div className="space-y-1.5 lg:col-span-2">
                <Label htmlFor="wcf-test-title">消息标题 (title)</Label>
                <Input
                  id="wcf-test-title"
                  value={testTitle}
                  onChange={(e: any) => setTestTitle(e.target.value)}
                  placeholder="例如：电视剧 追风者 (2024) S01 E01-E04 开始下载"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="wcf-test-channel">模拟来源渠道 (channel)</Label>
                <Select id="wcf-test-channel" value={testChannel} onValueChange={setTestChannel} options={CHANNEL_OPTIONS} />
              </div>

              <div className="space-y-1.5">
                <Label htmlFor="wcf-test-userid">原始接收用户 (userid)</Label>
                <Input
                  id="wcf-test-userid"
                  value={testUserID}
                  onChange={(e: any) => setTestUserID(e.target.value)}
                  placeholder="留空默认 @all"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="wcf-test-username">触发用户名 (username)</Label>
                <Input
                  id="wcf-test-username"
                  value={testUsername}
                  onChange={(e: any) => setTestUsername(e.target.value)}
                  placeholder="用于额外消息回退用户匹配"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="wcf-test-image">图片 URL (可选，非空走图文 news)</Label>
                <Input
                  id="wcf-test-image"
                  value={testImage}
                  onChange={(e: any) => setTestImage(e.target.value)}
                  placeholder="https://image.tmdb.org/..."
                />
              </div>

              <div className="space-y-1.5 md:col-span-2 lg:col-span-3">
                <Label htmlFor="wcf-test-text">消息正文 (text)</Label>
                <Textarea
                  id="wcf-test-text"
                  rows={3}
                  value={testText}
                  onChange={(e: any) => setTestText(e.target.value)}
                  placeholder="支持「用户：xxx」「来自用户：xxx」正文解析"
                />
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-3 pt-2 border-t border-[var(--border-hairline)]">
              <div className="w-60">
                <Select value={testTargetApp} onValueChange={setTestTargetApp} options={testAppOptions} size="sm" />
              </div>
              <div className="flex items-center gap-2">
                <Button
                  size="sm"
                  variant="tonal"
                  disabled={busy !== null}
                  loading={busy === 'sim'}
                  onClick={() => void runTestAction(true)}
                >
                  <FlaskConical className="h-3.5 w-3.5" /> 规则推演 (Dry-Run)
                </Button>
                <Button
                  size="sm"
                  variant="primary"
                  disabled={busy !== null}
                  loading={busy === 'send'}
                  onClick={() => void runTestAction(false)}
                >
                  <Play className="h-3.5 w-3.5" /> 真实测试发送
                </Button>
              </div>
            </div>

            {simResult && (
              <div className="p-3.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--surface-recessed)] space-y-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2 text-xs font-medium text-[var(--fg-primary)]">
                    {simResult.matches.length > 0 ? (
                      <CheckCircle2 className="h-4 w-4 text-[var(--status-ok)]" />
                    ) : (
                      <XCircle className="h-4 w-4 text-[var(--status-warn)]" />
                    )}
                    <span>
                      推演结果：{simResult.skip_reason || `共命中 ${simResult.matches.length} 条转发动作`}
                    </span>
                  </div>
                  {simResult.parsed_title && (
                    <span className="text-[11px] font-mono text-[var(--fg-secondary)]">
                      {'{name}'} = {simResult.parsed_title}
                    </span>
                  )}
                </div>

                {simResult.matches.length > 0 && (
                  <div className="space-y-2">
                    {simResult.matches.map((m, i) => (
                      <div
                        key={i}
                        className="p-2.5 rounded bg-[var(--tile-bg)] border border-[var(--border-hairline)] text-xs space-y-1"
                      >
                        <div className="flex flex-wrap items-center gap-2">
                          <Badge tone={kindTone(m.kind)}>{kindLabel(m.kind)}</Badge>
                          <span className="font-mono font-medium text-[var(--fg-primary)]">
                            AppID {m.appid}
                            {m.remark ? ` (${m.remark})` : ''}
                          </span>
                          <span className="text-[var(--fg-muted)]">→</span>
                          <span className="font-mono text-[var(--accent-text)]">{m.resolved_userid || '(空)'}</span>
                          <Badge tone="neutral">{m.msg_type}</Badge>
                          <span className="font-mono text-[11px] text-[var(--fg-muted)] ml-auto">/{m.pattern}/</span>
                        </div>
                        <div className="text-[var(--fg-primary)]">{m.rendered_title}</div>
                        {m.note && <div className="text-[11px] text-[var(--fg-secondary)]">{m.note}</div>}
                      </div>
                    ))}
                  </div>
                )}
              </div>
            )}
          </Surface>
        </TabsContent>
      </Tabs>

      {/* 清空转发历史确认弹窗 */}
      <ConfirmDialog
        open={confirmClearAll}
        onOpenChange={setConfirmClearAll}
        title="清空全部转发历史？"
        description="清空后仅删除本插件的历史展示记录，不会影响企业微信应用配置和 Token 缓存。"
        confirmText="确认清空"
        tone="danger"
        loading={busy === 'clear'}
        onConfirm={() => void clearAllHistory()}
      />

      {/* 未保存草稿刷新确认弹窗 */}
      <ConfirmDialog
        open={confirmReloadDiscard}
        onOpenChange={setConfirmReloadDiscard}
        title="放弃未保存的配置修改并刷新？"
        description="当前表单中存在尚未保存的更改，重新加载将覆盖这些修改。"
        confirmText="放弃并刷新"
        tone="danger"
        onConfirm={() => {
          setConfirmReloadDiscard(false)
          void loadOverview(false)
        }}
      />
    </div>
  )
}
