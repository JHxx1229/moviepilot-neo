package chain

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/indexer"
	"github.com/4Nest/moviepilot-neo-go/internal/metainfo"
)

type countingRSSRecognizer struct {
	base            *metainfo.Engine
	parseCalls      atomic.Int32
	parseExtraCalls atomic.Int32
}

func (r *countingRSSRecognizer) Parse(ctx context.Context, title, subtitle string, dirChain []string, isFile bool) (*domain.ParsedMedia, error) {
	r.parseCalls.Add(1)
	return r.base.Parse(ctx, title, subtitle, dirChain, isFile)
}

func (r *countingRSSRecognizer) ParseBatch(ctx context.Context, items []domain.RecognizeInput) ([]*domain.ParsedMedia, error) {
	return r.base.ParseBatch(ctx, items)
}

func (r *countingRSSRecognizer) ParseWithExtra(ctx context.Context, title, subtitle string, labels []string, extra []string) (*domain.ParsedMedia, error) {
	r.parseExtraCalls.Add(1)
	return r.base.ParseWithExtra(ctx, title, subtitle, labels, extra)
}

type countingStrmStore struct {
	mediaInfoCalls atomic.Int32
}

func (m *countingStrmStore) GetStrmByPath(_ context.Context, _ string) (*domain.StrmRecord, error) {
	return nil, nil
}
func (m *countingStrmStore) GetStrmByRelPath(_ context.Context, _ string) (*domain.StrmRecord, error) {
	return nil, nil
}
func (m *countingStrmStore) GetStrmByPickCode(_ context.Context, _, _ string) (*domain.StrmRecord, error) {
	return nil, nil
}
func (m *countingStrmStore) GetStrmByTransferID(_ context.Context, _ int64) (*domain.StrmRecord, error) {
	return nil, nil
}
func (m *countingStrmStore) UpsertStrmRecord(_ context.Context, _ *domain.StrmRecord) error {
	return nil
}
func (m *countingStrmStore) DeleteStrmByPath(_ context.Context, _ string) error {
	return nil
}
func (m *countingStrmStore) RecordStrmPlayOutcome(_ context.Context, _ string, _ bool) error {
	return nil
}
func (m *countingStrmStore) GetStrmMediaInfo(_ context.Context, _, _ string) (*domain.StrmMediaInfo, error) {
	m.mediaInfoCalls.Add(1)
	return nil, nil
}
func (m *countingStrmStore) GetStrmMediaInfoByRelPath(_ context.Context, relPath string) (*domain.StrmMediaInfo, error) {
	m.mediaInfoCalls.Add(1)
	return &domain.StrmMediaInfo{
		MediaRelPath: relPath,
		ProbeStatus:  "ready",
	}, nil
}
func (m *countingStrmStore) UpsertStrmMediaInfo(_ context.Context, _ *domain.StrmMediaInfo) error {
	return nil
}

func TestBatch5_BatchIsDownloadBlacklisted(t *testing.T) {
	ctx := context.Background()
	_, subRepo, closeDB := openFix2KChainDB(t)
	defer closeDB()

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if err := subRepo.RecordDownloadFailure(ctx, DownloadFailureRecord{
		Fingerprint: "active_fp_1",
		Reason:      "bad1",
		FailedAt:    now,
		CooldownEnd: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if err := subRepo.RecordDownloadFailure(ctx, DownloadFailureRecord{
		Fingerprint: "expired_fp_2",
		Reason:      "old",
		FailedAt:    now.Add(-2 * time.Hour),
		CooldownEnd: now.Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	// 构造超过单批 400 条上限的指纹列表验证分片 IN 查询
	fps := make([]string, 0, 450)
	fps = append(fps, "ACTIVE_FP_1", "expired_fp_2", "missing_fp")
	for i := 0; i < 447; i++ {
		fps = append(fps, fmt.Sprintf("probe_fp_%04d", i))
	}

	got, err := subRepo.BatchIsDownloadBlacklisted(ctx, fps, now)
	if err != nil {
		t.Fatalf("BatchIsDownloadBlacklisted failed: %v", err)
	}
	if !got["active_fp_1"] {
		t.Fatalf("expected active_fp_1 to be blacklisted")
	}
	if got["expired_fp_2"] || got["missing_fp"] {
		t.Fatalf("expired or missing fingerprint should not be blacklisted: %+v", got)
	}
}

func TestBatch5_RSSMissCacheAndCustomWordsPrefilter(t *testing.T) {
	ctx := context.Background()
	_, subRepo, closeDB := openFix2KChainDB(t)
	defer closeDB()

	subID, err := subRepo.CreateSubscribe(ctx, &SubscribeRecord{
		Name:            "Target Show",
		Type:            domain.MediaTypeTV,
		TMDBID:          55501,
		Season:          1,
		TotalEpisode:    12,
		LackEpisode:     12,
		MissingEpisodes: map[string][]int{"1": {1, 2, 3}},
		Sites:           []int64{1},
		CustomWords:     "SpecialAlias => Target Show",
		State:           SubscribeStateRunning,
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := &countingRSSRecognizer{base: metainfo.NewEngine(metainfo.ParseOptions{})}
	disp := &fix2kCaptureDispatcher{}
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sc := NewSubscribeChain(SubscribeChainDeps{
		Repo:       subRepo,
		Dispatcher: disp,
		Recognizer: rec,
		Filter:     &unraidAuditPassFilter{},
		NowFunc:    func() time.Time { return now },
	})

	// 构造 30 条未命中种子（15 条非白名单站点 + 15 条同站无关剧集）+ 1 条命中 CustomWords 的种子
	torrents := make([]domain.TorrentInfo, 0, 31)
	for i := 0; i < 15; i++ {
		torrents = append(torrents, domain.TorrentInfo{
			SiteID:   2, // 非白名单站点，不应触发任何解析
			Title:    fmt.Sprintf("Other.Site.Show.%d.S01E01.1080p-GRP", i),
			InfoHash: fmt.Sprintf("other_site_%02d", i),
		})
	}
	for i := 0; i < 15; i++ {
		torrents = append(torrents, domain.TorrentInfo{
			SiteID:   1,
			Title:    fmt.Sprintf("Unrelated.Show.%d.S01E02.1080p-GRP", i),
			InfoHash: fmt.Sprintf("unrelated_%02d", i),
		})
	}
	torrents = append(torrents, domain.TorrentInfo{
		SiteID:   1,
		Title:    "SpecialAlias.S01E01.1080p.WEB-DL-GRP",
		InfoHash: "special_alias_hit",
	})

	n1, err := sc.ProcessRSSBatch(ctx, torrents)
	if err != nil || n1 != 1 {
		t.Fatalf("round 1: n=%d err=%v, want 1", n1, err)
	}
	// 仅 SpecialAlias 匹配 CustomWords LHS：RSS 匹配阶段调用 1 次 + ExecuteSubscribeSearch 对该命中候选调用 1 次 = 2 次（此前为 32 次）；
	// 且 15 条非白名单站点条目应在解析前直接短路
	if got := rec.parseExtraCalls.Load(); got != 2 {
		t.Fatalf("expected ParseWithExtra called 2 times (1 RSS match + 1 ExecuteSubscribeSearch), got %d", got)
	}
	if got := rec.parseCalls.Load(); got != 15 {
		t.Fatalf("expected base Parse called 15 times (site=2 skipped upfront), got %d", got)
	}

	// 第 2 轮送入相同 31 条种子：全部命中 rssSeenMap / rssMissMap，0 次解析！
	rec.parseCalls.Store(0)
	rec.parseExtraCalls.Store(0)
	n2, err := sc.ProcessRSSBatch(ctx, torrents)
	if err != nil || n2 != 0 {
		t.Fatalf("round 2: n=%d err=%v, want 0", n2, err)
	}
	if rec.parseCalls.Load() != 0 || rec.parseExtraCalls.Load() != 0 {
		t.Fatalf("round 2 should hit rssSeen/rssMiss cache with 0 parses, got parse=%d extra=%d",
			rec.parseCalls.Load(), rec.parseExtraCalls.Load())
	}

	// 修改订阅名称后签名变更，应自动失效 miss 缓存并重新评估命中 Unrelated.Show.0
	sub, err := subRepo.GetSubscribe(ctx, subID)
	if err != nil {
		t.Fatal(err)
	}
	sub.Name = "Unrelated Show 0"
	sub.Keyword = "Unrelated Show 0"
	if err := subRepo.SaveSubscribe(ctx, sub); err != nil {
		t.Fatal(err)
	}
	n3, err := sc.ProcessRSSBatch(ctx, torrents)
	if err != nil || n3 != 1 {
		t.Fatalf("round 3 after rule/name change should invalidate miss cache and match 1, got n=%d err=%v", n3, err)
	}
}

func TestBatch5_BaselineCacheAndDeferredDisambiguation(t *testing.T) {
	ctx := context.Background()
	_, subRepo, closeDB := openFix2KChainDB(t)
	defer closeDB()

	// 1. 验证同轮 (versionID, ep) MediaInfo 基线缓存：10 个全季包覆盖 4 集仅查 4 次而非 40 次
	subTV := &SubscribeRecord{
		Name:              "Baseline Show",
		Type:              domain.MediaTypeTV,
		TMDBID:            77701,
		Season:            1,
		TotalEpisode:      4,
		CompletedEpisodes: []int{1, 2, 3, 4},
		ExistingRelPaths:  map[int]string{1: "/strm/1.strm", 2: "/strm/2.strm", 3: "/strm/3.strm", 4: "/strm/4.strm"},
		BestVersion:       true,
		State:             SubscribeStateHold,
	}
	tvID, err := subRepo.CreateSubscribe(ctx, subTV)
	if err != nil {
		t.Fatal(err)
	}
	strmStore := &countingStrmStore{}
	sc := NewSubscribeChain(SubscribeChainDeps{
		Repo:       subRepo,
		Dispatcher: &fix2kCaptureDispatcher{},
		Recognizer: metainfo.NewEngine(metainfo.ParseOptions{}),
		Filter:     &unraidAuditPassFilter{},
		StrmStore:  strmStore,
		NowFunc:    func() time.Time { return time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) },
	})

	packs := make([]indexer.SearchResultItem, 10)
	for i := range packs {
		packs[i] = indexer.SearchResultItem{
			Torrent: domain.TorrentInfo{
				Title:    fmt.Sprintf("Baseline.Show.S01.Complete.1080p.WEB-DL-GRP%d", i),
				InfoHash: fmt.Sprintf("pack_hash_%02d", i),
				Size:     20 * 1024 * 1024 * 1024,
			},
		}
	}
	if _, err := sc.ExecuteSubscribeSearch(ctx, tvID, "manual", packs); err != nil {
		t.Fatalf("ExecuteSubscribeSearch TV failed: %v", err)
	}
	if calls := strmStore.mediaInfoCalls.Load(); calls != 4 {
		t.Fatalf("expected 4 cached MediaInfo baseline lookups (1 per ep), got %d", calls)
	}

	// 2. 验证 verifyCandidateSameWork 后置到 L1-L3 与缺集检查之后：已入库（无缺集未开洗版）的候选绝不调用 MediaChain.Recognize
	subMovie := &SubscribeRecord{
		Name:              "Target Movie",
		Year:              "2025",
		Type:              domain.MediaTypeMovie,
		TMDBID:            123456,
		CompletedEpisodes: []int{0}, // 已入库且未开洗版
		State:             SubscribeStateRunning,
	}
	mvID, err := subRepo.CreateSubscribe(ctx, subMovie)
	if err != nil {
		t.Fatal(err)
	}
	rec := metainfo.NewEngine(metainfo.ParseOptions{})
	metaGW := &disambigStubMetaGateway{
		byTitle: map[string]*domain.MediaInfo{
			"wrongwork":    {Type: domain.MediaTypeMovie, Title: "Wrong Work", Year: "2025", TMDBID: 999999},
			"anotherwrong": {Type: domain.MediaTypeMovie, Title: "Another Wrong", Year: "2025", TMDBID: 888888},
		},
	}
	sc2 := NewSubscribeChain(SubscribeChainDeps{
		Repo:       subRepo,
		Dispatcher: &fix2kCaptureDispatcher{},
		Recognizer: rec,
		Filter:     &unraidAuditPassFilter{},
		MediaChain: NewMediaChain(rec, metaGW),
		NowFunc:    func() time.Time { return time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) },
	})
	cands := []indexer.SearchResultItem{
		{Torrent: domain.TorrentInfo{Title: "WrongWork.2025.1080p.WEB-DL-G1", InfoHash: "w1"}},
		{Torrent: domain.TorrentInfo{Title: "AnotherWrong.2025.2160p.WEB-DL-G2", InfoHash: "w2"}},
	}
	if _, err := sc2.ExecuteSubscribeSearch(ctx, mvID, "manual", cands); err != nil {
		t.Fatalf("ExecuteSubscribeSearch Movie failed: %v", err)
	}
	if metaGW.calls != 0 {
		t.Fatalf("already-completed movie candidates should not invoke MediaChain.Recognize, got %d calls", metaGW.calls)
	}
}

func TestBatch5_SubRegexCacheRingEvictionDoesNotFreeze(t *testing.T) {
	// 插入超过 4096 条新正则，确认缓存达到上限后走环形淘汰且新正则可继续入缓存（永不冻结）
	const total = maxSubRegexCacheEntries + 64
	lastPat := ""
	for i := 0; i < total; i++ {
		lastPat = fmt.Sprintf(`^batch5_ring_evict_%d$`, i)
		re, ok := compileCachedSubscribeRegex(lastPat)
		if !ok || re == nil {
			t.Fatalf("compileCachedSubscribeRegex(%q) failed", lastPat)
		}
	}
	subRegexCache.mu.RLock()
	size := len(subRegexCache.items)
	_, hasLast := subRegexCache.items[lastPat]
	subRegexCache.mu.RUnlock()

	if size > maxSubRegexCacheEntries {
		t.Fatalf("subRegexCache exceeded cap: %d > %d", size, maxSubRegexCacheEntries)
	}
	if !hasLast {
		t.Fatalf("subRegexCache froze at cap instead of evicting old entries and caching %q", lastPat)
	}
}
