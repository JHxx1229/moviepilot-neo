package chain

import (
	"context"
	"crypto/sha1"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/indexer"
)

type spyDispatcher struct {
	calls atomic.Int32
}

func (s *spyDispatcher) DispatchDownload(_ context.Context, _ *SubscribeRecord, _ domain.TorrentInfo, _ string) (string, error) {
	s.calls.Add(1)
	return "hash-dispatched", nil
}
func (s *spyDispatcher) CancelDownload(_ context.Context, _, _ string, _ bool) error { return nil }
func (s *spyDispatcher) ListActiveDownloads(_ context.Context) ([]StalledDownloadItem, error) {
	return nil, nil
}

func TestReviewFix_SubscribeSearchPreDispatchCheckAndDeltaOnlyRebase(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: filepath.Join(t.TempDir(), "sub_review.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	repo := NewDBSubscribeRepository(database)

	// 1. 搜索期间订阅被暂停：推送前实时复核必须拦截下载且不留孤儿租约
	subPausedID, err := repo.CreateSubscribe(ctx, &SubscribeRecord{
		Name:            "Dune",
		Year:            "2024",
		Type:            domain.MediaTypeMovie,
		TMDBID:          693134,
		State:           SubscribeStateRunning,
		MissingEpisodes: map[string][]int{"0": {0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	disp := &spyDispatcher{}
	sc := NewSubscribeChain(SubscribeChainDeps{
		Repo:       repo,
		Dispatcher: disp,
		LibraryChecker: blockingLibraryChecker{
			started: started,
			release: release,
		},
	})

	preCand := []indexer.SearchResultItem{
		{
			Torrent: domain.TorrentInfo{
				Title:     "Dune.Part.Two.2024.2160p.WEB-DL.mkv",
				Enclosure: "https://pt.example.com/dl/dune",
				Seeders:   50,
				Size:      8 << 30,
			},
			Parsed: &domain.ParsedMedia{
				Title: "Dune",
				Year:  "2024",
				Type:  domain.MediaTypeMovie,
			},
		},
	}

	doneCh := make(chan *DecisionRoundSummary, 1)
	go func() {
		r, _ := sc.ExecuteSubscribeSearch(ctx, subPausedID, "rss", preCand)
		doneCh <- r
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("search did not enter network phase")
	}

	// 在搜索期间暂停订阅
	if err := database.UpdateSubscribeState(ctx, subPausedID, SubscribeStatePaused); err != nil {
		t.Fatal(err)
	}
	close(release)

	round := <-doneCh
	if disp.calls.Load() != 0 {
		t.Fatalf("expected 0 downloads dispatched for paused subscribe, got %d", disp.calls.Load())
	}
	if round == nil || round.SkipReason != "订阅处于暂停或待定态" {
		t.Fatalf("expected SkipReason 订阅处于暂停或待定态, got %+v", round)
	}
	sc.leaseMu.Lock()
	leaseCount := len(sc.leases)
	sc.leaseMu.Unlock()
	if leaseCount != 0 {
		t.Fatalf("expected 0 leaked leases, got %d", leaseCount)
	}

	// 2. 搜索期间用户重置清空了优先级，本轮 0 下载时 Rebase 绝不得复活旧快照的 EpisodePriority/CurrentPriority
	subPriID, err := repo.CreateSubscribe(ctx, &SubscribeRecord{
		Name:            "Severance",
		Year:            "2022",
		Type:            domain.MediaTypeTV,
		TMDBID:          95396,
		Season:          1,
		TotalEpisode:    4,
		LackEpisode:     2,
		MissingEpisodes: map[string][]int{"1": {3, 4}},
		EpisodePriority: map[string]int{"1": 5000, "2": 4800},
		CurrentPriority: 5000,
		State:           SubscribeStateRunning,
	})
	if err != nil {
		t.Fatal(err)
	}

	started2 := make(chan struct{}, 1)
	release2 := make(chan struct{})
	sc2 := NewSubscribeChain(SubscribeChainDeps{
		Repo: repo,
		LibraryChecker: blockingLibraryChecker{
			started: started2,
			release: release2,
		},
	})
	doneCh2 := make(chan error, 1)
	go func() {
		_, serr := sc2.ExecuteSubscribeSearch(ctx, subPriID, "rss", []indexer.SearchResultItem{})
		doneCh2 <- serr
	}()
	select {
	case <-started2:
	case <-time.After(2 * time.Second):
		t.Fatal("second search did not enter network phase")
	}

	// 搜索进行中，模拟用户点击重置进度 / TransferFailed 删除优先级
	latest, err := repo.GetSubscribe(ctx, subPriID)
	if err != nil || latest == nil {
		t.Fatalf("GetSubscribe failed: %v", err)
	}
	latest.EpisodePriority = nil
	latest.CurrentPriority = 0
	if err := repo.SaveSubscribe(ctx, latest); err != nil {
		t.Fatal(err)
	}
	close(release2)
	if serr := <-doneCh2; serr != nil {
		t.Fatalf("ExecuteSubscribeSearch failed: %v", serr)
	}

	after, err := repo.GetSubscribe(ctx, subPriID)
	if err != nil || after == nil {
		t.Fatalf("GetSubscribe after rebase failed: %v", err)
	}
	if after.CurrentPriority != 0 || len(after.EpisodePriority) != 0 {
		t.Fatalf("rebase resurrected stale T=0 priorities: CurrentPriority=%d EpisodePriority=%v", after.CurrentPriority, after.EpisodePriority)
	}
}

func TestReviewFix_RSSSignatureCoverageGenRaceAndCustomWordsNorm(t *testing.T) {
	// 1. 签名必须覆盖 StartEpisode / MediaCategory / VersionRule.Resolution 等所有过滤字段
	baseSub := &SubscribeRecord{
		ID:            11,
		Name:          "TestShow",
		Type:          domain.MediaTypeTV,
		State:         SubscribeStateRunning,
		StartEpisode:  5,
		MediaCategory: "国产剧",
		VersionRules: []VersionRule{
			{VersionID: "v1", Resolution: "1080p", Quality: "WEB-DL"},
		},
	}
	sig0 := subscribeRSSRuleSignatureWithAliases(baseSub, nil)

	sStart := *baseSub
	sStart.StartEpisode = 1
	if subscribeRSSRuleSignatureWithAliases(&sStart, nil) == sig0 {
		t.Fatal("StartEpisode change did not change RSS signature")
	}
	sCat := *baseSub
	sCat.MediaCategory = "日番"
	if subscribeRSSRuleSignatureWithAliases(&sCat, nil) == sig0 {
		t.Fatal("MediaCategory change did not change RSS signature")
	}
	sVR := *baseSub
	sVR.VersionRules = []VersionRule{{VersionID: "v1", Resolution: "2160p", Quality: "WEB-DL"}}
	if subscribeRSSRuleSignatureWithAliases(&sVR, nil) == sig0 {
		t.Fatal("VersionRule.Resolution change did not change RSS signature")
	}

	// 2. 代际号 rssSubGen 阻断并发失效后的陈旧 miss/seen 回写毒化
	sc := NewSubscribeChain(SubscribeChainDeps{})
	now := time.Now()
	genV1 := sc.syncSubscribeRSSSignature(11, sig0)
	// 模拟并发修改/重置触发 InvalidateRSSSeenForSubscribe
	sc.InvalidateRSSSeenForSubscribe(11)
	// 旧协程拿着过期 genV1 尝试补写 miss 与 seen，必须被静默丢弃
	fp := "fp-stale-item"
	fpHash := sha1.Sum([]byte(fp))
	sc.markRSSMissWithGen(11, [][20]byte{fpHash}, now, genV1)
	sc.markRSSSeenWithGen(11, []string{fp}, now, genV1)

	if sc.isRSSSeen(11, fp, now) {
		t.Fatal("stale genV1 write poisoned rssSeenMap after invalidation")
	}
	entries := []batchRSSEntry{{fp: fp, fpHash: fpHash}}
	if mask := sc.rssBatchSkipMask(11, entries, now); mask[0] {
		t.Fatal("stale genV1 write poisoned rssMissMap after invalidation")
	}

	// 3. mightApplyCustomWords 必须先 TrimSpace 并反转义 TTG {@} -> .
	subCW := &SubscribeRecord{
		ID:          12,
		Name:        "Soul Land",
		CustomWords: "^Soul\\.Land => Douluo.Dalu",
	}
	mctx := buildRSSSubMatchCtx(subCW, nil)
	if !mctx.mightApplyCustomWords("  Soul{@}Land.S01E01.1080p  \n", "") {
		t.Fatal("mightApplyCustomWords failed on untrimmed TTG {@} title with ^ anchor")
	}
}
