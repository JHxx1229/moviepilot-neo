package chain

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
	"github.com/4Nest/moviepilot-neo-go/internal/indexer"
)

func TestExecuteSubscribeSearchReleasesSubLockDuringNetworkIOAndRebasesCleanly(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: filepath.Join(t.TempDir(), "sub_b2.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	repo := NewDBSubscribeRepository(database)
	subID, err := repo.CreateSubscribe(ctx, &SubscribeRecord{
		Name:            "Frieren",
		Year:            "2023",
		Type:            domain.MediaTypeTV,
		TMDBID:          209867,
		Season:          1,
		TotalEpisode:    4,
		LackEpisode:     4,
		MissingEpisodes: map[string][]int{"1": {1, 2, 3, 4}},
		State:           SubscribeStateNew,
	})
	if err != nil {
		t.Fatalf("CreateSubscribe 失败: %v", err)
	}

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	ptSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel></channel></rss>`))
	}))
	defer ptSrv.Close()

	bundle, err := indexer.NewBundleRegistry("")
	if err != nil {
		t.Fatal(err)
	}
	siteRepo := &memSiteRepo{
		sites: []indexer.RuntimeSiteConfig{{
			ID:       1,
			Name:     "SlowPT",
			Domain:   "slowpt.example.com",
			URL:      ptSrv.URL,
			Public:   true,
			IsActive: true,
			Timeout:  5,
		}},
	}
	siteChain := NewSiteChain(bundle, nil, nil, nil, siteRepo)
	spiders := indexer.NewSpiderRegistry(ptSrv.Client(), nil)
	engine := indexer.NewSearchEngine(spiders, nil)
	searchChain := NewSearchChain(siteChain, engine, nil, nil)
	// 注入一个走 ptSrv 阻塞的自定义公开站点源：在 ExecuteSubscribeSearch 中通过 LibraryChecker 同样验证 Emby IO 无锁
	sc := NewSubscribeChain(SubscribeChainDeps{
		Repo:        repo,
		SearchChain: searchChain,
		LibraryChecker: blockingLibraryChecker{
			started: started,
			release: release,
		},
	})

	searchDone := make(chan error, 1)
	go func() {
		_, serr := sc.ExecuteSubscribeSearch(ctx, subID, "immediate", nil)
		searchDone <- serr
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("搜索未进入网络阶段")
	}

	// 1. 并发重复 schedule 搜索应立即跳过，不阻塞也不重复发起
	dupRound, dupErr := sc.ExecuteSubscribeSearch(ctx, subID, "schedule", nil)
	if dupErr != nil || dupRound == nil || dupRound.SkipReason == "" {
		t.Fatalf("同订阅搜索在途时重复 schedule 应跳过，实际 round=%+v err=%v", dupRound, dupErr)
	}

	// 2. 在搜索阻塞网络 IO 期间，模拟 PUT /subscribe 更新用户字段必须毫秒级拿到 SubLock
	putStart := time.Now()
	unlockPut, lerr := sc.AcquireSubscribeLock(ctx, subID)
	if lerr != nil {
		t.Fatalf("搜索网络 IO 期间获取 SubLock 失败: %v", lerr)
	}
	if time.Since(putStart) > 200*time.Millisecond {
		unlockPut()
		t.Fatalf("SubLock 被搜索网络 IO 阻塞了 %v", time.Since(putStart))
	}
	cur, _ := repo.GetSubscribe(ctx, subID)
	cur.UserNote = "edited-during-search"
	cur.Quality = "WEB-DL"
	if err := repo.SaveSubscribe(ctx, cur); err != nil {
		unlockPut()
		t.Fatalf("并发 PUT 保存失败: %v", err)
	}
	unlockPut()

	// 3. 在搜索阻塞网络 IO 期间，EventBus 入库回消第 1 集也必须立即完成而不发生队头阻塞
	ingestStart := time.Now()
	if err := sc.HandleIngestEvent(ctx, TransferCompleteEventPayload{
		SubscribeID:  subID,
		TMDBID:       209867,
		Season:       1,
		Episodes:     []int{1},
		MediaRelPath: "TV/Frieren/Season 01/Frieren - S01E01.mkv",
	}); err != nil {
		t.Fatalf("并发入库回消失败: %v", err)
	}
	if time.Since(ingestStart) > 200*time.Millisecond {
		t.Fatalf("HandleIngestEvent 被搜索阻塞了 %v", time.Since(ingestStart))
	}

	// 放行搜索完成并检查最终 Rebase 结果：状态推进为 R，同时并发 PUT 编辑与第 1 集入库进度完整保留！
	close(release)
	select {
	case serr := <-searchDone:
		if serr != nil {
			t.Fatalf("ExecuteSubscribeSearch 失败: %v", serr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("等待 ExecuteSubscribeSearch 完成超时")
	}

	finalSub, err := repo.GetSubscribe(ctx, subID)
	if err != nil || finalSub == nil {
		t.Fatalf("读取最终订阅失败: %v", err)
	}
	if finalSub.State != SubscribeStateRunning {
		t.Fatalf("期望首搜后状态推进为 R，实际=%s", finalSub.State)
	}
	if finalSub.UserNote != "edited-during-search" || finalSub.Quality != "WEB-DL" {
		t.Fatalf("并发 PUT 编辑被搜索写回覆盖: note=%q quality=%q", finalSub.UserNote, finalSub.Quality)
	}
	if len(finalSub.CompletedEpisodes) != 1 || finalSub.CompletedEpisodes[0] != 1 || finalSub.LackEpisode != 3 {
		t.Fatalf("并发入库回消的第 1 集被搜索写回覆盖: completed=%v lack=%d", finalSub.CompletedEpisodes, finalSub.LackEpisode)
	}
}

type blockingLibraryChecker struct {
	started chan struct{}
	release chan struct{}
}

func (b blockingLibraryChecker) CheckLibraryPresence(ctx context.Context, _ *SubscribeRecord) (LibraryPresence, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
		return LibraryPresence{}, nil
	case <-ctx.Done():
		return LibraryPresence{}, ctx.Err()
	}
}

func TestSiteChainFetchRSSFeedsRecordsSentinelFailureAndTripsCircuit(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	sentinel := indexer.NewSiteHealthSentinel(nil)
	bundle, err := indexer.NewBundleRegistry("")
	if err != nil {
		t.Fatal(err)
	}
	repo := &memSiteRepo{
		sites: []indexer.RuntimeSiteConfig{{
			ID:       1,
			Name:     "DeadRSS",
			Domain:   "deadrss.example.com",
			URL:      srv.URL,
			RSS:      srv.URL + "/rss.xml",
			Public:   true,
			IsActive: true,
			Timeout:  5,
		}},
	}
	sc := NewSiteChain(bundle, nil, sentinel, nil, repo)
	sc.SetHTTPClient(srv.Client())

	ctx := context.Background()
	for i := 0; i < 6; i++ {
		_, _ = sc.FetchRSSFeeds(ctx, nil, 1)
	}
	if open, _ := sentinel.IsCircuitOpen("deadrss.example.com", false); !open {
		t.Fatalf("连续失败的 RSS 站点应被 sentinel 熔断")
	}
	if got := hits.Load(); got >= 6 {
		t.Fatalf("熔断生效后不应继续发起全部 6 次请求，实际 %d 次", got)
	}
}

type memSiteRepo struct {
	sites []indexer.RuntimeSiteConfig
}

func (m *memSiteRepo) ListActiveSites(context.Context) ([]indexer.RuntimeSiteConfig, error) {
	return m.sites, nil
}
func (m *memSiteRepo) UpdateSiteCredentials(context.Context, int64, string, string) error {
	return nil
}
func (m *memSiteRepo) SaveSiteUserData(context.Context, *indexer.SiteUserData) error {
	return nil
}
