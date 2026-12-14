package chain

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestDBSubscribeRepositoryLiteCompactAndSaveWithoutDecision(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: filepath.Join(t.TempDir(), "sub_b3.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	repo := NewDBSubscribeRepository(database)
	round := DecisionRoundSummary{
		RoundID:       "r-1",
		Trigger:       "schedule",
		Timestamp:     time.Now().UTC().Truncate(time.Second),
		TotalFound:    12,
		SelectedCount: 1,
		Candidates: []CandidateDecisionRecord{
			{CandidateID: "c-1", Title: "Frieren S01E01 2160p", Outcome: "selected", Enclosure: "https://pt.example.com/dl?id=1&passkey=secret"},
			{CandidateID: "c-2", Title: "Frieren S01E01 720p", Outcome: "rejected_l1"},
		},
	}
	subID, err := repo.CreateSubscribe(ctx, &SubscribeRecord{
		Name:              "Frieren",
		Year:              "2023",
		Type:              domain.MediaTypeTV,
		TMDBID:            209867,
		Season:            1,
		TotalEpisode:      4,
		LackEpisode:       3,
		State:             SubscribeStateNew,
		CompletedEpisodes: []int{1},
		MissingEpisodes:   map[string][]int{"1": {2, 3, 4}},
		ExistingRelPaths:  map[int]string{1: "TV/Frieren/S01E01.mkv"},
		DecisionSummary: &SubscribeDecisionHistory{
			Rounds:   []DecisionRoundSummary{round},
			HoldMode: false,
		},
	})
	if err != nil {
		t.Fatalf("CreateSubscribe 失败: %v", err)
	}

	// 1. 轻量查询应跳过 decision_summary，但完整解析 note 中的缺集/已完成/已有路径（零冗余 Marshal->Unmarshal）
	lite, err := repo.GetSubscribeLite(ctx, subID)
	if err != nil || lite == nil {
		t.Fatalf("GetSubscribeLite 失败: %v", err)
	}
	if lite.DecisionSummary != nil {
		t.Fatalf("GetSubscribeLite 不应加载 DecisionSummary")
	}
	if len(lite.CompletedEpisodes) != 1 || lite.CompletedEpisodes[0] != 1 {
		t.Fatalf("CompletedEpisodes 解析异常: %v", lite.CompletedEpisodes)
	}
	if len(lite.MissingEpisodes["1"]) != 3 || lite.ExistingRelPaths[1] != "TV/Frieren/S01E01.mkv" {
		t.Fatalf("MissingEpisodes/ExistingRelPaths 解析异常: missing=%v rel=%v", lite.MissingEpisodes, lite.ExistingRelPaths)
	}

	// 2. 按状态轻量查询仅返回目标状态
	newSubs, err := repo.ListSubscribesByStatesLite(ctx, SubscribeStateNew)
	if err != nil || len(newSubs) != 1 || newSubs[0].DecisionSummary != nil {
		t.Fatalf("ListSubscribesByStatesLite(N) 异常: subs=%+v err=%v", newSubs, err)
	}
	rhSubs, err := repo.ListSubscribesByStatesLite(ctx, SubscribeStateRunning, SubscribeStateHold)
	if err != nil || len(rhSubs) != 0 {
		t.Fatalf("ListSubscribesByStatesLite(R,H) 应为空: subs=%+v err=%v", rhSubs, err)
	}

	// 3. 列表紧凑模式保留轮次统计摘要但跳过巨型 Candidates 反序列化
	compactList, err := repo.ListAllSubscribesCompactDecisions(ctx)
	if err != nil || len(compactList) != 1 {
		t.Fatalf("ListAllSubscribesCompactDecisions 失败: len=%d err=%v", len(compactList), err)
	}
	if compactList[0].DecisionSummary == nil || len(compactList[0].DecisionSummary.Rounds) != 1 {
		t.Fatalf("紧凑模式应保留轮次摘要: %+v", compactList[0].DecisionSummary)
	}
	if compactList[0].DecisionSummary.Rounds[0].TotalFound != 12 || compactList[0].DecisionSummary.Rounds[0].SelectedCount != 1 {
		t.Fatalf("紧凑模式统计字段丢失: %+v", compactList[0].DecisionSummary.Rounds[0])
	}
	if len(compactList[0].DecisionSummary.Rounds[0].Candidates) != 0 {
		t.Fatalf("紧凑模式应跳过 Candidates 反序列化，实际=%d", len(compactList[0].DecisionSummary.Rounds[0].Candidates))
	}

	// 4. SaveSubscribeWithoutDecision 更新状态与缺集时必须完整保留数据库原有的 decision_summary
	lite.State = SubscribeStateRunning
	lite.LackEpisode = 2
	lite.CompletedEpisodes = []int{1, 2}
	lite.MissingEpisodes = map[string][]int{"1": {3, 4}}
	if err := repo.SaveSubscribeWithoutDecision(ctx, lite); err != nil {
		t.Fatalf("SaveSubscribeWithoutDecision 失败: %v", err)
	}

	full, err := repo.GetSubscribe(ctx, subID)
	if err != nil || full == nil {
		t.Fatalf("GetSubscribe 失败: %v", err)
	}
	if full.State != SubscribeStateRunning || full.LackEpisode != 2 {
		t.Fatalf("主体字段未更新: state=%s lack=%d", full.State, full.LackEpisode)
	}
	if full.DecisionSummary == nil || len(full.DecisionSummary.Rounds) != 1 || len(full.DecisionSummary.Rounds[0].Candidates) != 2 {
		t.Fatalf("SaveSubscribeWithoutDecision 不应破坏原有 decision_summary: %+v", full.DecisionSummary)
	}
}

func TestDBSiteRepositoryListActiveSitesUsesSiteCache(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: filepath.Join(t.TempDir(), "site_b3.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	if _, err := database.UpsertSite(ctx, &db.SiteRow{
		Name:     "ActiveSite",
		Domain:   "active.example.com",
		URL:      "https://active.example.com/",
		Pri:      1,
		Timeout:  25,
		IsActive: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.UpsertSite(ctx, &db.SiteRow{
		Name:     "InactiveSite",
		Domain:   "inactive.example.com",
		URL:      "https://inactive.example.com/",
		Pri:      2,
		Timeout:  15,
		IsActive: false,
	}); err != nil {
		t.Fatal(err)
	}

	repo := NewDBSiteRepository(database)
	sites, err := repo.ListActiveSites(ctx)
	if err != nil {
		t.Fatalf("ListActiveSites 失败: %v", err)
	}
	if len(sites) != 1 || sites[0].Domain != "active.example.com" || sites[0].Timeout != 25 {
		t.Fatalf("期望仅返回 1 个启用站点且 Timeout=25，实际=%+v", sites)
	}
}
