package db

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestBatch4SQLitePragmasIndexesAndCacheInvalidation(t *testing.T) {
	ctx := context.Background()
	database, err := Open(ctx, Config{SQLitePath: filepath.Join(t.TempDir(), "b4.db"), WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 1. 验证 PRAGMA cache_size(-16000) 与 temp_store(MEMORY=2)
	var cacheSize, tempStore int
	if err := database.QueryRow(ctx, `PRAGMA cache_size`).Scan(&cacheSize); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(ctx, `PRAGMA temp_store`).Scan(&tempStore); err != nil {
		t.Fatal(err)
	}
	if cacheSize != -16000 {
		t.Fatalf("期望 cache_size=-16000，实际=%d", cacheSize)
	}
	if tempStore != 2 {
		t.Fatalf("期望 temp_store=2(MEMORY)，实际=%d", tempStore)
	}

	// 2. 验证 siteCache 不会被 siteuserdata / subscribe / downloadhistory 写操作误清，仅在写 site 时失效
	if _, err := database.UpsertSite(ctx, &SiteRow{Name: "S1", Domain: "s1.example.com", URL: "https://s1.example.com/", IsActive: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.ListSites(ctx); err != nil {
		t.Fatal(err)
	}
	if database.siteCache.Load() == nil {
		t.Fatalf("ListSites 后 siteCache 应已填充")
	}
	_, err = database.Exec(ctx, `INSERT INTO siteuserdata (domain, name, updated_day, updated_time) VALUES ('s1.example.com', 'S1', '2026-12-14', '00:00:00')`)
	if err != nil {
		t.Fatal(err)
	}
	if database.siteCache.Load() == nil {
		t.Fatalf("写入 siteuserdata 不应误清 siteCache")
	}
	_, err = database.Exec(ctx, `INSERT INTO subscribe (name, type, state, sites) VALUES ('Test', '电影', 'N', '[1]')`)
	if err != nil {
		t.Fatal(err)
	}
	if database.siteCache.Load() == nil {
		t.Fatalf("写入 subscribe(含 sites 列) 不应误清 siteCache")
	}
	_, err = database.Exec(ctx, `UPDATE site SET name = 'S1-Updated' WHERE domain = 's1.example.com'`)
	if err != nil {
		t.Fatal(err)
	}
	if database.siteCache.Load() != nil {
		t.Fatalf("更新 site 表后必须立即失效 siteCache")
	}

	// 3. 验证 ListStrmByPathPrefix 严格前缀范围查询（命中索引且不误伤兄弟目录）
	if err := database.UpsertStrmRecordsBatch(ctx, []*domain.StrmRecord{
		{StrmPath: "/strm/TV/Show/S01E01.strm", MediaRelPath: "TV/Show/S01E01.mkv", StorageSlug: "u115", CloudPath: "/media/TV/Show/S01E01.mkv"},
		{StrmPath: "/strm/TV/Show/S01E02.strm", MediaRelPath: "TV/Show/S01E02.mkv", StorageSlug: "u115", CloudPath: "/media/TV/Show/S01E02.mkv"},
		{StrmPath: "/strm/TV/Show2/S01E01.strm", MediaRelPath: "TV/Show2/S01E01.mkv", StorageSlug: "u115", CloudPath: "/media/TV/Show2/S01E01.mkv"},
	}); err != nil {
		t.Fatal(err)
	}
	matched, err := database.ListStrmByPathPrefix(ctx, "/strm/TV/Show")
	if err != nil {
		t.Fatal(err)
	}
	if len(matched) != 2 {
		t.Fatalf("期望精确命中 /strm/TV/Show 下 2 条（不含 Show2），实际=%d", len(matched))
	}
	rows, err := database.Query(ctx, `EXPLAIN QUERY PLAN SELECT id FROM strm_record WHERE strm_path = '/strm/TV/Show' OR (strm_path >= '/strm/TV/Show/' AND strm_path < '/strm/TV/Show0')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	planText := ""
	for rows.Next() {
		var id, parent, notused int
		var detail string
		_ = rows.Scan(&id, &parent, &notused, &detail)
		planText += detail + " | "
	}
	if !strings.Contains(strings.ToUpper(planText), "INDEX") {
		t.Fatalf("ListStrmByPathPrefix 查询计划应命中索引，实际=%s", planText)
	}

	// 4. 验证 CountStrmRecordMediaInfoStats 与 EnsurePendingStrmMediaInfoBatch（不覆盖 ready）
	if err := database.UpsertStrmMediaInfo(ctx, &domain.StrmMediaInfo{
		StorageSlug:  "u115",
		MediaKey:     "k-ready",
		MediaRelPath: "TV/Show/S01E01.mkv",
		ProbeStatus:  "ready",
	}); err != nil {
		t.Fatal(err)
	}
	if err := database.UpsertStrmMediaInfo(ctx, &domain.StrmMediaInfo{
		StorageSlug:  "u115",
		MediaKey:     "k-fail",
		MediaRelPath: "TV/Show/S01E02.mkv",
		ProbeStatus:  "failed",
	}); err != nil {
		t.Fatal(err)
	}
	ready, pending, failed, err := database.CountStrmRecordMediaInfoStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ready != 1 || pending != 1 || failed != 1 {
		t.Fatalf("期望 ready=1 pending=1 failed=1，实际 ready=%d pending=%d failed=%d", ready, pending, failed)
	}
	if err := database.EnsurePendingStrmMediaInfoBatch(ctx, []*domain.StrmMediaInfo{
		{StorageSlug: "u115", MediaKey: "k-ready", MediaRelPath: "TV/Show/S01E01.mkv"},
		{StorageSlug: "u115", MediaKey: "k-fail", MediaRelPath: "TV/Show/S01E02.mkv"},
		{StorageSlug: "u115", MediaKey: "k-new", MediaRelPath: "TV/Show2/S01E01.mkv"},
	}); err != nil {
		t.Fatal(err)
	}
	miReady, err := database.GetStrmMediaInfo(ctx, "u115", "k-ready")
	if err != nil || miReady == nil || miReady.ProbeStatus != "ready" {
		t.Fatalf("EnsurePendingStrmMediaInfoBatch 不应覆盖已 ready 缓存: %+v", miReady)
	}
	ready2, pending2, failed2, err := database.CountStrmRecordMediaInfoStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ready2 != 1 || pending2 != 2 || failed2 != 0 {
		t.Fatalf("重试标记后期望 ready=1 pending=2 failed=0，实际 ready=%d pending=%d failed=%d", ready2, pending2, failed2)
	}

	// 5. 验证 SummarizeStrmPartitions 不在游标内 os.Stat 本地缺失路径，仅按 play_fail_count 计 Dead
	if err := database.RecordStrmPlayOutcome(ctx, "/strm/TV/Show/S01E01.strm", false); err != nil {
		t.Fatal(err)
	}
	stats, err := database.SummarizeStrmPartitions(ctx, []string{"TV"})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 1 || stats[0].Total != 3 || stats[0].Dead != 1 {
		t.Fatalf("期望 TV 分区 Total=3 Dead=1（无 os.Stat 误杀），实际=%+v", stats)
	}

	// 6. 验证 UpsertCloudFileCacheBatch 跨分片批量落盘
	cloudBatch := make([]CloudFileCacheRecord, 600)
	for i := range cloudBatch {
		cloudBatch[i] = CloudFileCacheRecord{
			StorageSlug:  "u115",
			RemoteFileID: fmt.Sprintf("fid-%d", i),
			ParentCID:    "100",
			CloudPath:    fmt.Sprintf("/media/f-%d.mkv", i),
		}
	}
	if err := database.UpsertCloudFileCacheBatch(ctx, cloudBatch); err != nil {
		t.Fatal(err)
	}
	children, err := database.ListCloudFileCacheChildren(ctx, "u115", "100")
	if err != nil || len(children) != 600 {
		t.Fatalf("期望批量写入 600 条 cloud_file_cache，实际=%d err=%v", len(children), err)
	}
}
