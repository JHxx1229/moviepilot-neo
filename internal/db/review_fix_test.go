package db

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestReviewFix_TouchesSQLTableVariants(t *testing.T) {
	cases := []struct {
		sql   string
		table string
		want  bool
	}{
		{`UPDATE OR IGNORE site SET pri = 1 WHERE id = 1`, "site", true},
		{"UPDATE OR REPLACE\n\t`site`\nSET pri = 2", "site", true},
		{`INSERT INTO main."site" (name) VALUES ('x')`, "site", true},
		{`DELETE FROM public.[site] WHERE id = 1`, "site", true},
		{`DELETE FROM ONLY "user" WHERE id = 1`, "user", true},
		{`UPDATE systemconfig SET value = '1'`, "systemconfig", true},
		{`INSERT INTO siteuserdata (domain) VALUES ('a')`, "site", false},
		{`UPDATE subscribe SET sites = '[1]'`, "site", false},
		{`UPDATE downloadhistory SET site = 'pt'`, "site", false},
		{`UPDATE userconfig SET value = 'x'`, "user", false},
	}
	for _, tc := range cases {
		got := touchesSQLTable(tc.sql, tc.table)
		// touchesSQLTable expects lowercase SQL
		if got != tc.want {
			gotLow := touchesSQLTable(stringsToLowerASCII(tc.sql), tc.table)
			if gotLow != tc.want {
				t.Fatalf("touchesSQLTable(%q, %q) = %v, want %v", tc.sql, tc.table, gotLow, tc.want)
			}
		}
	}
}

func stringsToLowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func TestReviewFix_StrmMediaInfoStatusOverwriteReconcileAndHashSrcs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "review.db")
	database, err := Open(ctx, Config{SQLitePath: dbPath, WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. 初始入库 + MediaInfo ready
	if err := database.UpsertStrmRecord(ctx, &domain.StrmRecord{
		StrmPath:     "/strm/Movies/A.strm",
		MediaRelPath: "Movies/A.mkv",
		StorageSlug:  "u115",
		PickCode:     "pc-v1",
		CloudPath:    "/media/Movies/A.mkv",
		FileSize:     1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := database.UpsertStrmMediaInfo(ctx, &domain.StrmMediaInfo{
		StorageSlug:  "u115",
		MediaKey:     "pc-v1",
		MediaRelPath: "Movies/A.mkv",
		PickCode:     "pc-v1",
		ProbeStatus:  "ready",
	}); err != nil {
		t.Fatal(err)
	}
	ready, pending, failed, err := database.CountStrmRecordMediaInfoStats(ctx)
	if err != nil || ready != 1 || pending != 0 || failed != 0 {
		t.Fatalf("initial stats mismatch: ready=%d pending=%d failed=%d err=%v", ready, pending, failed, err)
	}

	// 2. 洗版覆盖同 strm_path 为新 pick_code（尚未探测新版本）：ON CONFLICT DO UPDATE 必须把 mediainfo_status 重置为 pending
	if err := database.UpsertStrmRecord(ctx, &domain.StrmRecord{
		StrmPath:     "/strm/Movies/A.strm",
		MediaRelPath: "Movies/A.mkv",
		StorageSlug:  "u115",
		PickCode:     "pc-v2",
		CloudPath:    "/media/Movies/A.mkv",
		FileSize:     2000,
	}); err != nil {
		t.Fatal(err)
	}
	ready, pending, failed, err = database.CountStrmRecordMediaInfoStats(ctx)
	if err != nil || ready != 0 || pending != 1 || failed != 0 {
		t.Fatalf("after overwrite with new pick_code expected pending=1, got ready=%d pending=%d failed=%d err=%v", ready, pending, failed, err)
	}

	// 3. 模拟存量升级库：mediainfo_status 被历史遗留为 pending 但缓存已 ready -> 重启 Open 迁移对账自动修复
	if err := database.UpsertStrmMediaInfo(ctx, &domain.StrmMediaInfo{
		StorageSlug:  "u115",
		MediaKey:     "pc-v2",
		MediaRelPath: "Movies/A.mkv",
		PickCode:     "pc-v2",
		ProbeStatus:  "ready",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `UPDATE strm_record SET mediainfo_status = 'pending' WHERE strm_path = '/strm/Movies/A.strm'`); err != nil {
		t.Fatal(err)
	}
	_ = database.Close()

	reopened, err := Open(ctx, Config{SQLitePath: dbPath, WALEnable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	ready, pending, failed, err = reopened.CountStrmRecordMediaInfoStats(ctx)
	if err != nil || ready != 1 || pending != 0 || failed != 0 {
		t.Fatalf("startup migration should reconcile drifted mediainfo_status to ready=1, got ready=%d pending=%d failed=%d err=%v", ready, pending, failed, err)
	}
	if err := reopened.UpsertStrmRecord(ctx, &domain.StrmRecord{
		StrmPath:     "/strm/Movies/B.strm",
		MediaRelPath: "Movies/B.mkv",
		StorageSlug:  "u115",
		PickCode:     "pc-b1",
		CloudPath:    "/media/Movies/B.mkv",
		FileSize:     3000,
	}); err != nil {
		t.Fatal(err)
	}
	miCached, miPending, err := reopened.CountStrmMediaInfoStats(ctx)
	if err != nil || miCached != 2 || miPending != 1 {
		t.Fatalf("CountStrmMediaInfoStats expected cached=2 pending=1, got cached=%d pending=%d err=%v", miCached, miPending, err)
	}

	// 4. 验证 BatchGetTransferHashStates 采集 HandledSrcs（排除 context canceled）
	_, err = reopened.Exec(ctx, `INSERT INTO transferhistory (src, dest, mode, status, errmsg, download_hash) VALUES ('/dl/Show/E01.mkv', '/out/E01.mkv', 'upload_115', 1, '', 'hash_multi')`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reopened.Exec(ctx, `INSERT INTO transferhistory (src, dest, mode, status, errmsg, download_hash) VALUES ('/dl/Show/E02.mkv', '/out/E02.mkv', 'upload_115', 0, 'context canceled', 'hash_multi')`)
	if err != nil {
		t.Fatal(err)
	}
	stMap, err := reopened.BatchGetTransferHashStates(ctx, []string{"hash_multi"})
	if err != nil {
		t.Fatal(err)
	}
	st := stMap["hash_multi"]
	if !st.Handled || !st.Succeeded {
		t.Fatalf("expected handled+succeeded for hash_multi, got %+v", st)
	}
	if _, ok := st.HandledSrcs["/dl/Show/E01.mkv"]; !ok {
		t.Fatalf("expected E01 in HandledSrcs, got %+v", st.HandledSrcs)
	}
	if _, ok := st.HandledSrcs["/dl/Show/E02.mkv"]; ok {
		t.Fatalf("canceled E02 must not appear in HandledSrcs, got %+v", st.HandledSrcs)
	}
}
