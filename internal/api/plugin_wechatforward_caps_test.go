package api

import (
	"context"
	"testing"

	"github.com/4Nest/moviepilot-neo-go/internal/db"
	"github.com/4Nest/moviepilot-neo-go/internal/pluginhost"
)

func TestPluginWeChatForwardSubscribeHistoryReader(t *testing.T) {
	ctx := context.Background()
	database, err := db.Open(ctx, db.Config{SQLitePath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// 插入两条订阅历史，验证 id DESC 倒序与 backdrop/poster/username 字段完整透传
	if _, err := database.Exec(ctx, `
		INSERT INTO subscribehistory (name, year, type, tmdbid, season, poster, backdrop, date, username, episode_group, total_episode)
		VALUES
		('庆余年', '2019', '电视剧', 95905, 1, 'https://img/p1.jpg', 'https://img/b1.jpg', '2026-12-10 10:00:00', 'bob', '', 46),
		('庆余年', '2019', '电视剧', 95905, 2, 'https://img/p2.jpg', 'https://img/b2.jpg', '2026-12-15 10:00:00', 'alice', 'grp-a', 36)
	`); err != nil {
		t.Fatalf("写入 subscribehistory 测试数据失败: %v", err)
	}

	adapter := &pluginSubscribeAdapter{db: database}
	var reader pluginhost.SubscribeHistoryReader = adapter

	items, err := reader.ListSubscribeHistory(ctx, 10)
	if err != nil {
		t.Fatalf("ListSubscribeHistory 失败: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("期望 2 条订阅历史，实际 %d", len(items))
	}
	if items[0].Season != 2 || items[0].Username != "alice" || items[0].Backdrop != "https://img/b2.jpg" || items[0].Poster != "https://img/p2.jpg" {
		t.Fatalf("最新订阅历史字段不符: %+v", items[0])
	}
	if items[1].Season != 1 || items[1].Username != "bob" {
		t.Fatalf("第二条订阅历史字段不符: %+v", items[1])
	}

	limited, err := reader.ListSubscribeHistory(ctx, 1)
	if err != nil || len(limited) != 1 || limited[0].Season != 2 {
		t.Fatalf("limit=1 截断异常: err=%v items=%+v", err, limited)
	}
}
