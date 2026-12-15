package notify

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

func TestDispatcherOnDispatchHooksAndSwitches(t *testing.T) {
	var (
		mu       sync.Mutex
		observed []domain.NotificationMessage
	)
	disp := NewDispatcher(QueueOptions{
		Capacity:       16,
		MaxRetries:     0,
		BaseRetryDelay: time.Millisecond,
		DrainTimeout:   time.Second,
	})
	disp.SetOnDispatch(func(msg domain.NotificationMessage) {
		mu.Lock()
		observed = append(observed, msg)
		mu.Unlock()
	})
	disp.ReplaceAllWithMeta(nil, map[string]bool{"订阅": true}) // 显式关闭「订阅」分类

	// 1. 无注册主渠道时：EmitDispatch 对未关闭分类正常触发，对关闭分类/SkipDispatchHook 静默拦截
	disp.EmitDispatch(domain.NotificationMessage{
		MType: "整理入库",
		Title: "沙丘2 (2024) 已入库",
		Text:  "4K",
	})
	disp.EmitDispatch(domain.NotificationMessage{
		MType: "订阅",
		Title: "被全局关闭的订阅通知",
	})
	disp.EmitDispatch(domain.NotificationMessage{
		MType:            "整理入库",
		Title:            "防环跳过通知",
		SkipDispatchHook: true,
	})
	// 无注册主渠道时：广播 & 显式 channel=wechat 触发 OnDispatch，显式 channel=telegram 不触发
	if err := disp.Enqueue(domain.NotificationMessage{MType: "资源下载", Title: "开始下载 无主渠道广播"}); err != nil {
		t.Fatalf("无渠道 Enqueue 应返回 nil，实际 %v", err)
	}
	if err := disp.Enqueue(domain.NotificationMessage{Channel: "wechat", MType: "整理入库", Title: "无主渠道定向企微"}); err != nil {
		t.Fatalf("无渠道定向 wechat Enqueue 应返回 nil，实际 %v", err)
	}
	if err := disp.Enqueue(domain.NotificationMessage{Channel: "telegram", MType: "整理入库", Title: "无主渠道定向TG应跳过"}); err != nil {
		t.Fatalf("无渠道定向 telegram Enqueue 应返回 nil，实际 %v", err)
	}

	mu.Lock()
	if len(observed) != 3 ||
		observed[0].Title != "沙丘2 (2024) 已入库" ||
		observed[1].Title != "开始下载 无主渠道广播" ||
		observed[2].Title != "无主渠道定向企微" {
		t.Fatalf("无主渠道 OnDispatch 观察结果异常: %+v", observed)
	}
	observed = nil
	mu.Unlock()

	// 2. 渠道级 switchs 过滤掉某分类（全局开关开启）时，Enqueue 与 Send 仍必须触发 OnDispatch；自定义企微渠道名归一化为 wechat
	disp.ReplaceAllWithMeta([]ChannelRegistration{
		{Driver: &raceTestDriver{name: "家庭推送"}, Type: "wechat", Switches: []string{"资源下载"}},
		{Driver: &raceTestDriver{name: "tg-main"}, Type: "telegram", Switches: []string{"资源下载"}},
	}, map[string]bool{"订阅": true})
	disp.Start(context.Background())

	// 「整理入库」被两个主渠道的 channelSwitchs 均过滤，但全局开关开启 -> OnDispatch 必须收到！
	if err := disp.Enqueue(domain.NotificationMessage{MType: "整理入库", Title: "渠道开关过滤但插件应收-异步"}); err != nil {
		t.Fatalf("Enqueue 失败: %v", err)
	}
	if _, err := disp.Send(context.Background(), domain.NotificationMessage{MType: "整理入库", Title: "渠道开关过滤但插件应收-同步"}); err != nil {
		t.Fatalf("Send 失败: %v", err)
	}
	// 自定义渠道名「家庭推送」(Type=wechat) 在 OnDispatch 中应归一化为 "wechat"
	if _, err := disp.Send(context.Background(), domain.NotificationMessage{Channel: "家庭推送", MType: "资源下载", Title: "自定义渠道名归一化"}); err != nil {
		t.Fatalf("自定义渠道名 Send 失败: %v", err)
	}
	// SkipDispatchHook=true（模板测试/防环）不触发 OnDispatch
	if _, err := disp.Send(context.Background(), domain.NotificationMessage{MType: "资源下载", Title: "模板测试不广播", SkipDispatchHook: true}); err != nil {
		t.Fatalf("SkipDispatchHook Send 失败: %v", err)
	}
	// 被全局关闭的「订阅」分类不触发 OnDispatch
	if err := disp.Enqueue(domain.NotificationMessage{MType: "订阅", Title: "应被全局关闭拦截"}); err != nil {
		t.Fatalf("被全局关闭分类 Enqueue 应返回 nil，实际 %v", err)
	}
	// 已取消的 ctx 调 Send 不应触发 OnDispatch
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := disp.Send(canceledCtx, domain.NotificationMessage{MType: "资源下载", Title: "已取消ctx不触发"}); err == nil {
		t.Fatal("已取消 ctx 调 Send 应返回错误")
	}

	mu.Lock()
	if len(observed) != 3 ||
		observed[0].Title != "渠道开关过滤但插件应收-异步" ||
		observed[1].Title != "渠道开关过滤但插件应收-同步" ||
		observed[2].Title != "自定义渠道名归一化" ||
		observed[2].Channel != "wechat" {
		t.Fatalf("渠道开关/归一化/防环 OnDispatch 断言失败: %+v", observed)
	}
	observed = nil
	mu.Unlock()

	// 3. Close 后 Send 返回 ErrDispatcherClosed 且不再触发 OnDispatch
	if err := disp.Close(context.Background()); err != nil {
		t.Fatalf("Close 失败: %v", err)
	}
	if _, err := disp.Send(context.Background(), domain.NotificationMessage{MType: "资源下载", Title: "关停后不触发"}); err != ErrDispatcherClosed {
		t.Fatalf("Close 后 Send 应返回 ErrDispatcherClosed，实际 %v", err)
	}
	mu.Lock()
	if len(observed) != 0 {
		t.Fatalf("Close 后不应触发 OnDispatch，实际 %+v", observed)
	}
	mu.Unlock()
}

func TestDispatcherOnDispatchSurvivesFullPrimaryQueue(t *testing.T) {
	var (
		mu       sync.Mutex
		observed []string
	)
	// 容量为 1 且未 Start（故意填满队列模拟主渠道故障积压）
	disp := NewDispatcher(QueueOptions{
		Capacity:       1,
		MaxRetries:     0,
		BaseRetryDelay: time.Millisecond,
		DrainTimeout:   time.Second,
	})
	disp.Register(&raceTestDriver{name: "telegram"})
	disp.SetOnDispatch(func(msg domain.NotificationMessage) {
		mu.Lock()
		observed = append(observed, msg.Title)
		mu.Unlock()
	})

	if err := disp.Enqueue(domain.NotificationMessage{Title: "msg-1"}); err != nil {
		t.Fatalf("第 1 条入队失败: %v", err)
	}
	if err := disp.Enqueue(domain.NotificationMessage{Title: "msg-2"}); err != ErrQueueFull {
		t.Fatalf("第 2 条应返回 ErrQueueFull，实际 %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(observed) != 2 || observed[0] != "msg-1" || observed[1] != "msg-2" {
		t.Fatalf("主渠道队列满时仍应触发 OnDispatch 给外部插件，实际 %+v", observed)
	}
}
