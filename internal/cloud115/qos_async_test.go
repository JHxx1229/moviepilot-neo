package cloud115

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/internal/domain"
)

type blockingNotifier struct {
	sendCalls atomic.Int32
	blockDur  time.Duration
}

func (n *blockingNotifier) Send(ctx context.Context, msg domain.NotificationMessage) (string, error) {
	n.sendCalls.Add(1)
	select {
	case <-time.After(n.blockDur):
		return "ok", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (n *blockingNotifier) Edit(ctx context.Context, msg domain.NotificationMessage) error {
	return nil
}

type enqueuingNotifier struct {
	enqueueCalls atomic.Int32
	sendCalls    atomic.Int32
}

func (n *enqueuingNotifier) Send(ctx context.Context, msg domain.NotificationMessage) (string, error) {
	n.sendCalls.Add(1)
	return "sync", nil
}

func (n *enqueuingNotifier) Edit(ctx context.Context, msg domain.NotificationMessage) error {
	return nil
}

func (n *enqueuingNotifier) Enqueue(msg domain.NotificationMessage) error {
	n.enqueueCalls.Add(1)
	return nil
}

func TestQoSTripGuardAndRateLimitDoNotBlockHotPath(t *testing.T) {
	slowNotif := &blockingNotifier{blockDur: 2 * time.Second}
	sched := NewQoSScheduler("u115", 10, 10, 5*time.Minute, nil, slowNotif)

	var snapCalls atomic.Int32
	sched.SetOnGuardChange(func(snap PersistedGuardSnapshot) {
		time.Sleep(300 * time.Millisecond)
		snapCalls.Add(1)
	})

	start := time.Now()
	sched.TripGuard(context.Background(), "429 burst", 2*time.Minute)
	sched.RecordChannelRateLimit(context.Background(), "openapi", "rate limit", 10*time.Minute)
	sched.RecordChannelRateLimit(context.Background(), "cookie:1", "rate limit", 10*time.Minute)
	elapsed := time.Since(start)

	if elapsed > 100*time.Millisecond {
		t.Fatalf("TripGuard/RecordChannelRateLimit 不应同步阻塞通知或写库，实际耗时 %v", elapsed)
	}

	sched.Close()
	if snapCalls.Load() < 1 {
		t.Fatalf("Close 必须刷出挂起的冷却快照，实际 snapCalls=%d", snapCalls.Load())
	}
}

func TestQoSPrefersNonBlockingEnqueueWhenAvailable(t *testing.T) {
	enq := &enqueuingNotifier{}
	sched := NewQoSScheduler("u115", 10, 10, 5*time.Minute, nil, enq)
	defer sched.Close()

	sched.TripGuard(context.Background(), "429", time.Minute)
	if enq.enqueueCalls.Load() != 1 {
		t.Fatalf("期望优先走非阻塞 Enqueue，实际 enqueueCalls=%d", enq.enqueueCalls.Load())
	}
	if enq.sendCalls.Load() != 0 {
		t.Fatalf("实现 Enqueue 时不应调用同步 Send，实际 sendCalls=%d", enq.sendCalls.Load())
	}
}

func TestUploadReusesInitSessionAfterRapidMiss(t *testing.T) {
	var initCalls atomic.Int32
	var ossServerURL string

	ossSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Query().Has("uploads"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>`))
		case r.Method == http.MethodPut:
			w.Header().Set("ETag", `"etag-1"`)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"state":true}`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ossSrv.Close()
	ossServerURL = ossSrv.URL

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/open/upload/init":
			initCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"data": map[string]any{
					"status":    1,
					"pick_code": "pc_new",
					"bucket":    "test-bucket",
					"object":    "obj/test.mkv",
					"callback": map[string]any{
						"callback":     `{"callbackUrl":"https://cb"}`,
						"callback_var": `{"x:uid":"1"}`,
					},
				},
			})
		case "/open/upload/get_token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"data": []map[string]any{{
					"endpoint":          ossServerURL,
					"AccessKeyId":       "ak",
					"AccessKeySecret":   "sk",
					"SecurityToken":     "st",
					"Expiration":        time.Now().Add(time.Hour).Format(time.RFC3339),
				}},
			})
		case "/open/folder/get_info":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state": true,
				"data": map[string]any{
					"file_id":   "f_100",
					"file_name": "sample.mkv",
					"pick_code": "pc_new",
					"size_byte": 1024,
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"state": true, "data": map[string]any{}})
		}
	}))
	defer apiSrv.Close()

	tmpFile := filepath.Join(t.TempDir(), "sample.mkv")
	if err := os.WriteFile(tmpFile, make([]byte, 1024), 0o644); err != nil {
		t.Fatal(err)
	}

	cli := NewClient(Config{
		StorageSlug:    "u115",
		OpenAPIBaseURL: apiSrv.URL,
		APIQPS:         50,
		DownURLQPS:     50,
		OpenAPI: OpenAPICredential{
			AccessToken: "tok",
			ExpiresIn:   7200,
			RefreshTime: time.Now().Unix(),
		},
	})
	defer cli.Close()

	targetDir := FileItem{FileID: "dir_1", Path: "/media/Movies", IsDir: true}

	// Step 1: RapidOnly 探测未命中，应缓存 init 会话
	probe, err := cli.UploadWithOptions(context.Background(), targetDir, tmpFile, "sample.mkv", UploadOptions{RapidOnly: true})
	if err != nil || !probe.NeedUpload || probe.Rapid {
		t.Fatalf("期望秒传未命中 NeedUpload=true，实际 probe=%+v err=%v", probe, err)
	}

	// Step 2: 紧随其后执行实传，应复用已协商的 init 会话不再重复调用 /open/upload/init
	res, err := cli.UploadWithOptions(context.Background(), targetDir, tmpFile, "sample.mkv", UploadOptions{RapidOnly: false})
	if err != nil || res == nil || res.Item == nil {
		t.Fatalf("实传失败: res=%+v err=%v", res, err)
	}
	if got := initCalls.Load(); got != 1 {
		t.Fatalf("秒传探测转实传应复用 init 会话，期望 /open/upload/init 仅调用 1 次，实际 %d 次", got)
	}
}
