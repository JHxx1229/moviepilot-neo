package cloud115

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingBatchTreeStore struct {
	mu          sync.Mutex
	nodes       map[string]CloudTreeNode
	singleCalls atomic.Int32
	batchCalls  atomic.Int32
	batchItems  atomic.Int32
	cursor      int64
}

func newCountingBatchTreeStore() *countingBatchTreeStore {
	return &countingBatchTreeStore{nodes: make(map[string]CloudTreeNode)}
}

func (s *countingBatchTreeStore) UpsertNode(_ context.Context, n CloudTreeNode) error {
	s.singleCalls.Add(1)
	s.mu.Lock()
	s.nodes[n.RemoteFileID] = n
	s.mu.Unlock()
	return nil
}

func (s *countingBatchTreeStore) UpsertNodesBatch(_ context.Context, nodes []CloudTreeNode) error {
	s.batchCalls.Add(1)
	s.batchItems.Add(int32(len(nodes)))
	s.mu.Lock()
	for _, n := range nodes {
		s.nodes[n.RemoteFileID] = n
	}
	s.mu.Unlock()
	return nil
}

func (s *countingBatchTreeStore) DeleteNode(_ context.Context, _, fid string) error {
	s.mu.Lock()
	delete(s.nodes, fid)
	s.mu.Unlock()
	return nil
}

func (s *countingBatchTreeStore) GetByFileID(_ context.Context, _, fid string) (*CloudTreeNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[fid]
	if !ok {
		return nil, nil
	}
	return &n, nil
}

func (s *countingBatchTreeStore) GetByPath(_ context.Context, _, p string) (*CloudTreeNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.nodes {
		if n.CloudPath == p {
			cp := n
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *countingBatchTreeStore) ListChildren(_ context.Context, _, pid string) ([]CloudTreeNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []CloudTreeNode
	for _, n := range s.nodes {
		if n.ParentCID == pid {
			out = append(out, n)
		}
	}
	return out, nil
}

func (s *countingBatchTreeStore) GetCursor(_ context.Context, _ string) (int64, error) {
	return s.cursor, nil
}

func (s *countingBatchTreeStore) SetCursor(_ context.Context, _ string, c int64) error {
	s.cursor = c
	return nil
}

func TestTreeSyncHealSingleCIDSkipsUnchangedWritesAndBatchesDirty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"state": true,
			"data": [
				{"fid": "f1", "pid": "100", "fn": "ep1.mkv", "pc": "pc1", "fs": 1000, "sha1": "abc", "fc": "1"},
				{"fid": "f2", "pid": "100", "fn": "ep2.mkv", "pc": "pc2", "fs": 2000, "sha1": "def", "fc": "1"}
			],
			"count": 2
		}`))
	}))
	defer srv.Close()

	store := newCountingBatchTreeStore()
	cli := NewClient(Config{
		StorageSlug:    "u115",
		OpenAPIBaseURL: srv.URL,
		WebAPIBaseURL:  srv.URL,
		APIQPS:         100,
		DownURLQPS:     100,
		TreeStore:      store,
		OpenAPI: OpenAPICredential{
			AccessToken: "tok",
			ExpiresIn:   7200,
			RefreshTime: time.Now().Unix(),
		},
	})
	defer cli.Close()
	syncer := NewTreeSynchronizer(cli, nil)

	// 首次 Heal：2 个新增文件走 1 次批量 UpsertNodesBatch
	changes1, err := syncer.HealSingleCID(context.Background(), "100", "/media/Show")
	if err != nil {
		t.Fatalf("首次 HealSingleCID 失败: %v", err)
	}
	if len(changes1) != 2 {
		t.Fatalf("期望 2 条新增变更，实际=%d", len(changes1))
	}
	if store.singleCalls.Load() != 0 || store.batchCalls.Load() != 1 || store.batchItems.Load() != 2 {
		t.Fatalf("期望走 1 次批量写入(2项)，实际 single=%d batch=%d items=%d",
			store.singleCalls.Load(), store.batchCalls.Load(), store.batchItems.Load())
	}

	// 二次 Heal（无任何变更）：必须 0 次 DB 写入！
	changes2, err := syncer.HealSingleCID(context.Background(), "100", "/media/Show")
	if err != nil {
		t.Fatalf("二次 HealSingleCID 失败: %v", err)
	}
	if len(changes2) != 0 {
		t.Fatalf("无变更时不应产生变更事件，实际=%d", len(changes2))
	}
	if store.singleCalls.Load() != 0 || store.batchCalls.Load() != 1 {
		t.Fatalf("无变更目录不应触发任何 DB 写操作，实际 single=%d batch=%d",
			store.singleCalls.Load(), store.batchCalls.Load())
	}
}
