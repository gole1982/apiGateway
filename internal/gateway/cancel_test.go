package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gateway/internal/models"
	"gateway/internal/scheduler"
)

func newTestGateway(t *testing.T) (*ProxyGateway, *scheduler.Manager) {
	t.Helper()
	m := scheduler.NewManager(scheduler.DefaultConfig())
	t.Cleanup(m.Close)
	return &ProxyGateway{httpClient: &http.Client{}, scheduler: m}, m
}

// 客户端中途断开（"停止生成"）不是上游故障：tryKeyForRAPI 必须原样返回
// context 错误，且不得把任何 key 打进冷却。回归时一次取消会把整个 key 池
// 逐个误标失败，随后整条链路被判定耗尽。
func TestTryKeyForRAPIClientCancelDoesNotMarkKeys(t *testing.T) {
	var once sync.Once
	started := make(chan struct{})
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		once.Do(func() { close(started) })
		// 兜底超时而不是无限等 r.Context().Done()：在 Windows 上实测（纯标准库，
		// 与本仓库代码无关）客户端取消一个带 body 的 POST 并不会让服务端立即
		// 收到连接关闭，r.Context() 可能迟迟不触发。httptest.Server.Close()
		// 会一直等在跑的 handler 返回，没有这个兜底整个测试就会挂到
		// go test 的默认超时。真实断言（err/hits/cooling）在这之前已经由
		// tryKeyForRAPI 的返回值验证过，这里只是让 handler 保证退出。
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer srv.Close()

	g, m := newTestGateway(t)
	rapi := models.RAPIWithPlatform{ID: 5, PlatformID: 3, Alias: "m", Model: "m", BaseURL: srv.URL}
	rapi.Keys = []models.PlatformKey{
		{ID: 1, PlatformID: 3, KeyIndex: 0, Token: "a", Enabled: true},
		{ID: 2, PlatformID: 3, KeyIndex: 1, Token: "b", Enabled: true},
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-started; cancel() }()

	_, err := g.tryKeyForRAPI(ctx, rapi, srv.URL+"/v1/chat/completions", []byte(`{}`), "req-test", 0, "", "openai")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("upstream hits = %d, want 1 (no retry on other keys after cancel)", n)
	}
	for _, ks := range m.Snapshot().Keys {
		if ks.Cooling {
			t.Errorf("key %d is cooling after a client cancel; cancels must not count as key failures", ks.ID)
		}
	}
}

// 旧式平台（无凭据行，用 platform.token 合成 key）的冷却必须按平台隔离。
// 回归时所有平台共用合成 key ID -1：A 平台一次 429 会让 B 平台直接判池耗尽、
// 连上游都不打。
func TestSyntheticKeyCooldownIsolatedPerPlatform(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer srv.Close()

	g, _ := newTestGateway(t)
	url := srv.URL + "/v1/chat/completions"
	rapiA := models.RAPIWithPlatform{ID: 10, PlatformID: 3, Alias: "a", Model: "m", BaseURL: srv.URL, Token: "ta"}
	rapiB := models.RAPIWithPlatform{ID: 11, PlatformID: 4, Alias: "b", Model: "m", BaseURL: srv.URL, Token: "tb"}

	if _, err := g.tryKeyForRAPI(context.Background(), rapiA, url, []byte(`{}`), "req-a", 0, "", "openai"); !errors.Is(err, scheduler.ErrAllKeysUnavailable) {
		t.Fatalf("platform A: err = %v, want ErrAllKeysUnavailable after 429", err)
	}
	before := hits.Load()
	_, _ = g.tryKeyForRAPI(context.Background(), rapiB, url, []byte(`{}`), "req-b", 0, "", "openai")
	if hits.Load() == before {
		t.Fatal("platform B never reached upstream: its synthetic key shares platform A's cooldown")
	}
}
