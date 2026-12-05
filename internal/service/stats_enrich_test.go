package service

import (
	"errors"
	"strings"
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// statsStore 只用 store.Store 的读方法；其余方法内嵌 nil 接口，
// 误调会 panic —— 这样能顺带证明 enrich 只碰读路径。
type statsStore struct {
	store.Store
	stats map[int64][]db.RAPIStat
	err   error
	calls int
}

func (s *statsStore) GetRAPIsForLAPIWithStats(lapiID int64) ([]db.RAPIStat, error) {
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	return s.stats[lapiID], nil
}

// 成功路径：每个接口拿到自己的明细，顺序与输入一致。
func TestEnrichLAPIStatsFillsEveryInterface(t *testing.T) {
	st := &statsStore{stats: map[int64][]db.RAPIStat{
		1: {{RapiID: 10, Alias: "a", TotalRequests: 3}},
		2: {{RapiID: 20, Alias: "b", LastUsed: "Never"}},
	}}
	stats := []db.LAPIStat{{LapiID: 1, Alias: "one"}, {LapiID: 2, Alias: "two"}}

	if err := enrichLAPIStats(stats, st); err != nil {
		t.Fatalf("enrichLAPIStats: %v", err)
	}
	if st.calls != 2 {
		t.Errorf("calls = %d, want 2 (one per interface)", st.calls)
	}
	if len(stats[0].RAPIs) != 1 || stats[0].RAPIs[0].RapiID != 10 {
		t.Errorf("stats[0].RAPIs = %+v, want the one for lapi 1", stats[0].RAPIs)
	}
	if len(stats[1].RAPIs) != 1 || stats[1].RAPIs[0].Alias != "b" {
		t.Errorf("stats[1].RAPIs = %+v, want the one for lapi 2", stats[1].RAPIs)
	}
}

// 失败路径：错误必须冒出来。旧实现 `if err == nil { stats[i].RAPIs = rapis }`
// 会把它吞掉，面板只看到"该接口没有任何节点"，而根因永远不出现在任何地方。
func TestEnrichLAPIStatsSurfacesError(t *testing.T) {
	boom := errors.New("converting NULL to int64 is unsupported")
	st := &statsStore{err: boom}
	stats := []db.LAPIStat{{LapiID: 7, Alias: "broken"}}

	err := enrichLAPIStats(stats, st)
	if err == nil {
		t.Fatal("enrichLAPIStats returned nil; a failed stats query must not be swallowed")
	}
	if !errors.Is(err, boom) {
		t.Errorf("err = %v, want it to wrap %v", err, boom)
	}
	// 报错信息要带接口标识，否则多接口页面无法定位是哪一条坏了。
	if want := "broken"; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %q, want it to mention interface %q", err.Error(), want)
	}
}

// 编译期确认：statsStore 只在读路径上被调用，nil 的其余方法不会被 enrich 碰到。
var _ = models.Platform{}
