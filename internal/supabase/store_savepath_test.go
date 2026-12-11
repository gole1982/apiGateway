package supabase

import (
	"testing"
)

// newTestStore 建一个指向 restRouter 的 Store（每个用例独立 mock 表）。
func newTestStore(t *testing.T, rt *restRouter) *Store {
	t.Helper()
	srv := rt.serve(t)
	s, err := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

// GetLAPIIDsForRAPI 是保存路径的反查：必须真的按 rapi_id 过滤（不是读全表再
// 挑），且只回该模型所在的接口。mock 现在实现了任意列的 eq/in 过滤，所以这里
// 的断言能真正卡住“过滤条件写错/漏写”的回归。
func TestGetLAPIIDsForRAPI(t *testing.T) {
	rt := newRouter()
	rt.tables["lapi_rapi_order"] = []map[string]any{
		{"lapi_id": 3, "rapi_id": 7, "order_index": 0},
		{"lapi_id": 1, "rapi_id": 7, "order_index": 0},
		{"lapi_id": 2, "rapi_id": 8, "order_index": 0},
		{"lapi_id": 9, "rapi_id": 7, "order_index": 1},
	}
	s := newTestStore(t, rt)

	got, err := s.GetLAPIIDsForRAPI(7)
	if err != nil {
		t.Fatalf("GetLAPIIDsForRAPI: %v", err)
	}
	want := map[int64]bool{1: true, 3: true, 9: true}
	if len(got) != len(want) {
		t.Fatalf("ids = %v, want exactly %v", got, want)
	}
	for _, id := range got {
		if !want[id] {
			t.Errorf("ids = %v: unexpected lapi %d（rapi_id 过滤失效？）", got, id)
		}
	}

	// 不存在的模型：返回空，不发全表读依赖。
	if ids, err := s.GetLAPIIDsForRAPI(4242); err != nil || len(ids) != 0 {
		t.Errorf("ids for missing rapi = %v,%v; want empty,nil", ids, err)
	}
}

// bindingsForRAPI：单个端点的绑定只取自己那几行。旧实现拉全表再挑一行，
// 中心模式下是白白的全表读；改用过滤查询后必须有测试卡住“过滤没带上”。
func TestBindingsForRAPIOnlyOwnRows(t *testing.T) {
	rt := newRouter()
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 50, "credential_id": 35},
		{"rapi_id": 51, "credential_id": 77},
		{"rapi_id": 50, "credential_id": 21},
	}
	s := newTestStore(t, rt)

	got, err := s.bindingsForRAPI(50)
	if err != nil {
		t.Fatalf("bindingsForRAPI: %v", err)
	}
	// 真实 PostgREST 按 order=credential_id.asc 排序；mock 不排序，这里比集合。
	if got != "21,35" && got != "35,21" {
		t.Errorf("bindings = %q, want 21,35 (仅本端点)", got)
	}
	if got2, err := s.bindingsForRAPI(999); err != nil || got2 != "" {
		t.Errorf("bindings for missing endpoint = %q,%v; want empty,nil", got2, err)
	}
}

// GetRAPIAvailability 是保存路径的轻量读：只要 enabled/available，
// 语义必须与 GetRAPIByID 的这两个字段一致；中心无健康态列 → available 恒 true。
func TestGetRAPIAvailability(t *testing.T) {
	rt := newRouter()
	rt.tables["rapi"] = []map[string]any{
		{"id": 50, "enabled": true},
		{"id": 51, "enabled": false},
	}
	s := newTestStore(t, rt)

	en, av, found, err := s.GetRAPIAvailability(50)
	if err != nil || !found || !en || !av {
		t.Errorf("id=50 → (%v,%v,%v,%v), want (true,true,true,nil)", en, av, found, err)
	}
	en, av, found, err = s.GetRAPIAvailability(51)
	if err != nil || !found || en || !av {
		t.Errorf("id=51 → (%v,%v,%v,%v), want (false,true,true,nil)", en, av, found, err)
	}
	en, av, found, err = s.GetRAPIAvailability(99)
	if err != nil || found || en || av {
		t.Errorf("id=99 → (%v,%v,%v,%v), want (false,false,false,nil)", en, av, found, err)
	}
}

// filterMockRows 的列过滤语义自测：它此前只认 id 列，业务列过滤一律返回全表，
// 导致按 rapi_id / lapi_id / token_hash 过滤的查询在单测里等于没测。
func TestFilterMockRowsByBusinessColumn(t *testing.T) {
	rows := []map[string]any{
		{"id": 1, "rapi_id": 7, "lapi_id": 3, "token_hash": "aa"},
		{"id": 2, "rapi_id": 8, "lapi_id": 3, "token_hash": "bb"},
		{"id": 3, "rapi_id": 7, "lapi_id": 4, "token_hash": "cc"},
	}

	if got := filterMockRows(rows, ""); len(got) != 3 {
		t.Errorf("no filter → %d rows, want 3", len(got))
	}
	if got := filterMockRows(rows, "rapi_id=eq.8&select=id"); len(got) != 1 || got[0]["id"] != 2 {
		t.Errorf("rapi_id=eq.8 → %v, want [id=2]", got)
	}
	if got := filterMockRows(rows, "token_hash=eq.aa"); len(got) != 1 || got[0]["id"] != 1 {
		t.Errorf("token_hash=eq.aa → %v, want [id=1]", got)
	}
	if got := filterMockRows(rows, "lapi_id=in.(3,4)&rapi_id=eq.7"); len(got) != 2 {
		t.Errorf("lapi_id in (3,4) + rapi_id=7 → %d rows, want 2", len(got))
	}
	if got := filterMockRows(rows, "order=id.asc&limit=1"); len(got) != 3 {
		t.Errorf("non-filter params must not filter: %d rows, want 3", len(got))
	}
	// 数字列的 Go int / float64 / int64 三种形态都必须匹配同一个 eq 值。
	mixed := []map[string]any{
		{"id": 5, "rapi_id": float64(7)},
		{"id": 6, "rapi_id": int64(9)},
	}
	if got := filterMockRows(mixed, "rapi_id=eq.7"); len(got) != 1 || got[0]["id"] != 5 {
		t.Errorf("float64 eq → %v, want [id=5]", got)
	}
	if got := filterMockRows(mixed, "rapi_id=eq.9"); len(got) != 1 || got[0]["id"] != 6 {
		t.Errorf("int64 eq → %v, want [id=6]", got)
	}
}
