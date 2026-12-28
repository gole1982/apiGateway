package supabase

import (
	"testing"

	"gateway/internal/models"
)

// 一次保存慢的根因：中心模式下每次 call() 是一发串行 HTTPS 往返。
// 旧 SetLAPIRAPIOrder 为链上每个模型单独 getRAPIByIDNoBindings（3 次 GET），
// 再逐行 POST（N 次）——链长 5 就是 20 次往返。
//
// 回归断言：整条链替换必须压到固定次数（1 读 MUID + 1 删 + 1 批插），
// 删掉了就被这条打回，不允许再退回 O(N) 往返。
func TestSetLAPIRAPIOrderRoundTripsAreConstant(t *testing.T) {
	rt := newRouter()
	rt.tables["rapi"] = []map[string]any{
		{"id": 1, "platform_id": 1, "alias": "a", "model": "m1", "muid": "u1"},
		{"id": 2, "platform_id": 1, "alias": "b", "model": "m2", "muid": "u2"},
		{"id": 3, "platform_id": 1, "alias": "c", "model": "m3", "muid": "u3"},
		{"id": 4, "platform_id": 1, "alias": "d", "model": "m4", "muid": "u4"},
		{"id": 5, "platform_id": 1, "alias": "e", "model": "m5", "muid": "u5"},
	}
	rt.tables["lapi_rapi_order"] = []map[string]any{
		{"id": 1, "lapi_id": 7, "rapi_id": 1, "order_index": 0},
	}
	s := newTestStore(t, rt)

	before := rt.hits
	if err := s.SetLAPIRAPIOrder(7, []int64{1, 2, 3, 4, 5}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder: %v", err)
	}
	if got := rt.hits - before; got != 3 {
		t.Errorf("round trips = %d, want 3 (1 muid read + 1 delete + 1 bulk insert)", got)
	}

	// MUID 必须照旧落到行里（v3 契约）：批插不等于把 muid 丢掉。
	rows := rt.writesTo("lapi_rapi_order")
	if len(rows) != 5 {
		t.Fatalf("order writes = %d, want 5 rows in one bulk insert", len(rows))
	}
	for _, w := range rows {
		if w.Body["rapi_muid"] == nil {
			t.Errorf("order row = %v, want rapi_muid filled", w.Body)
		}
	}

	// 不改数据的链长对比：链长 1 与链长 5 的往返数必须相同（这才是"常数"）。
	rt2 := newRouter()
	rt2.tables = rt.tables
	s2 := newTestStore(t, rt2)
	b2 := rt2.hits
	if err := s2.SetLAPIRAPIOrder(7, []int64{1}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder(len=1): %v", err)
	}
	if got := rt2.hits - b2; got != 3 {
		t.Errorf("chain len 1 round trips = %d, want 3 (same as len 5)", got)
	}
}

// 旧中心（无 rapi_muid 列）必须仍然能保存：整批去掉 rapi_muid 重试。
func TestSetLAPIRAPIOrderFallsBackWithoutMUIDColumn(t *testing.T) {
	rt := newRouter()
	rt.rejectColumn = "rapi_muid"
	rt.tables["rapi"] = []map[string]any{{"id": 1, "platform_id": 1, "model": "m1", "muid": "u1"}}
	rt.tables["lapi_rapi_order"] = []map[string]any{}
	s := newTestStore(t, rt)

	if err := s.SetLAPIRAPIOrder(7, []int64{1}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder on legacy center: %v", err)
	}
	rows := rt.writesTo("lapi_rapi_order")
	if len(rows) == 0 {
		t.Fatal("no order row written after fallback")
	}
	if _, has := rows[len(rows)-1].Body["rapi_muid"]; has {
		t.Errorf("fallback row still carries rapi_muid: %v", rows[len(rows)-1].Body)
	}
}

// 密钥列表保存（保存一批 Key）也必须压成常数次往返：旧实现每条凭据一个 POST、
// 每条绑定一个 POST，再加 3 次串行快照读。Surrogate 一把存 8 把 Key 就是十几次。
func TestSetPlatformKeysRoundTripsAreConstant(t *testing.T) {
	rt := newRouter()
	rt.tables["platform"] = []map[string]any{{"id": 1, "name": "p", "base_url": "https://x.test"}}
	rt.tables["rapi"] = []map[string]any{{"id": 11, "platform_id": 1, "model": "m1"}}
	rt.tables["credential"] = []map[string]any{{"id": 21, "platform_id": 1, "token_hash": "h21"}}
	rt.tables["endpoint_credential"] = []map[string]any{{"rapi_id": 11, "credential_id": 21}}
	s := newTestStore(t, rt)

	keys := []models.PlatformKey{
		{ID: 21, PlatformID: 1, Token: "sk-old-21", KeyIndex: 0, Enabled: true},
		{Token: "sk-new-2", KeyIndex: 1, Enabled: true},
		{Token: "sk-new-3", KeyIndex: 2, Enabled: true},
		{Token: "sk-new-4", KeyIndex: 3, Enabled: true},
	}
	before := rt.hits
	if err := s.SetPlatformKeys(1, keys); err != nil {
		t.Fatalf("SetPlatformKeys: %v", err)
	}
	// 快照 3 读（并行 1 轮） + 1 DELETE + 1 批插凭据 + 1 批插绑定 = 6 个请求、4 轮。
	// 旧实现是 3 次串行读 + 1 + 4 + 1 = 9 个请求、9 轮（8 把 Key 时 17 轮）。
	if got := rt.hits - before; got != 6 {
		t.Errorf("requests = %d, want 6 (3 snapshot reads + delete + bulk credential insert + bulk bind insert)", got)
	}

	// 一批写入不能把绑定丢掉：旧绑定按 token_hash/id 映射到新凭据上。
	binds := rt.writesTo("endpoint_credential")
	if len(binds) != 1 {
		t.Fatalf("binding rows = %d, want 1 (bulk insert)", len(binds))
	}
	if binds[0].Body["rapi_id"] == nil || binds[0].Body["credential_id"] == nil {
		t.Errorf("binding row = %v, want rapi_id + credential_id", binds[0].Body)
	}
	// 回填新 id：批量插入回读的 id 必须按提交顺序写回 keys。
	for i, k := range keys {
		if k.ID == 0 {
			t.Errorf("keys[%d].ID not backfilled", i)
		}
	}
	_ = models.PlatformKey{}
}

// 编辑保存的读路径：RAPIModelExists + UpdateRAPI 只该有 1 读 1 写。
func TestUpdateRAPIRoundTripsAreConstant(t *testing.T) {
	rt := newRouter()
	rt.tables["rapi"] = []map[string]any{{"id": 1, "platform_id": 1, "model": "m1"}}
	rt.tables["endpoint_credential"] = []map[string]any{}
	s := newTestStore(t, rt)

	before := rt.hits
	if _, err := s.RAPIModelExists(1, "m1", 1); err != nil {
		t.Fatalf("RAPIModelExists: %v", err)
	}
	if err := s.UpdateRAPI(&models.RAPI{ID: 1, PlatformID: 1, Model: "m1"}); err != nil {
		t.Fatalf("UpdateRAPI: %v", err)
	}
	if got := rt.hits - before; got > 5 {
		t.Errorf("round trips = %d, want <= 5 (exists + patch + binding delete/insert)", got)
	}
}
