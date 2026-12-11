package db

import (
	"testing"

	"gateway/internal/models"
)

// GetLAPIRAPIOrdersForLAPIs 是保存路径摘链的批量读：一条 IN 查询取回
// 指定接口的全部路由行。它必须（1）只回请求的接口，（2）按 lapi_id +
// order_index 排序（摘链后重写链时顺序不能乱），（3）空入参不发查询。
func TestGetLAPIRAPIOrdersForLAPIs(t *testing.T) {
	db := setupTestDB(t)

	p := &models.Platform{Name: "bulk-plat", BaseURL: "https://api.test.com/v1", Token: "sk-test", Enabled: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	mk := func(alias, model string) *models.RAPI {
		r := &models.RAPI{Alias: alias, Model: model, PlatformID: p.ID, Enabled: true}
		if err := db.CreateRAPI(r); err != nil {
			t.Fatalf("CreateRAPI %s: %v", alias, err)
		}
		return r
	}
	r1, r2, r3 := mk("m1", "model-1"), mk("m2", "model-2"), mk("m3", "model-3")

	mkLAPI := func(alias string) *models.LAPI {
		l := &models.LAPI{Alias: alias}
		if err := db.CreateLAPI(l); err != nil {
			t.Fatalf("CreateLAPI %s: %v", alias, err)
		}
		return l
	}
	l1, l2, l3 := mkLAPI("chain-a"), mkLAPI("chain-b"), mkLAPI("unrelated")

	// chain-a: m1 → m2（顺序有意义）；chain-b: m2；unrelated: m3
	if err := db.SetLAPIRAPIOrder(l1.ID, []int64{r1.ID, r2.ID}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder l1: %v", err)
	}
	if err := db.SetLAPIRAPIOrder(l2.ID, []int64{r2.ID}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder l2: %v", err)
	}
	if err := db.SetLAPIRAPIOrder(l3.ID, []int64{r3.ID}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder l3: %v", err)
	}

	orders, err := db.GetLAPIRAPIOrdersForLAPIs([]int64{l2.ID, l1.ID})
	if err != nil {
		t.Fatalf("GetLAPIRAPIOrdersForLAPIs: %v", err)
	}
	want := []struct {
		lapiID int64
		rapiID int64
		order  int
	}{
		{l1.ID, r1.ID, 0},
		{l1.ID, r2.ID, 1},
		{l2.ID, r2.ID, 0},
	}
	if len(orders) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(orders), len(want), orders)
	}
	for i, w := range want {
		got := orders[i]
		if got.LapiID != w.lapiID || got.RAPIID != w.rapiID || got.Order != w.order {
			t.Errorf("row %d = {lapi:%d rapi:%d order:%d}, want {lapi:%d rapi:%d order:%d}",
				i, got.LapiID, got.RAPIID, got.Order, w.lapiID, w.rapiID, w.order)
		}
		if got.RAPIMUID == "" {
			t.Errorf("row %d missing rapi_muid (v3 契约键必须随链读出)", i)
		}
	}

	// 空入参：不发查询、不报错。
	if orders, err := db.GetLAPIRAPIOrdersForLAPIs(nil); err != nil || len(orders) != 0 {
		t.Errorf("empty input = %v,%v; want nil,nil", orders, err)
	}
}
