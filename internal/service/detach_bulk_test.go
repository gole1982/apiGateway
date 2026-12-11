package service

import (
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// detachStore 记录路由链读取的调用次数。
//
// 关键断言：detachRAPIFromOtherLAPIs 必须发**一次**按 rapi_id 的反查
// （GetLAPIIDsForRAPI）、**一次**按 lapi_id in.(...) 的批量链读，且
// **零次**逐接口 GetLAPIRAPIMapping、**零次**全表接口读（GetLAPIs）。
// 旧实现要么拉全表（两次全表读各约 1 秒），要么逐接口查链（每条链一次往返）。
//
// 全表路由链读（GetAllLAPIRAPIOrders）已从 Store 主接口移除：编译器直接
// 堵死回退路径，这里只需守住剩下的全表接口读。
type detachStore struct {
	store.Store
	lapis        []models.LAPI
	orders       []db.LAPIRAPIOrder
	reverseCalls int
	bundleCalls  int
	bundledIDs   [][]int64
	allLapiCalls int
	perLAPICalls int
	deleted      []int64
	reordered    map[int64][]int64
}

func (s *detachStore) GetLAPIs() ([]models.LAPI, error) {
	s.allLapiCalls++
	return s.lapis, nil
}

// GetLAPIIDsForRAPI 反查：从 orders 里挑出该模型所在的接口。
func (s *detachStore) GetLAPIIDsForRAPI(rapiID int64) ([]int64, error) {
	s.reverseCalls++
	var out []int64
	for _, o := range s.orders {
		if o.RAPIID == rapiID {
			out = append(out, o.LapiID)
		}
	}
	return out, nil
}

func (s *detachStore) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	s.perLAPICalls++
	var out []int64
	for _, o := range s.orders {
		if o.LapiID == lapiID {
			out = append(out, o.RAPIID)
		}
	}
	return out, nil
}

// GetLAPIRAPIOrdersForLAPIs 批量链读：只回请求里那几条链的行。
func (s *detachStore) GetLAPIRAPIOrdersForLAPIs(lapiIDs []int64) ([]db.LAPIRAPIOrder, error) {
	s.bundleCalls++
	s.bundledIDs = append(s.bundledIDs, append([]int64(nil), lapiIDs...))
	want := make(map[int64]bool, len(lapiIDs))
	for _, id := range lapiIDs {
		want[id] = true
	}
	var out []db.LAPIRAPIOrder
	for _, o := range s.orders {
		if want[o.LapiID] {
			out = append(out, o)
		}
	}
	return out, nil
}

func (s *detachStore) DeleteLAPI(id int64) error {
	s.deleted = append(s.deleted, id)
	return nil
}

func (s *detachStore) SetLAPIRAPIOrder(lapiID int64, rapiIDs []int64) error {
	if s.reordered == nil {
		s.reordered = map[int64][]int64{}
	}
	s.reordered[lapiID] = append([]int64(nil), rapiIDs...)
	return nil
}

// 模型挂在多个接口上：从非目标接口摘掉，目标接口保留。
func TestDetachRAPIFromOtherLAPIsUsesReverseLookup(t *testing.T) {
	st := &detachStore{
		lapis: []models.LAPI{
			{ID: 1, Alias: "keep"},
			{ID: 2, Alias: "other-with-more"},
			{ID: 3, Alias: "other-only-this"},
			{ID: 4, Alias: "unrelated"},
		},
		orders: []db.LAPIRAPIOrder{
			{LapiID: 1, RAPIID: 7, Order: 0}, // 目标接口，保留
			{LapiID: 2, RAPIID: 7, Order: 0}, // 要摘掉，但还有别的模型
			{LapiID: 2, RAPIID: 8, Order: 1},
			{LapiID: 3, RAPIID: 7, Order: 0}, // 要摘掉，摘完变空 → 删接口
			{LapiID: 4, RAPIID: 9, Order: 0}, // 无关
		},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	detachRAPIFromOtherLAPIs(7, 1)

	if st.reverseCalls != 1 {
		t.Errorf("GetLAPIIDsForRAPI called %d times, want exactly 1", st.reverseCalls)
	}
	if st.bundleCalls != 1 {
		t.Errorf("GetLAPIRAPIOrdersForLAPIs called %d times, want exactly 1 (bulk chain read)", st.bundleCalls)
	}
	if st.perLAPICalls != 0 {
		t.Errorf("GetLAPIRAPIMapping called %d times, want 0 (N+1 must be gone)", st.perLAPICalls)
	}
	// 只读真正要改写的链：目标接口 1 不在请求里。
	if len(st.bundledIDs) == 1 {
		if got := st.bundledIDs[0]; len(got) != 2 || got[0] != 2 || got[1] != 3 {
			t.Errorf("bulk chain read ids = %v, want [2 3]", got)
		}
	}
	if st.allLapiCalls != 0 {
		t.Errorf("GetLAPIs called %d times, want 0 (no full-table read)", st.allLapiCalls)
	}
	// 接口 2 摘掉 7，保留 8
	if got := st.reordered[2]; len(got) != 1 || got[0] != 8 {
		t.Errorf("lapi 2 chain = %v, want [8]", got)
	}
	// 接口 3 摘完变空 → 删除
	if len(st.deleted) != 1 || st.deleted[0] != 3 {
		t.Errorf("deleted = %v, want [3] (empty lapi removed)", st.deleted)
	}
	// 接口 1（目标）不动
	if _, ok := st.reordered[1]; ok {
		t.Error("keep lapi must not be reordered")
	}
	// 接口 4（无关）不动
	if _, ok := st.reordered[4]; ok {
		t.Error("unrelated lapi must not be touched")
	}
}

// 模型不在任何接口上：零写操作，反查一次即止。
func TestDetachRAPIFromOtherLAPIsNoopStillSingleLookup(t *testing.T) {
	st := &detachStore{
		lapis:  []models.LAPI{{ID: 1, Alias: "keep"}, {ID: 2, Alias: "other"}},
		orders: []db.LAPIRAPIOrder{{LapiID: 1, RAPIID: 7, Order: 0}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	detachRAPIFromOtherLAPIs(7, 1)

	if st.reverseCalls != 1 || st.bundleCalls != 0 || st.allLapiCalls != 0 {
		t.Errorf("reads = reverse:%d bundle:%d allLapi:%d, want 1/0/0",
			st.reverseCalls, st.bundleCalls, st.allLapiCalls)
	}
	if len(st.deleted) != 0 || len(st.reordered) != 0 {
		t.Errorf("no-op detach must not write: deleted=%v reordered=%v", st.deleted, st.reordered)
	}
}
