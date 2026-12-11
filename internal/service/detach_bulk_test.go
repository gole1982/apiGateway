package service

import (
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// detachStore 记录路由链读取的调用次数。
// 关键断言：detachRAPIFromOtherLAPIs 必须只发**一次** GetAllLAPIRAPIOrders，
// 且**零次** GetLAPIRAPIMapping。旧实现是逐接口 GetLAPIRAPIMapping，
// 中心模式下 33 个接口 = 33 次 HTTPS 往返（实测单次约 1.8s），
// 一次保存被拖到十几秒。这个测试锁住"不再退回 N+1"。
type detachStore struct {
	store.Store
	lapis        []models.LAPI
	orders       []db.LAPIRAPIOrder
	allCalls     int
	perLAPICalls int
	deleted      []int64
	reordered    map[int64][]int64
}

func (s *detachStore) GetLAPIs() ([]models.LAPI, error) { return s.lapis, nil }

func (s *detachStore) GetAllLAPIRAPIOrders() ([]db.LAPIRAPIOrder, error) {
	s.allCalls++
	return s.orders, nil
}

func (s *detachStore) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	s.perLAPICalls++
	return nil, nil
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
func TestDetachRAPIFromOtherLAPIsUsesSingleBulkRead(t *testing.T) {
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

	if st.allCalls != 1 {
		t.Errorf("GetAllLAPIRAPIOrders called %d times, want exactly 1 (bulk read)", st.allCalls)
	}
	if st.perLAPICalls != 0 {
		t.Errorf("GetLAPIRAPIMapping called %d times, want 0 (N+1 must be gone)", st.perLAPICalls)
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

// 模型不在任何接口上：零写操作，但仍然只发一次批量读。
func TestDetachRAPIFromOtherLAPIsNoopStillSingleRead(t *testing.T) {
	st := &detachStore{
		lapis:  []models.LAPI{{ID: 1, Alias: "keep"}, {ID: 2, Alias: "other"}},
		orders: []db.LAPIRAPIOrder{{LapiID: 1, RAPIID: 7, Order: 0}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	detachRAPIFromOtherLAPIs(7, 1)

	if st.allCalls != 1 || st.perLAPICalls != 0 {
		t.Errorf("reads = bulk:%d perLAPI:%d, want 1/0", st.allCalls, st.perLAPICalls)
	}
	if len(st.deleted) != 0 || len(st.reordered) != 0 {
		t.Errorf("no-op detach must not write: deleted=%v reordered=%v", st.deleted, st.reordered)
	}
}
