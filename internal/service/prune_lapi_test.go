package service

import (
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// pruneStore 是 pruneEmptyAutoLAPIs 的读路径桩：只实现接口查、链读、删接口。
type pruneStore struct {
	store.Store
	lapis   map[int64]models.LAPI
	orders  []db.LAPIRAPIOrder
	deleted []int64
}

func (s *pruneStore) GetLAPIByID(id int64) (*models.LAPI, error) {
	l, ok := s.lapis[id]
	if !ok {
		return nil, nil
	}
	return &l, nil
}

func (s *pruneStore) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	var out []int64
	for _, o := range s.orders {
		if o.LapiID == lapiID {
			out = append(out, o.RAPIID)
		}
	}
	return out, nil
}

func (s *pruneStore) GetLAPIIDsForRAPI(rapiID int64) ([]int64, error) {
	var out []int64
	for _, o := range s.orders {
		if o.RAPIID == rapiID {
			out = append(out, o.LapiID)
		}
	}
	return out, nil
}

func (s *pruneStore) DeleteLAPI(id int64) error {
	s.deleted = append(s.deleted, id)
	delete(s.lapis, id)
	return nil
}

// 删模型后：变空的自动接口应被删；链上还有别的模型的不动；自定义接口即使
// 变空也保留（它是用户手工编排的，不是模型身份的派生物）。
func TestPruneEmptyAutoLAPIs(t *testing.T) {
	st := &pruneStore{
		lapis: map[int64]models.LAPI{
			1: {ID: 1, Alias: "empty-auto", Source: "auto"},
			2: {ID: 2, Alias: "still-has-model", Source: "auto"},
			3: {ID: 3, Alias: "empty-custom", Source: "custom"},
			4: {ID: 4, Alias: "empty-legacy", Source: ""},
		},
		orders: []db.LAPIRAPIOrder{
			{LapiID: 2, RAPIID: 8, Order: 1}, // 链上还有别的模型
		},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	// 删模型 7：它曾挂在 1、2、3、4 上，删完 1/3/4 变空，2 仍有成员。
	pruneEmptyAutoLAPIs([]int64{1, 2, 3, 4, 1}) // 1 重复出现应被去重

	want := map[int64]bool{1: true, 4: true}
	if len(st.deleted) != len(want) {
		t.Fatalf("deleted = %v, want exactly %v (empty auto lapis only)", st.deleted, want)
	}
	for _, id := range st.deleted {
		if !want[id] {
			t.Errorf("deleted lapi %d, want only empty auto lapis %v", id, want)
		}
	}
}

// 接口不存在（GetLAPIByID 返回 nil,nil）时不能崩、也不能重排/删除。
func TestPruneEmptyAutoLAPIsMissingLAPI(t *testing.T) {
	st := &pruneStore{lapis: map[int64]models.LAPI{}}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	pruneEmptyAutoLAPIs([]int64{99})
	if len(st.deleted) != 0 {
		t.Errorf("deleted = %v, want none", st.deleted)
	}
}
