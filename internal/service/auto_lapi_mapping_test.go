package service

import (
	"sort"
	"strings"
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// autoMapStore 是内存版 Store 桩：只实现模型→自动接口自动映射用到的
// 读取/写入。FindLAPIByModelIdentity 与服务端实现同口径：四个属性全参与、
// 不区分大小写匹配，命中多条取 id 最小。
type autoMapStore struct {
	store.Store
	lapis   []*models.LAPI
	orders  map[int64][]int64
	rapis   map[int64]*models.RAPI
	created int
}

func (s *autoMapStore) GetLAPIByID(id int64) (*models.LAPI, error) {
	for _, l := range s.lapis {
		if l.ID == id {
			cp := *l
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *autoMapStore) GetLAPIByAlias(alias string) (*models.LAPI, error) {
	for _, l := range s.lapis {
		if strings.EqualFold(l.Alias, alias) {
			cp := *l
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *autoMapStore) FindLAPIByModelIdentity(vendor, series, version, suffix string) (*models.LAPI, error) {
	if strings.TrimSpace(series) == "" && strings.TrimSpace(version) == "" {
		return nil, nil
	}
	var best *models.LAPI
	for _, l := range s.lapis {
		if strings.EqualFold(l.Vendor, vendor) &&
			strings.EqualFold(l.Series, series) &&
			strings.EqualFold(l.Version, version) &&
			strings.EqualFold(l.Suffix, suffix) {
			if best == nil || l.ID < best.ID {
				best = l
			}
		}
	}
	if best == nil {
		return nil, nil
	}
	cp := *best
	return &cp, nil
}

func (s *autoMapStore) CreateLAPI(u *models.LAPI) error {
	s.created++
	cp := *u
	cp.ID = int64(1000 + s.created)
	s.lapis = append(s.lapis, &cp)
	u.ID = cp.ID
	return nil
}

func (s *autoMapStore) UpdateLAPI(l *models.LAPI) error {
	for i, old := range s.lapis {
		if old.ID == l.ID {
			cp := *l
			s.lapis[i] = &cp
			return nil
		}
	}
	cp := *l
	s.lapis = append(s.lapis, &cp)
	return nil
}

func (s *autoMapStore) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	return append([]int64(nil), s.orders[lapiID]...), nil
}

func (s *autoMapStore) SetLAPIRAPIOrder(lapiID int64, rapiIDs []int64) error {
	s.orders[lapiID] = append([]int64(nil), rapiIDs...)
	return nil
}

func (s *autoMapStore) GetLAPIIDsForRAPI(rapiID int64) ([]int64, error) {
	var ids []int64
	for id, chain := range s.orders {
		for _, rid := range chain {
			if rid == rapiID {
				ids = append(ids, id)
				break
			}
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func (s *autoMapStore) GetLAPIRAPIOrdersForLAPIs(lapiIDs []int64) ([]db.LAPIRAPIOrder, error) {
	var out []db.LAPIRAPIOrder
	for _, id := range lapiIDs {
		for i, rid := range s.orders[id] {
			out = append(out, db.LAPIRAPIOrder{LapiID: id, RAPIID: rid, Order: i})
		}
	}
	return out, nil
}

func (s *autoMapStore) UpdateRAPI(r *models.RAPI) error {
	if s.rapis == nil {
		s.rapis = map[int64]*models.RAPI{}
	}
	cp := *r
	s.rapis[r.ID] = &cp
	return nil
}

func (s *autoMapStore) GetLAPIByIDClone(id int64) *models.LAPI {
	for _, l := range s.lapis {
		if l.ID == id {
			cp := *l
			return &cp
		}
	}
	return nil
}

// 回归：模型属性改后按四属性找「对应的自动接口」；同属性接口已存在时
// 把模型追加到调用链末尾，并从旧自动接口摘除（旧接口仍有别的模型时保留）。
// 现场：模型 OpenAI/gpt-6.3-astra 改厂商后应落到 OpenAI 属性的接口链尾，
// 而不是把旧的 gpt-6.3-astra 接口改名。
func TestEditedRAPIAppendsToTailOfAttributeMatchedAutoLAPI(t *testing.T) {
	st := &autoMapStore{
		lapis: []*models.LAPI{
			{ID: 92, Alias: "openai/gpt-6.3-astra", Notes: "OpenAI/gpt-6.3-astra",
				Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
				Enabled: true, Source: "auto"},
			{ID: 91, Alias: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
				Series: "gpt", Version: "6.3", Suffix: "astra",
				Enabled: true, Source: "auto"},
		},
		orders: map[int64][]int64{
			92: {304},      // 同属性已有模型在链上
			91: {302, 303}, // 303 原来挂在这个无厂商接口上，302 还在
		},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	syncRAPILAPIMapping(rapi)

	if got := st.orders[92]; len(got) != 2 || got[0] != 304 || got[1] != 303 {
		t.Errorf("lapi 92 chain = %v, want [304 303] (appended to tail)", got)
	}
	if got := st.orders[91]; len(got) != 1 || got[0] != 302 {
		t.Errorf("lapi 91 chain = %v, want [302] (303 detached, interface kept)", got)
	}
	if st.created != 0 {
		t.Errorf("CreateLAPI called %d times, want 0 (reuse attribute-matched lapi)", st.created)
	}
	// 已有接口的名字/属性不能被改写。
	if l := st.GetLAPIByIDClone(92); l.Alias != "openai/gpt-6.3-astra" || l.Notes != "OpenAI/gpt-6.3-astra" {
		t.Errorf("existing lapi 92 was modified: alias=%q notes=%q", l.Alias, l.Notes)
	}
}

// 属性不同（如厂商不同）就不会匹配到旧接口：没有同属性接口时新建一个
// 自己的自动接口，模型挂上去，旧接口摘掉该模型（仍有别的模型则保留）。
func TestEditedRAPICreatesNewAutoLAPIForNewAttributes(t *testing.T) {
	st := &autoMapStore{
		lapis: []*models.LAPI{{
			ID: 91, Alias: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
			Series: "gpt", Version: "6.3", Suffix: "astra",
			Enabled: true, Source: "auto",
		}},
		orders: map[int64][]int64{91: {302, 303}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	syncRAPILAPIMapping(rapi)

	if st.created != 1 {
		t.Fatalf("CreateLAPI called %d times, want exactly 1", st.created)
	}
	var nl *models.LAPI
	for _, l := range st.lapis {
		if l.Vendor == "OpenAI" {
			nl = l
		}
	}
	if nl == nil {
		t.Fatal("new auto lapi for OpenAI attributes was not created")
	}
	if nl.Alias != "openai/gpt-6.3-astra" || nl.Notes != "OpenAI/gpt-6.3-astra" {
		t.Errorf("new lapi alias/notes = %q/%q, want openai/gpt-6.3-astra / OpenAI/gpt-6.3-astra", nl.Alias, nl.Notes)
	}
	if got := st.orders[nl.ID]; len(got) != 1 || got[0] != 303 {
		t.Errorf("new lapi chain = %v, want [303]", got)
	}
	if got := st.orders[91]; len(got) != 1 || got[0] != 302 {
		t.Errorf("old lapi 91 chain = %v, want [302]", got)
	}
}

// 属性完全一致的另一个模型（不同平台）挂进同属性接口的链尾。
func TestNewRAPISameAttributesAppendsToChainTail(t *testing.T) {
	st := &autoMapStore{
		lapis: []*models.LAPI{{
			ID: 92, Alias: "openai/gpt-6.3-astra", Notes: "OpenAI/gpt-6.3-astra",
			Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
			Enabled: true, Source: "auto",
		}},
		orders: map[int64][]int64{92: {303}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 400, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	syncRAPILAPIMapping(rapi)

	if got := st.orders[92]; len(got) != 2 || got[0] != 303 || got[1] != 400 {
		t.Errorf("lapi 92 chain = %v, want [303 400] (new model at tail)", got)
	}
	if st.created != 0 {
		t.Errorf("CreateLAPI called %d times, want 0", st.created)
	}
}

func TestIsDerivedRAPIAlias(t *testing.T) {
	prev := &models.RAPI{
		Alias: "gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	cases := []struct {
		alias string
		want  bool
	}{
		{"gpt-6.3-astra", true},   // 旧属性名 == 上游模型名 == 备注
		{"GPT-6.3-Astra", true},   // 比较不区分大小写
		{"my-custom-name", false}, // 用户手工起的自定义名
		{"", false},
	}
	for _, c := range cases {
		if got := isDerivedRAPIAlias(prev, c.alias); got != c.want {
			t.Errorf("isDerivedRAPIAlias(%q) = %v, want %v", c.alias, got, c.want)
		}
	}
	// 属性补齐后按属性算出的名字（vendor 非空）也算派生名。
	withVendor := &models.RAPI{Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra"}
	if !isDerivedRAPIAlias(withVendor, "openai/gpt-6.3-astra") {
		t.Error("attribute-derived display name must be treated as derived, not custom")
	}
	if isDerivedRAPIAlias(withVendor, "my-custom-name") {
		t.Error("custom alias must not be treated as derived")
	}
	if isDerivedRAPIAlias(nil, "anything") {
		t.Error("nil prev must report false")
	}
}
