package service

import (
	"sort"
	"strings"
	"testing"

	"gateway/internal/db"
	"gateway/internal/models"
	"gateway/internal/store"
)

// autoLAPIStore 是内存版 Store 桩：只实现模型→接口自动映射与命名刷新
// 用到的读取/写入，其余方法由内嵌的 nil Store 兜底（被调到即 panic，
// 顺带守住“不要突然多读全表”的边界）。
type autoLAPIStore struct {
	store.Store
	lapis    []*models.LAPI
	orders   map[int64][]int64
	rapiStub map[int64]*models.RAPI

	lapiUpdates int
	lastLAPI    *models.LAPI
}

func (s *autoLAPIStore) GetLAPIByID(id int64) (*models.LAPI, error) {
	for _, l := range s.lapis {
		if l.ID == id {
			cp := *l
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *autoLAPIStore) GetLAPIByAlias(alias string) (*models.LAPI, error) {
	for _, l := range s.lapis {
		if strings.EqualFold(l.Alias, alias) {
			cp := *l
			return &cp, nil
		}
	}
	return nil, nil
}

func (s *autoLAPIStore) FindLAPIByModelIdentity(vendor, series, version, suffix string) (*models.LAPI, error) {
	var best *models.LAPI
	for _, l := range s.lapis {
		if l.Series == "" && l.Version == "" {
			continue
		}
		if strings.EqualFold(l.Series, series) && strings.EqualFold(l.Version, version) && strings.EqualFold(l.Suffix, suffix) {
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

func (s *autoLAPIStore) UpdateLAPI(l *models.LAPI) error {
	s.lapiUpdates++
	cp := *l
	s.lastLAPI = &cp
	for i, old := range s.lapis {
		if old.ID == l.ID {
			s.lapis[i] = &cp
			return nil
		}
	}
	s.lapis = append(s.lapis, &cp)
	return nil
}

func (s *autoLAPIStore) CreateLAPI(u *models.LAPI) error {
	s.lapiUpdates++
	cp := *u
	cp.ID = int64(900 + len(s.lapis))
	s.lastLAPI = &cp
	s.lapis = append(s.lapis, &cp)
	u.ID = cp.ID
	return nil
}

func (s *autoLAPIStore) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	return append([]int64(nil), s.orders[lapiID]...), nil
}

func (s *autoLAPIStore) SetLAPIRAPIOrder(lapiID int64, rapiIDs []int64) error {
	s.orders[lapiID] = append([]int64(nil), rapiIDs...)
	return nil
}

func (s *autoLAPIStore) GetLAPIIDsForRAPI(rapiID int64) ([]int64, error) {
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

func (s *autoLAPIStore) GetLAPIRAPIOrdersForLAPIs(lapiIDs []int64) ([]db.LAPIRAPIOrder, error) {
	var out []db.LAPIRAPIOrder
	for _, id := range lapiIDs {
		for i, rid := range s.orders[id] {
			out = append(out, db.LAPIRAPIOrder{LapiID: id, RAPIID: rid, Order: i})
		}
	}
	return out, nil
}

func (s *autoLAPIStore) GetRAPIByID(id int64) (*models.RAPIWithPlatform, error) {
	if r := s.rapiStub[id]; r != nil {
		return &models.RAPIWithPlatform{
			ID: r.ID, Alias: r.Alias, Model: r.Model, Notes: r.Notes,
			Vendor: r.Vendor, Series: r.Series, Version: r.Version, Suffix: r.Suffix,
			Enabled: r.Enabled, Available: r.Available,
		}, nil
	}
	return nil, nil
}

func (s *autoLAPIStore) GetRAPINaming(id int64) (*models.RAPI, error) {
	if r := s.rapiStub[id]; r != nil {
		cp := *r
		return &cp, nil
	}
	return nil, nil
}

func (s *autoLAPIStore) UpdateRAPI(r *models.RAPI) error {
	if s.rapiStub == nil {
		s.rapiStub = map[int64]*models.RAPI{}
	}
	cp := *r
	s.rapiStub[r.ID] = &cp
	return nil
}

// 回归：模型属性改了之后，承载它的自动生成接口必须跟着变。
// 现场：模型 gpt-6.3-astra 的厂商从空改成 OpenAI，模型显示名变成
// OpenAI/gpt-6.3-astra，自动接口还叫 gpt-6.3-astra、厂商还是空。
func TestEditedRAPIUpdatesAutoLAPINameAndAttrs(t *testing.T) {
	st := &autoLAPIStore{
		lapis: []*models.LAPI{{
			ID: 92, Alias: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
			Series: "gpt", Version: "6.3", Suffix: "astra",
			Enabled: true, Source: "auto",
		}},
		orders: map[int64][]int64{92: {302, 303}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	target := syncRAPILAPIMapping(rapi)
	if target != 92 {
		t.Fatalf("target lapi = %d, want 92 (identity match should reuse existing auto lapi)", target)
	}
	refreshAutoLAPIFromEditedRAPI(target, rapi)

	if st.lapiUpdates != 1 {
		t.Fatalf("UpdateLAPI calls = %d, want exactly 1", st.lapiUpdates)
	}
	got := st.lastLAPI
	if got.Alias != "openai/gpt-6.3-astra" {
		t.Errorf("lapi alias = %q, want %q", got.Alias, "openai/gpt-6.3-astra")
	}
	if got.Vendor != "OpenAI" {
		t.Errorf("lapi vendor = %q, want OpenAI", got.Vendor)
	}
	if got.Notes != "OpenAI/gpt-6.3-astra" {
		t.Errorf("lapi notes = %q, want %q", got.Notes, "OpenAI/gpt-6.3-astra")
	}
	if got.Series != "gpt" || got.Version != "6.3" || got.Suffix != "astra" {
		t.Errorf("lapi identity = %q/%q/%q, want gpt/6.3/astra", got.Series, got.Version, got.Suffix)
	}
	if got.Source != "auto" || !got.Enabled {
		t.Errorf("lapi source/enabled changed: source=%q enabled=%v", got.Source, got.Enabled)
	}
	// 路由链不许因为改名被拆散。
	if chain := st.orders[92]; len(chain) != 2 || chain[0] != 302 || chain[1] != 303 {
		t.Errorf("routing chain = %v, want [302 303]", chain)
	}
}

// 同名别名被别的接口占用时不做改名（alias 唯一），整次刷新跳过，旧值保留。
func TestRefreshAutoLAPISkipsAliasConflict(t *testing.T) {
	st := &autoLAPIStore{
		lapis: []*models.LAPI{
			{ID: 92, Alias: "gpt-6.3-astra", Notes: "gpt-6.3-astra", Series: "gpt", Version: "6.3", Suffix: "astra", Enabled: true, Source: "auto"},
			{ID: 200, Alias: "openai/gpt-6.3-astra", Enabled: true, Source: "custom"},
		},
		orders: map[int64][]int64{92: {302, 303}},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	refreshAutoLAPIFromEditedRAPI(92, rapi)

	if st.lapiUpdates != 0 {
		t.Fatalf("UpdateLAPI calls = %d, want 0 when new alias is taken", st.lapiUpdates)
	}
	if got := st.lapis[0]; got.Alias != "gpt-6.3-astra" || got.Vendor != "" {
		t.Errorf("lapi 92 changed on conflict: alias=%q vendor=%q", got.Alias, got.Vendor)
	}
}

// 自定义接口（source=custom 且四段身份为空）不跟着模型属性改名。
func TestRefreshAutoLAPIDoesNotTouchCustomLAPI(t *testing.T) {
	st := &autoLAPIStore{
		lapis: []*models.LAPI{{
			ID: 300, Alias: "gpt-6.3-astra", Series: "gpt", Version: "6.3", Suffix: "astra",
			Enabled: true, Source: "custom",
		}},
		orders: map[int64][]int64{},
	}
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	rapi := &models.RAPI{
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	refreshAutoLAPIFromEditedRAPI(300, rapi)

	if st.lapiUpdates != 0 {
		t.Fatalf("UpdateLAPI calls = %d, want 0 for custom lapi", st.lapiUpdates)
	}
}

// 属性没变化（算出来的显示名与现有接口一致）时不写库，避免普通保存造成无谓写入。
func TestRefreshAutoLAPINoopWhenUnchanged(t *testing.T) {
	st := &autoLAPIStore{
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
		ID: 303, Alias: "openai/gpt-6.3-astra", Model: "gpt-6.3-astra", Notes: "gpt-6.3-astra",
		Vendor: "OpenAI", Series: "gpt", Version: "6.3", Suffix: "astra",
	}
	refreshAutoLAPIFromEditedRAPI(92, rapi)

	if st.lapiUpdates != 0 {
		t.Fatalf("UpdateLAPI calls = %d, want 0 when nothing changed", st.lapiUpdates)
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
