package service

import (
	"strings"
	"testing"

	"gateway/internal/models"
	"gateway/internal/store"
)

// targetStore 是 resolveRAPITestTarget 的读路径桩：只实现模型/平台/平台密钥
// 三个读方法，其余方法内嵌 nil，误调会 panic（顺带证明解析只碰读路径）。
type targetStore struct {
	store.Store
	rapis     map[int64]*models.RAPIWithPlatform
	platforms map[int64]*models.Platform
	keys      map[int64][]models.PlatformKey
}

func (s *targetStore) GetRAPIByID(id int64) (*models.RAPIWithPlatform, error) {
	r := s.rapis[id]
	if r == nil {
		return nil, nil
	}
	cp := *r // 与真实 Store 一致：调用方改返回值不得回写“库”
	return &cp, nil
}

func (s *targetStore) GetPlatformByID(id int64) (*models.Platform, error) {
	return s.platforms[id], nil
}

func (s *targetStore) GetPlatformKeys(platformID int64) ([]models.PlatformKey, error) {
	return s.keys[platformID], nil
}

func newTargetStore() *targetStore {
	return &targetStore{
		rapis: map[int64]*models.RAPIWithPlatform{
			10: {
				ID: 10, Alias: "gpt-5", Model: "gpt-5", PlatformID: 1,
				BaseURL: "https://api.example.com", CustomHeaders: `[{"key":"X-Old","value":"1"}]`,
			},
		},
		platforms: map[int64]*models.Platform{
			1: {
				ID: 1, Name: "example", BaseURL: "https://api.example.com",
				SupportedFormats: `["openai"]`,
			},
		},
		keys: map[int64][]models.PlatformKey{
			1: {{ID: 7, PlatformID: 1, KeyIndex: 0, Token: "sk-key-7", Enabled: true}},
		},
	}
}

// 未保存的模型按 platform_id + 模型名也能解析出上游目标：
// 弹窗里模型还没入库就能直测，不必先保存再发现名字写错。
func TestResolveRAPITestTargetUnsavedModel(t *testing.T) {
	st := newTargetStore()
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	got, status, err := resolveRAPITestTarget(0, 1, 7, "gpt-5-unsaved", "", "")
	if err != nil {
		t.Fatalf("resolveRAPITestTarget: %v (status %d)", err, status)
	}
	if got.rapi.Model != "gpt-5-unsaved" {
		t.Errorf("model = %q, want gpt-5-unsaved", got.rapi.Model)
	}
	if got.token != "sk-key-7" {
		t.Errorf("token = %q, want the chosen key's token", got.token)
	}
	if !strings.Contains(got.upstreamURL, "/chat/completions") {
		t.Errorf("upstreamURL = %q, want an openai chat/completions endpoint", got.upstreamURL)
	}
	if got.format != "openai" {
		t.Errorf("format = %q, want openai (platform's declared format)", got.format)
	}
}

// 缺平台或缺模型名要给出 400，而不是拿空模型去打上游。
func TestResolveRAPITestTargetUnsavedModelRequiresModelAndPlatform(t *testing.T) {
	st := newTargetStore()
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	if _, status, err := resolveRAPITestTarget(0, 1, 7, "  ", "", ""); err == nil || status != 400 {
		t.Errorf("blank model: status=%d err=%v, want 400", status, err)
	}
	if _, status, err := resolveRAPITestTarget(0, 0, 7, "gpt-5", "", ""); err == nil || status != 400 {
		t.Errorf("missing platform: status=%d err=%v, want 400", status, err)
	}
	if _, status, err := resolveRAPITestTarget(0, 999, 7, "gpt-5", "", ""); err == nil || status != 404 {
		t.Errorf("unknown platform: status=%d err=%v, want 404", status, err)
	}
}

// 已保存模型在弹窗里改了模型名/请求头：测的是表单当前值，不是库里旧值。
func TestResolveRAPITestTargetSavedModelUsesFormOverrides(t *testing.T) {
	st := newTargetStore()
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	got, _, err := resolveRAPITestTarget(10, 0, 7, "gpt-5-edited", "", `[{"key":"X-New","value":"2"}]`)
	if err != nil {
		t.Fatalf("resolveRAPITestTarget: %v", err)
	}
	if got.rapi.Model != "gpt-5-edited" {
		t.Errorf("model = %q, want the form's value", got.rapi.Model)
	}
	if !strings.Contains(got.rapi.CustomHeaders, "X-New") {
		t.Errorf("custom headers = %q, want the form's headers", got.rapi.CustomHeaders)
	}

	// 不传覆盖值（harness 等调用方）时保持库里原样。
	base, _, err := resolveRAPITestTarget(10, 0, 7, "", "", "")
	if err != nil {
		t.Fatalf("resolveRAPITestTarget(base): %v", err)
	}
	if base.rapi.Model != "gpt-5" || !strings.Contains(base.rapi.CustomHeaders, "X-Old") {
		t.Errorf("base target = model %q headers %q, want the stored ones", base.rapi.Model, base.rapi.CustomHeaders)
	}
}

// 已保存模型按 id 测时，key 必须来自所选 Key；指定了不存在的 Key 要报 404。
func TestResolveRAPITestTargetKeyLookup(t *testing.T) {
	st := newTargetStore()
	prev := store.A()
	store.Use(st)
	defer store.Use(prev)

	if _, status, err := resolveRAPITestTarget(10, 0, 42, "", "", ""); err == nil || status != 404 {
		t.Errorf("unknown key: status=%d err=%v, want 404", status, err)
	}
	// keyID=0 回退平台级 token；此处平台没设 token，必须明确报 400 而不是空 token 打上游。
	if _, status, err := resolveRAPITestTarget(10, 0, 0, "", "", ""); err == nil || status != 400 {
		t.Errorf("empty token: status=%d err=%v, want 400", status, err)
	}
}
