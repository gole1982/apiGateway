package supabase

import (
	"testing"

	"gateway/internal/models"
)

// 中心 SetPlatformKeys 重建绑定的回归。
//
// 事故面：中心实现是「DELETE 该平台全部 credential → 逐条 POST 插入」，
// 插入不带 id 所以中心重新分配 id；而 endpoint_credential.credential_id 是
// ON DELETE CASCADE。旧实现不重建绑定，等于每保存一次 Key 列表就把所有
// 端点退回「绑定空 = 使用平台全部凭据」——一次静默的权限放大。
func TestSetPlatformKeysRestoresBindings(t *testing.T) {
	rt := newRouter()
	// 平台 7 有两把凭据、两个端点：
	//   rapi 100 只绑 k1（白名单）
	//   rapi 200 一条绑定都没有（= 全部凭据，中心 replaceBindings("") 的清空语义）
	rt.tables["credential"] = []map[string]any{
		{"id": 11, "platform_id": 7, "token_hash": models.TokenHash("sk-a"), "sort_order": 0, "token": "sk-a", "enabled": true},
		{"id": 12, "platform_id": 7, "token_hash": models.TokenHash("sk-b"), "sort_order": 1, "token": "sk-b", "enabled": true},
	}
	rt.tables["rapi"] = []map[string]any{
		{"id": 100, "platform_id": 7, "alias": "restricted", "model": "M1"},
		{"id": 200, "platform_id": 7, "alias": "open", "model": "M2"},
	}
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 100, "credential_id": 11},
	}

	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	// 调用方持有旧 id（11/12），并改写其中一个 token 的内容 —— 模拟编辑 label
	// 之外的常见操作：换掉一把 Key 的密钥。旧 id 必须仍能映射。
	keys := []models.PlatformKey{
		{ID: 11, PlatformID: 7, KeyIndex: 0, Token: "sk-a", Enabled: true},
		{ID: 12, PlatformID: 7, KeyIndex: 1, Token: "sk-b-rotated", Enabled: true},
	}
	if err := s.SetPlatformKeys(7, keys); err != nil {
		t.Fatalf("SetPlatformKeys: %v", err)
	}

	// 删除仍然只针对本平台。
	if q := rt.deleteQuery("credential"); q != "platform_id=eq.7" {
		t.Errorf("credential delete query = %q, want platform scoped", q)
	}

	posts := rt.writesTo("endpoint_credential")
	if len(posts) != 1 {
		t.Fatalf("rebound %d bindings, want 1 (only the whitelisted endpoint)", len(posts))
	}
	// 新 credential id 分别是 1、2（mock 按表自增）。
	if got := posts[0].Body["rapi_id"]; got != float64(100) {
		t.Errorf("binding rapi_id = %v, want 100", got)
	}
	if got := posts[0].Body["credential_id"]; got != float64(1) {
		t.Errorf("binding credential_id = %v, want 1 (k1 remapped to its new id by old id)", got)
	}

	// 端点 200 原本零绑定 → 必须保持零绑定（= 全部凭据）。写死成显式全绑
	// 会让之后新增的 Key 进不来。
	for _, w := range posts {
		if w.Body["rapi_id"] == float64(200) {
			t.Error("unbound endpoint must stay unbound: empty bindings mean 'all credentials'")
		}
	}
}

// 旧 id 不可用（例如调用方从别处拿到 id-less 列表）时按 token_hash 兜底，
// 这是跨库一致的自然键。
func TestSetPlatformKeysRestoresBindingsByTokenHash(t *testing.T) {
	rt := newRouter()
	rt.tables["credential"] = []map[string]any{
		{"id": 11, "platform_id": 7, "token_hash": models.TokenHash("sk-a"), "sort_order": 0, "token": "sk-a", "enabled": true},
		{"id": 12, "platform_id": 7, "token_hash": models.TokenHash("sk-b"), "sort_order": 1, "token": "sk-b", "enabled": true},
	}
	rt.tables["rapi"] = []map[string]any{
		{"id": 100, "platform_id": 7, "alias": "restricted", "model": "M1"},
	}
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 100, "credential_id": 12},
	}

	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	// 不带 id：模拟从 bundle / 其他代理拷贝来的列表。
	keys := []models.PlatformKey{
		{PlatformID: 7, KeyIndex: 0, Token: "sk-a", Enabled: true},
		{PlatformID: 7, KeyIndex: 1, Token: "sk-b", Enabled: true},
	}
	if err := s.SetPlatformKeys(7, keys); err != nil {
		t.Fatalf("SetPlatformKeys: %v", err)
	}

	posts := rt.writesTo("endpoint_credential")
	if len(posts) != 1 {
		t.Fatalf("rebound %d bindings, want 1", len(posts))
	}
	// 插入顺序决定新 id：sk-a→1, sk-b→2；原绑定是 sk-b（旧 id 12）。
	if got := posts[0].Body["credential_id"]; got != float64(2) {
		t.Errorf("binding credential_id = %v, want 2 (sk-b resolved by token_hash)", got)
	}
	if got := posts[0].Body["rapi_id"]; got != float64(100) {
		t.Errorf("binding rapi_id = %v, want 100", got)
	}
}

// 边界：白名单成员被全部删除时，中心只能写零行，而「零行」在运行时读作
// 「全部凭据」—— schema 无法表达「白名单 = 空集」。本地同构：credential 被
// 删后 endpoint_credential 级联清空，key_ids 变空串，同样读作全部。
//
// 这是既有的、两端一致的边界，不是本次修复引入的（修复前是**所有**端点
// 一起退回全部，现在只有被抽空的那一个）。这里把它固定下来，避免日后有人
// 以为「没写绑定 = 保持很窄」。
func TestSetPlatformKeysDrainedWhitelistFallsBackToAll(t *testing.T) {
	rt := newRouter()
	rt.tables["credential"] = []map[string]any{
		{"id": 11, "platform_id": 7, "token_hash": models.TokenHash("sk-a"), "sort_order": 0, "token": "sk-a", "enabled": true},
		{"id": 12, "platform_id": 7, "token_hash": models.TokenHash("sk-b"), "sort_order": 1, "token": "sk-b", "enabled": true},
	}
	rt.tables["rapi"] = []map[string]any{
		{"id": 100, "platform_id": 7, "alias": "only-b", "model": "M1"},
		{"id": 200, "platform_id": 7, "alias": "unrelated", "model": "M2"},
	}
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 100, "credential_id": 12}, // 只允许 sk-b
	}

	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	// 保存时把 sk-b 删掉了，只留 sk-a。
	if err := s.SetPlatformKeys(7, []models.PlatformKey{
		{ID: 11, PlatformID: 7, KeyIndex: 0, Token: "sk-a", Enabled: true},
	}); err != nil {
		t.Fatalf("SetPlatformKeys: %v", err)
	}

	posts := rt.writesTo("endpoint_credential")
	if len(posts) != 0 {
		t.Fatalf("wrote %d bindings, want 0: nothing to restore for a drained whitelist", len(posts))
	}
	// 关键：被抽空的端点退回「全部凭据」，而不是停在一个不存在的「空集」。
	// 面板与网关都按零绑定 = 全部解释，所以这里不存在第三种状态。
	if rt.deleteQuery("credential") != "platform_id=eq.7" {
		t.Errorf("credential delete must stay platform scoped")
	}
}

// 与本地一致性的显式断言：中心 AddPlatformKey 不写绑定，但「零绑定 = 全部
// 凭据」让新 Key 自动覆盖所有尚未设置白名单的端点；已绑定的端点不受影响。
// 这与本地「只并入零绑定端点」的规则结果相同 —— 两端行为必须一致。
func TestAddPlatformKeyCoversOnlyUnboundEndpointsImplicitly(t *testing.T) {
	rt := newRouter()
	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	k := &models.PlatformKey{PlatformID: 7, Token: "sk-new", Label: "n", Enabled: true}
	if err := s.AddPlatformKey(k); err != nil {
		t.Fatalf("AddPlatformKey: %v", err)
	}
	if posts := rt.writesTo("endpoint_credential"); len(posts) != 0 {
		t.Errorf("AddPlatformKey wrote %d bindings, want 0 (zero bindings already mean 'all credentials')",
			len(posts))
	}
}
