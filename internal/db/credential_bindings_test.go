package db

import (
	"fmt"
	"testing"

	"gateway/internal/models"
)

// newTestPlatformWithKey 建一个平台 + 一把凭据，返回平台与凭据。
func newTestPlatformWithKey(t *testing.T, db *DB, name, token string) (*models.Platform, models.PlatformKey) {
	t.Helper()
	p := &models.Platform{Name: name, BaseURL: "https://" + name + ".example/v1", Token: "sk-orig", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	k := models.PlatformKey{PlatformID: p.ID, Token: token, Enabled: true}
	if err := db.AddPlatformKey(&k); err != nil {
		t.Fatalf("AddPlatformKey %s: %v", token, err)
	}
	return p, k
}

// 权限放大回归：新增凭据不得进入已有绑定的端点。
//
// 旧实现把新 key 绑到平台**全部**端点，随后 refreshKeyIDsForPlatformTx 把
// key_ids 重算成并集 —— 每加一把 Key，所有设了白名单的模型都静默多出一把
// 可用凭据。本地 key_ids 会在写入时物化成显式绑定行，所以「用户只勾了一把」
// 和「留空=全部」在数据上同形，只能按「零绑定」判定自动纳入。
func TestAddPlatformKeyDoesNotWidenWhitelist(t *testing.T) {
	db := setupTestDB(t)
	p, k1 := newTestPlatformWithKey(t, db, "addkey-scope", "k1-token")

	// 白名单端点：用户显式只勾了 k1。
	restricted := &models.RAPI{
		Alias: "restricted", Model: "M-restricted", PlatformID: p.ID,
		KeyIDs: fmt.Sprintf("%d", k1.ID), Enabled: true, Available: true,
	}
	if err := db.CreateRAPI(restricted); err != nil {
		t.Fatalf("CreateRAPI restricted: %v", err)
	}
	if got, _ := db.GetRAPIByID(restricted.ID); got.KeyIDs != fmt.Sprintf("%d", k1.ID) {
		t.Fatalf("precondition: restricted KeyIDs = %q, want %q", got.KeyIDs, fmt.Sprintf("%d", k1.ID))
	}

	k2 := models.PlatformKey{PlatformID: p.ID, Token: "k2-token", Enabled: true}
	if err := db.AddPlatformKey(&k2); err != nil {
		t.Fatalf("AddPlatformKey k2: %v", err)
	}

	got, err := db.GetRAPIByID(restricted.ID)
	if err != nil {
		t.Fatalf("GetRAPIByID restricted: %v", err)
	}
	if want := fmt.Sprintf("%d", k1.ID); got.KeyIDs != want {
		t.Errorf("whitelist endpoint widened: KeyIDs = %q, want %q (new key must NOT join an explicit whitelist)",
			got.KeyIDs, want)
	}
}

// 空平台冷启动：端点此时零绑定，加第一把 Key 必须让它能服务该端点，
// 否则新建平台后所有模型都拿不到凭据。
func TestAddPlatformKeyOnEmptyPlatformBindsExistingRAPIs(t *testing.T) {
	db := setupTestDB(t)
	p := &models.Platform{Name: "empty-start", BaseURL: "https://empty.example/v1", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	r := &models.RAPI{Alias: "cold", Model: "M-cold", PlatformID: p.ID, Enabled: true, Available: true}
	if err := db.CreateRAPI(r); err != nil {
		t.Fatalf("CreateRAPI: %v", err)
	}
	pre, _ := db.GetRAPIByID(r.ID)
	if pre.KeyIDs != "" {
		t.Fatalf("precondition: KeyIDs = %q, want \"\" (no credentials yet)", pre.KeyIDs)
	}

	k := models.PlatformKey{PlatformID: p.ID, Token: "first-key", Enabled: true}
	if err := db.AddPlatformKey(&k); err != nil {
		t.Fatalf("AddPlatformKey: %v", err)
	}
	got, _ := db.GetRAPIByID(r.ID)
	if want := fmt.Sprintf("%d", k.ID); got.KeyIDs != want {
		t.Errorf("first key on an empty platform must serve existing endpoints: KeyIDs = %q, want %q", got.KeyIDs, want)
	}

	// 第二把 Key 不得再进入这个端点：它已经不是零绑定了。
	k2 := models.PlatformKey{PlatformID: p.ID, Token: "second-key", Enabled: true}
	if err := db.AddPlatformKey(&k2); err != nil {
		t.Fatalf("AddPlatformKey k2: %v", err)
	}
	after, _ := db.GetRAPIByID(r.ID)
	if after.KeyIDs != fmt.Sprintf("%d", k.ID) {
		t.Errorf("second key must not join: KeyIDs = %q, want %q", after.KeyIDs, fmt.Sprintf("%d", k.ID))
	}
}

// 整表替换：已保留 id 的行保持身份，白名单端点不因新增行而变宽；
// 零绑定端点照常纳入全部凭据。
func TestSetPlatformKeysPreservesWhitelist(t *testing.T) {
	db := setupTestDB(t)
	p, k1 := newTestPlatformWithKey(t, db, "setkey-scope", "k1-token")

	restricted := &models.RAPI{
		Alias: "restricted", Model: "M-restricted", PlatformID: p.ID,
		KeyIDs: fmt.Sprintf("%d", k1.ID), Enabled: true, Available: true,
	}
	if err := db.CreateRAPI(restricted); err != nil {
		t.Fatalf("CreateRAPI restricted: %v", err)
	}

	if err := db.SetPlatformKeys(p.ID, []models.PlatformKey{
		{ID: k1.ID, PlatformID: p.ID, Token: "k1-token", Enabled: true, KeyIndex: 0},
		{PlatformID: p.ID, Token: "k2-token", Enabled: true, KeyIndex: 1},
	}); err != nil {
		t.Fatalf("SetPlatformKeys: %v", err)
	}
	after, _ := db.GetPlatformKeys(p.ID)
	if len(after) != 2 {
		t.Fatalf("after replace: %d keys, want 2", len(after))
	}
	if after[0].ID != k1.ID {
		t.Fatalf("existing key should keep its id: got %d, want %d", after[0].ID, k1.ID)
	}

	got, _ := db.GetRAPIByID(restricted.ID)
	if want := fmt.Sprintf("%d", k1.ID); got.KeyIDs != want {
		t.Errorf("whitelist endpoint widened by SetPlatformKeys: KeyIDs = %q, want %q", got.KeyIDs, want)
	}
}
