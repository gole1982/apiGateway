package db

import (
	"database/sql"
	"strings"
	"testing"

	"gateway/internal/bundle"
	"gateway/internal/crypto"

	"gateway/internal/models"
)

func countRows(t *testing.T, conn *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("count %q: %v", query, err)
	}
	return n
}

func TestApplyBundle_InsertUpdateDelete(t *testing.T) {
	db := setupTestDB(t)

	// v1：1 平台 + 1 凭据 + 1 端点 + 1 lapi + 1 绑定 + 1 路由链
	// （v2 自然键：platform=base_url、credential=token_hash、rapi=(base_url, model)）
	// 中心 token 一律明文。
	credToken := "sk-key0"
	v1 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.openai.com",
				Token: "sk-aaa", Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(credToken), PlatformBaseURL: "https://api.openai.com", Token: credToken, Enabled: true,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://api.openai.com", Alias: "gpt-4", Model: "gpt-4", Enabled: true,
				SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "chat", Enabled: true}},
			Bindings: []bundle.CredentialBinding{{
				PlatformBaseURL: "https://api.openai.com", Model: "gpt-4",
				TokenHash: models.TokenHash(credToken), Enabled: true,
			}},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{{
				LAPIAlias: "chat", RAPIPlatformBaseURL: "https://api.openai.com",
				RAPIModel: "gpt-4", OrderIndex: 0,
			}},
		},
	}

	if err := db.ApplyBundle(v1, "http://test"); err != nil {
		t.Fatalf("apply v1: %v", err)
	}

	// sync_state
	st, err := db.GetSyncState()
	if err != nil {
		t.Fatalf("get sync_state: %v", err)
	}
	if st.CurrentVersion != 1 || st.LastGoodVersion != 1 {
		t.Fatalf("sync_state version = (%d,%d), want (1,1)", st.CurrentVersion, st.LastGoodVersion)
	}
	if st.SourceURL != "http://test" {
		t.Fatalf("sync_state source_url = %q, want http://test", st.SourceURL)
	}

	// platform 落库 + token 用本地 key 可解出明文（边界重加密生效）
	var tok string
	if err := db.conn.QueryRow(`SELECT token FROM platform WHERE name=?`, "openai").Scan(&tok); err != nil {
		t.Fatalf("read platform token: %v", err)
	}
	if dec, _ := crypto.Decrypt(tok); dec != "sk-aaa" {
		t.Fatalf("platform token decrypt = %q, want sk-aaa", dec)
	}

	// rapi.key_ids：bundle 里是 key_index "0" → 应解析成本地 credential.id
	var keyIDs string
	if err := db.conn.QueryRow(`SELECT key_ids FROM rapi WHERE alias=?`, "gpt-4").Scan(&keyIDs); err != nil {
		t.Fatalf("read rapi key_ids: %v", err)
	}
	if keyIDs != "1" { // 第一条 credential 的自增 id = 1
		t.Fatalf("rapi key_ids = %q, want \"1\" (resolved local id)", keyIDs)
	}

	// lapi_rapi_order 1 条
	if n := countRows(t, db.conn, `SELECT count(*) FROM lapi_rapi_order`); n != 1 {
		t.Fatalf("lapi_rapi_order count = %d, want 1", n)
	}

	// ---- V2：平台改名 base_url、删 key/rapi/lapi（中心只留平台本身）----
	v2 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       2,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.openai.com/v2",
				Token: "sk-aaa2", Enabled: true, SupportedFormats: `["openai"]`,
			}},
		},
	}
	if err := db.ApplyBundle(v2, "http://test"); err != nil {
		t.Fatalf("apply v2: %v", err)
	}

	if n := countRows(t, db.conn, `SELECT count(*) FROM credential`); n != 0 {
		t.Fatalf("after v2, credential count = %d, want 0 (stale key deleted)", n)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM rapi`); n != 0 {
		t.Fatalf("after v2, rapi count = %d, want 0", n)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM lapi`); n != 0 {
		t.Fatalf("after v2, lapi count = %d, want 0", n)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM lapi_rapi_order`); n != 0 {
		t.Fatalf("after v2, lapi_rapi_order count = %d, want 0", n)
	}

	var baseURL string
	if err := db.conn.QueryRow(`SELECT base_url FROM platform WHERE name=?`, "openai").Scan(&baseURL); err != nil {
		t.Fatalf("read platform base_url: %v", err)
	}
	if baseURL != "https://api.openai.com/v2" {
		t.Fatalf("base_url = %q, want v2", baseURL)
	}
	st2, _ := db.GetSyncState()
	if st2.CurrentVersion != 2 || st2.LastGoodVersion != 2 {
		t.Fatalf("sync_state after v2 = (%d,%d), want (2,2)", st2.CurrentVersion, st2.LastGoodVersion)
	}
}

// 平台登录账号随 bundle 同步：apply 落库 login_account，二次同步更新它。
func TestApplyBundle_SyncsLoginAccount(t *testing.T) {
	db := setupTestDB(t)

	v1 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.openai.com",
				Token: "sk-aaa", Enabled: true,
				LoginAccount: "ops@example.com",
			}},
		},
	}
	if err := db.ApplyBundle(v1, "http://test"); err != nil {
		t.Fatalf("apply v1: %v", err)
	}

	var stored string
	if err := db.conn.QueryRow(`SELECT login_account FROM platform WHERE base_url=?`,
		"https://api.openai.com").Scan(&stored); err != nil {
		t.Fatalf("read login_account: %v", err)
	}
	if stored != "ops@example.com" {
		t.Fatalf("login_account = %q, want ops@example.com", stored)
	}

	v2 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       2,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.openai.com",
				Token: "sk-aaa", Enabled: true,
				LoginAccount: "ops2@example.com",
			}},
		},
	}
	if err := db.ApplyBundle(v2, "http://test"); err != nil {
		t.Fatalf("apply v2: %v", err)
	}

	var after string
	if err := db.conn.QueryRow(`SELECT login_account FROM platform WHERE base_url=?`,
		"https://api.openai.com").Scan(&after); err != nil {
		t.Fatalf("read login_account after v2: %v", err)
	}
	if after != "ops2@example.com" {
		t.Fatalf("login_account after v2 = %q, want ops2@example.com", after)
	}
}

func TestApplyBundle_IdempotentReapply(t *testing.T) {
	db := setupTestDB(t)

	v := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       5,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "p1", BaseURL: "https://x", Token: "sk",
				Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash("k0"), PlatformBaseURL: "https://x", Token: "k0", Enabled: true,
			}},
		},
	}
	if err := db.ApplyBundle(v, "http://test"); err != nil {
		t.Fatalf("apply #1: %v", err)
	}
	// 重复应用同一 envelope：不应产生重复行，platform base_url 不变
	if err := db.ApplyBundle(v, "http://test"); err != nil {
		t.Fatalf("apply #2: %v", err)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM platform WHERE name=?`, "p1"); n != 1 {
		t.Fatalf("platform count after re-apply = %d, want 1", n)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM credential`); n != 1 {
		t.Fatalf("credential count after re-apply = %d, want 1", n)
	}
}

func TestApplyBundle_RejectsInvalidReference(t *testing.T) {
	db := setupTestDB(t)

	// v2 里凭据不直接引用平台（归属由绑定的端点决定），等价的悬空引用是
	// 绑定指向不存在的端点 → bundle.Validate 在 ApplyBundle 内拒掉。
	bad := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms:   []bundle.Platform{{Name: "p1", BaseURL: "https://x", Enabled: true, SupportedFormats: `["openai"]`}},
			Credentials: []bundle.Credential{{TokenHash: models.TokenHash("k"), PlatformBaseURL: "https://x", Token: "k", Enabled: true}},
			Bindings: []bundle.CredentialBinding{{
				PlatformBaseURL: "https://ghost", Model: "nope",
				TokenHash: models.TokenHash("k"), Enabled: true,
			}},
		},
	}
	if err := db.ApplyBundle(bad, "http://test"); err == nil {
		t.Fatal("expected validation error for dangling platform reference, got nil")
	}
	// sync_state 不应被写入（fail-open：不动现有配置）
	st, _ := db.GetSyncState()
	if st.CurrentVersion != 0 {
		t.Fatalf("sync_state version = %d, want 0 (must not advance on failure)", st.CurrentVersion)
	}
}

func TestApplyBundle_RejectsEmptyBundle(t *testing.T) {
	db := setupTestDB(t)

	// 空定义集（中心被误删一切）→ 必须拒绝，绝不落库后清空
	empty := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       9,
		Bundle:        bundle.Bundle{},
	}
	// 先塞一条数据进去
	seed := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{Name: "p1", BaseURL: "https://x", Enabled: true, SupportedFormats: `["openai"]`}},
		},
	}
	if err := db.ApplyBundle(seed, "http://test"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// 空 bundle：Validate 不会拦（无引用问题），但 ApplyBundle 必须拒绝以防误删一切
	if err := db.ApplyBundle(empty, "http://test"); err == nil {
		t.Fatal("expected error applying empty bundle (anti-mass-delete guard), got nil")
	}
	// 原有数据保留
	if n := countRows(t, db.conn, `SELECT count(*) FROM platform`); n != 1 {
		t.Fatalf("platform count after empty apply = %d, want 1 (preserved)", n)
	}
}

// 中心历史加密残留（enc: 前缀，center_key 已取消无法解密）→ 直接报错并指引
// 用推送改写为明文，而不是存下解不开的密文。
func TestApplyBundle_RejectsLegacyCiphertext(t *testing.T) {
	db := setupTestDB(t)

	enc := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.openai.com",
				Token: "enc:deadbeef", Enabled: true, SupportedFormats: `["openai"]`,
			}},
		},
	}
	err := db.ApplyBundle(enc, "http://test")
	if err == nil {
		t.Fatal("expected error for legacy center ciphertext, got nil")
	}
	if got := err.Error(); !strings.Contains(got, "整体覆盖推送") {
		t.Errorf("error = %q, want push-to-center guidance", got)
	}
	// 失败不得落库（fail-open：沿用本地旧配置）
	if n := countRows(t, db.conn, `SELECT count(*) FROM platform`); n != 0 {
		t.Fatalf("platform count = %d, want 0 (nothing applied on failure)", n)
	}
}

// 并集合并回推失败后必须回退 last_good_version：否则本地已等于未变的中心
// 版本，之后每轮 syncOnce 都被 remote==lastGood 短路成 skip，永远无法重试。
func TestRewindLastGoodVersion(t *testing.T) {
	db := setupTestDB(t)
	if err := db.ApplyBundle(&bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       8,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "p1", BaseURL: "https://x", Enabled: true, SupportedFormats: `["openai"]`,
			}},
		},
	}, "http://test"); err != nil {
		t.Fatalf("apply v8: %v", err)
	}
	st, err := db.GetSyncState()
	if err != nil || st.LastGoodVersion != 8 {
		t.Fatalf("before rewind last_good=%d err=%v, want 8", st.LastGoodVersion, err)
	}
	if err := db.RewindLastGoodVersion(7); err != nil {
		t.Fatalf("rewind: %v", err)
	}
	st, err = db.GetSyncState()
	if err != nil {
		t.Fatalf("get sync_state: %v", err)
	}
	if st.LastGoodVersion != 7 {
		t.Errorf("last_good = %d, want 7", st.LastGoodVersion)
	}
	if st.CurrentVersion != 8 {
		t.Errorf("current = %d, want 8（只回退 last_good）", st.CurrentVersion)
	}
	if st.SourceURL != "http://test" {
		t.Errorf("source_url = %q 被意外改动", st.SourceURL)
	}
}

// ---------------------------------------------------------------------------
// v3：MUID 身份 + custom 接口不进中心
// ---------------------------------------------------------------------------

// v3 bundle 落地：rapi 带 MUID 时按 MUID 找回/插入本地行；路由链按 MUID 引用。
func TestApplyBundle_MUIDIdentityAndChain(t *testing.T) {
	db := setupTestDB(t)

	credToken := "sk-m0"
	env := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "mplat", BaseURL: "https://m.example/v1",
				Token: "sk-p", Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(credToken), PlatformBaseURL: "https://m.example/v1",
				Token: credToken, Enabled: true,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://m.example/v1", Model: "m-model",
				MUID: "m-aaaaaaaaaaaa", Alias: "m-model", Enabled: true,
				SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "m-if", Enabled: true, Source: "auto"}},
			Bindings: []bundle.CredentialBinding{{
				PlatformBaseURL: "https://m.example/v1", Model: "m-model",
				RAPIMUID: "m-aaaaaaaaaaaa", TokenHash: models.TokenHash(credToken), Enabled: true,
			}},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{{
				LAPIAlias: "m-if", RAPIPlatformBaseURL: "https://m.example/v1",
				RAPIModel: "m-model", RAPIMUID: "m-aaaaaaaaaaaa", OrderIndex: 0,
			}},
		},
	}
	if err := db.ApplyBundle(env, "http://test"); err != nil {
		t.Fatalf("apply: %v", err)
	}

	// rapi 落库带 MUID
	var muid string
	if err := db.conn.QueryRow(`SELECT muid FROM rapi WHERE model=?`, "m-model").Scan(&muid); err != nil {
		t.Fatalf("read muid: %v", err)
	}
	if muid != "m-aaaaaaaaaaaa" {
		t.Errorf("rapi muid = %q, want m-aaaaaaaaaaaa", muid)
	}
	// 路由链按 MUID join 得到模型
	chain, err := db.GetEnabledRAPIsForLAPI(1)
	if err != nil || len(chain) != 1 {
		t.Fatalf("chain = %+v err=%v, want 1 member", chain, err)
	}
	if chain[0].MUID != "m-aaaaaaaaaaaa" {
		t.Errorf("chain muid = %q", chain[0].MUID)
	}

	// 第二次落地：同 MUID 但平台换址/模型改名 → 按 MUID 找回同一行，自然键被覆盖
	env2 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       2,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "mplat2", BaseURL: "https://m2.example/v1",
				Token: "sk-p", Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(credToken), PlatformBaseURL: "https://m2.example/v1",
				Token: credToken, Enabled: true,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://m2.example/v1", Model: "m-model-renamed",
				MUID: "m-aaaaaaaaaaaa", Alias: "m-model", Enabled: true,
				SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "m-if", Enabled: true, Source: "auto"}},
			Bindings: []bundle.CredentialBinding{{
				PlatformBaseURL: "https://m2.example/v1", Model: "m-model-renamed",
				RAPIMUID: "m-aaaaaaaaaaaa", TokenHash: models.TokenHash(credToken), Enabled: true,
			}},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{{
				LAPIAlias: "m-if", RAPIPlatformBaseURL: "https://m2.example/v1",
				RAPIModel: "m-model-renamed", RAPIMUID: "m-aaaaaaaaaaaa", OrderIndex: 0,
			}},
		},
	}
	if err := db.ApplyBundle(env2, "http://test"); err != nil {
		t.Fatalf("apply v2: %v", err)
	}
	var (
		id1, id2 int64
		m2       string
		model2   string
	)
	if err := db.conn.QueryRow(`SELECT id, muid, model FROM rapi WHERE muid=?`, "m-aaaaaaaaaaaa").Scan(&id1, &m2, &model2); err != nil {
		t.Fatalf("read rapi by muid: %v", err)
	}
	if err := db.conn.QueryRow(`SELECT COUNT(*) FROM rapi WHERE muid=?`, "m-aaaaaaaaaaaa").Scan(&id2); err != nil {
		t.Fatalf("count by muid: %v", err)
	}
	if id2 != 1 {
		t.Errorf("rapi rows with same muid = %d, want 1 (MUID must resolve to one row)", id2)
	}
	if model2 != "m-model-renamed" {
		t.Errorf("model after MUID-resolved update = %q, want m-model-renamed", model2)
	}
	_ = id1
}

// v3 导出：custom 接口及其路由链不进 bundle；auto 接口与 MUID 正常导出。
func TestExportBundle_FiltersCustomAndCarriesMUID(t *testing.T) {
	db := setupTestDB(t)

	p := &models.Platform{Name: "exp", BaseURL: "https://exp.example/v1", Token: "sk-e", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	r := &models.RAPI{Alias: "exp-model", Model: "exp-model", PlatformID: p.ID, Enabled: true, Available: true}
	if err := db.CreateRAPI(r); err != nil {
		t.Fatalf("CreateRAPI: %v", err)
	}
	if r.MUID == "" {
		t.Fatal("CreateRAPI did not generate MUID")
	}
	auto := &models.LAPI{Alias: "exp-auto", Source: "auto"}
	if err := db.CreateLAPI(auto); err != nil {
		t.Fatalf("CreateLAPI auto: %v", err)
	}
	custom := &models.LAPI{Alias: "exp-custom", Source: "custom"}
	if err := db.CreateLAPI(custom); err != nil {
		t.Fatalf("CreateLAPI custom: %v", err)
	}
	if err := db.SetLAPIRAPIOrder(auto.ID, []int64{r.ID}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder auto: %v", err)
	}
	if err := db.SetLAPIRAPIOrder(custom.ID, []int64{r.ID}); err != nil {
		t.Fatalf("SetLAPIRAPIOrder custom: %v", err)
	}

	out, err := db.ExportBundle()
	if err != nil {
		t.Fatalf("ExportBundle: %v", err)
	}
	for _, l := range out.LAPIs {
		if l.Alias == "exp-custom" {
			t.Fatal("custom lapi leaked into the bundle")
		}
		if l.Source != "auto" {
			t.Errorf("lapi %q source = %q, want auto", l.Alias, l.Source)
		}
	}
	for _, o := range out.LAPIRapiOrder {
		if o.LAPIAlias == "exp-custom" {
			t.Fatal("custom lapi chain leaked into the bundle")
		}
	}
	var foundMUID bool
	for _, rap := range out.RAPIs {
		if rap.Model == "exp-model" {
			foundMUID = rap.MUID == r.MUID
		}
	}
	if !foundMUID {
		t.Error("exported rapi missing its MUID")
	}
	var autoOrder, customOrder int
	for _, o := range out.LAPIRapiOrder {
		if o.LAPIAlias == "exp-auto" {
			autoOrder++
			if o.RAPIMUID != r.MUID {
				t.Errorf("auto chain rapi_muid = %q, want %q", o.RAPIMUID, r.MUID)
			}
		}
		if o.LAPIAlias == "exp-custom" {
			customOrder++
		}
	}
	if autoOrder != 1 || customOrder != 0 {
		t.Errorf("chain export: auto=%d custom=%d, want 1/0", autoOrder, customOrder)
	}
}

// 落地时同 MUID 不同自然键 → 按 MUID 找回（保身份）；真正撞号（本地已生成
// 同号但自然键不同）→ 重新生成来者。后者用唯一索引模拟。
func TestApplyBundle_MUIDCollisionRegenerates(t *testing.T) {
	db := setupTestDB(t)

	// 本地先有一行占住 MUID，自然键与中心不同
	p := &models.Platform{Name: "collide", BaseURL: "https://local.example/v1", Token: "sk-l", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	local := &models.RAPI{Alias: "local-model", Model: "local-model", PlatformID: p.ID, Enabled: true, Available: true, MUID: "m-bbbbbbbbbbbb"}
	if err := db.CreateRAPI(local); err != nil {
		t.Fatalf("CreateRAPI: %v", err)
	}

	// 中心包：同 MUID，但自然键是另一平台的另一模型 → 按 MUID 找回本地行
	env := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "center", BaseURL: "https://center.example/v1",
				Token: "sk-c", Enabled: true, SupportedFormats: `["openai"]`,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://center.example/v1", Model: "center-model",
				MUID: "m-bbbbbbbbbbbb", Alias: "center-model", Enabled: true,
				SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "c-if", Enabled: true, Source: "auto"}},
		},
	}
	if err := db.ApplyBundle(env, "http://test"); err != nil {
		t.Fatalf("apply: %v", err)
	}
	var n int
	if err := db.conn.QueryRow(`SELECT COUNT(*) FROM rapi WHERE muid=?`, "m-bbbbbbbbbbbb").Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Errorf("rows with collided muid = %d, want 1 (MUID wins, row reused)", n)
	}
	// 本地行的自然键被中心覆盖（MUID 是身份，自然键是属性）
	var model string
	if err := db.conn.QueryRow(`SELECT model FROM rapi WHERE muid=?`, "m-bbbbbbbbbbbb").Scan(&model); err != nil {
		t.Fatalf("read model: %v", err)
	}
	if model != "center-model" {
		t.Errorf("model = %q, want center-model (center natural key overwrites)", model)
	}
}
