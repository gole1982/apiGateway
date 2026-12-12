package db

import (
	"strings"
	"testing"
	"time"

	"gateway/internal/bundle"
	"gateway/internal/models"
)

// waitSystemLog 轮询 system_logs，等某条 category=db 的审计出现。
// 审计是异步落库（不阻塞业务写入），所以测试必须等，不能读完立刻断言。
func waitSystemLog(t *testing.T, d *DB, match func(string) bool) (string, []string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var all []string
	for time.Now().Before(deadline) {
		logs, err := d.GetSystemLogs(100)
		if err == nil {
			all = all[:0]
			for _, l := range logs {
				if l.Category != "db" {
					continue
				}
				all = append(all, l.Message)
				if match(l.Message) {
					return l.Message, all
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("audit row not found in system_logs; db rows seen: %v", all)
	return "", all
}

// 定义写入必须留下审计：面板「系统/中心互联日志」里能看到"新增平台"，
// 但绝不能带出 token（审计进日志文件与面板，是公开面）。
func TestAuditChangeLandsInSystemLogs(t *testing.T) {
	d := setupTestDB(t)
	d.auditOff.Store(false) // 测试库默认关审计，这里特意打开验证

	p := &models.Platform{
		Name: "审计平台", BaseURL: "https://audit.test/v1",
		Token: "sk-audit-secret", Enabled: true,
	}
	if err := d.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}

	msg, _ := waitSystemLog(t, d, func(m string) bool { return strings.Contains(m, "新增 平台") })
	if !strings.Contains(msg, "name=审计平台") || !strings.Contains(msg, "base=https://audit.test/v1") {
		t.Errorf("audit message = %q, want name/base detail", msg)
	}
	if !strings.Contains(msg, "["+ActorLocal+"]") {
		t.Errorf("audit message = %q, want actor marker", msg)
	}
	if strings.Contains(msg, "sk-audit-secret") {
		t.Errorf("audit message leaked token: %q", msg)
	}
}

// 同步内部记账键（脏标记、待同步版本）不进审计：它们每轮同步都写，
// 记下来只会把真正的配置变更淹掉。
func TestAuditSkipsSyncBookkeepingSettings(t *testing.T) {
	d := setupTestDB(t)
	d.auditOff.Store(false)

	if err := d.SetSetting("sync_dirty", "1"); err != nil {
		t.Fatalf("SetSetting sync_dirty: %v", err)
	}
	if err := d.SetSetting("sync_dirty_reason", "面板保存"); err != nil {
		t.Fatalf("SetSetting sync_dirty_reason: %v", err)
	}
	if err := d.SetSetting("log_level", "debug"); err != nil {
		t.Fatalf("SetSetting log_level: %v", err)
	}

	// 队列 FIFO：等到 log_level 那条落库时，前面两条已经处理完。
	_, seen := waitSystemLog(t, d, func(m string) bool { return strings.Contains(m, "key=log_level") })
	for _, m := range seen {
		if strings.Contains(m, "key=sync_dirty") {
			t.Errorf("sync bookkeeping key was audited: %q", m)
		}
	}
}

// ApplyBundleWithStats 要让同步日志能说清"这一轮改了什么"：
// 首次应用全是新增，第二轮换地址后是"旧平台删、新平台建 + 子表级联清理"。
func TestApplyBundleWithStatsCountsDeltas(t *testing.T) {
	d := setupTestDB(t)

	credToken := "sk-stats-0"
	v1 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.stats.test",
				Token: "sk-aaa", Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(credToken), PlatformBaseURL: "https://api.stats.test",
				Token: credToken, Enabled: true,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://api.stats.test", Alias: "gpt-4", Model: "gpt-4",
				Enabled: true, SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "chat", Enabled: true}},
			Bindings: []bundle.CredentialBinding{{
				PlatformBaseURL: "https://api.stats.test", Model: "gpt-4",
				TokenHash: models.TokenHash(credToken), Enabled: true,
			}},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{{
				LAPIAlias: "chat", RAPIPlatformBaseURL: "https://api.stats.test",
				RAPIModel: "gpt-4", OrderIndex: 0,
			}},
		},
	}
	st, err := d.ApplyBundleWithStats(v1, "http://test")
	if err != nil {
		t.Fatalf("apply v1: %v", err)
	}
	if st.Version != 1 {
		t.Errorf("stats version = %d, want 1", st.Version)
	}
	for name, got := range map[string]TableDelta{
		"platform": st.Platform, "credential": st.Credential,
		"rapi": st.RAPI, "lapi": st.LAPI,
	} {
		if got.Inserted != 1 || got.Updated != 0 || got.Deleted != 0 {
			t.Errorf("v1 %s delta = %s, want +1 ~0 -0", name, got)
		}
	}
	if st.Order.Inserted != 1 {
		t.Errorf("v1 order delta = %s, want inserted 1", st.Order)
	}
	if st.Bindings != 1 {
		t.Errorf("v1 bindings = %d, want 1", st.Bindings)
	}
	if !st.Changed() {
		t.Error("v1 Changed() = false, want true")
	}
	if !strings.Contains(st.Summary(), "平台+1 ~0 -0") {
		t.Errorf("summary = %q, want platform delta inside", st.Summary())
	}

	// v2：平台换地址（身份 = base_url）→ 旧平台及其子表全部被视为过期。
	v2 := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       2,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "openai", BaseURL: "https://api.stats.test/v2",
				Token: "sk-bbb", Enabled: true, SupportedFormats: `["openai"]`,
			}},
		},
	}
	st2, err := d.ApplyBundleWithStats(v2, "http://test")
	if err != nil {
		t.Fatalf("apply v2: %v", err)
	}
	if st2.Platform.Inserted != 1 || st2.Platform.Deleted != 1 {
		t.Errorf("v2 platform delta = %s, want +1 ~0 -1", st2.Platform)
	}
	if st2.Credential.Deleted != 1 || st2.RAPI.Deleted != 1 || st2.LAPI.Deleted != 1 {
		t.Errorf("v2 stale cleanup = cred %s rapi %s lapi %s, want -1 each",
			st2.Credential, st2.RAPI, st2.LAPI)
	}

	// 同一份包再应用一次：内容没变 → 必须报“零变更”。apply 会把每行重写一遍，
	// 计数若按 SQL 行数记，这里就会报成“全变了”（正是要避免的噪声）。
	st3, err := d.ApplyBundleWithStats(v2, "http://test")
	if err != nil {
		t.Fatalf("apply v2 again: %v", err)
	}
	if st3.Changed() {
		t.Errorf("re-apply identical bundle reported changes: %s", st3.Summary())
	}
	if st3.RAPI.Inserted != 0 || st3.RAPI.Deleted != 0 {
		t.Errorf("re-apply rapi delta = %s, want no insert/delete", st3.RAPI)
	}
}

// 内容差量必须能分辨“真的改了哪一项”：每改一个字段，只有对应表报 1 条
// updated，其余保持零——这是审计日志可信的前提。
//
// 用例是累积的：每一步在上一步的包基础上改一个字段（独立重建的包会把上一步
// 的改动“改回去”，反而多报一条变更）。
func TestApplyBundleStatsDetectRealEdits(t *testing.T) {
	d := setupTestDB(t)

	cred := "sk-edit-0"
	cur := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "edit-plat", BaseURL: "https://edit.test/v1", Token: "sk-plat",
				Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(cred), PlatformBaseURL: "https://edit.test/v1",
				Token: cred, Label: "默认", Enabled: true,
			}},
			RAPIs: []bundle.RAPI{
				{PlatformBaseURL: "https://edit.test/v1", Alias: "m-a", Model: "m-a", Enabled: true, SupportedFormats: `["openai"]`},
				{PlatformBaseURL: "https://edit.test/v1", Alias: "m-b", Model: "m-b", Enabled: true, SupportedFormats: `["openai"]`},
			},
			LAPIs: []bundle.LAPI{{Alias: "edit-lapi", Notes: "初始", Enabled: true}},
			Bindings: []bundle.CredentialBinding{
				{PlatformBaseURL: "https://edit.test/v1", Model: "m-a", TokenHash: models.TokenHash(cred), Enabled: true},
				{PlatformBaseURL: "https://edit.test/v1", Model: "m-b", TokenHash: models.TokenHash(cred), Enabled: true},
			},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{
				{LAPIAlias: "edit-lapi", RAPIPlatformBaseURL: "https://edit.test/v1", RAPIModel: "m-a", OrderIndex: 0},
				{LAPIAlias: "edit-lapi", RAPIPlatformBaseURL: "https://edit.test/v1", RAPIModel: "m-b", OrderIndex: 1},
			},
		},
	}

	apply := func(ver int64) ApplyStats {
		t.Helper()
		cur.Version = ver
		st, err := d.ApplyBundleWithStats(cur, "http://test")
		if err != nil {
			t.Fatalf("apply v%d: %v", ver, err)
		}
		return st
	}

	st := apply(1)
	if !st.Changed() || st.Platform.Inserted != 1 || st.RAPI.Inserted != 2 || st.Order.Inserted != 2 {
		t.Fatalf("initial apply = %s, want everything inserted", st.Summary())
	}

	// 版本变了、内容没变：全零。
	st = apply(2)
	if st.Changed() {
		t.Errorf("same content reported changes: %s", st.Summary())
	}

	// 平台改名 → 只有 platform 一条 updated。
	cur.Bundle.Platforms[0].Name = "edit-plat-renamed"
	st = apply(3)
	if st.Platform.Updated != 1 || st.Platform.Inserted != 0 || st.Platform.Deleted != 0 {
		t.Errorf("platform rename delta = %s, want +0 ~1 -0", st.Platform)
	}
	if st.Credential.Updated != 0 || st.RAPI.Updated != 0 || st.LAPI.Updated != 0 {
		t.Errorf("platform rename leaked into other tables: %s", st.Summary())
	}

	// 平台换 token（同一 base_url，身份不变）→ 必须靠解密比对认出来。
	cur.Bundle.Platforms[0].Token = "sk-plat-rotated"
	st = apply(4)
	if st.Platform.Updated != 1 || st.Platform.Inserted != 0 || st.Platform.Deleted != 0 {
		t.Errorf("platform token rotation delta = %s, want ~1（密文每次不同，需解密后比较）", st.Platform)
	}

	// 凭据改 label → 只有 credential 一条 updated。
	cur.Bundle.Credentials[0].Label = "生产"
	st = apply(5)
	if st.Credential.Updated != 1 || st.Platform.Updated != 0 || st.RAPI.Updated != 0 {
		t.Errorf("credential relabel delta = %s", st.Summary())
	}

	// 模型改显示名 → 只有 rapi 一条 updated。
	cur.Bundle.RAPIs[1].Alias = "m-b-renamed"
	st = apply(6)
	if st.RAPI.Updated != 1 || st.Credential.Updated != 0 || st.LAPI.Updated != 0 {
		t.Errorf("rapi rename delta = %s", st.Summary())
	}

	// 接口改备注 → 只有 lapi 一条 updated。
	cur.Bundle.LAPIs[0].Notes = "改过的备注"
	st = apply(7)
	if st.LAPI.Updated != 1 || st.RAPI.Updated != 0 {
		t.Errorf("lapi notes delta = %s", st.Summary())
	}

	// 路由链换位（两条模型对调 order_index）→ 记两条 updated，不记增删。
	cur.Bundle.LAPIRapiOrder[0].OrderIndex = 1
	cur.Bundle.LAPIRapiOrder[1].OrderIndex = 0
	st = apply(8)
	if st.Order.Updated != 2 || st.Order.Inserted != 0 || st.Order.Deleted != 0 {
		t.Errorf("chain reorder delta = %s, want ~2 +0 -0（swap 不是增删）", st.Order)
	}

	// 从链里摘掉一个模型 → 记 1 条 deleted（留下的那条 index 也回到 0，属于真实变化）。
	cur.Bundle.LAPIRapiOrder = cur.Bundle.LAPIRapiOrder[:1]
	st = apply(9)
	if st.Order.Deleted != 1 || st.Order.Inserted != 0 {
		t.Errorf("chain removal delta = %s, want -1 and no insert", st.Order)
	}
}
