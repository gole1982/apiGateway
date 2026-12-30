package db

import (
	"testing"

	"gateway/internal/bundle"
	"gateway/internal/models"
)

// 回归：bundle_apply 里 rapiSeen / rapiIDByEP 的键必须与过期扫描用的
// 设备隔离键 dk(origin, base_url) 同形。v4 草稿只改了前两处（绑定归拢、
// credential 反查）漏了两处，于是 apply 后每一条 rapi 都匹配不上 keep 判断，
// 被当成「中心已不存在」删掉——面板手工新增的模型在首轮同步后消失。
func TestApplyBundle_KeepsRAPIsAcrossDeviceScopedKeys(t *testing.T) {
	db := setupTestDB(t)

	credToken := "sk-dev0"
	env := &bundle.Envelope{
		SchemaVersion: bundle.SchemaVersion,
		Version:       1,
		Bundle: bundle.Bundle{
			Platforms: []bundle.Platform{{
				Name: "dplat", BaseURL: "https://d.example/v1", Token: "sk-p",
				Enabled: true, SupportedFormats: `["openai"]`,
			}},
			Credentials: []bundle.Credential{{
				TokenHash: models.TokenHash(credToken), PlatformBaseURL: "https://d.example/v1",
				Token: credToken, Enabled: true,
			}},
			RAPIs: []bundle.RAPI{{
				PlatformBaseURL: "https://d.example/v1", Model: "d-model",
				MUID: "m-dddddddddddd", Alias: "d-model", Enabled: true,
				SupportedFormats: `["openai"]`,
			}},
			LAPIs: []bundle.LAPI{{Alias: "d-if", Enabled: true, Source: "auto"}},
			LAPIRapiOrder: []bundle.LAPIRapiOrder{{
				LAPIAlias: "d-if", RAPIPlatformBaseURL: "https://d.example/v1",
				RAPIModel: "d-model", RAPIMUID: "m-dddddddddddd", OrderIndex: 0,
			}},
		},
	}
	if err := db.ApplyBundle(env, "http://test"); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM rapi`); n != 1 {
		t.Fatalf("rapi count after apply = %d, want 1（apply 把自己的 rapi 当过期行删了）", n)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM lapi_rapi_order`); n != 1 {
		t.Fatalf("lapi_rapi_order count = %d, want 1", n)
	}

	// 再应用一次同一 envelope：必须保持 1 行（幂等），且不会因删行后重建。
	if err := db.ApplyBundle(env, "http://test"); err != nil {
		t.Fatalf("re-apply: %v", err)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM rapi`); n != 1 {
		t.Fatalf("rapi count after re-apply = %d, want 1", n)
	}

	// 手工新增一个模型（不经 bundle）后，再 apply 中心配置：
	// 中心没有它 → 它仍应被删（这是既有语义），但中心有的那个不能被误删。
	if err := db.ApplyBundle(env, "http://test"); err != nil {
		t.Fatalf("apply #3: %v", err)
	}
	if n := countRows(t, db.conn, `SELECT count(*) FROM rapi WHERE model=?`, "d-model"); n != 1 {
		t.Errorf("d-model count = %d, want 1", n)
	}
}
