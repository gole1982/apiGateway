package scripts

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	"gateway/internal/bundle"
)

const v4SchemaFile = "supabase_schema_v4.sql"

// getBundleBody 截出 get_bundle 函数体（到 $$ 结束），避免把脚本尾部注释里的
// 键名也扫进来。
func getBundleBody(t *testing.T, raw string) string {
	t.Helper()
	start := strings.Index(raw, "CREATE OR REPLACE FUNCTION get_bundle")
	if start < 0 {
		t.Fatal("get_bundle function not found in the v4 DDL")
	}
	body := raw[start:]
	if end := strings.Index(body, "$$;"); end >= 0 {
		body = body[:end]
	}
	return body
}

// v4 get_bundle 的每个键都必须能被 bundle 侧 json tag 接住（DisallowUnknownFields），
// 且 bundle 结构体声明的每个键（含 v4 的 origin_device）都必须真的发出去。
func TestSchemaV4BundleContractMatchesGoStructs(t *testing.T) {
	raw := read(t, v4SchemaFile)

	allowed := map[string]bool{}
	addFields := func(v any) {
		tp := reflect.TypeOf(v)
		for i := 0; i < tp.NumField(); i++ {
			tag := tp.Field(i).Tag.Get("json")
			name := strings.Split(tag, ",")[0]
			if name == "" || name == "-" {
				continue
			}
			allowed[name] = true
		}
	}
	addFields(bundle.Envelope{})
	addFields(bundle.Bundle{})
	addFields(bundle.Platform{})
	addFields(bundle.Credential{})
	addFields(bundle.RAPI{})
	addFields(bundle.LAPI{})
	addFields(bundle.LAPIRapiOrder{})
	addFields(bundle.CredentialBinding{})

	body := getBundleBody(t, raw)
	keyRe := regexp.MustCompile(`'([a-z0-9_]+)'\s*,`)
	seen := map[string]bool{}
	for _, m := range keyRe.FindAllStringSubmatch(body, -1) {
		key := m[1]
		if seen[key] {
			continue
		}
		seen[key] = true
		if !allowed[key] {
			t.Errorf("v4 get_bundle emits key %q which no bundle struct declares; "+
				"DisallowUnknownFields will reject the whole payload", key)
		}
	}
	for key := range allowed {
		if !strings.Contains(body, "'"+key+"'") {
			t.Errorf("bundle struct declares %q but v4 get_bundle never emits it; "+
				"agents will read it as a zero value", key)
		}
	}
}

// v4 必须把 schema_version 升到 4（否则端侧 Parse 直接拒：got 3 want 4）。
func TestSchemaV4BumpsVersionTo4(t *testing.T) {
	raw := read(t, v4SchemaFile)
	if !strings.Contains(raw, "'schema_version', 4") {
		t.Error("v4 get_bundle does not emit schema_version 4; agents will reject the payload")
	}
}

// v4 的核心是设备归属：六张定义表都要有 origin_device 列，且 get_bundle 每一段
// 都要把 origin_device 发出去（少发一段，那一段在端侧会被当成空归属）。
func TestSchemaV4AddsOriginDeviceToAllTablesAndEmitsIt(t *testing.T) {
	raw := read(t, v4SchemaFile)
	// 脚本为了对齐把 ALTER TABLE 补齐了列宽，匹配时压掉连续空白。
	flat := regexp.MustCompile(`\s+`).ReplaceAllString(raw, " ")
	for _, table := range []string{
		"platform", "credential", "rapi", "lapi", "endpoint_credential", "lapi_rapi_order",
	} {
		want := "ALTER TABLE " + table + " ADD COLUMN IF NOT EXISTS origin_device"
		if !strings.Contains(flat, want) {
			t.Errorf("v4 script missing column DDL: %q", want)
		}
	}
	body := getBundleBody(t, raw)
	if got := strings.Count(body, "'origin_device',"); got != 6 {
		t.Errorf("v4 get_bundle emits origin_device %d times, want 6 (one per entity)", got)
	}
}

// 自然键按设备隔离：旧的全局唯一索引必须删掉/换掉，否则两台设备用同一
// base_url / token_hash / alias 会被全局唯一拦住——这正是 v4 要允许的。
func TestSchemaV4RelaxesGlobalUniqueIndexes(t *testing.T) {
	raw := read(t, v4SchemaFile)
	flat := regexp.MustCompile(`\s+`).ReplaceAllString(raw, " ")
	for _, want := range []string{
		"DROP INDEX IF EXISTS idx_platform_base_url",
		"DROP INDEX IF EXISTS idx_credential_token_hash",
		"ALTER TABLE lapi DROP CONSTRAINT IF EXISTS lapi_alias_key",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_platform_device_base_url",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_credential_device_hash",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_lapi_device_alias",
	} {
		if !strings.Contains(flat, want) {
			t.Errorf("v4 script missing index change: %q", want)
		}
	}
}

// v4 沿用 v3 的过滤：手工接口（custom）不进契约。
func TestSchemaV4StillFiltersCustomLapis(t *testing.T) {
	body := getBundleBody(t, read(t, v4SchemaFile))
	if !strings.Contains(body, "WHERE l.source <> 'custom'") {
		t.Error("v4 get_bundle does not filter custom lapis")
	}
}
