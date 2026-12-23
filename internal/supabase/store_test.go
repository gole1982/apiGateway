package supabase

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gateway/internal/models"
)

// 中心 platform 表按设计不含 available 列（健康态是代理本地 runtime 状态）。
// 回归：GetPlatforms/GetPlatformByID 必须把 Available 缺省置 true，否则
// 管理模式下面板会把所有启用平台误显为「失效」（2026-09-23 事故）。
func TestPlatformsDefaultAvailableWhenColumnAbsent(t *testing.T) {
	// 模拟 PostgREST：行里刻意没有 "available" 键（与线上中心表一致）。
	rows := []map[string]any{
		{"id": 1, "name": "P1", "base_url": "https://a.example/v1", "enabled": true, "token": ""},
		{"id": 2, "name": "P2", "base_url": "https://b.example/v1", "enabled": false, "token": ""},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/platform") {
			http.Error(w, `{"error":"unexpected table"}`, 404)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.RawQuery, "id=eq.2"):
			_ = json.NewEncoder(w).Encode(rows[1:2])
		case strings.Contains(r.URL.RawQuery, "id=eq.999"):
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		default:
			_ = json.NewEncoder(w).Encode(rows)
		}
	}))
	defer srv.Close()

	s, err := New(Config{URL: srv.URL, ServiceKey: "test-key"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	plats, err := s.GetPlatforms()
	if err != nil {
		t.Fatalf("GetPlatforms: %v", err)
	}
	if len(plats) != 2 {
		t.Fatalf("got %d platforms, want 2", len(plats))
	}
	for _, p := range plats {
		if !p.Available {
			t.Errorf("platform %q: Available=false, want true (center has no health column)", p.Name)
		}
	}
	if !plats[0].Enabled || plats[1].Enabled {
		t.Errorf("enabled mapping wrong: got %v/%v, want true/false", plats[0].Enabled, plats[1].Enabled)
	}

	p, err := s.GetPlatformByID(2)
	if err != nil {
		t.Fatalf("GetPlatformByID: %v", err)
	}
	if p == nil {
		t.Fatal("GetPlatformByID returned nil")
	}
	if !p.Available {
		t.Error("GetPlatformByID: Available=false, want true")
	}

	// 不存在的 id → (nil, nil)，与本地 ErrNoRows 语义一致。
	missing, err := s.GetPlatformByID(999)
	if err != nil {
		t.Fatalf("GetPlatformByID(999): %v", err)
	}
	if missing != nil {
		t.Errorf("GetPlatformByID(999) = %+v, want nil", missing)
	}
}

// 回归：中心 platform / rapi 行的 supported_formats 缺失（NULL / 空串）时，
// 面板协议列会显示「—」——平台上"没有协议"（书生端砚、魔豆曾中招）。
// 中心读写都要按默认 OpenAI 归一：与本地 db 的兜底、面板「不勾选按默认
// OpenAI 处理」同口径。
func TestFormatsDefaultOpenAIWhenColumnMissing(t *testing.T) {
	plats := []map[string]any{
		{"id": 1, "name": "书生端砚", "base_url": "https://shusheng.example/v1", "enabled": true},
		{"id": 2, "name": "空数组", "base_url": "https://empty.example/v1", "enabled": true, "supported_formats": "[]"},
	}
	rapis := []map[string]any{
		{"id": 11, "alias": "m1", "model": "m1", "platform_id": 1, "enabled": true},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/platform"):
			if strings.Contains(r.URL.RawQuery, "id=eq.") {
				_ = json.NewEncoder(w).Encode(plats[:1])
			} else {
				_ = json.NewEncoder(w).Encode(plats)
			}
		case strings.HasSuffix(r.URL.Path, "/rapi"):
			_ = json.NewEncoder(w).Encode(rapis)
		default:
			_ = json.NewEncoder(w).Encode([]any{})
		}
	}))
	defer srv.Close()

	s, err := New(Config{URL: srv.URL, ServiceKey: "test-key"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, err := s.GetPlatforms()
	if err != nil {
		t.Fatalf("GetPlatforms: %v", err)
	}
	for _, p := range got {
		if p.SupportedFormats != `["openai"]` {
			t.Errorf("platform %q: supported_formats=%q, want [\"openai\"]", p.Name, p.SupportedFormats)
		}
	}
	one, err := s.GetPlatformByID(1)
	if err != nil || one == nil {
		t.Fatalf("GetPlatformByID(1): %v %v", one, err)
	}
	if one.SupportedFormats != `["openai"]` {
		t.Errorf("GetPlatformByID: supported_formats=%q, want [\"openai\"]", one.SupportedFormats)
	}
	rs, err := s.GetRAPIs()
	if err != nil {
		t.Fatalf("GetRAPIs: %v", err)
	}
	if len(rs) != 1 {
		t.Fatalf("GetRAPIs: got %d, want 1", len(rs))
	}
	if rs[0].SupportedFormats != `["openai"]` {
		t.Errorf("rapi supported_formats=%q, want [\"openai\"]", rs[0].SupportedFormats)
	}
	if rs[0].PlatformSupportedFormats != `["openai"]` {
		t.Errorf("rapi platform_supported_formats=%q, want [\"openai\"]", rs[0].PlatformSupportedFormats)
	}

	// 写入侧同样兜底：空/空数组不会把中心写成 NULL 或 []。
	if v := platRow(&models.Platform{SupportedFormats: ""})["supported_formats"]; v != `["openai"]` {
		t.Errorf("platRow empty formats = %v, want [\"openai\"]", v)
	}
	if v := rapiRow(&models.RAPI{SupportedFormats: "[]"})["supported_formats"]; v != `["openai"]` {
		t.Errorf("rapiRow [] formats = %v, want [\"openai\"]", v)
	}
	if v := platRow(&models.Platform{SupportedFormats: `["openai","anthropic"]`})["supported_formats"]; v != `["openai","anthropic"]` {
		t.Errorf("platRow explicit formats clobbered: %v", v)
	}
}

// 回归：UpdatePlatformFormats 的 propagateToRAPIs 曾把 table 名也拼进 query
// （"rapi?platform_id=eq.X"），PostgREST 报 column rapi.rapi does not exist，
// 于是固定平台协议后的子模型传播从来没成功过。
func TestUpdatePlatformFormatsPropagatesToRAPIs(t *testing.T) {
	type hit struct{ path, query string }
	var hits []hit
	var patchBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits = append(hits, hit{path: r.URL.Path, query: r.URL.RawQuery})
		if strings.HasSuffix(r.URL.Path, "/rapi") {
			_ = json.NewDecoder(r.Body).Decode(&patchBody)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	s, err := New(Config{URL: srv.URL, ServiceKey: "test-key"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := s.UpdatePlatformFormats(74, `["openai","anthropic"]`, true, ""); err != nil {
		t.Fatalf("UpdatePlatformFormats: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("requests = %+v, want 2 (platform patch + rapi propagate)", hits)
	}
	for _, h := range hits {
		if strings.Contains(h.path, "?") || strings.Contains(h.query, "?") || strings.HasPrefix(h.query, "rapi") {
			t.Errorf("malformed request path=%q query=%q", h.path, h.query)
		}
	}
	if hits[1].path != "/rest/v1/rapi" || hits[1].query != "platform_id=eq.74" {
		t.Errorf("rapi propagate path=%q query=%q, want /rest/v1/rapi platform_id=eq.74", hits[1].path, hits[1].query)
	}
	if patchBody["supported_formats"] != `["openai","anthropic"]` {
		t.Errorf("rapi propagate body = %v, want supported_formats", patchBody)
	}
}
