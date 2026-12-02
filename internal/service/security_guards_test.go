package service

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"gateway/internal/models"
)

// hostGuard 是面板防 DNS 重绑定的唯一一道闸：重绑定后的请求 Origin 与 Host
// 都是攻击者域名，originGuard 的同源比对必然通过，只有 Host 白名单能拦住。
// 必须对 GET 同样生效 —— 读接口能直接读走凭据。
func TestHostGuardBlocksUnknownHost(t *testing.T) {
	t.Setenv("APIGATEWAY_WEB_ALLOWED_HOSTS", "gw.lan, 192.168.1.20")
	allowed := webAllowedHosts("0.0.0.0")

	cases := []struct {
		host string
		want int
	}{
		{"127.0.0.1:9998", http.StatusOK},
		{"localhost:9998", http.StatusOK},
		{"LOCALHOST", http.StatusOK},
		{"[::1]:9998", http.StatusOK},
		// env 追加的两项
		{"gw.lan:9998", http.StatusOK},
		{"192.168.1.20:9998", http.StatusOK},
		{"evil.example:9998", http.StatusForbidden},
		// 绑定通配地址不算可信 Host
		{"0.0.0.0:9998", http.StatusForbidden},
		{"", http.StatusForbidden},
	}
	for _, c := range cases {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			hit := false
			h := hostGuard(allowed, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hit = true
				w.WriteHeader(http.StatusOK)
			}))
			req := httptest.NewRequest(method, "/api/keys", nil)
			req.Host = c.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != c.want {
				t.Errorf("%s Host=%q: status %d, want %d", method, c.host, rec.Code, c.want)
			}
			if hit != (c.want == http.StatusOK) {
				t.Errorf("%s Host=%q: handler hit=%v", method, c.host, hit)
			}
		}
	}
}

// 显式绑定的地址（APIGATEWAY_WEB_HOST）自动可信；"*" 关闭校验。
func TestWebAllowedHostsBindAndWildcard(t *testing.T) {
	t.Setenv("APIGATEWAY_WEB_ALLOWED_HOSTS", "")
	if !webAllowedHosts("10.0.0.5")["10.0.0.5"] {
		t.Error("explicit bind host should be allowed")
	}
	t.Setenv("APIGATEWAY_WEB_ALLOWED_HOSTS", "*")
	h := hostGuard(webAllowedHosts("127.0.0.1"), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "anything.example"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("wildcard allowlist: status %d, want 200", rec.Code)
	}
}

// clientAuth：未配置密钥时原样放行；配置后四种携带方式都认，/health 例外。
func TestClientAuth(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })

	open := clientAuth(nil, ok)
	rec := httptest.NewRecorder()
	open.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("no keys configured: status %d, want 200 (backward compatible)", rec.Code)
	}

	guarded := clientAuth([]string{"k1", "k2"}, ok)
	cases := []struct {
		name string
		mk   func() *http.Request
		want int
	}{
		{"no key", func() *http.Request { return httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil) }, http.StatusUnauthorized},
		{"wrong bearer", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			r.Header.Set("Authorization", "Bearer nope")
			return r
		}, http.StatusUnauthorized},
		{"bearer", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			r.Header.Set("Authorization", "Bearer k2")
			return r
		}, http.StatusOK},
		{"x-api-key", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			r.Header.Set("x-api-key", "k1")
			return r
		}, http.StatusOK},
		{"x-goog-api-key", func() *http.Request {
			r := httptest.NewRequest(http.MethodPost, "/v1beta/models/m:generateContent", nil)
			r.Header.Set("x-goog-api-key", "k1")
			return r
		}, http.StatusOK},
		{"query key", func() *http.Request {
			return httptest.NewRequest(http.MethodPost, "/v1beta/models/m:generateContent?key=k2", nil)
		}, http.StatusOK},
		{"metrics needs key", func() *http.Request { return httptest.NewRequest(http.MethodGet, "/metrics", nil) }, http.StatusUnauthorized},
		{"health always open", func() *http.Request { return httptest.NewRequest(http.MethodGet, "/health", nil) }, http.StatusOK},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		guarded.ServeHTTP(rec, c.mk())
		if rec.Code != c.want {
			t.Errorf("%s: status %d, want %d", c.name, rec.Code, c.want)
		}
	}
}

// 列表接口回打码 token；打码值回写必须被识别为"不修改"。
func TestRedactToken(t *testing.T) {
	if got := redactToken(""); got != "" {
		t.Errorf("redactToken(\"\") = %q, want empty (no token ≠ masked token)", got)
	}
	for _, tok := range []string{"short", "sk-1234567890abcdef"} {
		m := redactToken(tok)
		if m == tok {
			t.Errorf("redactToken(%q) returned plaintext", tok)
		}
		if !isRedactedToken(m) {
			t.Errorf("isRedactedToken(%q) = false; a masked value must never be stored as a new token", m)
		}
	}
	if isRedactedToken("sk-1234567890abcdef") {
		t.Error("plain token misdetected as redacted")
	}

	rapis := []models.RAPIWithPlatform{{ID: 1, Token: "sk-1234567890abcdef"}}
	rapis[0].Keys = []models.PlatformKey{{ID: 2, Token: "sk-abcdefghijklmnop"}}
	redactRAPIs(rapis)
	if !isRedactedToken(rapis[0].Token) || !isRedactedToken(rapis[0].Keys[0].Token) {
		t.Errorf("redactRAPIs left plaintext: %+v", rapis[0])
	}
}
