package gateway

import (
	"strings"
	"testing"
)

// 同一把 Key 的指纹必须稳定：每次请求完全一致，否则上游会看到
// 「一把 Key 一会儿 Chrome 一会儿 Firefox」这种更可疑的行为。
func TestFingerprintStablePerKey(t *testing.T) {
	a := fingerprintHeaders("https://api.example.com/v1", "sk-key-one")
	b := fingerprintHeaders("https://api.example.com/v1", "sk-key-one")
	if len(a) == 0 {
		t.Fatal("fingerprint is empty")
	}
	for k, v := range a {
		if b[k] != v {
			t.Errorf("header %q unstable: %q vs %q", k, v, b[k])
		}
	}
	if len(a) != len(b) {
		t.Errorf("header count differs: %d vs %d", len(a), len(b))
	}
}

// 不同 Key 的指纹必须不同（至少一项不同），否则混淆没有意义。
func TestFingerprintDiffersAcrossKeys(t *testing.T) {
	base := "https://api.example.com/v1"
	seen := map[string]string{}
	for _, tok := range []string{"sk-a", "sk-b", "sk-c", "sk-d", "sk-e", "sk-f", "sk-g", "sk-h"} {
		h := fingerprintHeaders(base, tok)
		sig := h["User-Agent"] + "|" + h["sec-ch-ua"] + "|" + h["Accept-Language"] + "|" + h["sec-fetch-site"]
		if prev, dup := seen[sig]; dup && prev != tok {
			t.Errorf("keys %q and %q share the same fingerprint signature", prev, tok)
		}
		seen[sig] = tok
	}
}

// 指纹绝不能覆盖鉴权头与 Content-Type：那是转发正确性的底线。
func TestFingerprintNeverTouchesAuthHeaders(t *testing.T) {
	h := fingerprintHeaders("https://api.example.com/v1", "sk-key")
	for _, forbidden := range []string{"Authorization", "x-api-key", "x-goog-api-key", "Content-Type", "Accept-Encoding"} {
		if _, ok := h[forbidden]; ok {
			t.Errorf("fingerprint must not set %q", forbidden)
		}
	}
}

// 指纹里必须带浏览器特征头，且 UA 与 sec-ch-ua 同代同平台（不能 Chrome UA 配 Edge 提示）。
func TestFingerprintLooksLikeBrowser(t *testing.T) {
	h := fingerprintHeaders("https://api.example.com/v1", "sk-key")
	ua := h["User-Agent"]
	if !strings.HasPrefix(ua, "Mozilla/5.0") {
		t.Errorf("User-Agent = %q, want a browser UA", ua)
	}
	if h["Accept-Language"] == "" || h["Accept"] == "" {
		t.Errorf("missing Accept / Accept-Language: %v", h)
	}
	// Firefox 不发 sec-ch-ua；Chrome/Edge/Opera 必须发。
	isFirefox := strings.Contains(ua, "Firefox/")
	_, hasChUA := h["sec-ch-ua"]
	if isFirefox && hasChUA {
		t.Errorf("Firefox UA must not carry sec-ch-ua: %v", h)
	}
	if !isFirefox && !hasChUA {
		t.Errorf("Chromium UA must carry sec-ch-ua: %v", h)
	}
}

// 同一 Key 换平台 base_url 应得到不同种子（不同上游不该共享同一指纹）。
func TestFingerprintSeededByPlatform(t *testing.T) {
	a := fingerprintSeed("https://api.one.example/v1", "sk-key")
	b := fingerprintSeed("https://api.two.example/v1", "sk-key")
	if a == b {
		t.Error("seed must differ across platforms for the same key")
	}
}
