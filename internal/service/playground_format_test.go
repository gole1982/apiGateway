package service

import (
	"encoding/json"
	"strings"
	"testing"
)

// playgroundIngressPath: each protocol maps to its gateway ingress path, and
// Gemini picks the streaming suffix from the stream flag (not the body).
func TestPlaygroundIngressPath(t *testing.T) {
	cases := []struct {
		format string
		alias  string
		stream bool
		want   string
	}{
		{"", "m", false, "/v1/chat/completions"},
		{"openai", "m", true, "/v1/chat/completions"},
		{"openai_responses", "m", false, "/v1/responses"},
		{"anthropic", "m", true, "/v1/messages"},
		{"gemini", "gemini-2.0-flash", false, "/v1beta/models/gemini-2.0-flash:generateContent"},
		{"gemini", "gemini-2.0-flash", true, "/v1beta/models/gemini-2.0-flash:streamGenerateContent"},
	}
	for _, tc := range cases {
		got, err := playgroundIngressPath(tc.format, tc.alias, `{"model":"`+tc.alias+`"}`, tc.stream)
		if err != nil {
			t.Fatalf("%s: %v", tc.format, err)
		}
		if got != tc.want {
			t.Errorf("format=%q stream=%v → %q, want %q", tc.format, tc.stream, got, tc.want)
		}
	}
	if _, err := playgroundIngressPath("bogus", "m", "{}", false); err == nil {
		t.Error("unknown format should error")
	}
}

// convertTestBody: a canonical chat body is rewritten into the target protocol
// and keeps its model; a body already in the target shape passes through.
func TestConvertTestBody(t *testing.T) {
	chat := `{"model":"gpt-5","messages":[{"role":"user","content":"ping"}],"max_tokens":64}`

	out, err := convertTestBody(chat, "openai_responses")
	if err != nil {
		t.Fatalf("responses: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["model"] != "gpt-5" {
		t.Errorf("model = %v, want gpt-5", got["model"])
	}
	if _, hasInput := got["input"]; !hasInput {
		t.Errorf("Responses body missing input: %s", out)
	}
	if _, hasMessages := got["messages"]; hasMessages {
		t.Errorf("Responses body still has messages: %s", out)
	}

	// Already a Responses body (no "messages") → untouched.
	already := `{"model":"gpt-5","input":"ping"}`
	if out, err := convertTestBody(already, "openai_responses"); err != nil || out != already {
		t.Errorf("passthrough = (%q,%v), want unchanged", out, err)
	}

	// Anthropic target keeps the model and gets max_tokens.
	out, err = convertTestBody(chat, "anthropic")
	if err != nil {
		t.Fatalf("anthropic: %v", err)
	}
	if !strings.Contains(out, `"model":"gpt-5"`) || !strings.Contains(out, `"max_tokens":64`) {
		t.Errorf("anthropic body = %s", out)
	}
}

// defaultTestBody: each protocol gets a body shaped for it.
func TestDefaultTestBody(t *testing.T) {
	if b := defaultTestBody("m", "openai_responses", false); !strings.Contains(b, `"input"`) {
		t.Errorf("responses body = %s", b)
	}
	if b := defaultTestBody("m", "openai_responses", true); !strings.Contains(b, `"stream":true`) {
		t.Errorf("responses stream body = %s", b)
	}
	if b := defaultTestBody("m", "anthropic", false); !strings.Contains(b, `"max_tokens"`) {
		t.Errorf("anthropic body = %s", b)
	}
	if b := defaultTestBody("m", "gemini", false); !strings.Contains(b, `"contents"`) {
		t.Errorf("gemini body = %s", b)
	}
	if b := defaultTestBody("m", "openai", false); !strings.Contains(b, `"messages"`) {
		t.Errorf("openai body = %s", b)
	}
}
