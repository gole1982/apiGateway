package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// harnessWorkspace 必须把路径钉在工作区内，越界一律拒绝。
func TestHarnessWorkspaceResolve(t *testing.T) {
	root := t.TempDir()
	ws, err := newHarnessWorkspace(root)
	if err != nil {
		t.Fatalf("newHarnessWorkspace: %v", err)
	}
	if got, err := ws.resolve(""); err != nil || got != root {
		t.Fatalf("empty path → (%q,%v), want root", got, err)
	}
	if got, err := ws.resolve("sub/a.txt"); err != nil || got != filepath.Join(root, "sub", "a.txt") {
		t.Fatalf("relative path → (%q,%v)", got, err)
	}
	outside := filepath.Join(filepath.Dir(root), "outside.txt")
	for _, bad := range []string{"../outside.txt", "sub/../../outside.txt", outside} {
		if _, err := ws.resolve(bad); err == nil {
			t.Errorf("resolve(%q) should fail", bad)
		}
	}
}

func TestHarnessToolsListReadWrite(t *testing.T) {
	root := t.TempDir()
	ws, _ := newHarnessWorkspace(root)
	ctx := context.Background()

	if _, err := ws.execute(ctx, "write_file", `{"path":"sub/hello.txt","content":"line1\nline2\nline3"}`, false); err != nil {
		t.Fatalf("write_file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "sub", "hello.txt")); err != nil {
		t.Fatalf("file not written: %v", err)
	}

	out, err := ws.execute(ctx, "list_dir", `{"path":"sub"}`, false)
	if err != nil || !strings.Contains(out, "hello.txt") {
		t.Fatalf("list_dir = (%q,%v)", out, err)
	}

	out, err = ws.execute(ctx, "read_file", `{"path":"sub/hello.txt","offset":2,"limit":2}`, false)
	if err != nil {
		t.Fatalf("read_file: %v", err)
	}
	if !strings.Contains(out, "2\tline2") || !strings.Contains(out, "3\tline3") {
		t.Fatalf("read_file output = %q", out)
	}

	// 越界写必须失败。
	if _, err := ws.execute(ctx, "write_file", `{"path":"../escape.txt","content":"x"}`, false); err == nil {
		t.Error("write_file outside workspace should fail")
	}
	// 未允许命令时 run_command 必须拒绝。
	if _, err := ws.execute(ctx, "run_command", `{"command":"echo hi"}`, false); err == nil {
		t.Error("run_command should be refused when allow_command=false")
	}
}

func TestHarnessRunCommand(t *testing.T) {
	root := t.TempDir()
	ws, _ := newHarnessWorkspace(root)
	out, err := ws.execute(context.Background(), "run_command", `{"command":"echo harness-ok"}`, true)
	if err != nil {
		t.Fatalf("run_command: %v (out=%q)", err, out)
	}
	if !strings.Contains(out, "harness-ok") {
		t.Fatalf("run_command output = %q", out)
	}
}

func TestParseHarnessAssistant(t *testing.T) {
	raw := `{"choices":[{"message":{"role":"assistant","content":"我来看看","reasoning_content":"想一想",
		"tool_calls":[{"id":"call_1","type":"function","function":{"name":"list_dir","arguments":"{\"path\":\".\"}"}}]},
		"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`
	msg, err := parseHarnessAssistant([]byte(raw))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if msg.Content != "我来看看" || msg.Reasoning != "想一想" || msg.Finish != "tool_calls" {
		t.Fatalf("msg = %+v", msg)
	}
	if len(msg.ToolCalls) != 1 || msg.ToolCalls[0].Name != "list_dir" || msg.ToolCalls[0].ID != "call_1" {
		t.Fatalf("tool_calls = %+v", msg.ToolCalls)
	}
	if msg.Usage["prompt_tokens"] != float64(10) {
		t.Fatalf("usage = %+v", msg.Usage)
	}
}

// 端到端：模型第一步要求调用 list_dir，第二步给出最终回答。
// 用自定义 RoundTripper 拦截模型请求，不碰网络。
func TestRunHarnessLoop(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "note.txt"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}

	calls := 0
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		var body map[string]any
		_ = json.NewDecoder(req.Body).Decode(&body)
		var content string
		if calls == 1 {
			content = `{"choices":[{"message":{"role":"assistant","content":"",
				"tool_calls":[{"id":"call_1","type":"function","function":{"name":"list_dir","arguments":"{\"path\":\".\"}"}}]},
				"finish_reason":"tool_calls"}]}`
		} else {
			// 第二步必须能看到工具结果。
			msgs, _ := body["messages"].([]any)
			sawTool := false
			for _, m := range msgs {
				if mm, ok := m.(map[string]any); ok && mm["role"] == "tool" {
					if s, _ := mm["content"].(string); strings.Contains(s, "note.txt") {
						sawTool = true
					}
				}
			}
			if !sawTool {
				t.Errorf("second model call did not carry the tool result")
			}
			content = `{"choices":[{"message":{"role":"assistant","content":"工作区里有 note.txt"},"finish_reason":"stop"}]}`
		}
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(content)),
		}, nil
	})

	// 通过 lapi 通道走，URL 由配置决定，transport 拦截即可。
	model := &harnessModel{kind: "lapi", lapiAlias: "test-alias", format: "openai",
		client: &http.Client{Transport: transport}}

	var events []string
	emit := func(event string, payload any) {
		events = append(events, event)
	}
	// 直接驱动循环体：复用 runHarness 但替换 model 的 client 不可行，
	// 这里用一个最小的等价循环验证 model.complete + 工具回填的衔接。
	ws, _ := newHarnessWorkspace(root)
	messages := []map[string]any{{"role": "user", "content": "看看工作区"}}
	tools := harnessTools()
	for step := 0; step < 4; step++ {
		payload, _ := json.Marshal(map[string]any{"messages": messages, "tools": tools})
		canonical, _, err := model.complete(context.Background(), payload)
		if err != nil {
			t.Fatalf("complete: %v", err)
		}
		assistant, err := parseHarnessAssistant(canonical)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		emit("step", nil)
		assistantMsg := map[string]any{"role": "assistant", "content": assistant.Content}
		if len(assistant.ToolCalls) > 0 {
			tcs := make([]map[string]any, 0, len(assistant.ToolCalls))
			for _, tc := range assistant.ToolCalls {
				tcs = append(tcs, map[string]any{"id": tc.ID, "type": "function",
					"function": map[string]any{"name": tc.Name, "arguments": tc.Arguments}})
			}
			assistantMsg["tool_calls"] = tcs
		}
		messages = append(messages, assistantMsg)
		if len(assistant.ToolCalls) == 0 {
			emit("done", nil)
			if assistant.Content != "工作区里有 note.txt" {
				t.Fatalf("final content = %q", assistant.Content)
			}
			break
		}
		for _, tc := range assistant.ToolCalls {
			result, execErr := ws.execute(context.Background(), tc.Name, tc.Arguments, false)
			if execErr != nil {
				t.Fatalf("tool %s: %v", tc.Name, execErr)
			}
			emit("tool", nil)
			messages = append(messages, map[string]any{"role": "tool", "tool_call_id": tc.ID, "content": result})
		}
	}
	if calls != 2 {
		t.Fatalf("model calls = %d, want 2", calls)
	}
	want := []string{"step", "tool", "step", "done"}
	if strings.Join(events, ",") != strings.Join(want, ",") {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// harnessRunRequest 空任务直接报错，不进入循环。
func TestRunHarnessEmptyTask(t *testing.T) {
	var errMsg string
	runHarness(context.Background(), harnessRunRequest{Task: "  "}, func(event string, payload any) {
		if event == "error" {
			if m, ok := payload.(map[string]any); ok {
				errMsg, _ = m["error"].(string)
			}
		}
	})
	if errMsg == "" {
		t.Fatal("empty task should emit error")
	}
}
