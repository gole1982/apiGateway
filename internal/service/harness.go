package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"gateway/internal/apiformat"
	"gateway/internal/config"
)

// ============ Harness（训练场）============
//
// 训练场从「手动发一条消息看返回」升级为一个最基本的 agent harness：
// 模型可以调用工具（列目录 / 读文件 / 写文件 / 运行命令），harness 执行工具、
// 把结果回填进上下文，再让模型继续，直到模型给出最终回答或步数用尽。
//
// 循环本身在服务端跑（工具要操作的是网关所在机器的文件系统），面板通过
// /api/harness/run 的 SSE 事件流实时看到每一步。

const (
	harnessDefaultMaxSteps = 8
	harnessHardMaxSteps    = 30
	harnessMaxToolOutput   = 64 * 1024
	harnessMaxFileBytes    = 512 * 1024
	harnessDefaultCmdSec   = 60
	harnessHardCmdSec      = 300
)

// harnessTools 是暴露给模型的工具定义（OpenAI chat/completions 的 tools 形状；
// 其它协议由 apiformat 转换）。
func harnessTools() []map[string]any {
	return []map[string]any{
		{
			"type": "function",
			"function": map[string]any{
				"name":        "list_dir",
				"description": "列出工作区内某个目录的文件和子目录。path 留空表示工作区根目录。",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path": map[string]any{"type": "string", "description": "相对工作区的目录路径，留空为根目录"},
					},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "read_file",
				"description": "读取工作区内一个文本文件的内容。可用 offset/limit 按行读取大文件。",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":   map[string]any{"type": "string", "description": "相对工作区的文件路径"},
						"offset": map[string]any{"type": "integer", "description": "起始行号（1 起），默认 1"},
						"limit":  map[string]any{"type": "integer", "description": "最多读取的行数，默认 400"},
					},
					"required": []any{"path"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "write_file",
				"description": "把内容写入工作区内的文件（覆盖写，父目录不存在会自动创建）。",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":    map[string]any{"type": "string", "description": "相对工作区的文件路径"},
						"content": map[string]any{"type": "string", "description": "要写入的完整内容"},
					},
					"required": []any{"path", "content"},
				},
			},
		},
		{
			"type": "function",
			"function": map[string]any{
				"name":        "run_command",
				"description": "在工作区目录下执行一条 shell 命令并返回输出（stdout+stderr）。Windows 走 PowerShell，其它系统走 /bin/sh。",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"command":     map[string]any{"type": "string", "description": "要执行的命令"},
						"timeout_sec": map[string]any{"type": "integer", "description": "超时秒数，默认 60，最大 300"},
					},
					"required": []any{"command"},
				},
			},
		},
	}
}

// harnessWorkspace 把工具的文件访问限制在一个根目录内。
type harnessWorkspace struct {
	root string
}

func newHarnessWorkspace(root string) (*harnessWorkspace, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		wd, err := os.Getwd()
		if err != nil {
			return nil, fmt.Errorf("无法确定默认工作区: %v", err)
		}
		root = wd
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("工作区路径无效: %v", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("工作区不存在: %s", abs)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("工作区不是目录: %s", abs)
	}
	return &harnessWorkspace{root: abs}, nil
}

// resolve 把模型给的相对路径解析成工作区内的绝对路径，越界直接拒绝。
func (w *harnessWorkspace) resolve(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "" {
		return w.root, nil
	}
	var abs string
	if filepath.IsAbs(p) {
		abs = filepath.Clean(p)
	} else {
		abs = filepath.Clean(filepath.Join(w.root, p))
	}
	rel, err := filepath.Rel(w.root, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("路径越界：只能访问工作区内的文件（%s）", p)
	}
	return abs, nil
}

// execute 执行一次工具调用，返回给模型看的结果文本。
func (w *harnessWorkspace) execute(ctx context.Context, name, argsJSON string, allowCommand bool) (string, error) {
	var args map[string]any
	if strings.TrimSpace(argsJSON) != "" {
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", fmt.Errorf("工具参数不是合法 JSON: %v", err)
		}
	}
	if args == nil {
		args = map[string]any{}
	}
	switch name {
	case "list_dir":
		return w.listDir(args)
	case "read_file":
		return w.readFile(args)
	case "write_file":
		return w.writeFile(args)
	case "run_command":
		if !allowCommand {
			return "", fmt.Errorf("本次运行未允许执行命令")
		}
		return w.runCommand(ctx, args)
	default:
		return "", fmt.Errorf("未知工具: %s", name)
	}
}

func argString(args map[string]any, key string) string {
	if v, ok := args[key].(string); ok {
		return v
	}
	return ""
}

func argInt(args map[string]any, key string, def int) int {
	switch v := args[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case string:
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err == nil {
			return n
		}
	}
	return def
}

func (w *harnessWorkspace) listDir(args map[string]any) (string, error) {
	dir, err := w.resolve(argString(args, "path"))
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("读取目录失败: %v", err)
	}
	if len(entries) == 0 {
		return "(空目录)", nil
	}
	var sb strings.Builder
	for _, e := range entries {
		if e.IsDir() {
			sb.WriteString(e.Name() + "/\n")
			continue
		}
		size := int64(0)
		if info, err := e.Info(); err == nil {
			size = info.Size()
		}
		sb.WriteString(fmt.Sprintf("%s  (%d bytes)\n", e.Name(), size))
	}
	return truncateHarnessOutput(sb.String()), nil
}

func (w *harnessWorkspace) readFile(args map[string]any) (string, error) {
	path, err := w.resolve(argString(args, "path"))
	if err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("文件不存在: %v", err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("这是一个目录，不是文件")
	}
	if info.Size() > harnessMaxFileBytes {
		return "", fmt.Errorf("文件过大（%d bytes），超过 %d 上限", info.Size(), harnessMaxFileBytes)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("读取失败: %v", err)
	}
	offset := argInt(args, "offset", 1)
	if offset < 1 {
		offset = 1
	}
	limit := argInt(args, "limit", 400)
	if limit <= 0 {
		limit = 400
	}
	lines := strings.Split(string(raw), "\n")
	if offset > len(lines) {
		return "(offset 超出文件行数)", nil
	}
	end := offset - 1 + limit
	if end > len(lines) {
		end = len(lines)
	}
	var sb strings.Builder
	for i := offset - 1; i < end; i++ {
		sb.WriteString(fmt.Sprintf("%d\t%s\n", i+1, lines[i]))
	}
	if end < len(lines) {
		sb.WriteString(fmt.Sprintf("...（共 %d 行，已显示到第 %d 行）\n", len(lines), end))
	}
	return truncateHarnessOutput(sb.String()), nil
}

func (w *harnessWorkspace) writeFile(args map[string]any) (string, error) {
	path, err := w.resolve(argString(args, "path"))
	if err != nil {
		return "", err
	}
	if path == w.root {
		return "", fmt.Errorf("路径不能是工作区根目录")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", fmt.Errorf("创建目录失败: %v", err)
	}
	content := argString(args, "content")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		return "", fmt.Errorf("写入失败: %v", err)
	}
	rel, _ := filepath.Rel(w.root, path)
	return fmt.Sprintf("已写入 %s（%d bytes）", rel, len(content)), nil
}

func (w *harnessWorkspace) runCommand(ctx context.Context, args map[string]any) (string, error) {
	command := strings.TrimSpace(argString(args, "command"))
	if command == "" {
		return "", fmt.Errorf("command 不能为空")
	}
	timeout := argInt(args, "timeout_sec", harnessDefaultCmdSec)
	if timeout <= 0 {
		timeout = harnessDefaultCmdSec
	}
	if timeout > harnessHardCmdSec {
		timeout = harnessHardCmdSec
	}
	runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Second)
	defer cancel()

	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.CommandContext(runCtx, "powershell", "-NoProfile", "-NonInteractive", "-Command", command)
	} else {
		cmd = exec.CommandContext(runCtx, "/bin/sh", "-c", command)
	}
	cmd.Dir = w.root
	out, err := cmd.CombinedOutput()
	text := truncateHarnessOutput(string(out))
	if runCtx.Err() == context.DeadlineExceeded {
		return text, fmt.Errorf("命令超时（%d 秒）", timeout)
	}
	if err != nil {
		if text == "" {
			return "", fmt.Errorf("命令失败: %v", err)
		}
		return text, fmt.Errorf("命令退出码非零: %v", err)
	}
	if text == "" {
		return "(无输出)", nil
	}
	return text, nil
}

func truncateHarnessOutput(s string) string {
	if len(s) <= harnessMaxToolOutput {
		return s
	}
	return s[:harnessMaxToolOutput] + fmt.Sprintf("\n...（输出已截断，原长 %d bytes）", len(s))
}

// harnessModel 是 harness 每一步调用模型的通道：直测上游（rapi）或走本地网关（lapi）。
type harnessModel struct {
	kind      string // "rapi" | "lapi"
	rapiID    int64
	keyID     int64
	lapiAlias string
	format    string
	client    *http.Client
}

// complete 把 canonical（OpenAI chat/completions）请求发出去，返回 canonical 响应。
func (m *harnessModel) complete(ctx context.Context, canonical []byte) ([]byte, int, error) {
	format := strings.TrimSpace(m.format)
	if format == "" {
		format = string(apiformat.FormatOpenAI)
	}
	if !apiformat.ValidFormat(format) {
		return nil, 400, fmt.Errorf("不支持的协议: %s", format)
	}

	var (
		url    string
		body   []byte
		header func(*http.Request)
		model  string
		err    error
	)

	if m.kind == "lapi" {
		alias := strings.TrimSpace(m.lapiAlias)
		if alias == "" {
			return nil, 400, fmt.Errorf("未选择接口")
		}
		cfg, cfgErr := config.Load()
		if cfgErr != nil {
			return nil, 500, fmt.Errorf("读取配置失败: %v", cfgErr)
		}
		port := cfg.ProxyPort
		if port <= 0 {
			port = 9999
		}
		body, err = apiformat.ConvertRequest(canonical, apiformat.FormatOpenAI, apiformat.APIFormat(format), alias)
		if err != nil {
			return nil, 400, err
		}
		ingress, pathErr := playgroundIngressPath(format, alias, string(body), false)
		if pathErr != nil {
			return nil, 400, pathErr
		}
		url = fmt.Sprintf("http://127.0.0.1:%d%s", port, ingress)
		model = alias
		clientKeys := cfg.ClientKeys
		header = func(req *http.Request) {
			req.Header.Set("Content-Type", "application/json")
			if len(clientKeys) > 0 {
				req.Header.Set("Authorization", "Bearer "+clientKeys[0])
			}
		}
	} else {
		target, status, tErr := resolveRAPITestTarget(m.rapiID, 0, m.keyID, "", format, "")
		if tErr != nil {
			return nil, status, tErr
		}
		model = target.rapi.Model
		body, err = apiformat.ConvertRequest(canonical, apiformat.FormatOpenAI, apiformat.APIFormat(target.format), model)
		if err != nil {
			return nil, 400, err
		}
		url = target.upstreamURL
		header = func(req *http.Request) { applyRAPITestAuth(req, target) }
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, 500, err
	}
	header(req)

	start := time.Now()
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, 502, fmt.Errorf("模型请求失败: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, fmt.Errorf("模型返回 %d: %s", resp.StatusCode, harnessSnippet(raw))
	}
	canonicalResp, err := apiformat.ConvertResponse(raw, apiformat.APIFormat(format), apiformat.FormatOpenAI, model)
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("解析模型响应失败: %v", err)
	}
	_ = start
	return canonicalResp, resp.StatusCode, nil
}

func harnessSnippet(raw []byte) string {
	s := strings.TrimSpace(string(raw))
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return s
}

// harnessAssistantMessage 是模型一步的产出。
type harnessAssistantMessage struct {
	Content   string
	Reasoning string
	ToolCalls []harnessToolCall
	Usage     map[string]any
	Finish    string
}

type harnessToolCall struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// parseHarnessAssistant 从 canonical chat/completions 响应里取出 assistant 消息。
func parseHarnessAssistant(canonical []byte) (*harnessAssistantMessage, error) {
	var resp struct {
		Choices []struct {
			Message struct {
				Content          any `json:"content"`
				ReasoningContent any `json:"reasoning_content"`
				Reasoning        any `json:"reasoning"`
				ToolCalls        []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments any    `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage map[string]any `json:"usage"`
	}
	if err := json.Unmarshal(canonical, &resp); err != nil {
		return nil, fmt.Errorf("响应不是合法 JSON: %v", err)
	}
	if len(resp.Choices) == 0 {
		return nil, fmt.Errorf("响应里没有 choices")
	}
	ch := resp.Choices[0]
	out := &harnessAssistantMessage{
		Content:   anyToText(ch.Message.Content),
		Reasoning: firstNonEmptyText(ch.Message.ReasoningContent, ch.Message.Reasoning),
		Usage:     resp.Usage,
		Finish:    ch.FinishReason,
	}
	for _, tc := range ch.Message.ToolCalls {
		args := ""
		switch v := tc.Function.Arguments.(type) {
		case string:
			args = v
		default:
			if b, err := json.Marshal(v); err == nil {
				args = string(b)
			}
		}
		out.ToolCalls = append(out.ToolCalls, harnessToolCall{
			ID:        tc.ID,
			Name:      tc.Function.Name,
			Arguments: args,
		})
	}
	return out, nil
}

func anyToText(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var parts []string
		for _, p := range t {
			if m, ok := p.(map[string]any); ok {
				if s, ok := m["text"].(string); ok && s != "" {
					parts = append(parts, s)
				}
			}
		}
		return strings.Join(parts, "\n")
	case nil:
		return ""
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func firstNonEmptyText(vs ...any) string {
	for _, v := range vs {
		if s := anyToText(v); s != "" {
			return s
		}
	}
	return ""
}

// harnessRunRequest 是 /api/harness/run 的请求体。
type harnessRunRequest struct {
	TargetKind   string   `json:"target_kind"` // "rapi" | "lapi"
	RAPIID       int64    `json:"rapi_id"`
	KeyID        int64    `json:"key_id"`
	LAPIAlais    string   `json:"lapi_alias"`
	Format       string   `json:"format"`
	System       string   `json:"system"`
	Task         string   `json:"task"`
	Workspace    string   `json:"workspace"`
	MaxSteps     int      `json:"max_steps"`
	Temperature  *float64 `json:"temperature"`
	MaxTokens    int      `json:"max_tokens"`
	AllowCommand bool     `json:"allow_command"`
}

// runHarness 跑完整个 agent 循环，通过 emit 把每一步推给面板。
func runHarness(ctx context.Context, req harnessRunRequest, emit func(event string, payload any)) {
	task := strings.TrimSpace(req.Task)
	if task == "" {
		emit("error", map[string]any{"error": "任务描述不能为空"})
		return
	}
	ws, err := newHarnessWorkspace(req.Workspace)
	if err != nil {
		emit("error", map[string]any{"error": err.Error()})
		return
	}
	maxSteps := req.MaxSteps
	if maxSteps <= 0 {
		maxSteps = harnessDefaultMaxSteps
	}
	if maxSteps > harnessHardMaxSteps {
		maxSteps = harnessHardMaxSteps
	}

	model := &harnessModel{
		kind:      req.TargetKind,
		rapiID:    req.RAPIID,
		keyID:     req.KeyID,
		lapiAlias: strings.TrimSpace(req.LAPIAlais),
		format:    req.Format,
		client:    &http.Client{Timeout: 10 * time.Minute},
	}

	messages := make([]map[string]any, 0, 8)
	if s := strings.TrimSpace(req.System); s != "" {
		messages = append(messages, map[string]any{"role": "system", "content": s})
	}
	messages = append(messages, map[string]any{"role": "user", "content": task})

	tools := harnessTools()
	emit("start", map[string]any{
		"workspace":  ws.root,
		"max_steps":  maxSteps,
		"tools":      toolNames(tools),
		"model_kind": model.kind,
	})

	for step := 0; step < maxSteps; step++ {
		if ctx.Err() != nil {
			emit("error", map[string]any{"error": "已取消"})
			return
		}

		body := map[string]any{
			"messages": messages,
			"tools":    tools,
			"stream":   false,
		}
		if req.Temperature != nil {
			body["temperature"] = *req.Temperature
		}
		if req.MaxTokens > 0 {
			body["max_tokens"] = req.MaxTokens
		}
		payload, _ := json.Marshal(body)

		started := time.Now()
		canonical, status, err := model.complete(ctx, payload)
		latency := time.Since(started).Milliseconds()
		if err != nil {
			emit("step", map[string]any{
				"index":      step,
				"status":     status,
				"latency_ms": latency,
				"error":      err.Error(),
			})
			emit("error", map[string]any{"error": err.Error()})
			return
		}

		assistant, err := parseHarnessAssistant(canonical)
		if err != nil {
			emit("error", map[string]any{"error": err.Error()})
			return
		}

		stepEvent := map[string]any{
			"index":      step,
			"status":     status,
			"latency_ms": latency,
			"text":       assistant.Content,
			"reasoning":  assistant.Reasoning,
			"finish":     assistant.Finish,
			"usage":      assistant.Usage,
			"tool_calls": assistant.ToolCalls,
		}
		emit("step", stepEvent)

		// 把 assistant 这一步写回上下文。
		assistantMsg := map[string]any{"role": "assistant"}
		if assistant.Content != "" {
			assistantMsg["content"] = assistant.Content
		} else {
			assistantMsg["content"] = nil
		}
		if len(assistant.ToolCalls) > 0 {
			tcs := make([]map[string]any, 0, len(assistant.ToolCalls))
			for _, tc := range assistant.ToolCalls {
				tcs = append(tcs, map[string]any{
					"id":   tc.ID,
					"type": "function",
					"function": map[string]any{
						"name":      tc.Name,
						"arguments": tc.Arguments,
					},
				})
			}
			assistantMsg["tool_calls"] = tcs
		}
		messages = append(messages, assistantMsg)

		if len(assistant.ToolCalls) == 0 {
			emit("done", map[string]any{"steps": step + 1, "finish": assistant.Finish})
			return
		}

		// 逐个执行工具并把结果回填。
		for _, tc := range assistant.ToolCalls {
			toolStart := time.Now()
			result, execErr := ws.execute(ctx, tc.Name, tc.Arguments, req.AllowCommand)
			toolEvent := map[string]any{
				"id":          tc.ID,
				"name":        tc.Name,
				"arguments":   tc.Arguments,
				"duration_ms": time.Since(toolStart).Milliseconds(),
			}
			if execErr != nil {
				toolEvent["error"] = execErr.Error()
				if result != "" {
					result = result + "\n" + execErr.Error()
				} else {
					result = "错误: " + execErr.Error()
				}
			}
			toolEvent["result"] = result
			emit("tool", toolEvent)

			messages = append(messages, map[string]any{
				"role":         "tool",
				"tool_call_id": tc.ID,
				"content":      result,
			})
		}
	}

	emit("done", map[string]any{"steps": maxSteps, "finish": "max_steps"})
}

func toolNames(tools []map[string]any) []string {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		if fn, ok := t["function"].(map[string]any); ok {
			if name, ok := fn["name"].(string); ok {
				out = append(out, name)
			}
		}
	}
	return out
}
