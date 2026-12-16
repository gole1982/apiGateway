package apiformat

import (
	"encoding/json"
	"strings"
	"testing"
)

// Responses → canonical chat request: instructions → system, input → messages.
func TestResponsesRequestToCanonical(t *testing.T) {
	body := []byte(`{
		"model":"gpt-5",
		"instructions":"be brief",
		"input":[
			{"role":"user","content":[{"type":"input_text","text":"hello"}]},
			{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{\"q\":1}"},
			{"type":"function_call_output","call_id":"c1","output":"ok"}
		],
		"max_output_tokens":128,
		"stream":true
	}`)
	out, err := ConvertRequest(body, FormatOpenAIResponses, FormatOpenAI, "m")
	if err != nil {
		t.Fatalf("convert: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["model"] != "m" {
		t.Errorf("model = %v, want m", got["model"])
	}
	if got["max_tokens"] != float64(128) {
		t.Errorf("max_tokens = %v, want 128", got["max_tokens"])
	}
	msgs, _ := got["messages"].([]interface{})
	if len(msgs) != 4 {
		t.Fatalf("messages len = %d, want 4: %v", len(msgs), msgs)
	}
	first, _ := msgs[0].(map[string]interface{})
	if first["role"] != "system" || first["content"] != "be brief" {
		t.Errorf("first message = %v", first)
	}
	second, _ := msgs[1].(map[string]interface{})
	if second["role"] != "user" || second["content"] != "hello" {
		t.Errorf("second message = %v", second)
	}
	third, _ := msgs[2].(map[string]interface{})
	if third["role"] != "assistant" {
		t.Errorf("third message role = %v, want assistant", third["role"])
	}
	fourth, _ := msgs[3].(map[string]interface{})
	if fourth["role"] != "tool" || fourth["tool_call_id"] != "c1" {
		t.Errorf("fourth message = %v", fourth)
	}
}

// canonical chat request → Responses: system → instructions, messages → input.
func TestCanonicalRequestToResponses(t *testing.T) {
	body := []byte(`{
		"model":"x",
		"messages":[
			{"role":"system","content":"sys"},
			{"role":"user","content":"hi"},
			{"role":"assistant","content":"yo"}
		],
		"max_tokens":64,
		"tools":[{"type":"function","function":{"name":"f","description":"d","parameters":{"type":"object"}}}]
	}`)
	out, err := ConvertRequest(body, FormatOpenAI, FormatOpenAIResponses, "gpt-5")
	if err != nil {
		t.Fatalf("convert: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["model"] != "gpt-5" {
		t.Errorf("model = %v", got["model"])
	}
	if got["instructions"] != "sys" {
		t.Errorf("instructions = %v", got["instructions"])
	}
	if got["max_output_tokens"] != float64(64) {
		t.Errorf("max_output_tokens = %v", got["max_output_tokens"])
	}
	if _, hasMessages := got["messages"]; hasMessages {
		t.Error("Responses body must not carry messages")
	}
	input, _ := got["input"].([]interface{})
	if len(input) != 2 {
		t.Fatalf("input len = %d, want 2", len(input))
	}
	tools, _ := got["tools"].([]interface{})
	if len(tools) != 1 {
		t.Fatalf("tools len = %d, want 1", len(tools))
	}
	tool, _ := tools[0].(map[string]interface{})
	if tool["name"] != "f" {
		t.Errorf("Responses tool should be flat with name, got %v", tool)
	}
}

// Responses non-streaming response → canonical choices[].message.
func TestResponsesResponseToCanonical(t *testing.T) {
	body := []byte(`{
		"id":"resp_1","object":"response","status":"completed",
		"output":[
			{"type":"reasoning","summary":[{"type":"summary_text","text":"thinking"}]},
			{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}
		],
		"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15}
	}`)
	out, err := ConvertResponse(body, FormatOpenAIResponses, FormatOpenAI, "alias")
	if err != nil {
		t.Fatalf("convert: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	choices, _ := got["choices"].([]interface{})
	if len(choices) != 1 {
		t.Fatalf("choices len = %d", len(choices))
	}
	choice, _ := choices[0].(map[string]interface{})
	msg, _ := choice["message"].(map[string]interface{})
	if msg["content"] != "answer" {
		t.Errorf("content = %v, want answer", msg["content"])
	}
	if msg["reasoning_content"] != "thinking" {
		t.Errorf("reasoning_content = %v, want thinking", msg["reasoning_content"])
	}
	usage, _ := got["usage"].(map[string]interface{})
	if usage["prompt_tokens"] != float64(10) || usage["completion_tokens"] != float64(5) {
		t.Errorf("usage = %v", usage)
	}
}

// canonical response → Responses output[] shape.
func TestCanonicalResponseToResponses(t *testing.T) {
	body := []byte(`{
		"id":"chatcmpl-1","object":"chat.completion","model":"x",
		"choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}
	}`)
	out, err := ConvertResponse(body, FormatOpenAI, FormatOpenAIResponses, "gpt-5")
	if err != nil {
		t.Fatalf("convert: %v", err)
	}
	var got map[string]interface{}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["object"] != "response" {
		t.Errorf("object = %v, want response", got["object"])
	}
	output, _ := got["output"].([]interface{})
	if len(output) != 1 {
		t.Fatalf("output len = %d, want 1", len(output))
	}
	item, _ := output[0].(map[string]interface{})
	if item["type"] != "message" {
		t.Errorf("output item type = %v", item["type"])
	}
	usage, _ := got["usage"].(map[string]interface{})
	if usage["input_tokens"] != float64(3) || usage["output_tokens"] != float64(2) {
		t.Errorf("usage = %v", usage)
	}
}

// Responses SSE events → canonical OpenAI chunks, ending with [DONE].
func TestResponsesStreamToOpenAI(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"type":"response.created","response":{"id":"r1"}}`,
		``,
		`data: {"type":"response.output_text.delta","delta":"Hel"}`,
		``,
		`data: {"type":"response.output_text.delta","delta":"lo"}`,
		``,
		`data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":4,"output_tokens":2}}}`,
		``,
	}, "\n")
	var out strings.Builder
	sc := NewStreamConverter(strings.NewReader(stream), &out, FormatOpenAIResponses, FormatOpenAI, "alias")
	if err := sc.Run(); err != nil {
		t.Fatalf("run: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, `"content":"Hel"`) || !strings.Contains(got, `"content":"lo"`) {
		t.Errorf("deltas missing: %s", got)
	}
	if !strings.Contains(got, `"finish_reason":"stop"`) {
		t.Errorf("finish_reason missing: %s", got)
	}
	if !strings.Contains(got, "data: [DONE]") {
		t.Errorf("[DONE] missing: %s", got)
	}
}

// canonical OpenAI SSE chunks → Responses semantic events (no [DONE]).
func TestOpenAIStreamToResponses(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}]}`,
		``,
		`data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")
	var out strings.Builder
	sc := NewStreamConverter(strings.NewReader(stream), &out, FormatOpenAI, FormatOpenAIResponses, "gpt-5")
	if err := sc.Run(); err != nil {
		t.Fatalf("run: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, `"type":"response.created"`) {
		t.Errorf("response.created missing: %s", got)
	}
	if !strings.Contains(got, `"type":"response.output_text.delta"`) || !strings.Contains(got, `"delta":"Hi"`) {
		t.Errorf("output_text.delta missing: %s", got)
	}
	if !strings.Contains(got, `"type":"response.completed"`) {
		t.Errorf("response.completed missing: %s", got)
	}
	if strings.Contains(got, "data: [DONE]") {
		t.Errorf("Responses stream must not carry [DONE]: %s", got)
	}
}

// Responses URL construction and path detection.
func TestResponsesURLAndPath(t *testing.T) {
	if got := BuildURL("https://api.example.com/v1", "gpt-5", FormatOpenAIResponses); got != "https://api.example.com/v1/responses" {
		t.Errorf("BuildURL = %q", got)
	}
	if got := DetectFormatFromPath("/v1/responses"); got != FormatOpenAIResponses {
		t.Errorf("DetectFormatFromPath(/v1/responses) = %q", got)
	}
	if got := DetectFormatFromPath("/v1/chat/completions"); got != FormatOpenAI {
		t.Errorf("DetectFormatFromPath(chat) = %q", got)
	}
}

// NormalizeFormatsJSON: dedupe, order, reject unknown.
func TestNormalizeFormatsJSON(t *testing.T) {
	got, err := NormalizeFormatsJSON(`["openai_responses","openai","openai"]`)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != `["openai","openai_responses"]` {
		t.Errorf("normalized = %q", got)
	}
	if _, err := NormalizeFormatsJSON(`["bogus"]`); err == nil {
		t.Error("unknown format should error")
	}
	if got, _ := NormalizeFormatsJSON(""); got != `["openai"]` {
		t.Errorf("empty = %q, want [\"openai\"]", got)
	}
}
