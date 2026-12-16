package apiformat

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// OpenAI Responses API streaming conversion.
//
// Responses streams semantic events, not chat chunks:
//   response.created / response.in_progress
//   response.output_item.added            (message | reasoning | function_call)
//   response.output_text.delta            {delta:"..."}
//   response.reasoning_summary_text.delta {delta:"..."}
//   response.function_call_arguments.delta{delta:"..."}
//   response.completed                    {response:{usage:{...}}}
//   response.failed / error
//
// There is NO "[DONE]" sentinel: the stream ends after response.completed.
// We translate to/from the canonical chat.completion.chunk shape.

// responsesEventToOpenAIChunk converts one Responses SSE event payload into a
// canonical OpenAI chunk (or "" when the event carries no client-visible delta).
// Returns "[DONE]" on terminal events so the caller emits the sentinel.
func (sc *StreamConverter) responsesEventToOpenAIChunk(data string) (string, error) {
	var ev map[string]interface{}
	if err := json.Unmarshal([]byte(data), &ev); err != nil {
		return "", err
	}

	evType := getString(ev, "type")
	chunk := map[string]interface{}{
		"id":      fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano()),
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   sc.model,
	}

	switch evType {
	case "response.output_text.delta":
		delta := map[string]interface{}{"content": getString(ev, "delta")}
		if !sc.responsesRoleSent {
			delta["role"] = "assistant"
			sc.responsesRoleSent = true
		}
		chunk["choices"] = []interface{}{
			map[string]interface{}{"index": 0, "delta": delta, "finish_reason": nil},
		}

	case "response.reasoning_summary_text.delta":
		delta := map[string]interface{}{"reasoning_content": getString(ev, "delta")}
		if !sc.responsesRoleSent {
			delta["role"] = "assistant"
			sc.responsesRoleSent = true
		}
		chunk["choices"] = []interface{}{
			map[string]interface{}{"index": 0, "delta": delta, "finish_reason": nil},
		}

	case "response.output_item.added":
		// A function_call item opens a tool call: emit its id + name once.
		item, _ := ev["item"].(map[string]interface{})
		if getString(item, "type") != "function_call" {
			return "", nil
		}
		callID := getString(item, "call_id")
		if callID == "" {
			callID = getString(item, "id")
		}
		idx := sc.responsesToolIndex
		sc.responsesToolIndex++
		sc.responsesToolCallIDs[callID] = idx
		delta := map[string]interface{}{
			"tool_calls": []interface{}{
				map[string]interface{}{
					"index": idx,
					"id":    callID,
					"type":  "function",
					"function": map[string]interface{}{
						"name":      getString(item, "name"),
						"arguments": "",
					},
				},
			},
		}
		if !sc.responsesRoleSent {
			delta["role"] = "assistant"
			sc.responsesRoleSent = true
		}
		chunk["choices"] = []interface{}{
			map[string]interface{}{"index": 0, "delta": delta, "finish_reason": nil},
		}

	case "response.function_call_arguments.delta":
		callID := getString(ev, "call_id")
		idx, ok := sc.responsesToolCallIDs[callID]
		if !ok {
			idx = 0
		}
		chunk["choices"] = []interface{}{
			map[string]interface{}{
				"index": 0,
				"delta": map[string]interface{}{
					"tool_calls": []interface{}{
						map[string]interface{}{
							"index":    idx,
							"function": map[string]interface{}{"arguments": getString(ev, "delta")},
						},
					},
				},
				"finish_reason": nil,
			},
		}

	case "response.completed":
		finish := "stop"
		if resp, ok := ev["response"].(map[string]interface{}); ok {
			if getString(resp, "status") == "incomplete" {
				finish = "length"
			}
			if u, ok := resp["usage"].(map[string]interface{}); ok {
				usage := map[string]interface{}{}
				if v, ok := u["input_tokens"]; ok {
					usage["prompt_tokens"] = v
				}
				if v, ok := u["output_tokens"]; ok {
					usage["completion_tokens"] = v
				}
				if v, ok := u["total_tokens"]; ok {
					usage["total_tokens"] = v
				}
				if len(usage) > 0 {
					chunk["usage"] = usage
				}
			}
		}
		if sc.responsesToolIndex > 0 {
			finish = "tool_calls"
		}
		chunk["choices"] = []interface{}{
			map[string]interface{}{"index": 0, "delta": map[string]interface{}{}, "finish_reason": finish},
		}

	case "response.failed", "error":
		msg := "upstream response failed"
		if e, ok := ev["error"].(map[string]interface{}); ok {
			if m := getString(e, "message"); m != "" {
				msg = m
			}
		}
		if r, ok := ev["response"].(map[string]interface{}); ok {
			if e, ok := r["error"].(map[string]interface{}); ok {
				if m := getString(e, "message"); m != "" {
					msg = m
				}
			}
		}
		chunk["error"] = map[string]interface{}{"message": msg, "type": "upstream_error"}
		chunk["choices"] = []interface{}{}

	default:
		return "", nil
	}

	out, err := json.Marshal(chunk)
	if err != nil {
		return "", err
	}
	if evType == "response.completed" || evType == "response.failed" || evType == "error" {
		return string(out) + "\x00[DONE]", nil
	}
	return string(out), nil
}

// openaiChunkToResponses converts one canonical OpenAI SSE chunk into one or
// more Responses SSE events (NUL-joined so processEventBlock emits each frame).
func (sc *StreamConverter) openaiChunkToResponses(data string) (string, error) {
	var chunk map[string]interface{}
	if err := json.Unmarshal([]byte(data), &chunk); err != nil {
		return "", err
	}

	var parts []string
	emit := func(evType string, payload map[string]interface{}) {
		payload["type"] = evType
		parts = append(parts, toJSON(payload))
	}

	if !sc.responsesCreated {
		sc.responsesCreated = true
		emit("response.created", map[string]interface{}{
			"response": map[string]interface{}{
				"id":     fmt.Sprintf("resp_%d", time.Now().UnixNano()),
				"object": "response",
				"status": "in_progress",
				"model":  sc.model,
			},
		})
	}

	choices, _ := chunk["choices"].([]interface{})
	if len(choices) > 0 {
		choice, _ := choices[0].(map[string]interface{})
		delta, _ := choice["delta"].(map[string]interface{})

		if reasoning, ok := delta["reasoning_content"].(string); ok && reasoning != "" {
			emit("response.reasoning_summary_text.delta", map[string]interface{}{"delta": reasoning})
		}
		if content, ok := delta["content"].(string); ok && content != "" {
			emit("response.output_text.delta", map[string]interface{}{"delta": content})
		}

		if tcs, ok := delta["tool_calls"].([]interface{}); ok {
			for _, tc := range tcs {
				call, ok := tc.(map[string]interface{})
				if !ok {
					continue
				}
				idx := 0
				if f, ok := call["index"].(float64); ok {
					idx = int(f)
				}
				fn, _ := call["function"].(map[string]interface{})
				if name := getString(fn, "name"); name != "" {
					callID := getString(call, "id")
					if callID == "" {
						callID = fmt.Sprintf("call_%d", idx)
					}
					sc.responsesOutCallIDs[idx] = callID
					emit("response.output_item.added", map[string]interface{}{
						"output_index": idx,
						"item": map[string]interface{}{
							"type":      "function_call",
							"call_id":   callID,
							"name":      name,
							"arguments": "",
						},
					})
				}
				if args, ok := fn["arguments"].(string); ok && args != "" {
					callID := sc.responsesOutCallIDs[idx]
					if callID == "" {
						callID = fmt.Sprintf("call_%d", idx)
						sc.responsesOutCallIDs[idx] = callID
					}
					emit("response.function_call_arguments.delta", map[string]interface{}{
						"call_id": callID,
						"delta":   args,
					})
				}
			}
		}

		if finish := getString(choice, "finish_reason"); finish != "" {
			status := "completed"
			if finish == "length" {
				status = "incomplete"
			}
			usage := map[string]interface{}{}
			if u, ok := chunk["usage"].(map[string]interface{}); ok {
				if v, ok := u["prompt_tokens"]; ok {
					usage["input_tokens"] = v
				}
				if v, ok := u["completion_tokens"]; ok {
					usage["output_tokens"] = v
				}
				if v, ok := u["total_tokens"]; ok {
					usage["total_tokens"] = v
				}
			}
			emit("response.completed", map[string]interface{}{
				"response": map[string]interface{}{
					"id":     fmt.Sprintf("resp_%d", time.Now().UnixNano()),
					"object": "response",
					"status": status,
					"model":  sc.model,
					"usage":  usage,
				},
			})
		}
	} else if u, ok := chunk["usage"].(map[string]interface{}); ok && len(u) > 0 {
		// stream_options.include_usage: trailing usage-only chunk.
		usage := map[string]interface{}{}
		if v, ok := u["prompt_tokens"]; ok {
			usage["input_tokens"] = v
		}
		if v, ok := u["completion_tokens"]; ok {
			usage["output_tokens"] = v
		}
		if v, ok := u["total_tokens"]; ok {
			usage["total_tokens"] = v
		}
		emit("response.completed", map[string]interface{}{
			"response": map[string]interface{}{
				"id":     fmt.Sprintf("resp_%d", time.Now().UnixNano()),
				"object": "response",
				"status": "completed",
				"model":  sc.model,
				"usage":  usage,
			},
		})
	}

	if len(parts) == 0 {
		return "", nil
	}
	return strings.Join(parts, "\x00"), nil
}
