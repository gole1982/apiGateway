package apiformat

import (
	"encoding/json"
	"fmt"
	"time"
)

// OpenAI Responses API response conversion (non-streaming).
//
// Responses returns {"id","object":"response","status","output":[...],"usage":{...}}
// where output[] holds typed items: "message" (content[] of output_text),
// "reasoning" (summary[] of summary_text), and "function_call".
// We flatten that into the canonical chat/completions shape (choices[].message).

// responsesToOpenAIResponse converts a Responses response body to chat/completions.
func responsesToOpenAIResponse(body []byte, model string) ([]byte, error) {
	var src map[string]interface{}
	if err := json.Unmarshal(body, &src); err != nil {
		return nil, err
	}

	var text string
	var reasoning string
	var toolCalls []interface{}

	if output, ok := src["output"].([]interface{}); ok {
		for _, item := range output {
			obj, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			switch getString(obj, "type") {
			case "message":
				if parts, ok := obj["content"].([]interface{}); ok {
					for _, p := range parts {
						part, ok := p.(map[string]interface{})
						if !ok {
							continue
						}
						switch getString(part, "type") {
						case "output_text", "text":
							text += getString(part, "text")
						case "refusal":
							text += getString(part, "refusal")
						}
					}
				}
			case "reasoning":
				if summary, ok := obj["summary"].([]interface{}); ok {
					for _, s := range summary {
						sObj, ok := s.(map[string]interface{})
						if !ok {
							continue
						}
						reasoning += getString(sObj, "text")
					}
				}
			case "function_call":
				callID := getString(obj, "call_id")
				if callID == "" {
					callID = getString(obj, "id")
				}
				toolCalls = append(toolCalls, map[string]interface{}{
					"id":   callID,
					"type": "function",
					"function": map[string]interface{}{
						"name":      getString(obj, "name"),
						"arguments": getString(obj, "arguments"),
					},
				})
			}
		}
	}

	message := map[string]interface{}{"role": "assistant"}
	if text != "" {
		message["content"] = text
	} else {
		message["content"] = nil
	}
	if reasoning != "" {
		message["reasoning_content"] = reasoning
	}
	if len(toolCalls) > 0 {
		message["tool_calls"] = toolCalls
		if text == "" {
			message["content"] = nil
		}
	}

	finishReason := "stop"
	if status := getString(src, "status"); status == "incomplete" {
		finishReason = "length"
	}
	if len(toolCalls) > 0 {
		finishReason = "tool_calls"
	}

	usage := map[string]interface{}{}
	if u, ok := src["usage"].(map[string]interface{}); ok {
		if v, ok := u["input_tokens"]; ok {
			usage["prompt_tokens"] = v
		}
		if v, ok := u["output_tokens"]; ok {
			usage["completion_tokens"] = v
		}
		if v, ok := u["total_tokens"]; ok {
			usage["total_tokens"] = v
		}
		if d, ok := u["input_tokens_details"].(map[string]interface{}); ok {
			if v, ok := d["cached_tokens"]; ok {
				usage["prompt_tokens_details"] = map[string]interface{}{"cached_tokens": v}
			}
		}
	}

	id := getString(src, "id")
	if id == "" {
		id = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}

	dst := map[string]interface{}{
		"id":      id,
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []interface{}{
			map[string]interface{}{
				"index":         0,
				"message":       message,
				"finish_reason": finishReason,
			},
		},
		"usage": usage,
	}
	return json.Marshal(dst)
}

// openaiToResponsesResponse converts a canonical chat/completions response into
// the Responses object shape.
func openaiToResponsesResponse(body []byte, model string) ([]byte, error) {
	var src map[string]interface{}
	if err := json.Unmarshal(body, &src); err != nil {
		return nil, err
	}

	output := make([]interface{}, 0)
	status := "completed"

	if choices, ok := src["choices"].([]interface{}); ok && len(choices) > 0 {
		choice, _ := choices[0].(map[string]interface{})
		msg, _ := choice["message"].(map[string]interface{})

		if reasoning, ok := msg["reasoning_content"].(string); ok && reasoning != "" {
			output = append(output, map[string]interface{}{
				"type": "reasoning",
				"summary": []interface{}{
					map[string]interface{}{"type": "summary_text", "text": reasoning},
				},
			})
		}

		content := ""
		if s, ok := msg["content"].(string); ok {
			content = s
		}
		if content != "" {
			output = append(output, map[string]interface{}{
				"type":   "message",
				"role":   "assistant",
				"status": "completed",
				"content": []interface{}{
					map[string]interface{}{"type": "output_text", "text": content},
				},
			})
		}

		if tcs, ok := msg["tool_calls"].([]interface{}); ok {
			for _, tc := range tcs {
				call, ok := tc.(map[string]interface{})
				if !ok {
					continue
				}
				fn, _ := call["function"].(map[string]interface{})
				output = append(output, map[string]interface{}{
					"type":      "function_call",
					"call_id":   getString(call, "id"),
					"name":      getString(fn, "name"),
					"arguments": toJSONString(fn["arguments"]),
				})
			}
		}

		if getString(choice, "finish_reason") == "length" {
			status = "incomplete"
		}
	}

	usage := map[string]interface{}{}
	if u, ok := src["usage"].(map[string]interface{}); ok {
		if v, ok := u["prompt_tokens"]; ok {
			usage["input_tokens"] = v
		}
		if v, ok := u["completion_tokens"]; ok {
			usage["output_tokens"] = v
		}
		if v, ok := u["total_tokens"]; ok {
			usage["total_tokens"] = v
		}
		if d, ok := u["prompt_tokens_details"].(map[string]interface{}); ok {
			if v, ok := d["cached_tokens"]; ok {
				usage["input_tokens_details"] = map[string]interface{}{"cached_tokens": v}
			}
		}
	}

	id := getString(src, "id")
	if id == "" {
		id = fmt.Sprintf("resp_%d", time.Now().UnixNano())
	}

	dst := map[string]interface{}{
		"id":     id,
		"object": "response",
		"status": status,
		"model":  model,
		"output": output,
		"usage":  usage,
	}
	return json.Marshal(dst)
}
