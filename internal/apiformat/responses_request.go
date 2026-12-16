package apiformat

import (
	"encoding/json"
	"fmt"
	"strings"
)

// OpenAI Responses API (/v1/responses) request/response conversion.
//
// The Responses protocol differs from chat/completions in three structural ways:
//   - system prompt is a top-level "instructions" string, not a messages entry
//   - conversation is "input": either a plain string or an array of items
//     (role items with content parts, plus function_call / function_call_output)
//   - the response is an object with "output" items (message, reasoning,
//     function_call) instead of choices[].message
//
// We treat chat/completions (FormatOpenAI) as the canonical internal format, so
// Responses is converted to/from it exactly like Anthropic and Gemini are.

// responsesInputToMessages converts a Responses "input" value (string or array
// of items) into canonical OpenAI chat messages.
func responsesInputToMessages(input interface{}) []interface{} {
	messages := make([]interface{}, 0)
	switch v := input.(type) {
	case string:
		if v != "" {
			messages = append(messages, map[string]interface{}{
				"role":    "user",
				"content": v,
			})
		}
	case []interface{}:
		for _, item := range v {
			obj, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			itemType := getString(obj, "type")
			switch itemType {
			case "function_call":
				// A prior assistant tool call. Emit as an assistant message with
				// tool_calls so the canonical form matches chat/completions.
				callID := getString(obj, "call_id")
				if callID == "" {
					callID = getString(obj, "id")
				}
				messages = append(messages, map[string]interface{}{
					"role":    "assistant",
					"content": nil,
					"tool_calls": []interface{}{
						map[string]interface{}{
							"id":   callID,
							"type": "function",
							"function": map[string]interface{}{
								"name":      getString(obj, "name"),
								"arguments": getString(obj, "arguments"),
							},
						},
					},
				})
			case "function_call_output":
				messages = append(messages, map[string]interface{}{
					"role":         "tool",
					"tool_call_id": getString(obj, "call_id"),
					"content":      responsesOutputToText(obj["output"]),
				})
			default:
				// Role item (message): {role, content} where content may be a
				// string or an array of input_text / input_image parts.
				role := getString(obj, "role")
				if role == "" {
					continue
				}
				content := obj["content"]
				if s, ok := content.(string); ok {
					messages = append(messages, map[string]interface{}{
						"role":    role,
						"content": s,
					})
					continue
				}
				if parts, ok := content.([]interface{}); ok {
					texts := make([]string, 0, len(parts))
					for _, p := range parts {
						part, ok := p.(map[string]interface{})
						if !ok {
							continue
						}
						switch getString(part, "type") {
						case "input_text", "output_text", "text":
							if t := getString(part, "text"); t != "" {
								texts = append(texts, t)
							}
						}
					}
					messages = append(messages, map[string]interface{}{
						"role":    role,
						"content": strings.Join(texts, "\n"),
					})
				}
			}
		}
	}
	return messages
}

// responsesOutputToText flattens a Responses output value (string or array of
// content parts) into plain text.
func responsesOutputToText(v interface{}) string {
	switch t := v.(type) {
	case string:
		return t
	case []interface{}:
		var sb strings.Builder
		for _, p := range t {
			part, ok := p.(map[string]interface{})
			if !ok {
				continue
			}
			if s := getString(part, "text"); s != "" {
				sb.WriteString(s)
			}
		}
		return sb.String()
	}
	if v == nil {
		return ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// openaiResponsesToOpenAIRequest converts a Responses request body into the
// canonical chat/completions body.
func openaiResponsesToOpenAIRequest(body []byte) ([]byte, error) {
	var src map[string]interface{}
	if err := json.Unmarshal(body, &src); err != nil {
		return nil, err
	}

	dst := map[string]interface{}{
		"model": getString(src, "model"),
	}

	messages := make([]interface{}, 0)
	if instructions := getString(src, "instructions"); instructions != "" {
		messages = append(messages, map[string]interface{}{
			"role":    "system",
			"content": instructions,
		})
	}
	messages = append(messages, responsesInputToMessages(src["input"])...)
	dst["messages"] = messages

	copyIfPresent(src, dst, "stream")
	copyIfPresent(src, dst, "temperature")
	copyIfPresent(src, dst, "top_p")
	if v, ok := src["max_output_tokens"]; ok {
		dst["max_tokens"] = v
	}

	// tools: Responses uses a flat {type:"function", name, description,
	// parameters} shape; chat/completions nests them under "function".
	if tools, ok := src["tools"].([]interface{}); ok {
		openaiTools := make([]interface{}, 0, len(tools))
		for _, t := range tools {
			tool, ok := t.(map[string]interface{})
			if !ok {
				continue
			}
			if getString(tool, "type") != "function" {
				continue
			}
			// Already nested (some relays accept chat shape) → pass through.
			if fn, ok := tool["function"].(map[string]interface{}); ok {
				openaiTools = append(openaiTools, map[string]interface{}{
					"type":     "function",
					"function": fn,
				})
				continue
			}
			openaiTools = append(openaiTools, map[string]interface{}{
				"type": "function",
				"function": map[string]interface{}{
					"name":        getString(tool, "name"),
					"description": getString(tool, "description"),
					"parameters":  tool["parameters"],
				},
			})
		}
		if len(openaiTools) > 0 {
			dst["tools"] = openaiTools
		}
	}

	// tool_choice: Responses accepts "auto"/"none"/"required" or
	// {type:"function", name}. Chat wants {type:"function", function:{name}}.
	if tc, ok := src["tool_choice"]; ok {
		if m, ok := tc.(map[string]interface{}); ok {
			if name := getString(m, "name"); name != "" {
				dst["tool_choice"] = map[string]interface{}{
					"type":     "function",
					"function": map[string]interface{}{"name": name},
				}
			} else {
				dst["tool_choice"] = tc
			}
		} else {
			dst["tool_choice"] = tc
		}
	}

	return json.Marshal(dst)
}

// openaiToResponsesRequest converts a canonical chat/completions body into a
// Responses request body.
func openaiToResponsesRequest(body []byte, model string) ([]byte, error) {
	var src map[string]interface{}
	if err := json.Unmarshal(body, &src); err != nil {
		return nil, err
	}

	// An empty model means "keep whatever the body already carries" — the
	// playground's direct-test path converts a body whose model it already set.
	if model == "" {
		model = getString(src, "model")
	}
	dst := map[string]interface{}{
		"model": model,
	}

	// instructions ← system message; remaining messages become input items.
	var instructions []string
	input := make([]interface{}, 0)
	if msgs, ok := src["messages"].([]interface{}); ok {
		for _, m := range msgs {
			msg, ok := m.(map[string]interface{})
			if !ok {
				continue
			}
			role := getString(msg, "role")
			switch role {
			case "system":
				if s, ok := msg["content"].(string); ok && s != "" {
					instructions = append(instructions, s)
				}
			case "tool":
				input = append(input, map[string]interface{}{
					"type":    "function_call_output",
					"call_id": getString(msg, "tool_call_id"),
					"output":  msg["content"],
				})
			default:
				// Assistant tool_calls → function_call items.
				if tcs, ok := msg["tool_calls"].([]interface{}); ok && len(tcs) > 0 {
					for _, tc := range tcs {
						call, ok := tc.(map[string]interface{})
						if !ok {
							continue
						}
						fn, _ := call["function"].(map[string]interface{})
						input = append(input, map[string]interface{}{
							"type":      "function_call",
							"call_id":   getString(call, "id"),
							"name":      getString(fn, "name"),
							"arguments": toJSONString(fn["arguments"]),
						})
					}
				}
				text := ""
				if s, ok := msg["content"].(string); ok {
					text = s
				} else if arr, ok := msg["content"].([]interface{}); ok {
					parts := make([]string, 0, len(arr))
					for _, p := range arr {
						if part, ok := p.(map[string]interface{}); ok {
							if t := getString(part, "text"); t != "" {
								parts = append(parts, t)
							}
						}
					}
					text = strings.Join(parts, "\n")
				}
				if text == "" && role == "assistant" {
					continue
				}
				input = append(input, map[string]interface{}{
					"role":    role,
					"content": text,
				})
			}
		}
	}
	if len(instructions) > 0 {
		dst["instructions"] = strings.Join(instructions, "\n")
	}
	dst["input"] = input

	copyIfPresent(src, dst, "stream")
	copyIfPresent(src, dst, "temperature")
	copyIfPresent(src, dst, "top_p")
	if v, ok := src["max_tokens"]; ok {
		dst["max_output_tokens"] = v
	}

	// tools: chat nests under "function"; Responses is flat.
	if tools, ok := src["tools"].([]interface{}); ok {
		flat := make([]interface{}, 0, len(tools))
		for _, t := range tools {
			tool, ok := t.(map[string]interface{})
			if !ok {
				continue
			}
			fn, _ := tool["function"].(map[string]interface{})
			if fn == nil {
				continue
			}
			flat = append(flat, map[string]interface{}{
				"type":        "function",
				"name":        getString(fn, "name"),
				"description": getString(fn, "description"),
				"parameters":  fn["parameters"],
			})
		}
		if len(flat) > 0 {
			dst["tools"] = flat
		}
	}

	// tool_choice: chat {type:"function", function:{name}} → Responses
	// {type:"function", name}.
	if tc, ok := src["tool_choice"]; ok {
		if m, ok := tc.(map[string]interface{}); ok {
			if fn, ok := m["function"].(map[string]interface{}); ok {
				dst["tool_choice"] = map[string]interface{}{
					"type": "function",
					"name": getString(fn, "name"),
				}
			} else {
				dst["tool_choice"] = tc
			}
		} else {
			dst["tool_choice"] = tc
		}
	}

	return json.Marshal(dst)
}

// buildResponsesProbeBody builds a minimal Responses request for format probing.
func buildResponsesProbeBody(model string) ([]byte, error) {
	return json.Marshal(map[string]interface{}{
		"model":             model,
		"input":             "hi",
		"max_output_tokens": 5,
	})
}

// responsesModelFromURL is unused for now but kept as a doc anchor: Responses
// carries the model in the body, never the path (unlike Gemini).

var _ = fmt.Sprintf
