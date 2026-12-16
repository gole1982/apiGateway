package apiformat

import (
	"encoding/json"
	"fmt"
	"strings"
)

// APIFormat represents a supported API protocol format.
type APIFormat string

const (
	FormatOpenAI    APIFormat = "openai"
	FormatAnthropic APIFormat = "anthropic"
	FormatGemini    APIFormat = "gemini"
	// FormatOpenAIResponses is OpenAI's Responses API (/v1/responses). It is a
	// distinct wire protocol from chat/completions: the request carries
	// instructions/input instead of messages, and the response is an object
	// with output[] items rather than choices[]. Both are "openai" family for
	// auth (Bearer), but they are NOT interchangeable on the wire, so this is
	// its own format rather than a flag on FormatOpenAI.
	FormatOpenAIResponses APIFormat = "openai_responses"
)

// AllFormats returns all supported API formats.
func AllFormats() []APIFormat {
	return []APIFormat{FormatOpenAI, FormatAnthropic, FormatGemini, FormatOpenAIResponses}
}

// ValidFormat checks if the given format string is a known API format.
func ValidFormat(f string) bool {
	switch APIFormat(f) {
	case FormatOpenAI, FormatAnthropic, FormatGemini, FormatOpenAIResponses:
		return true
	}
	return false
}

// ParseFormats parses a JSON array string like ["openai","anthropic"] into a slice.
// Returns ["openai"] if the input is empty or invalid.
func ParseFormats(jsonStr string) []APIFormat {
	if jsonStr == "" {
		return []APIFormat{FormatOpenAI}
	}
	var formats []APIFormat
	if err := json.Unmarshal([]byte(jsonStr), &formats); err != nil {
		return []APIFormat{FormatOpenAI}
	}
	if len(formats) == 0 {
		return []APIFormat{FormatOpenAI}
	}
	return formats
}

// FormatsToJSON serialises a slice of APIFormat into a JSON array string.
func FormatsToJSON(formats []APIFormat) string {
	if len(formats) == 0 {
		return `["openai"]`
	}
	b, err := json.Marshal(formats)
	if err != nil {
		return `["openai"]`
	}
	return string(b)
}

// SupportsFormat checks if the format list contains the given format.
func SupportsFormat(formats []APIFormat, f APIFormat) bool {
	for _, v := range formats {
		if v == f {
			return true
		}
	}
	return false
}

// NormalizeFormatsJSON validates a JSON array of format names and returns a
// canonical JSON array (deduped, in AllFormats order). An empty input yields
// ["openai"]. Unknown format names are an error so a typo cannot silently
// disable a platform's routing.
func NormalizeFormatsJSON(jsonStr string) (string, error) {
	s := strings.TrimSpace(jsonStr)
	if s == "" || s == "[]" {
		return `["openai"]`, nil
	}
	var raw []string
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return "", fmt.Errorf("supported_formats 必须是 JSON 数组，如 [\"openai\",\"openai_responses\"]")
	}
	seen := make(map[APIFormat]bool, len(raw))
	for _, f := range raw {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if !ValidFormat(f) {
			return "", fmt.Errorf("不支持的协议: %s", f)
		}
		seen[APIFormat(f)] = true
	}
	out := make([]APIFormat, 0, len(seen))
	for _, f := range AllFormats() {
		if seen[f] {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return `["openai"]`, nil
	}
	return FormatsToJSON(out), nil
}
