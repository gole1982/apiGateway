package main

import (
	"fmt"
	"strings"

	"gateway/internal/apiformat"
)

func getInt(data map[string]interface{}, key string) int {
	if val, ok := data[key]; ok {
		switch v := val.(type) {
		case int:
			return v
		case float64:
			return int(v)
		}
	}
	return 0
}

func main() {
	dump()
	if true { return }
	fmt.Println("getInt(int64(42)) =", getInt(map[string]interface{}{"k": int64(42)}, "k"))

	// two sequential tool calls, each with id+name then arguments
	frames := []string{
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"f1","arguments":"{\"a\""}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":":1}"}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":1,"id":"t2","function":{"name":"f2","arguments":"{}"}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
	}
	src := strings.Join(frames, "\n\n") + "\n\n"
	var out strings.Builder
	sc := apiformat.NewStreamConverter(strings.NewReader(src), &out, apiformat.FormatOpenAI, apiformat.FormatAnthropic, "m")
	if err := sc.Run(); err != nil {
		fmt.Println("run err:", err)
	}
	for _, ev := range strings.Split(out.String(), "\x00") {
		if ev == "" {
			continue
		}
		t := ev
		if i := strings.Index(t, `"type":"`); i >= 0 {
			rest := t[i+8:]
			if j := strings.Index(rest, `"`); j >= 0 {
				t = rest[:j]
			}
		}
		idx := ""
		if i := strings.Index(ev, `"index":`); i >= 0 {
			j := i + 8
			k := j
			for k < len(ev) && ev[k] >= '0' && ev[k] <= '9' {
				k++
			}
			idx = ev[j:k]
		}
		fmt.Printf("%-20s index=%s\n", t, idx)
	}
}
