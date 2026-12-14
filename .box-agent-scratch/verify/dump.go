package main

import (
	"fmt"
	"strings"

	"gateway/internal/apiformat"
)

func dump() {
	frames := []string{
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"f1","arguments":"{\"a\""}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":":1}"}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{"tool_calls":[{"index":1,"id":"t2","function":{"name":"f2","arguments":"{}"}}]}}]}`,
		`data: {"id":"c1","model":"m","choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
	}
	src := strings.Join(frames, "\n\n") + "\n\n"
	var out strings.Builder
	sc := apiformat.NewStreamConverter(strings.NewReader(src), &out, apiformat.FormatOpenAI, apiformat.FormatAnthropic, "m")
	err := sc.Run()
	fmt.Println("run err:", err, "written:", sc.Written())
	for _, line := range strings.Split(out.String(), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		body := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		typ := ""
		if i := strings.Index(body, `"type":"`); i >= 0 {
			r := body[i+8:]
			if j := strings.Index(r, `"`); j >= 0 {
				typ = r[:j]
			}
		}
		idx := ""
		if i := strings.Index(body, `"index":`); i >= 0 {
			j := i + 8
			k := j
			for k < len(body) && body[k] >= '0' && body[k] <= '9' {
				k++
			}
			idx = body[j:k]
		}
		name := ""
		if i := strings.Index(body, `"name":"`); i >= 0 {
			r := body[i+8:]
			if j := strings.Index(r, `"`); j >= 0 {
				name = r[:j]
			}
		}
		fmt.Printf("%-18s index=%-3s name=%s\n", typ, idx, name)
	}
}
