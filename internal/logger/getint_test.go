package logger

import "testing"

// 埋点类型回归：网关调用的是
//
//	log.RecordUpstreamSent(requestID, alias, url, headers, body, retry, keyID int64, platformID int64)
//
// 这些 int64 进入 map[string]interface{} 后动态类型保持 int64。旧 getInt 只认
// int / float64，于是 selected_key_id / selected_platform_id 恒落 0，仪表盘的
// Key 维度榜单与指标全空 —— 而且没有任何报错，属于纯静默失效。
func TestGetIntAcceptsInt64(t *testing.T) {
	cases := []struct {
		name string
		val  interface{}
		want int
	}{
		{"int64 (真实埋点类型)", int64(42), 42},
		{"int", 7, 7},
		{"int32", int32(3), 3},
		{"float64 (JSON 解码形态)", float64(9), 9},
		{"float32", float32(5), 5},
		{"零值 int64", int64(0), 0},
		{"负数 int64", int64(-1), -1},
		{"字符串不误判", "42", 0},
		{"bool 不误判", true, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := getInt(map[string]interface{}{"k": c.val}, "k"); got != c.want {
				t.Errorf("getInt(%T) = %d, want %d", c.val, got, c.want)
			}
		})
	}
}

// 端到端：RecordUpstreamSent 的 int64 参数必须真的落进 RequestLog 的两个字段。
// 只测 getInt 会漏掉"事件字段名拼错/没传进去"这一层。
func TestUpdateRequestLogPersistsSelectedIDs(t *testing.T) {
	w := &LogWorker{}
	log := &RequestLog{}
	w.updateRequestLog(log, LogEvent{
		EventType: UPSTREAM_SENT,
		Data: map[string]interface{}{
			"selected_rapi":        "m1 [p1]",
			"upstream_url":         "https://up.example/v1/chat/completions",
			"upstream_headers":     map[string]string{},
			"upstream_body":        `{"model":"m1"}`,
			"retry_count":          2,
			"selected_key_id":      int64(55),
			"selected_platform_id": int64(9),
		},
	})

	if log.SelectedKeyID != 55 {
		t.Errorf("SelectedKeyID = %d, want 55 (int64 event value must survive)", log.SelectedKeyID)
	}
	if log.SelectedPlatformID != 9 {
		t.Errorf("SelectedPlatformID = %d, want 9 (int64 event value must survive)", log.SelectedPlatformID)
	}
	if log.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want 2", log.RetryCount)
	}
}
