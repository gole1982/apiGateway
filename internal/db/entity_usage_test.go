package db

import (
	"testing"
	"time"
)

// GetEntityUsage 的回归测试：模型/接口两种口径、时间过滤、状态分布、
// 分流构成，以及"失败但未路由"的空 selected_rapi 不能丢。
func TestGetEntityUsage(t *testing.T) {
	db := setupTestDB(t)

	if _, err := db.conn.Exec(`
		CREATE TABLE request_logs (
			id TEXT PRIMARY KEY,
			timestamp DATETIME,
			status TEXT DEFAULT 'completed',
			lapi_alias TEXT,
			selected_rapi TEXT,
			response_status INTEGER,
			tokens_used INTEGER DEFAULT 0,
			input_tokens INTEGER DEFAULT 0,
			output_tokens INTEGER DEFAULT 0,
			cached_tokens INTEGER DEFAULT 0,
			latency_ms INTEGER DEFAULT 0,
			ttft_ms INTEGER DEFAULT 0,
			retry_count INTEGER DEFAULT 0,
			fallback_used BOOLEAN DEFAULT FALSE
		)`); err != nil {
		t.Fatalf("create request_logs: %v", err)
	}

	now := time.Now()
	ts := func(minutesAgo int) string {
		return now.Add(-time.Duration(minutesAgo) * time.Minute).Format("2006-01-02 15:04:05.999999999-07:00")
	}
	ins := `INSERT INTO request_logs
		(id, timestamp, status, lapi_alias, selected_rapi, response_status,
		 tokens_used, input_tokens, output_tokens, cached_tokens, latency_ms, ttft_ms, retry_count, fallback_used)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	rows := []struct {
		id                      string
		ts                      string
		status                  string
		lapi, rapi              string
		code                    int
		tokens, in, out, cached int
		latency, ttft, retry    int
		fallback                bool
	}{
		{"r1", ts(10), "completed", "l1", "m1 [P]", 200, 100, 60, 40, 10, 1200, 300, 0, false},
		{"r2", ts(20), "completed", "l1", "m1 [P]", 500, 50, 30, 20, 0, 800, 200, 1, true},
		{"r3", ts(30), "failed", "l2", "m1 [P]", 0, 0, 0, 0, 0, 0, 0, 0, false},
		// 接口 l1 上的一次失败：没有走到任何模型（selected_rapi 为空）。
		{"r4", ts(40), "failed", "l1", "", 0, 0, 0, 0, 0, 0, 0, 0, false},
		// 另一个模型，必须被过滤掉。
		{"r5", ts(50), "completed", "l1", "m2 [P]", 200, 999, 500, 499, 0, 100, 50, 0, false},
		// 窗口外的老记录，必须被时间过滤掉。
		{"r6", now.AddDate(0, 0, -10).Format("2006-01-02 15:04:05.999999999-07:00"), "completed", "l1", "m1 [P]", 200, 777, 0, 0, 0, 100, 50, 0, false},
	}
	for _, r := range rows {
		if _, err := db.conn.Exec(ins, r.id, r.ts, r.status, r.lapi, r.rapi, r.code,
			r.tokens, r.in, r.out, r.cached, r.latency, r.ttft, r.retry, r.fallback); err != nil {
			t.Fatalf("insert %s: %v", r.id, err)
		}
	}

	since := now.AddDate(0, 0, -6)
	got, err := db.GetEntityUsage("model", "m1 [P]", since, true)
	if err != nil {
		t.Fatalf("GetEntityUsage(model): %v", err)
	}
	if got.Summary.Requests != 3 {
		t.Errorf("model requests = %d, want 3", got.Summary.Requests)
	}
	if got.Summary.Success != 1 || got.Summary.Errors != 2 {
		t.Errorf("model success/errors = %d/%d, want 1/2", got.Summary.Success, got.Summary.Errors)
	}
	if got.Summary.Tokens != 150 || got.Summary.InputTokens != 90 || got.Summary.OutputTokens != 60 {
		t.Errorf("model tokens = %d (%d/%d), want 150 (90/60)",
			got.Summary.Tokens, got.Summary.InputTokens, got.Summary.OutputTokens)
	}
	if got.Summary.RetryTotal != 1 || got.Summary.FallbackTotal != 1 {
		t.Errorf("model retry/fallback = %d/%d, want 1/1", got.Summary.RetryTotal, got.Summary.FallbackTotal)
	}
	if got.Summary.ErrorRate <= 0 {
		t.Errorf("model error rate = %v, want > 0", got.Summary.ErrorRate)
	}
	if got.Summary.LastUsed == "" {
		t.Error("model last_used is empty, want RFC3339")
	}
	if len(got.Series) == 0 {
		t.Fatal("model series is empty, want at least one bucket")
	}
	var seriesReq, seriesErr int64
	for _, p := range got.Series {
		seriesReq += p.Requests
		seriesErr += p.Errors
	}
	if seriesReq != 3 || seriesErr != 2 {
		t.Errorf("series sum = %d requests / %d errors, want 3/2", seriesReq, seriesErr)
	}
	if len(got.Status) != 3 {
		t.Errorf("status buckets = %d, want 3 (200/500/0)", len(got.Status))
	}
	// 模型维度按接口分流：l1 两次、l2 一次。
	shares := map[string]int64{}
	for _, b := range got.Breakdown {
		shares[b.Name] = b.Requests
	}
	if shares["l1"] != 2 || shares["l2"] != 1 {
		t.Errorf("model breakdown = %+v, want l1=2 l2=1", shares)
	}

	// 接口维度：r1/r2/r4/r5 四条；空 selected_rapi 的失败行必须保留，
	// m2 作为另一个模型也应出现在分流里。
	got, err = db.GetEntityUsage("interface", "l1", since, true)
	if err != nil {
		t.Fatalf("GetEntityUsage(interface): %v", err)
	}
	if got.Summary.Requests != 4 {
		t.Errorf("interface requests = %d, want 4", got.Summary.Requests)
	}
	shares = map[string]int64{}
	for _, b := range got.Breakdown {
		shares[b.Name] = b.Requests
	}
	if shares["m1 [P]"] != 2 || shares[""] != 1 || shares["m2 [P]"] != 1 {
		t.Errorf("interface breakdown = %+v, want m1=2 empty=1 m2=1", shares)
	}

	if _, err := db.GetEntityUsage("bogus", "x", since, true); err == nil {
		t.Error("GetEntityUsage with unknown kind returned nil error")
	}
}
