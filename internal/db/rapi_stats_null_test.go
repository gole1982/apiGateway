package db

import (
	"strconv"
	"testing"

	"gateway/internal/models"
)

// 端点是「链路里存在但从未被调用过」时，rapi_metrics 里没有对应行，
// LEFT JOIN 下 metrics 侧全部为 NULL。旧实现直接 Scan 进 int/string，
// 报 "converting NULL to int64 is unsupported"，整段明细一条都取不出来
// （调用方 /api/stats/lapis 还会把这个错误吞掉）。
func TestGetRAPIsForLAPIWithStatsIncludesNeverCalledRAPI(t *testing.T) {
	db := setupTestDB(t)
	p := &models.Platform{Name: "stats-null", BaseURL: "https://null.example/v1", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}

	called := &models.RAPI{Alias: "called", Model: "M-called", PlatformID: p.ID, Enabled: true, Available: true}
	if err := db.CreateRAPI(called); err != nil {
		t.Fatalf("CreateRAPI called: %v", err)
	}
	never := &models.RAPI{Alias: "never", Model: "M-never", PlatformID: p.ID, Enabled: true, Available: true}
	if err := db.CreateRAPI(never); err != nil {
		t.Fatalf("CreateRAPI never: %v", err)
	}

	l := &models.LAPI{Alias: "stats-lapi"}
	if err := db.CreateLAPI(l); err != nil {
		t.Fatalf("CreateLAPI: %v", err)
	}
	for i, id := range []int64{called.ID, never.ID} {
		muid := "m-test-" + strconv.FormatInt(id, 10)
		if _, err := db.conn.Exec("UPDATE rapi SET muid = ? WHERE id = ?", muid, id); err != nil {
			t.Fatalf("set muid: %v", err)
		}
		if _, err := db.conn.Exec(
			"INSERT INTO lapi_rapi_order (lapi_id, rapi_id, rapi_muid, order_index) VALUES (?, ?, ?, ?)",
			l.ID, id, muid, i); err != nil {
			t.Fatalf("insert order: %v", err)
		}
	}
	// 只给 called 记一次成功调用，never 保持零 metrics 行。
	if err := db.RecordRequest(called.ID, l.ID, 200, 120, 30); err != nil {
		t.Fatalf("RecordRequest: %v", err)
	}

	stats, err := db.GetRAPIsForLAPIWithStats(l.ID)
	if err != nil {
		t.Fatalf("GetRAPIsForLAPIWithStats: %v (NULL metrics must not abort the whole scan)", err)
	}
	if len(stats) != 2 {
		t.Fatalf("got %d stats rows, want 2 (both chain members)", len(stats))
	}

	byAlias := map[string]RAPIStat{}
	for _, s := range stats {
		byAlias[s.Alias] = s
	}

	c, ok := byAlias["called"]
	if !ok {
		t.Fatalf("missing 'called' in %+v", stats)
	}
	if c.RapiID != called.ID {
		t.Errorf("called RapiID = %d, want %d", c.RapiID, called.ID)
	}
	if c.TotalRequests != 1 || c.SuccessRequests != 1 {
		t.Errorf("called totals = %d/%d, want 1/1", c.TotalRequests, c.SuccessRequests)
	}
	if c.SuccessRate != 100 {
		t.Errorf("called SuccessRate = %v, want 100", c.SuccessRate)
	}
	if c.AvgLatencyMs != 120 {
		t.Errorf("called AvgLatencyMs = %v, want 120", c.AvgLatencyMs)
	}
	if c.LastUsed == "" || c.LastUsed == "Never" {
		t.Errorf("called LastUsed = %q, want a timestamp", c.LastUsed)
	}

	n, ok := byAlias["never"]
	if !ok {
		t.Fatalf("missing 'never' in %+v (unmeasured endpoints must still appear)", stats)
	}
	// 关键断言：未调用过的端点必须带着自己的真实 id 与零值统计出现，
	// 而不是被整段丢掉，也不能因为 m.rapi_id 为 NULL 就落成 0。
	if n.RapiID != never.ID {
		t.Errorf("never RapiID = %d, want %d (id must come from rapi, not NULL metrics)", n.RapiID, never.ID)
	}
	if n.TotalRequests != 0 || n.SuccessRequests != 0 {
		t.Errorf("never totals = %d/%d, want 0/0", n.TotalRequests, n.SuccessRequests)
	}
	if n.SuccessRate != 0 || n.AvgLatencyMs != 0 {
		t.Errorf("never rates = %v/%v, want 0/0 (no divide-by-zero)", n.SuccessRate, n.AvgLatencyMs)
	}
	if n.LastUsed != "Never" {
		t.Errorf("never LastUsed = %q, want \"Never\"", n.LastUsed)
	}
}

// 同一端点在不同接口下的统计必须各自独立：metrics 按 (rapi_id, lapi_id) 存，
// 某接口没有行时不能借用另一个接口的计数。
func TestGetRAPIsForLAPIWithStatsIsolatesPerLAPI(t *testing.T) {
	db := setupTestDB(t)
	p := &models.Platform{Name: "stats-isolate", BaseURL: "https://iso.example/v1", Enabled: true, Available: true}
	if err := db.CreatePlatform(p); err != nil {
		t.Fatalf("CreatePlatform: %v", err)
	}
	r := &models.RAPI{Alias: "shared", Model: "M-shared", PlatformID: p.ID, Enabled: true, Available: true}
	if err := db.CreateRAPI(r); err != nil {
		t.Fatalf("CreateRAPI: %v", err)
	}

	l1 := &models.LAPI{Alias: "iso-one"}
	l2 := &models.LAPI{Alias: "iso-two"}
	for _, l := range []*models.LAPI{l1, l2} {
		if err := db.CreateLAPI(l); err != nil {
			t.Fatalf("CreateLAPI: %v", err)
		}
		if _, err := db.conn.Exec(
			"INSERT INTO lapi_rapi_order (lapi_id, rapi_id, rapi_muid, order_index) VALUES (?, ?, ?, 0)",
			l.ID, r.ID, r.MUID); err != nil {
			t.Fatalf("insert order: %v", err)
		}
	}
	// 只在 l1 下记录调用。
	if err := db.RecordRequest(r.ID, l1.ID, 200, 50, 10); err != nil {
		t.Fatalf("RecordRequest: %v", err)
	}

	s1, err := db.GetRAPIsForLAPIWithStats(l1.ID)
	if err != nil || len(s1) != 1 {
		t.Fatalf("l1 stats = %+v, err = %v", s1, err)
	}
	if s1[0].TotalRequests != 1 {
		t.Errorf("l1 TotalRequests = %d, want 1", s1[0].TotalRequests)
	}

	s2, err := db.GetRAPIsForLAPIWithStats(l2.ID)
	if err != nil || len(s2) != 1 {
		t.Fatalf("l2 stats = %+v, err = %v", s2, err)
	}
	if s2[0].TotalRequests != 0 {
		t.Errorf("l2 TotalRequests = %d, want 0 (must not borrow l1's metrics)", s2[0].TotalRequests)
	}
	if s2[0].LastUsed != "Never" {
		t.Errorf("l2 LastUsed = %q, want \"Never\"", s2[0].LastUsed)
	}
}
