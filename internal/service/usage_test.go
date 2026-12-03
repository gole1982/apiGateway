package service

import (
	"testing"
	"time"

	"gateway/internal/db"
)

// 缺桶补零：折线图不能因为某小时/某天没流量就把两侧连起来。
func TestFillUsageSeriesDaily(t *testing.T) {
	since := time.Date(2026, 12, 1, 0, 0, 0, 0, time.Local)
	now := time.Date(2026, 12, 4, 10, 30, 0, 0, time.Local)
	points := []db.EntityUsagePoint{{Bucket: "2026-12-02", Requests: 5, Errors: 1}}

	got := fillUsageSeries(points, since, now, false)
	if len(got) != 4 {
		t.Fatalf("daily buckets = %d, want 4 (12-01..12-04)", len(got))
	}
	if got[0].Label != "12-01" || got[3].Label != "12-04" {
		t.Errorf("daily labels = %q..%q, want 12-01..12-04", got[0].Label, got[3].Label)
	}
	if got[0].Requests != 0 || got[1].Requests != 5 || got[3].Requests != 0 {
		t.Errorf("daily values = %d/%d/%d, want 0/5/0", got[0].Requests, got[1].Requests, got[3].Requests)
	}
}

func TestFillUsageSeriesHourly(t *testing.T) {
	since := time.Date(2026, 12, 4, 0, 0, 0, 0, time.Local)
	now := time.Date(2026, 12, 4, 3, 20, 0, 0, time.Local)
	points := []db.EntityUsagePoint{{Bucket: "2026-12-04 02", Requests: 7}}

	got := fillUsageSeries(points, since, now, true)
	if len(got) != 4 {
		t.Fatalf("hourly buckets = %d, want 4 (00..03)", len(got))
	}
	if got[0].Label != "00:00" || got[3].Label != "03:00" {
		t.Errorf("hourly labels = %q..%q, want 00:00..03:00", got[0].Label, got[3].Label)
	}
	if got[2].Requests != 7 || got[1].Requests != 0 {
		t.Errorf("hourly values[1..2] = %d/%d, want 0/7", got[1].Requests, got[2].Requests)
	}
}
