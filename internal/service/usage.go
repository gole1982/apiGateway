package service

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"gateway/internal/db"
)

// 详情页的调用统计：单个模型 / 单个接口在今日、近 7 天、近 30 天的
// 请求量、错误、token、延迟时间序列，外加状态码分布与分流构成。
//
// 为什么单独开一个端点而不是让前端翻 /api/logs：日志接口按页返回原始行
// （含 body），一个热门模型一天几千条，前端聚合既慢又把大字段全拉下来。
// 聚合必须在 SQL 侧完成。
//
// 为什么不用 /api/dashboard/metrics：那是 4 维度 × TOP3 的全局榜单，
// 只有总量没有时间轴，也没有单个实体的分流构成。

const entityUsageMaxNameLen = 256

type entityUsageResponse struct {
	Kind      string                    `json:"kind"`
	Name      string                    `json:"name"`
	Period    string                    `json:"period"`
	Bucket    string                    `json:"bucket"` // hour | day
	Since     string                    `json:"since"`
	Summary   db.EntityUsageSummary     `json:"summary"`
	Series    []db.EntityUsagePoint     `json:"series"`
	Status    []db.EntityStatusCount    `json:"status"`
	Breakdown []db.EntityUsageBreakdown `json:"breakdown"`
}

// handleEntityUsage GET /api/analytics/entity?kind=model|interface&name=...&period=today|7d|30d
func handleEntityUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
		return
	}

	q := r.URL.Query()
	kind := q.Get("kind")
	if kind != "model" && kind != "interface" {
		writeJSONError(w, http.StatusBadRequest, errors.New("kind 必须是 model 或 interface"))
		return
	}
	name := q.Get("name")
	if name == "" || len(name) > entityUsageMaxNameLen {
		writeJSONError(w, http.StatusBadRequest, errors.New("name 缺失或过长"))
		return
	}

	now := time.Now()
	period := q.Get("period")
	var since time.Time
	hourly := false
	switch period {
	case "today":
		since = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
		hourly = true
	case "30d":
		// 含今天共 30 天：起点是 29 天前的 00:00，不是 now-30*24h ——
		// 后者会把今天切掉半截，和图表上的"30 个日桶"对不齐。
		since = time.Date(now.Year(), now.Month(), now.Day()-29, 0, 0, 0, 0, now.Location())
	default:
		period = "7d"
		since = time.Date(now.Year(), now.Month(), now.Day()-6, 0, 0, 0, 0, now.Location())
	}

	agg, err := db.Get().GetEntityUsage(kind, name, since, hourly)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err)
		return
	}

	resp := entityUsageResponse{
		Kind:      kind,
		Name:      name,
		Period:    period,
		Bucket:    "day",
		Since:     since.Format(time.RFC3339),
		Summary:   agg.Summary,
		Series:    fillUsageSeries(agg.Series, since, now, hourly),
		Status:    agg.Status,
		Breakdown: agg.Breakdown,
	}
	if hourly {
		resp.Bucket = "hour"
	}
	if resp.Status == nil {
		resp.Status = []db.EntityStatusCount{}
	}
	if resp.Breakdown == nil {
		resp.Breakdown = []db.EntityUsageBreakdown{}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// fillUsageSeries 把 SQL 返回的稀疏桶补齐成连续时间轴。
//
// 缺桶必须补零而不是跳过：折线图跳过空小时会把两段不相邻的流量连成一条
// 平滑曲线，看起来像"一直有量"，是比空图更坏的误导。
func fillUsageSeries(points []db.EntityUsagePoint, since, now time.Time, hourly bool) []db.EntityUsagePoint {
	byBucket := make(map[string]db.EntityUsagePoint, len(points))
	for _, p := range points {
		byBucket[p.Bucket] = p
	}

	out := make([]db.EntityUsagePoint, 0, 24)
	if hourly {
		start := time.Date(since.Year(), since.Month(), since.Day(), since.Hour(), 0, 0, 0, since.Location())
		end := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location())
		for t := start; !t.After(end); t = t.Add(time.Hour) {
			key := t.Format("2006-01-02 15")
			p, ok := byBucket[key]
			if !ok {
				p = db.EntityUsagePoint{Bucket: key}
			}
			p.Label = t.Format("15:04")
			out = append(out, p)
		}
		return out
	}

	start := time.Date(since.Year(), since.Month(), since.Day(), 0, 0, 0, 0, since.Location())
	end := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	for t := start; !t.After(end); t = t.AddDate(0, 0, 1) {
		key := t.Format("2006-01-02")
		p, ok := byBucket[key]
		if !ok {
			p = db.EntityUsagePoint{Bucket: key}
		}
		p.Label = t.Format("01-02")
		out = append(out, p)
	}
	return out
}
