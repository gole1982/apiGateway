package db

import (
	"fmt"
	"time"
)

// 模型/接口维度的调用统计（详情页下方的图表数据源）。
//
// 与 GetDashboardMetrics 的区别：后者是"4 维度 × 10 指标 TOP3"的全局榜单，
// 只有聚合值、没有时间轴；这里是**单个实体**的时间序列 + 状态分布 + 分流构成，
// 供模型详情页/接口详情页画图。
//
// 实体口径沿用日志列，不引入新 id 映射：
//   - 模型 = selected_rapi（网关写入时是 "alias [平台名]"）
//   - 接口 = lapi_alias（客户端请求里的 model 字段）
//
// 用名称而不是 id 是历史日志的既成事实（request_logs 没有 rapi_id 列）。
// 代价是改名后旧日志对不上新名字，详情页会显示"暂无调用记录"——这比伪造
// 一条跨改名的时间线诚实。
type EntityUsageSummary struct {
	Requests      int64   `json:"requests"`
	Success       int64   `json:"success"`
	Errors        int64   `json:"errors"`
	ErrorRate     float64 `json:"error_rate"` // 百分比 0-100
	Tokens        int64   `json:"tokens"`
	InputTokens   int64   `json:"input_tokens"`
	OutputTokens  int64   `json:"output_tokens"`
	CachedTokens  int64   `json:"cached_tokens"`
	AvgLatencyMs  int64   `json:"avg_latency_ms"`
	AvgTTFTMs     int64   `json:"avg_ttft_ms"`
	RetryTotal    int64   `json:"retry_total"`
	FallbackTotal int64   `json:"fallback_total"`
	LastUsed      string  `json:"last_used"` // RFC3339；无记录时为空
}

// EntityUsagePoint 是一个时间桶的聚合。Bucket 是分组键（供上层补零对齐），
// Label 由上层按周期格式化后回填。
type EntityUsagePoint struct {
	Bucket       string `json:"-"`
	Label        string `json:"label"`
	Requests     int64  `json:"requests"`
	Success      int64  `json:"success"`
	Errors       int64  `json:"errors"`
	Tokens       int64  `json:"tokens"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	CachedTokens int64  `json:"cached_tokens"`
	AvgLatencyMs int64  `json:"avg_latency_ms"`
	AvgTTFTMs    int64  `json:"avg_ttft_ms"`
}

// EntityStatusCount 是状态码分布的一项；status=0 表示没拿到上游响应
// （连接失败/全部 Key 不可用等），面板上显示为"无响应"。
type EntityStatusCount struct {
	Status int64 `json:"status"`
	Count  int64 `json:"count"`
}

// EntityUsageBreakdown 是"谁在调用它 / 它被分给了谁"的一行。
//   - 模型详情：按 lapi_alias 分组 = 哪些接口在用这个模型
//   - 接口详情：按 selected_rapi 分组 = 这个接口实际落到了哪些模型
type EntityUsageBreakdown struct {
	Name     string  `json:"name"`
	Requests int64   `json:"requests"`
	Errors   int64   `json:"errors"`
	Tokens   int64   `json:"tokens"`
	Share    float64 `json:"share"` // 占该实体总请求的百分比
}

type EntityUsage struct {
	Summary   EntityUsageSummary
	Series    []EntityUsagePoint
	Status    []EntityStatusCount
	Breakdown []EntityUsageBreakdown
}

// GetEntityUsage 聚合单个模型/接口自 since 起的调用情况。
//
// hourly=true 时按本地小时分桶（今日视图），否则按本地日期分桶。
// 时区修饰符 'localtime' 不能省：SQLite 的 date function 默认把带偏移量的
// 时间串换算成 UTC 再取字段，直接 strftime('%H', ...) 会得到 UTC 小时
// （现有 GetHourlyDistribution 就是这个口径，别照抄）。
func (db *DB) GetEntityUsage(kind, name string, since time.Time, hourly bool) (*EntityUsage, error) {
	// 列名白名单：kind 来自 HTTP 查询参数，但只有下面两个字面量能进 SQL。
	var dimCol, breakdownCol string
	switch kind {
	case "model":
		dimCol, breakdownCol = "selected_rapi", "lapi_alias"
	case "interface":
		dimCol, breakdownCol = "lapi_alias", "selected_rapi"
	default:
		return nil, fmt.Errorf("unsupported entity kind %q", kind)
	}

	bucketExpr := "strftime('%Y-%m-%d', timestamp, 'localtime')"
	if hourly {
		bucketExpr = "strftime('%Y-%m-%d %H', timestamp, 'localtime')"
	}

	// 过滤条件：实体名精确匹配 + 时间下界 + 可解析时间戳。
	// 老日志（_time_format=sqlite 之前）是 time.Time.String() 文本，strftime
	// 解析为 NULL；不排除会让分组出现 NULL 桶、平均值失真。
	where := fmt.Sprintf(`WHERE timestamp >= ? AND %s = ? AND strftime('%%s', timestamp) IS NOT NULL`, dimCol)

	db.mu.RLock()
	defer db.mu.RUnlock()

	out := &EntityUsage{}

	// ---- 汇总 ----
	//nolint:gosec // 列名来自上方白名单，无外部输入
	sumSQL := fmt.Sprintf(`
		SELECT COUNT(*),
		       COALESCE(SUM(CASE WHEN response_status BETWEEN 200 AND 299 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN response_status >= 400 OR status = 'failed' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(tokens_used), 0),
		       COALESCE(SUM(input_tokens), 0),
		       COALESCE(SUM(output_tokens), 0),
		       COALESCE(SUM(cached_tokens), 0),
		       CAST(COALESCE(AVG(CASE WHEN latency_ms > 0 THEN latency_ms END), 0) AS INTEGER),
		       CAST(COALESCE(AVG(CASE WHEN ttft_ms > 0 THEN ttft_ms END), 0) AS INTEGER),
		       COALESCE(SUM(retry_count), 0),
		       COALESCE(SUM(CASE WHEN fallback_used = 1 THEN 1 ELSE 0 END), 0),
		       COALESCE(MAX(timestamp), '')
		FROM request_logs
		%s
	`, where) //nolint:gosec
	var lastUsed string
	err := db.conn.QueryRow(sumSQL, since, name).Scan(
		&out.Summary.Requests, &out.Summary.Success, &out.Summary.Errors,
		&out.Summary.Tokens, &out.Summary.InputTokens, &out.Summary.OutputTokens, &out.Summary.CachedTokens,
		&out.Summary.AvgLatencyMs, &out.Summary.AvgTTFTMs,
		&out.Summary.RetryTotal, &out.Summary.FallbackTotal, &lastUsed,
	)
	if err != nil {
		return nil, err
	}
	if out.Summary.Requests > 0 {
		out.Summary.ErrorRate = float64(out.Summary.Errors) / float64(out.Summary.Requests) * 100
	}
	if t, ok := parseLogTimestamp(lastUsed); ok {
		out.Summary.LastUsed = t.Format(time.RFC3339)
	}

	// ---- 时间序列 ----
	//nolint:gosec // bucketExpr 只取上面两个硬编码字面量之一
	seriesSQL := fmt.Sprintf(`
		SELECT %s AS bucket,
		       COUNT(*),
		       COALESCE(SUM(CASE WHEN response_status BETWEEN 200 AND 299 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN response_status >= 400 OR status = 'failed' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(tokens_used), 0),
		       COALESCE(SUM(input_tokens), 0),
		       COALESCE(SUM(output_tokens), 0),
		       COALESCE(SUM(cached_tokens), 0),
		       CAST(COALESCE(AVG(CASE WHEN latency_ms > 0 THEN latency_ms END), 0) AS INTEGER),
		       CAST(COALESCE(AVG(CASE WHEN ttft_ms > 0 THEN ttft_ms END), 0) AS INTEGER)
		FROM request_logs
		%s
		GROUP BY bucket
		ORDER BY bucket
	`, bucketExpr, where) //nolint:gosec
	rows, err := db.conn.Query(seriesSQL, since, name)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var p EntityUsagePoint
		if err := rows.Scan(&p.Bucket, &p.Requests, &p.Success, &p.Errors,
			&p.Tokens, &p.InputTokens, &p.OutputTokens, &p.CachedTokens,
			&p.AvgLatencyMs, &p.AvgTTFTMs); err != nil {
			rows.Close()
			return nil, err
		}
		out.Series = append(out.Series, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// ---- 状态码分布 ----
	//nolint:gosec // 同 where，列名来自白名单
	statusSQL := fmt.Sprintf(`
		SELECT response_status, COUNT(*)
		FROM request_logs
		%s
		GROUP BY response_status
		ORDER BY COUNT(*) DESC
	`, where) //nolint:gosec
	srows, err := db.conn.Query(statusSQL, since, name)
	if err != nil {
		return nil, err
	}
	for srows.Next() {
		var s EntityStatusCount
		if err := srows.Scan(&s.Status, &s.Count); err != nil {
			srows.Close()
			return nil, err
		}
		out.Status = append(out.Status, s)
	}
	srows.Close()
	if err := srows.Err(); err != nil {
		return nil, err
	}

	// ---- 分流/调用方构成（TOP 10） ----
	// 空字符串单独成组：接口维度下它代表"没走到任何模型就失败了"，
	// 直接丢掉会让分流占比之和凑不满 100%。
	//nolint:gosec // breakdownCol 来自白名单
	breakdownSQL := fmt.Sprintf(`
		SELECT COALESCE(%s, '') AS grp,
		       COUNT(*),
		       COALESCE(SUM(CASE WHEN response_status >= 400 OR status = 'failed' THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(tokens_used), 0)
		FROM request_logs
		%s
		GROUP BY grp
		ORDER BY COUNT(*) DESC
		LIMIT 10
	`, breakdownCol, where) //nolint:gosec
	brows, err := db.conn.Query(breakdownSQL, since, name)
	if err != nil {
		return nil, err
	}
	for brows.Next() {
		var b EntityUsageBreakdown
		if err := brows.Scan(&b.Name, &b.Requests, &b.Errors, &b.Tokens); err != nil {
			brows.Close()
			return nil, err
		}
		if out.Summary.Requests > 0 {
			b.Share = float64(b.Requests) / float64(out.Summary.Requests) * 100
		}
		out.Breakdown = append(out.Breakdown, b)
	}
	brows.Close()
	if err := brows.Err(); err != nil {
		return nil, err
	}

	return out, nil
}

// parseLogTimestamp 兼容三种历史写法：带纳秒和偏移量（当前）、纯秒（老测试
// 数据）、RFC3339。解析失败返回 false，由调用方决定怎么降级。
func parseLogTimestamp(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05",
		time.RFC3339Nano,
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}
