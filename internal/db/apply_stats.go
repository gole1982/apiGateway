package db

import (
	"fmt"
	"strings"
)

// 同步应用的变更计数（2026-12-12 需求：数据库变动包括同步都要在日志体现）。
//
// 只有 "已应用 vN" 一行看不出数据到底变了什么；这一组计数能把"这一轮同步
// 新增/覆盖/删除了哪些行"直接写进日志与面板，排查时不用再去比库。

// TableDelta 是一张定义表在一次同步应用中的增/改/删行数。
type TableDelta struct {
	Inserted int
	Updated  int
	Deleted  int
}

// String 形如 "+2 ~7 -1"（新增/更新/删除）。
func (d TableDelta) String() string {
	return fmt.Sprintf("+%d ~%d -%d", d.Inserted, d.Updated, d.Deleted)
}

// IsZero 报告这张表本次是否有任何变更。
func (d TableDelta) IsZero() bool {
	return d.Inserted == 0 && d.Updated == 0 && d.Deleted == 0
}

// ApplyStats 是一次 ApplyBundle 的分表变更摘要。
type ApplyStats struct {
	Version    int64
	Platform   TableDelta
	Credential TableDelta
	RAPI       TableDelta
	LAPI       TableDelta
	Order      TableDelta
	// Bindings 是本次重建的端点↔凭据绑定条目数（含"平台全凭据"的隐式绑定）。
	Bindings int
}

// Summary 一行说清分表变更，供同步日志（console + system_logs）与面板展示。
func (st ApplyStats) Summary() string {
	parts := []string{
		"平台" + st.Platform.String(),
		"凭据" + st.Credential.String(),
		"模型" + st.RAPI.String(),
		"接口" + st.LAPI.String(),
		"路由链" + st.Order.String(),
		fmt.Sprintf("绑定=%d", st.Bindings),
	}
	return strings.Join(parts, " / ")
}

// Changed 报告本次应用是否真的动了数据。中心版本变了但内容未变（例如只换了
// 空白）时可据此降噪，不给面板刷一条无意义的"变更"。
func (st ApplyStats) Changed() bool {
	return !st.Platform.IsZero() || !st.Credential.IsZero() ||
		!st.RAPI.IsZero() || !st.LAPI.IsZero() || !st.Order.IsZero()
}
