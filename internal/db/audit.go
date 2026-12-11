package db

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
)

// 数据库变更审计（2026-12-12）。
//
// 需求：数据库的变动，包括同步操作，都要在日志里体现。此前定义类写入
// （新增/修改/删除平台、凭据、模型、接口、路由链）在进程里完全无声：出问题
// 只能靠"数据不对"反推是谁改的。现在每个定义变更产出一条审计，落两个地方：
//
//  1. 进程日志（slog JSON → stderr / logs/gateway.log）：op/table/actor/id/detail
//     全在结构化字段里，便于 grep 与 Loki/ELK 采集；
//  2. system_logs（面板「日志 → 系统/中心互联日志」，category=db）：操作员不翻
//     容器 stdout 也能看到"刚才哪个动作改了哪张表"。
//
// 落库走独立 goroutine + 有界队列，理由有二：
//   - 各写函数都持有 db.mu，直接 InsertSystemLog 会自锁死（sync.Mutex 不可重入）；
//   - 审计不该给业务写入再叠一次 SQLite 落盘延迟（保存路径本来就紧张）。
//
// 队列满即丢（best-effort，与日志本身的语义一致），丢弃数经 AuditDropped 暴露在
// /api/status —— 审计丢失必须可观测，否则又变成"看起来没问题"。
//
// 不审计的写入：运行时健康态（available/unavailable_reason）、token 缓存、
// request_logs / rapi_metrics / request_trends 等高频遥测。它们每次请求都在变，
// 记下来只会把定义变更淹掉。

const (
	auditQueueSize  = 512
	auditKeepRows   = 2000 // system_logs 保留条数（面板只展示最近 50）
	auditPruneEvery = 200  // 每写入这么多条审计，清理一次旧行
)

// 审计操作名。新增一个操作时同时补 opLabel。
const (
	OpCreate  = "create"
	OpUpdate  = "update"
	OpDelete  = "delete"
	OpToggle  = "toggle"
	OpReorder = "reorder"
	OpChain   = "chain"
	OpKeys    = "keys"
)

// 审计来源（actor）表示“写到哪一侧”，“谁触发的”看同轮次的 service 日志
// （面板请求 / [AUTO-MAP] / [SYNC] / [CATALOG]）：
//   - local   端侧本地 SQLite 直写（面板、自动挂载、迁移都走它）
//   - center  管理端直写中心库（PostgREST）
//   - sync    中心↔端侧同步（应用/推送/镜像刷新）
const (
	ActorLocal  = "local"
	ActorCenter = "center"
	ActorSync   = "sync"
)

type auditEvent struct {
	db      *DB
	level   string
	message string
}

var (
	auditCh      chan auditEvent
	auditOnce    sync.Once
	auditDropped atomic.Int64
	auditWritten atomic.Int64
)

// opLabel 把操作名翻成人话（system_logs 里给操作员看）。
func opLabel(op string) string {
	switch op {
	case OpCreate:
		return "新增"
	case OpUpdate:
		return "修改"
	case OpDelete:
		return "删除"
	case OpToggle:
		return "启停"
	case OpReorder:
		return "排序"
	case OpChain:
		return "重写"
	case OpKeys:
		return "保存"
	}
	return op
}

// tableLabel 把物理表名翻成人话；未登记的表名原样保留（不猜）。
func tableLabel(table string) string {
	switch table {
	case "platform":
		return "平台"
	case "credential":
		return "凭据"
	case "endpoint_credential":
		return "绑定"
	case "rapi":
		return "模型"
	case "lapi":
		return "接口"
	case "lapi_rapi_order":
		return "路由链"
	case "lapi_chain_node":
		return "调用节点"
	case "settings":
		return "设置"
	case "sync_state":
		return "同步状态"
	}
	return table
}

// AuditChange 记一条数据库变更（进程日志 + system_logs，异步落库）。
//
// id 是受影响行的主键；批量操作（整链替换、排序）用 id=0 并在 detail 里写清
// 影响范围。detail 不要放 token 等秘密字段——它同时进日志文件与面板。
func (db *DB) AuditChange(op, table, actor string, id int64, detail string) {
	if db == nil || db.auditOff.Load() {
		return
	}
	// detail 可能带 JSON（supported_formats / custom_headers）；超长就截，
	// 日志行必须可读，完整值在库里。
	if len(detail) > 200 {
		detail = detail[:200] + "…"
	}
	label := opLabel(op) + " " + tableLabel(table)
	if id > 0 {
		label += fmt.Sprintf(" #%d", id)
	}

	// 进程日志：字段化，方便按 actor/table/id 过滤。
	attrs := []any{"component", "db", "op", op, "table", table, "actor", actor}
	if id > 0 {
		attrs = append(attrs, "id", id)
	}
	if detail != "" {
		attrs = append(attrs, "detail", detail)
	}
	slog.Info("[DB] "+label, attrs...)

	// 面板日志：一行中文，带来源与明细。
	msg := label
	if detail != "" {
		msg += "（" + detail + "）"
	}
	if actor != "" {
		msg = "[" + actor + "] " + msg
	}
	enqueueAudit(auditEvent{db: db, level: "info", message: msg})
}

// AuditNote 记一条与数据变更相关但不属于单表单行的说明（同步应用摘要、
// 迁移结果等）。同样进进程日志与 system_logs，level 取 info/warn/error。
func (db *DB) AuditNote(level, actor, message string) {
	if db == nil || db.auditOff.Load() {
		return
	}
	slog.Info("[DB] "+message, "component", "db", "actor", actor, "level", level)
	enqueueAudit(auditEvent{db: db, level: level, message: "[" + actor + "] " + message})
}

// AuditDropped 返回因队列满而被丢弃的审计条数（0 = 没有丢）。
func AuditDropped() int64 { return auditDropped.Load() }

// AuditWritten 返回已写入 system_logs 的审计条数（进程内累计）。
func AuditWritten() int64 { return auditWritten.Load() }

// enqueueAudit 把事件投进审计队列；首次调用时启动落库 worker。
func enqueueAudit(ev auditEvent) {
	auditOnce.Do(func() {
		auditCh = make(chan auditEvent, auditQueueSize)
		go auditWorker(auditCh)
	})
	select {
	case auditCh <- ev:
	default:
		auditDropped.Add(1)
	}
}

// auditWorker 串行落库：InsertSystemLog 自己加 db.mu（worker 不持有任何锁）。
func auditWorker(ch <-chan auditEvent) {
	for ev := range ch {
		if ev.db == nil {
			continue
		}
		if err := ev.db.InsertSystemLog(ev.level, "db", ev.message); err != nil {
			// 审计本身失败只能进进程日志：再往 system_logs 写就是死循环。
			slog.Warn("[DB] audit insert failed", "component", "db", "error", err.Error())
			continue
		}
		if n := auditWritten.Add(1); n%auditPruneEvery == 0 {
			ev.db.pruneSystemLogs(auditKeepRows)
		}
	}
}

// pruneSystemLogs 只保留最近 keep 条系统日志。
// system_logs 原本无上限（历史只有同步事件，量小）；审计接上后每次保存都写，
// 不清理会无界增长。面板只读最近 50 条，留 2000 条足够回溯。
func (db *DB) pruneSystemLogs(keep int) {
	if keep <= 0 {
		return
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	_, _ = db.conn.Exec(`DELETE FROM system_logs WHERE id NOT IN (
		SELECT id FROM system_logs ORDER BY id DESC LIMIT ?)`, keep)
}

// auditDetail 把 key=value 片段拼成 detail（跳过空值，避免 "alias=" 噪音）。
func auditDetail(pairs ...string) string {
	out := make([]string, 0, len(pairs))
	for _, p := range pairs {
		if strings.TrimSpace(p) == "" {
			continue
		}
		out = append(out, p)
	}
	return strings.Join(out, " ")
}
