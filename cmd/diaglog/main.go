// diaglog 是按 request_id 串联日志事件的诊断工具（见 README「诊断日志工具」）。
// 读 request_logs/log_events，把一次请求从收到到转发、上游响应、客户端响应
// 的全过程按时间顺序打出来，排查某次具体请求去哪了比翻 JSON 日志行快得多。
//
// 用法：
//
//	go build -o diaglog.exe ./cmd/diaglog
//	./diaglog.exe                              # 最近 3 条请求（不筛选）
//	./diaglog.exe -contains "某段用户输入"       # 最近 3 条 REQUEST_RECEIVED 命中该子串的请求
//	./diaglog.exe -request-id req-20261201-...  # 直接按 request_id 查
//	./diaglog.exe -db /path/to/gateway.db -limit 10
//
// -db 默认跟 APIGATEWAY_DATA_DIR 对齐（容器部署下数据库在数据卷里，不在 cwd）。
package main

import (
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

func defaultDBPath() string {
	if dir := strings.TrimSpace(os.Getenv("APIGATEWAY_DATA_DIR")); dir != "" {
		return filepath.Join(dir, "gateway.db")
	}
	return "gateway.db"
}

func main() {
	dbPath := flag.String("db", defaultDBPath(), "SQLite 数据库路径（默认跟 APIGATEWAY_DATA_DIR 对齐）")
	contains := flag.String("contains", "", `只看 REQUEST_RECEIVED.data 包含该子串的请求（原样子串匹配，不是正则；留空 = 不筛选，直接取最近 N 条）`)
	requestID := flag.String("request-id", "", "直接按 request_id 查，忽略 -contains/-limit")
	limit := flag.Int("limit", 3, "最多展示多少条请求")
	flag.Parse()

	conn, err := sql.Open("sqlite", *dbPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer conn.Close()

	var rows *sql.Rows
	switch {
	case *requestID != "":
		rows, err = conn.Query(`
			SELECT request_id, event_type, timestamp, data
			FROM log_events WHERE request_id = ?
			ORDER BY timestamp`, *requestID)
	case *contains != "":
		rows, err = conn.Query(`
			SELECT e.request_id, e.event_type, e.timestamp, e.data
			FROM log_events e
			WHERE e.request_id IN (
				SELECT request_id FROM log_events
				WHERE event_type='REQUEST_RECEIVED' AND data LIKE '%' || ? || '%'
				ORDER BY timestamp DESC LIMIT ?
			)
			ORDER BY e.request_id, e.timestamp`, *contains, *limit)
	default:
		rows, err = conn.Query(`
			SELECT e.request_id, e.event_type, e.timestamp, e.data
			FROM log_events e
			WHERE e.request_id IN (
				SELECT DISTINCT request_id FROM log_events
				ORDER BY timestamp DESC LIMIT ?
			)
			ORDER BY e.request_id, e.timestamp`, *limit)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "query:", err)
		os.Exit(1)
	}
	defer rows.Close()

	prevReq := ""
	count := 0
	for rows.Next() {
		var reqID, evtType, ts, dataStr string
		if err := rows.Scan(&reqID, &evtType, &ts, &dataStr); err != nil {
			fmt.Fprintln(os.Stderr, "scan:", err)
			break
		}

		if reqID != prevReq {
			fmt.Printf("\n========== request_id=%s ==========\n", reqID)
			prevReq = reqID
			count++
		}

		var data map[string]interface{}
		if err := json.Unmarshal([]byte(dataStr), &data); err != nil {
			fmt.Printf("  [%s] %s (unparsable event data: %v)\n", evtType, ts, err)
			continue
		}

		fmt.Printf("  [%s] %s\n", evtType, ts)

		switch evtType {
		case "REQUEST_RECEIVED":
			fmt.Printf("    path=%v\n", data["request_path"])
			body, _ := data["request_body"].(string)
			var rb map[string]interface{}
			if json.Unmarshal([]byte(body), &rb) == nil {
				fmt.Printf("    model=%v  stream=%v\n", rb["model"], rb["stream"])
			}
		case "UPSTREAM_SENT":
			fmt.Printf("    rapi=%v  url=%v  retry=%v\n", data["selected_rapi"], data["upstream_url"], data["retry_count"])
			body, _ := data["upstream_body"].(string)
			var ub map[string]interface{}
			if json.Unmarshal([]byte(body), &ub) == nil {
				fmt.Printf("    upstream_model=%v  stream=%v\n", ub["model"], ub["stream"])
			}
		case "UPSTREAM_RESPONSE":
			fmt.Printf("    status=%v  latency=%vms  finish=%v\n", data["response_status"], data["latency_ms"], data["finish_reason"])
			resp, _ := data["response_body"].(string)
			if len(resp) > 300 {
				resp = "..." + resp[len(resp)-300:]
			}
			fmt.Printf("    body_tail: %s\n", resp)
		case "CLIENT_RESPONSE":
			fmt.Printf("    status=%v  latency=%vms  fallback=%v\n", data["response_status"], data["latency_ms"], data["fallback_used"])
		case "ERROR":
			fmt.Printf("    stage=%v  msg=%v\n", data["stage"], data["error_message"])
		}
	}
	if count == 0 {
		fmt.Println("(no matching request found)")
	}
}
