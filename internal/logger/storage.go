package logger

import (
	"database/sql"
	"encoding/json"
	"time"

	"gateway/internal/db"
)

type LogStorage struct {
	db *db.DB
}

func NewLogStorage(db *db.DB) *LogStorage {
	return &LogStorage{db: db}
}

func (s *LogStorage) InitTables() error {
	_, err := s.db.Conn().Exec(`
		CREATE TABLE IF NOT EXISTS sessions (
			id TEXT PRIMARY KEY,
			client_ip TEXT,
			client_port INTEGER,
			started_at DATETIME,
			ended_at DATETIME,
			total_requests INTEGER DEFAULT 0,
			last_request_at DATETIME
		);

		CREATE TABLE IF NOT EXISTS request_logs (
			id TEXT PRIMARY KEY,
			session_id TEXT,
			timestamp DATETIME,
			client_ip TEXT,
			request_method TEXT,
			request_path TEXT,
			request_headers TEXT,
			request_body TEXT,
			req_max_tokens INTEGER DEFAULT 0,
			lapi_alias TEXT,
			matched_rapis TEXT,
			selected_rapi TEXT,
			upstream_url TEXT,
			upstream_headers TEXT,
			upstream_body TEXT,
			response_status INTEGER,
			response_headers TEXT,
			response_body TEXT,
			latency_ms INTEGER,
			tokens_used INTEGER,
			finish_reason TEXT,
			error_message TEXT,
			retry_count INTEGER DEFAULT 0,
			fallback_used BOOLEAN DEFAULT FALSE,
			status TEXT DEFAULT 'pending',
			completed_at DATETIME,
			input_tokens INTEGER DEFAULT 0,
			output_tokens INTEGER DEFAULT 0,
			cached_tokens INTEGER DEFAULT 0,
			ttft_ms INTEGER DEFAULT 0,
			rest_latency_ms INTEGER DEFAULT 0,
			selected_key_id INTEGER DEFAULT 0,
			selected_platform_id INTEGER DEFAULT 0
		);

		CREATE TABLE IF NOT EXISTS log_events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			request_id TEXT,
			event_type TEXT,
			timestamp DATETIME,
			data TEXT,
			FOREIGN KEY (request_id) REFERENCES request_logs(id)
		);

		CREATE INDEX IF NOT EXISTS idx_sessions_client ON sessions(client_ip);
		CREATE INDEX IF NOT EXISTS idx_sessions_started ON sessions(started_at);
		CREATE INDEX IF NOT EXISTS idx_logs_session ON request_logs(session_id);
		CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON request_logs(timestamp);
		CREATE INDEX IF NOT EXISTS idx_logs_lapi ON request_logs(lapi_alias);
		CREATE INDEX IF NOT EXISTS idx_logs_rapi ON request_logs(selected_rapi);
		CREATE INDEX IF NOT EXISTS idx_logs_status ON request_logs(status);
		CREATE INDEX IF NOT EXISTS idx_logs_finish_reason ON request_logs(finish_reason);
		-- log_events 只有外键没有索引：请求详情按 request_id 查、清理按 request_id
		-- 子查询删，都会全表扫描（每个请求约 5 行事件）。老库首次启动会建一次索引。
		CREATE INDEX IF NOT EXISTS idx_log_events_request ON log_events(request_id);
	`)
	if err != nil {
		return err
	}
	// Migrate existing DB: add new columns if they don't exist yet.
	for _, col := range []string{
		"ALTER TABLE request_logs ADD COLUMN req_max_tokens INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN finish_reason TEXT",
		// 2026-09 指标埋点：token 明细 / TTFT / 剩余延迟 / 实际使用的 key 与平台。
		"ALTER TABLE request_logs ADD COLUMN input_tokens INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN output_tokens INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN cached_tokens INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN ttft_ms INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN rest_latency_ms INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN selected_key_id INTEGER DEFAULT 0",
		"ALTER TABLE request_logs ADD COLUMN selected_platform_id INTEGER DEFAULT 0",
	} {
		// 已存在的列会报 "duplicate column" —— 这是预期的（幂等迁移），故意忽略。
		s.db.Conn().Exec(col) //nolint:errcheck
	}
	return nil
}

// SaveSession 记录会话开始。ON CONFLICT DO NOTHING：会话的落库都是异步
// goroutine，FinishSession 可能先于它执行（短连接），此时不能用开始时的
// 快照把已写入的结束状态覆盖回去。
func (s *LogStorage) SaveSession(session *Session) error {
	_, err := s.db.Conn().Exec(`
		INSERT INTO sessions (id, client_ip, client_port, started_at, ended_at, total_requests, last_request_at)
		VALUES (?, ?, ?, ?, NULL, ?, ?)
		ON CONFLICT(id) DO NOTHING
	`, session.ID, session.ClientIP, session.ClientPort, session.StartedAt, session.TotalRequests, nullTime(session.LastRequestAt))
	return err
}

// FinishSession 以 upsert 写入会话的最终状态（结束时间 + 请求数）。与
// SaveSession 的执行先后无关：行不存在就整行插入，存在就更新结束字段。
// 旧实现 EndSession 是纯 UPDATE，若它先于 INSERT 执行就静默落空，
// ended_at 永远为空，清理条件也就永远匹配不到。
func (s *LogStorage) FinishSession(session Session) error {
	_, err := s.db.Conn().Exec(`
		INSERT INTO sessions (id, client_ip, client_port, started_at, ended_at, total_requests, last_request_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			ended_at        = excluded.ended_at,
			total_requests  = excluded.total_requests,
			last_request_at = excluded.last_request_at
	`, session.ID, session.ClientIP, session.ClientPort, session.StartedAt, session.EndedAt,
		session.TotalRequests, nullTime(session.LastRequestAt))
	return err
}

// UpdateSessionStats 写入会话的累计请求数（绝对值，非 +1）。行还不存在时
// 是 no-op —— 最终值由 FinishSession 兜底。
func (s *LogStorage) UpdateSessionStats(sessionID string, totalRequests int, lastRequestAt time.Time) error {
	_, err := s.db.Conn().Exec(`
		UPDATE sessions SET total_requests = ?, last_request_at = ? WHERE id = ?
	`, totalRequests, nullTime(lastRequestAt), sessionID)
	return err
}

// nullTime 把零值时间写成 NULL，而不是 "0001-01-01"（字符串比较会让零值
// 时间永远"早于"任何清理截止点）。
func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func (s *LogStorage) SaveRequestLog(log *RequestLog) error {
	_, err := s.db.Conn().Exec(`
		INSERT INTO request_logs (
			id, session_id, timestamp, client_ip, request_method, request_path,
			request_headers, request_body, req_max_tokens, lapi_alias, matched_rapis, selected_rapi,
			upstream_url, upstream_headers, upstream_body, response_status,
			response_headers, response_body, latency_ms, tokens_used, finish_reason, error_message,
			retry_count, fallback_used, status, completed_at,
			input_tokens, output_tokens, cached_tokens, ttft_ms, rest_latency_ms, selected_key_id, selected_platform_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			session_id      = CASE WHEN excluded.session_id      != '' THEN excluded.session_id      ELSE request_logs.session_id      END,
			client_ip       = CASE WHEN excluded.client_ip       != '' THEN excluded.client_ip       ELSE request_logs.client_ip       END,
			request_method  = CASE WHEN excluded.request_method  != '' THEN excluded.request_method  ELSE request_logs.request_method  END,
			request_path    = CASE WHEN excluded.request_path    != '' THEN excluded.request_path    ELSE request_logs.request_path    END,
			request_headers = CASE WHEN excluded.request_headers != '' THEN excluded.request_headers ELSE request_logs.request_headers END,
			request_body    = CASE WHEN excluded.request_body    != '' THEN excluded.request_body    ELSE request_logs.request_body    END,
			req_max_tokens  = CASE WHEN excluded.req_max_tokens   > 0  THEN excluded.req_max_tokens   ELSE request_logs.req_max_tokens  END,
			lapi_alias      = CASE WHEN excluded.lapi_alias      != '' THEN excluded.lapi_alias      ELSE request_logs.lapi_alias      END,
			matched_rapis   = CASE WHEN excluded.matched_rapis   != '' THEN excluded.matched_rapis   ELSE request_logs.matched_rapis   END,
			selected_rapi   = CASE WHEN excluded.selected_rapi   != '' THEN excluded.selected_rapi   ELSE request_logs.selected_rapi   END,
			upstream_url    = CASE WHEN excluded.upstream_url    != '' THEN excluded.upstream_url    ELSE request_logs.upstream_url    END,
			upstream_headers= CASE WHEN excluded.upstream_headers!= '' THEN excluded.upstream_headers ELSE request_logs.upstream_headers END,
			upstream_body   = CASE WHEN excluded.upstream_body   != '' THEN excluded.upstream_body   ELSE request_logs.upstream_body   END,
			response_status = CASE WHEN excluded.response_status  > 0  THEN excluded.response_status  ELSE request_logs.response_status  END,
			response_headers= CASE WHEN excluded.response_headers!= '' THEN excluded.response_headers ELSE request_logs.response_headers END,
			response_body   = CASE WHEN excluded.response_body   != '' THEN excluded.response_body   ELSE request_logs.response_body   END,
			latency_ms      = CASE WHEN excluded.latency_ms       > 0  THEN excluded.latency_ms       ELSE request_logs.latency_ms       END,
			tokens_used     = CASE WHEN excluded.tokens_used      > 0  THEN excluded.tokens_used      ELSE request_logs.tokens_used      END,
			finish_reason   = CASE WHEN excluded.finish_reason   != '' THEN excluded.finish_reason   ELSE request_logs.finish_reason   END,
			error_message   = CASE WHEN excluded.error_message   != '' THEN excluded.error_message   ELSE request_logs.error_message   END,
			retry_count     = CASE WHEN excluded.retry_count      > 0  THEN excluded.retry_count      ELSE request_logs.retry_count      END,
			fallback_used   = CASE WHEN excluded.fallback_used         THEN excluded.fallback_used    ELSE request_logs.fallback_used    END,
			status          = CASE WHEN excluded.status NOT IN ('', 'pending') THEN excluded.status   ELSE request_logs.status          END,
			completed_at    = CASE WHEN excluded.status NOT IN ('', 'pending') THEN excluded.completed_at ELSE request_logs.completed_at END,
			input_tokens        = CASE WHEN excluded.input_tokens        > 0 THEN excluded.input_tokens        ELSE request_logs.input_tokens        END,
			output_tokens       = CASE WHEN excluded.output_tokens       > 0 THEN excluded.output_tokens       ELSE request_logs.output_tokens       END,
			cached_tokens       = CASE WHEN excluded.cached_tokens       > 0 THEN excluded.cached_tokens       ELSE request_logs.cached_tokens       END,
			ttft_ms             = CASE WHEN excluded.ttft_ms             > 0 THEN excluded.ttft_ms             ELSE request_logs.ttft_ms             END,
			rest_latency_ms     = CASE WHEN excluded.rest_latency_ms     > 0 THEN excluded.rest_latency_ms     ELSE request_logs.rest_latency_ms     END,
			selected_key_id     = CASE WHEN excluded.selected_key_id     > 0 THEN excluded.selected_key_id     ELSE request_logs.selected_key_id     END,
			selected_platform_id= CASE WHEN excluded.selected_platform_id > 0 THEN excluded.selected_platform_id ELSE request_logs.selected_platform_id END
	`,
		log.ID, log.SessionID, log.Timestamp, log.ClientIP, log.RequestMethod, log.RequestPath,
		log.RequestHeaders, log.RequestBody, log.ReqMaxTokens, log.LapiAlias, log.MatchedRAPIs, log.SelectedRAPI,
		log.UpstreamURL, log.UpstreamHeaders, log.UpstreamBody, log.ResponseStatus,
		log.ResponseHeaders, log.ResponseBody, log.LatencyMS, log.TokensUsed, log.FinishReason, log.ErrorMessage,
		log.RetryCount, log.FallbackUsed, log.Status, log.CompletedAt,
		log.InputTokens, log.OutputTokens, log.CachedTokens, log.TTFTMS, log.RestLatencyMS,
		log.SelectedKeyID, log.SelectedPlatformID,
	)
	return err
}

func (s *LogStorage) AppendEvent(requestID string, event *LogEvent) error {
	eventType := event.EventType.String()
	var dataStr string
	if event.Data != nil {
		if bytes, err := json.Marshal(event.Data); err == nil {
			dataStr = string(bytes)
		}
	}
	_, err := s.db.Conn().Exec(`
		INSERT INTO log_events (request_id, event_type, timestamp, data)
		VALUES (?, ?, ?, ?)
	`, requestID, eventType, event.Timestamp, dataStr)
	return err
}

type SessionFilter struct {
	ClientIP  string
	StartTime time.Time
	EndTime   time.Time
	Limit     int
	Offset    int
}

func (s *LogStorage) GetSessions(filter SessionFilter) ([]Session, error) {
	query := `SELECT id, client_ip, client_port, started_at, ended_at, total_requests, last_request_at FROM sessions WHERE 1=1`
	args := []interface{}{}

	if filter.ClientIP != "" {
		query += ` AND client_ip = ?`
		args = append(args, filter.ClientIP)
	}
	if !filter.StartTime.IsZero() {
		query += ` AND started_at >= ?`
		args = append(args, filter.StartTime)
	}
	if !filter.EndTime.IsZero() {
		query += ` AND started_at <= ?`
		args = append(args, filter.EndTime)
	}

	query += ` ORDER BY started_at DESC LIMIT ? OFFSET ?`
	args = append(args, filter.Limit, filter.Offset)

	rows, err := s.db.Conn().Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	sessions := make([]Session, 0)
	for rows.Next() {
		var session Session
		var endedAt, lastRequestAt sql.NullTime
		err := rows.Scan(&session.ID, &session.ClientIP, &session.ClientPort, &session.StartedAt, &endedAt, &session.TotalRequests, &lastRequestAt)
		if err != nil {
			return nil, err
		}
		if endedAt.Valid {
			session.EndedAt = endedAt.Time
		}
		if lastRequestAt.Valid {
			session.LastRequestAt = lastRequestAt.Time
		}
		sessions = append(sessions, session)
	}
	return sessions, nil
}

type RequestLogFilter struct {
	SessionID    string
	RequestID    string
	LapiAlias    string
	SelectedRAPI string
	Status       string
	StartTime    time.Time
	EndTime      time.Time
	Limit        int
	Offset       int
}

// requestLogCols is the canonical request_logs SELECT column list (insert
// order of SaveRequestLog). Keep scanRequestLog in sync with it.
const requestLogCols = `id, session_id, timestamp, client_ip, request_method, request_path,
	request_headers, request_body, req_max_tokens, lapi_alias, matched_rapis, selected_rapi,
	upstream_url, upstream_headers, upstream_body, response_status,
	response_headers, response_body, latency_ms, tokens_used, finish_reason, error_message,
	retry_count, fallback_used, status, completed_at,
	input_tokens, output_tokens, cached_tokens, ttft_ms, rest_latency_ms, selected_key_id, selected_platform_id`

// scanRequestLog scans one request_logs row (requestLogCols order) into a RequestLog.
func scanRequestLog(rows *sql.Rows) (*RequestLog, error) {
	var log RequestLog
	var completedAt sql.NullTime
	err := rows.Scan(
		&log.ID, &log.SessionID, &log.Timestamp, &log.ClientIP, &log.RequestMethod, &log.RequestPath,
		&log.RequestHeaders, &log.RequestBody, &log.ReqMaxTokens, &log.LapiAlias, &log.MatchedRAPIs, &log.SelectedRAPI,
		&log.UpstreamURL, &log.UpstreamHeaders, &log.UpstreamBody, &log.ResponseStatus,
		&log.ResponseHeaders, &log.ResponseBody, &log.LatencyMS, &log.TokensUsed, &log.FinishReason, &log.ErrorMessage,
		&log.RetryCount, &log.FallbackUsed, &log.Status, &completedAt,
		&log.InputTokens, &log.OutputTokens, &log.CachedTokens, &log.TTFTMS, &log.RestLatencyMS,
		&log.SelectedKeyID, &log.SelectedPlatformID,
	)
	if err != nil {
		return nil, err
	}
	if completedAt.Valid {
		log.CompletedAt = completedAt.Time
	}
	return &log, nil
}

func (s *LogStorage) GetRequestLogs(filter RequestLogFilter) ([]RequestLog, error) {
	query := `SELECT ` + requestLogCols + ` FROM request_logs WHERE 1=1`
	args := []interface{}{}

	if filter.SessionID != "" {
		query += ` AND session_id = ?`
		args = append(args, filter.SessionID)
	}
	if filter.RequestID != "" {
		query += ` AND id = ?`
		args = append(args, filter.RequestID)
	}
	if filter.LapiAlias != "" {
		query += ` AND lapi_alias = ?`
		args = append(args, filter.LapiAlias)
	}
	if filter.SelectedRAPI != "" {
		query += ` AND selected_rapi = ?`
		args = append(args, filter.SelectedRAPI)
	}
	if filter.Status != "" {
		query += ` AND status = ?`
		args = append(args, filter.Status)
	}
	if !filter.StartTime.IsZero() {
		query += ` AND timestamp >= ?`
		args = append(args, filter.StartTime)
	}
	if !filter.EndTime.IsZero() {
		query += ` AND timestamp <= ?`
		args = append(args, filter.EndTime)
	}

	query += ` ORDER BY timestamp DESC LIMIT ? OFFSET ?`
	args = append(args, filter.Limit, filter.Offset)

	rows, err := s.db.Conn().Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	logs := make([]RequestLog, 0)
	for rows.Next() {
		lg, err := scanRequestLog(rows)
		if err != nil {
			return nil, err
		}
		logs = append(logs, *lg)
	}
	return logs, nil
}

func (s *LogStorage) GetRequestDetail(requestID string) (*RequestLog, error) {
	var log RequestLog
	var completedAt sql.NullTime

	err := s.db.Conn().QueryRow(`
		SELECT `+requestLogCols+`
		FROM request_logs WHERE id = ?
	`, requestID).Scan(
		&log.ID, &log.SessionID, &log.Timestamp, &log.ClientIP, &log.RequestMethod, &log.RequestPath,
		&log.RequestHeaders, &log.RequestBody, &log.ReqMaxTokens, &log.LapiAlias, &log.MatchedRAPIs, &log.SelectedRAPI,
		&log.UpstreamURL, &log.UpstreamHeaders, &log.UpstreamBody, &log.ResponseStatus,
		&log.ResponseHeaders, &log.ResponseBody, &log.LatencyMS, &log.TokensUsed, &log.FinishReason, &log.ErrorMessage,
		&log.RetryCount, &log.FallbackUsed, &log.Status, &completedAt,
		&log.InputTokens, &log.OutputTokens, &log.CachedTokens, &log.TTFTMS, &log.RestLatencyMS,
		&log.SelectedKeyID, &log.SelectedPlatformID,
	)
	if err != nil {
		return nil, err
	}
	if completedAt.Valid {
		log.CompletedAt = completedAt.Time
	}

	// Query events
	log.Events = make([]LogEvent, 0)
	rows, err := s.db.Conn().Query(`
		SELECT event_type, timestamp, data FROM log_events WHERE request_id = ? ORDER BY timestamp
	`, requestID)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var event LogEvent
			var eventTypeStr string
			var dataStr sql.NullString
			err := rows.Scan(&eventTypeStr, &event.Timestamp, &dataStr)
			if err != nil {
				continue
			}
			event.RequestID = requestID
			event.EventType = ParseEventType(eventTypeStr)
			if dataStr.Valid && dataStr.String != "" {
				var dataMap map[string]interface{}
				if err := json.Unmarshal([]byte(dataStr.String), &dataMap); err == nil {
					event.Data = dataMap
				} else {
					event.Data = map[string]interface{}{"raw": dataStr.String}
				}
			}
			log.Events = append(log.Events, event)
		}
	}

	return &log, nil
}

func ParseEventType(s string) EventType {
	switch s {
	case "REQUEST_RECEIVED":
		return REQUEST_RECEIVED
	case "ROUTING_DECISION":
		return ROUTING_DECISION
	case "UPSTREAM_SENT":
		return UPSTREAM_SENT
	case "UPSTREAM_RESPONSE":
		return UPSTREAM_RESPONSE
	case "CLIENT_RESPONSE":
		return CLIENT_RESPONSE
	case "ERROR":
		return ERROR
	default:
		return -1
	}
}

func (s *LogStorage) CleanupOldRecords(maxAgeDays int, maxRecords int) error {
	tx, err := s.db.Conn().Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	cutoffTime := time.Now().Add(-time.Duration(maxAgeDays) * 24 * time.Hour)
	_, err = tx.Exec(`DELETE FROM log_events WHERE request_id IN (SELECT id FROM request_logs WHERE timestamp < ?)`, cutoffTime)
	if err != nil {
		return err
	}

	_, err = tx.Exec(`DELETE FROM request_logs WHERE timestamp < ?`, cutoffTime)
	if err != nil {
		return err
	}

	// 会话按开始时间过期。旧条件 "ended_at < ? AND total_requests = 0" 让所有
	// 发过请求的会话永不删除，表无限增长。仍在线的超长连接即使被删，关闭时
	// FinishSession 的 upsert 也会把它补回来。
	_, err = tx.Exec(`DELETE FROM sessions WHERE started_at < ?`, cutoffTime)
	if err != nil {
		return err
	}

	if maxRecords > 0 {
		// Bug 8.10: delete log_events for orphaned request_logs before deleting the parent rows.
		_, err = tx.Exec(`DELETE FROM log_events WHERE request_id NOT IN (SELECT id FROM request_logs ORDER BY timestamp DESC LIMIT ?)`, maxRecords)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`DELETE FROM request_logs WHERE id NOT IN (SELECT id FROM request_logs ORDER BY timestamp DESC LIMIT ?)`, maxRecords)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`DELETE FROM sessions WHERE id NOT IN (SELECT id FROM sessions ORDER BY started_at DESC LIMIT ?)`, maxRecords)
		if err != nil {
			return err
		}
	}

	return tx.Commit()
}

func (s *LogStorage) GetSessionCount() (int, error) {
	var count int
	err := s.db.Conn().QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&count)
	return count, err
}

func (s *LogStorage) GetRequestLogCount() (int, error) {
	var count int
	err := s.db.Conn().QueryRow(`SELECT COUNT(*) FROM request_logs`).Scan(&count)
	return count, err
}
