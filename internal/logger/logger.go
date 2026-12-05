package logger

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type Logger struct {
	eventQueue chan LogEvent
	worker     *LogWorker
	Storage    *LogStorage
	config     LogConfig
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	// closed is set before eventQueue is closed so that concurrent RecordEvent callers
	// can early-return instead of sending on a closed channel (which always panics,
	// even under select/default — select only guards the "no receiver" case, not closed).
	closed atomic.Bool
	// droppedCount counts log events that were dropped because the event queue was full.
	droppedCount atomic.Int64

	// 进程内流量计数（见 TrafficCounters）。在 Record* 入队之前累加，因此不受
	// 事件队列丢弃与日志清理的影响 —— /metrics 不再为它全表扫描 request_logs。
	startTime     time.Time
	reqSuccess    atomic.Int64
	reqFailed     atomic.Int64
	reqOther      atomic.Int64
	tokInput      atomic.Int64
	tokOutput     atomic.Int64
	tokCached     atomic.Int64
	retryTotal    atomic.Int64
	fallbackTotal atomic.Int64
}

// TrafficCounters 是进程内单调递增的流量计数，符合 Prometheus counter 语义：
// 只增不减，进程重启归零（由 StartTime / process_start_time 标识重置）。
// 旧实现从 request_logs 现场 SUM：日志一清理计数就"倒退"，被 Prometheus
// 当成 reset 产生 rate() 尖峰；且每次抓取都要全表扫描、阻塞单连接 SQLite。
//
// 口径：Success = 客户端响应 2xx；Failed = >=400（含 499 客户端断开）；
// Other = 其余（1xx/3xx/未知）；RetryTotal = 首次之后的上游尝试次数；
// FallbackTotal = 走了非首选 RAPI 的请求数。
type TrafficCounters struct {
	StartTime       time.Time
	SuccessRequests int64
	FailedRequests  int64
	OtherRequests   int64
	InputTokens     int64
	OutputTokens    int64
	CachedTokens    int64
	RetryTotal      int64
	FallbackTotal   int64
}

// Counters 返回当前流量计数快照。
func (l *Logger) Counters() TrafficCounters {
	return TrafficCounters{
		StartTime:       l.startTime,
		SuccessRequests: l.reqSuccess.Load(),
		FailedRequests:  l.reqFailed.Load(),
		OtherRequests:   l.reqOther.Load(),
		InputTokens:     l.tokInput.Load(),
		OutputTokens:    l.tokOutput.Load(),
		CachedTokens:    l.tokCached.Load(),
		RetryTotal:      l.retryTotal.Load(),
		FallbackTotal:   l.fallbackTotal.Load(),
	}
}

type LogWorker struct {
	logger  *Logger
	batch   []LogEvent
	batchMu sync.Mutex
	timer   *time.Timer
}

func NewLogger(storage *LogStorage, config LogConfig) *Logger {
	ctx, cancel := context.WithCancel(context.Background())
	logger := &Logger{
		eventQueue: make(chan LogEvent, config.QueueCapacity),
		Storage:    storage,
		config:     config,
		ctx:        ctx,
		cancel:     cancel,
		startTime:  time.Now(),
	}
	logger.worker = &LogWorker{logger: logger}
	return logger
}

func (l *Logger) Start() {
	l.wg.Add(1)
	go l.worker.run()

	if l.config.CleanupInterval > 0 {
		l.wg.Add(1)
		go l.startCleanup()
	}
}

func (l *Logger) Stop() {
	// Set the closed flag FIRST so concurrent RecordEvent callers early-return before
	// we close the channel. Sending on a closed channel always panics; select/default
	// only guards the "no receiver ready" case, not "closed". There is still a tiny
	// window between the flag check and the send in RecordEvent, so RecordEvent also
	// defers a recover() as a belt-and-braces guard against that race.
	l.closed.Store(true)
	// 1) Close the queue so the worker drains remaining events and exits.
	// 2) Cancel context so the cleanup goroutine exits.
	// 3) Wait for both. Order matters: cancel alone would not drain the queue.
	close(l.eventQueue)
	l.cancel()
	l.wg.Wait()
}

func (l *Logger) RecordEvent(event LogEvent) {
	if l.closed.Load() {
		// Logger is shutting down and the queue is (about to be) closed — drop silently.
		return
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	// Guard against the race between the closed.Load() check above and the send below:
	// if Stop() flips the flag and closes the channel right after our check, the send
	// would panic. recover() turns that into a silent drop, which is the correct
	// behaviour during shutdown (we must not crash the gateway for a lost log line).
	defer func() { _ = recover() }()

	select {
	case l.eventQueue <- event:
	default:
		// 队列满：丢弃并计数。计数本身不是可有可无的 —— 这段曾经是 no-op，
		// 事件静默丢失且零可观测性，面板只会看到请求永远卡在 "pending"，
		// 完全看不出是日志在堆积。/api/status 靠这个数暴露日志数据丢失。
		// 原来的 dropEvent(queueSize, counter) 包装只做这一件事且从不读
		// queueSize，已内联。
		l.droppedCount.Add(1)
	}
}

// DroppedEvents returns the number of log events that have been dropped because the
// event queue was full (or the logger was shutting down). Useful for observability —
// a non-zero value indicates the queue capacity should be increased or the worker is
// not keeping up.
func (l *Logger) DroppedEvents() int64 {
	return l.droppedCount.Load()
}

func (l *Logger) RecordRequestReceived(requestID, sessionID, clientIP, method, path string, headers map[string]string, body string) {
	if requestID == "" {
		requestID = NewRequestID()
	}
	event := LogEvent{
		RequestID: requestID,
		SessionID: sessionID,
		EventType: REQUEST_RECEIVED,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"client_ip":       clientIP,
			"request_method":  method,
			"request_path":    path,
			"request_headers": headers,
			"request_body":    l.bodyOrPlaceholder(body),
		},
	}
	l.RecordEvent(event)
}

func (l *Logger) RecordRoutingDecision(requestID, lapiAlias string, matchedRAPIs []string) {
	matchedJSON, _ := json.Marshal(matchedRAPIs)
	event := LogEvent{
		RequestID: requestID,
		EventType: ROUTING_DECISION,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"lapi_alias":    lapiAlias,
			"matched_rapis": string(matchedJSON),
		},
	}
	l.RecordEvent(event)
}

func (l *Logger) RecordUpstreamSent(requestID, selectedRAPI, upstreamURL string, headers map[string]string, body string, retryCount int, selectedKeyID int64, selectedPlatformID int64) {
	if retryCount > 0 {
		l.retryTotal.Add(1)
	}
	event := LogEvent{
		RequestID: requestID,
		EventType: UPSTREAM_SENT,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"selected_rapi":        selectedRAPI,
			"upstream_url":         upstreamURL,
			"upstream_headers":     headers,
			"upstream_body":        l.bodyOrPlaceholder(body),
			"retry_count":          retryCount,
			"selected_key_id":      selectedKeyID,
			"selected_platform_id": selectedPlatformID,
		},
	}
	l.RecordEvent(event)
}

// UsageDetail carries the per-request token breakdown parsed from the upstream
// response (three-protocol). Zero fields mean "not reported by upstream".
type UsageDetail struct {
	Input  int
	Output int
	Cached int
}

func (l *Logger) RecordUpstreamResponseDetail(requestID string, statusCode int, headers map[string]string, body string, latencyMS, ttftMS, tokensUsed, inputTokens, outputTokens, cachedTokens int) {
	if inputTokens > 0 {
		l.tokInput.Add(int64(inputTokens))
	}
	if outputTokens > 0 {
		l.tokOutput.Add(int64(outputTokens))
	}
	if cachedTokens > 0 {
		l.tokCached.Add(int64(cachedTokens))
	}
	event := LogEvent{
		RequestID: requestID,
		EventType: UPSTREAM_RESPONSE,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"response_status":  statusCode,
			"response_headers": headers,
			"response_body":    l.bodyOrPlaceholder(body),
			"latency_ms":       latencyMS,
			"ttft_ms":          ttftMS,
			"tokens_used":      tokensUsed,
			"input_tokens":     inputTokens,
			"output_tokens":    outputTokens,
			"cached_tokens":    cachedTokens,
		},
	}
	l.RecordEvent(event)
}

func (l *Logger) RecordUpstreamResponse(requestID string, statusCode int, headers map[string]string, body string, latencyMS, tokensUsed int) {
	event := LogEvent{
		RequestID: requestID,
		EventType: UPSTREAM_RESPONSE,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"response_status":  statusCode,
			"response_headers": headers,
			"response_body":    l.bodyOrPlaceholder(body),
			"latency_ms":       latencyMS,
			"tokens_used":      tokensUsed,
		},
	}
	l.RecordEvent(event)
}

func (l *Logger) RecordClientResponse(requestID string, statusCode int, latencyMS int, fallbackUsed bool) {
	switch {
	case statusCode >= 200 && statusCode <= 299:
		l.reqSuccess.Add(1)
	case statusCode >= 400:
		l.reqFailed.Add(1)
	default:
		l.reqOther.Add(1)
	}
	if fallbackUsed {
		l.fallbackTotal.Add(1)
	}
	event := LogEvent{
		RequestID: requestID,
		EventType: CLIENT_RESPONSE,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"response_status": statusCode,
			"latency_ms":      latencyMS,
			"fallback_used":   fallbackUsed,
		},
	}
	l.RecordEvent(event)
}

func (l *Logger) RecordError(requestID, message, stage string) {
	event := LogEvent{
		RequestID: requestID,
		EventType: ERROR,
		Timestamp: time.Now(),
		Data: map[string]interface{}{
			"error_message": message,
			"stage":         stage,
		},
	}
	l.RecordEvent(event)
}

func (w *LogWorker) run() {
	defer w.logger.wg.Done()
	w.batch = make([]LogEvent, 0, w.logger.config.BatchSize)
	w.resetTimer()

	// Per-iteration recover (not function-level). A panic in addToBatch /
	// flushBatch / persistBatch (bad event payload, DB write, type assertion in
	// updateRequestLog) used to unwind to a function-level recover, which then
	// returned — the worker goroutine exited. The eventQueue then filled to
	// capacity and RecordEvent silently dropped every subsequent event, so
	// request_logs froze while rapi_metrics (a separate direct write) kept
	// climbing and the dashboard showed empty metrics forever. Catching per
	// iteration keeps the worker alive until Stop(); a bad batch is discarded
	// and the loop continues with the next event.
	for {
		exiting := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					DefaultConsole().Error("logger", "[logger] worker iteration panic recovered", "panic", fmt.Sprint(r))
					// A panic may leave a half-built batch; reset it and the timer so
					// the next iteration starts clean (a bad event is dropped, not retried).
					w.batchMu.Lock()
					w.batch = make([]LogEvent, 0, w.logger.config.BatchSize)
					w.batchMu.Unlock()
					w.resetTimer()
				}
			}()
			select {
			case event, ok := <-w.logger.eventQueue:
				if !ok {
					// Queue closed: drain is complete; flush and exit.
					w.flushBatch()
					exiting = true
					return
				}
				w.addToBatch(event)

			case <-w.timer.C:
				w.flushBatch()
				w.resetTimer()
			}
		}()
		if exiting {
			return
		}
	}
}

func (w *LogWorker) resetTimer() {
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = time.NewTimer(time.Duration(w.logger.config.BatchIntervalMS) * time.Millisecond)
}

func (w *LogWorker) addToBatch(event LogEvent) {
	w.batchMu.Lock()
	w.batch = append(w.batch, event)
	var toFlush []LogEvent
	if len(w.batch) >= w.logger.config.BatchSize {
		// Take ownership of the current batch under the lock so no events are lost.
		// Previously this used `go flushBatch()` + immediate batch reset, which raced
		// and silently dropped every batch that hit BatchSize.
		toFlush = w.batch
		w.batch = make([]LogEvent, 0, w.logger.config.BatchSize)
	}
	w.batchMu.Unlock()

	if toFlush != nil {
		w.persistBatch(toFlush)
	}
}

func (w *LogWorker) flushBatch() {
	w.batchMu.Lock()
	if len(w.batch) == 0 {
		w.batchMu.Unlock()
		return
	}

	batch := w.batch
	w.batch = make([]LogEvent, 0, w.logger.config.BatchSize)
	w.batchMu.Unlock()

	w.persistBatch(batch)
}

func (w *LogWorker) persistBatch(batch []LogEvent) {
	if w.logger.Storage == nil || len(batch) == 0 {
		return
	}

	requestLogs := make(map[string]*RequestLog)

	// First pass: accumulate all events into RequestLog structs.
	for _, event := range batch {
		log, ok := requestLogs[event.RequestID]
		if !ok {
			log = &RequestLog{
				ID:        event.RequestID,
				SessionID: event.SessionID,
				Timestamp: event.Timestamp,
				Status:    "pending",
			}
			requestLogs[event.RequestID] = log
		}
		if event.SessionID != "" && log.SessionID == "" {
			log.SessionID = event.SessionID
		}
		w.updateRequestLog(log, event)
	}

	// Second pass: upsert the parent request_log row first, then append child events.
	// This order is required because log_events has a FK referencing request_logs(id).
	// Keep status="pending" for intermediate batches (REQUEST_RECEIVED / UPSTREAM_*) so
	// the dashboard does not show incomplete requests as completed.
	for _, log := range requestLogs {
		if err := w.logger.Storage.SaveRequestLog(log); err != nil {
			DefaultConsole().Error("logger", "[logger] request log save failed",
				"request_id", log.ID, "error", err.Error())
			saveFailedEvent(log)
			continue
		}
	}

	for _, event := range batch {
		event = compactEventForStorage(event)
		// G601 在 go1.21 语义下是对的：range 变量整轮共享，取地址会别名。
		// 这里安全是因为 AppendEvent 同步 json.Marshal + Exec，从不持有指针，
		// 解引用发生在下一轮覆写 event 之前。
		if err := w.logger.Storage.AppendEvent(event.RequestID, &event); err != nil { //nolint:gosec // G601：见上方注释
			// Child event failure is non-fatal; parent row already has the fields.
			_ = err
		}
	}
}

func (w *LogWorker) updateRequestLog(log *RequestLog, event LogEvent) {
	switch event.EventType {
	case REQUEST_RECEIVED:
		log.ClientIP = getString(event.Data, "client_ip")
		log.RequestMethod = getString(event.Data, "request_method")
		log.RequestPath = getString(event.Data, "request_path")
		log.RequestHeaders = getString(event.Data, "request_headers")
		log.RequestBody = getString(event.Data, "request_body")
		log.ReqMaxTokens = extractMaxTokens(log.RequestBody)

	case ROUTING_DECISION:
		log.LapiAlias = getString(event.Data, "lapi_alias")
		log.MatchedRAPIs = getString(event.Data, "matched_rapis")

	case UPSTREAM_SENT:
		log.SelectedRAPI = getString(event.Data, "selected_rapi")
		log.UpstreamURL = getString(event.Data, "upstream_url")
		log.UpstreamHeaders = getString(event.Data, "upstream_headers")
		log.UpstreamBody = getString(event.Data, "upstream_body")
		log.RetryCount = getInt(event.Data, "retry_count")
		// 每请求实际使用的 key / 平台（指标 4 维度埋点）。
		if v := getInt(event.Data, "selected_key_id"); v > 0 {
			log.SelectedKeyID = int64(v)
		}
		if v := getInt(event.Data, "selected_platform_id"); v > 0 {
			log.SelectedPlatformID = int64(v)
		}

	case UPSTREAM_RESPONSE:
		log.ResponseStatus = getInt(event.Data, "response_status")
		log.ResponseHeaders = getString(event.Data, "response_headers")
		log.ResponseBody = getString(event.Data, "response_body")
		log.LatencyMS = getInt(event.Data, "latency_ms")
		log.TokensUsed = getInt(event.Data, "tokens_used")
		log.FinishReason = extractFinishReason(log.ResponseBody)
		// token 明细 / TTFT / 剩余延迟（>0 才覆盖，事件乱序或缺失时保留旧值）。
		if v := getInt(event.Data, "ttft_ms"); v > 0 {
			log.TTFTMS = v
		}
		if v := getInt(event.Data, "input_tokens"); v > 0 {
			log.InputTokens = v
		}
		if v := getInt(event.Data, "output_tokens"); v > 0 {
			log.OutputTokens = v
		}
		if v := getInt(event.Data, "cached_tokens"); v > 0 {
			log.CachedTokens = v
		}

	case CLIENT_RESPONSE:
		log.ResponseStatus = getInt(event.Data, "response_status")
		log.LatencyMS = getInt(event.Data, "latency_ms")
		log.FallbackUsed = getBool(event.Data, "fallback_used")
		log.Status = "completed"
		log.CompletedAt = event.Timestamp

	case ERROR:
		log.ErrorMessage = getString(event.Data, "error_message")
		log.Status = "failed"
		log.CompletedAt = event.Timestamp
	}
}

// cleanupStartDelay：启动后多久做第一次清理。不立即做是为了不和启动期的
// 迁移/健康重试抢单连接 SQLite；但也绝不能等满一个周期 —— 旧实现首轮要等
// 24h，而网关常被 update.sh / local-update.sh 重启，清理可能一次都轮不到。
const cleanupStartDelay = time.Minute

func (l *Logger) startCleanup() {
	defer l.wg.Done()

	run := func() {
		if l.Storage == nil {
			return
		}
		if err := l.Storage.CleanupOldRecords(l.config.MaxAgeDays, l.config.MaxRecords); err != nil {
			DefaultConsole().Warn("logger", "[LOGGER] cleanup old records failed",
				"error", err.Error())
		}
	}

	first := time.NewTimer(cleanupStartDelay)
	defer first.Stop()
	select {
	case <-first.C:
		run()
	case <-l.ctx.Done():
		return
	}

	ticker := time.NewTicker(time.Duration(l.config.CleanupInterval) * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			run()
		case <-l.ctx.Done():
			return
		}
	}
}

// compactEventForStorage 去掉事件里与 request_logs 列完全重复的大字段。
// REQUEST_RECEIVED 的 request_body 已整份落在 request_logs.request_body，
// 再在 log_events.data 里存一遍会让每条请求的体积翻倍。只返回副本，不改
// 调用方的 map（第一轮 updateRequestLog 已用完原始数据）。
func compactEventForStorage(ev LogEvent) LogEvent {
	if ev.EventType != REQUEST_RECEIVED || ev.Data == nil {
		return ev
	}
	if _, ok := ev.Data["request_body"]; !ok {
		return ev
	}
	data := make(map[string]interface{}, len(ev.Data))
	for k, v := range ev.Data {
		data[k] = v
	}
	data["request_body"] = "[见请求详情 request_body]"
	ev.Data = data
	return ev
}

func NewRequestID() string {
	return "req-" + time.Now().Format("20060102-150405") + "-" + randomHex(4)
}

// randomHex 生成日志用的关联 id 后缀，不参与任何鉴权或访问控制判定；
// request id 撞车最多让两行日志并成一行，不构成安全问题。会话 id 走
// uuid.New()（crypto/rand），密钥走 crypto 包，都不在这里。
func randomHex(n int) string {
	bytes := make([]byte, n)
	for i := range bytes {
		bytes[i] = byte(rand.Intn(256)) //nolint:gosec // G404：非安全用途，见上方注释
	}
	return hex.EncodeToString(bytes)
}

// bodyOrPlaceholder 按 LogBodies 开关决定落库内容：开启时截断，关闭时换成
// 固定占位串（仍写一个非空值，区分"关了"与"上游本来就没返回内容"）。
func (l *Logger) bodyOrPlaceholder(body string) string {
	if !l.config.LogBodies {
		if body == "" {
			return ""
		}
		return "[body logging disabled]"
	}
	return truncateBody(body, l.config.MaxBodySizeKB)
}

func truncateBody(body string, maxKB int) string {
	maxBytes := maxKB * 1024
	if len(body) <= maxBytes {
		return body
	}
	// Truncate on a valid UTF-8 rune boundary. Slicing at an arbitrary byte offset can
	// split a multi-byte rune (e.g. mid-Chinese-character), producing invalid UTF-8 that
	// corrupts later json.Marshal output (replacement chars or errors) and confuses the
	// string-scan extractors (extractMaxTokens/extractFinishReason). Walk back to the
	// start of the last complete rune at or before maxBytes.
	cutoff := maxBytes
	for cutoff > 0 {
		if utf8.RuneStart(body[cutoff]) {
			// body[cutoff] is the first byte of a rune; cutting here keeps runes whole.
			break
		}
		cutoff--
	}
	return body[:cutoff] + " [TRUNCATED]"
}

func getString(data map[string]interface{}, key string) string {
	if val, ok := data[key]; ok {
		if s, ok := val.(string); ok {
			return s
		}
		// headers are stored as map[string]string — serialize to JSON string.
		if b, err := json.Marshal(val); err == nil {
			return string(b)
		}
	}
	return ""
}

// getInt 取出事件里的整数值。必须覆盖 int64：网关的埋点是
// RecordUpstreamSent(requestID, …, keyID int64, platformID int64)，
// 值经 map[string]interface{} 存进去后动态类型就是 int64，只认 int/float64
// 会让 selected_key_id / selected_platform_id 恒落 0（Key 维度指标全空）。
//
// 事件数据在进程内以原始 Go 类型传递（不经过 JSON 往返），所以这里按实际
// 传入类型全量覆盖整型；float64 留给将来可能出现的 JSON 解码场景。
func getInt(data map[string]interface{}, key string) int {
	if val, ok := data[key]; ok {
		switch v := val.(type) {
		case int:
			return v
		case int64:
			return int(v)
		case int32:
			return int(v)
		case float64:
			return int(v)
		case float32:
			return int(v)
		}
	}
	return 0
}

func getBool(data map[string]interface{}, key string) bool {
	if val, ok := data[key]; ok {
		if b, ok := val.(bool); ok {
			return b
		}
	}
	return false
}

// extractMaxTokens pulls the max_tokens integer out of a JSON request body using
// a lightweight string scan — avoids a full json.Unmarshal on the hot path.
func extractMaxTokens(body string) int {
	const key = `"max_tokens"`
	idx := strings.Index(body, key)
	if idx < 0 {
		return 0
	}
	rest := strings.TrimSpace(body[idx+len(key):])
	if len(rest) == 0 || rest[0] != ':' {
		return 0
	}
	rest = strings.TrimSpace(rest[1:])
	// Parse the decimal integer that follows.
	n := 0
	found := false
	for _, c := range rest {
		if c >= '0' && c <= '9' {
			n = n*10 + int(c-'0')
			found = true
		} else if found {
			break
		}
	}
	if !found {
		return 0
	}
	return n
}

// extractFinishReason scans an SSE response body for the last non-null finish_reason value.
// The scan reads backwards through the body to find the terminal chunk efficiently.
// Returns "" if not found (e.g. streaming body was truncated before the final chunk).
func extractFinishReason(body string) string {
	const key = `"finish_reason"`
	// Walk backwards: last occurrence wins (terminal SSE chunk).
	idx := strings.LastIndex(body, key)
	if idx < 0 {
		return ""
	}
	rest := strings.TrimSpace(body[idx+len(key):])
	if len(rest) == 0 || rest[0] != ':' {
		return ""
	}
	rest = strings.TrimSpace(rest[1:])
	if strings.HasPrefix(rest, "null") {
		return ""
	}
	// Value is a quoted string: "stop", "length", "content_filter", etc.
	if len(rest) == 0 || rest[0] != '"' {
		return ""
	}
	end := strings.IndexByte(rest[1:], '"')
	if end < 0 {
		return ""
	}
	return rest[1 : end+1]
}

func saveFailedEvent(entry *RequestLog) {
	// This is the safety-net writer invoked when the primary DB write fails. Previously
	// every error here was silently swallowed (MkdirAll ignored, file open error dropped,
	// WriteString error dropped), so a failed SaveRequestLog was completely invisible —
	// the operator would never know the safety net itself was broken. Surface each failure
	// to the structured console logger so it at least appears in process logs.
	//
	// Each line written to logs/failed_events.log is a standalone JSON Lines record
	// matching the same schema as the console stream: {"ts":...,"event":"save_failed",
	// "request_id":...,"reason":...,"entry":{...}}. The reason field uses a small set
	// of enumerated values (mkdir_failed / open_failed / marshal_failed / write_failed)
	// so the safety-net file is grep/parse-friendly rather than a free-form text dump.
	dir := "logs"
	// 容器里 cwd 是镜像层 /app，重建即丢；有数据卷时落到数据目录下。
	if dataDir := strings.TrimSpace(os.Getenv("APIGATEWAY_DATA_DIR")); dataDir != "" {
		dir = filepath.Join(dataDir, "logs")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		DefaultConsole().Error("logger", "[logger] saveFailedEvent: MkdirAll failed", "reason", "mkdir_failed", "error", err.Error())
		return
	}
	path := filepath.Join(dir, "failed_events.log")
	// 兜底文件含完整请求体，只追加不清理会无限增长：超过上限就轮转为 .1（覆盖旧的）。
	if fi, statErr := os.Stat(path); statErr == nil && fi.Size() > maxFailedEventsLogBytes {
		_ = os.Rename(path, path+".1")
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		DefaultConsole().Error("logger", "[logger] saveFailedEvent: open failed_events.log failed", "reason", "open_failed", "error", err.Error())
		return
	}
	defer file.Close()
	entryData, err := json.Marshal(entry)
	if err != nil {
		DefaultConsole().Error("logger", "[logger] saveFailedEvent: marshal failed", "reason", "marshal_failed", "error", err.Error())
		return
	}
	// Build the JSON Lines wrapper manually so the safety-net file is self-describing
	// even when read without the rest of the codebase (each record carries the
	// request_id at the top level for quick grep).
	wrapper, _ := json.Marshal(map[string]interface{}{
		"ts":         time.Now().UTC().Format(time.RFC3339Nano),
		"event":      "save_failed",
		"request_id": entry.ID,
		"entry":      json.RawMessage(entryData),
	})
	if _, err := file.Write(append(wrapper, '\n')); err != nil {
		DefaultConsole().Error("logger", "[logger] saveFailedEvent: write failed", "reason", "write_failed", "error", err.Error())
	}
}

// maxFailedEventsLogBytes 是 failed_events.log 的轮转阈值。
const maxFailedEventsLogBytes = 20 << 20
