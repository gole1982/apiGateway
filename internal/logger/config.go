package logger

type LogConfig struct {
	QueueCapacity   int
	MaxAgeDays      int
	MaxRecords      int
	CleanupInterval int
	MaxBodySizeKB   int
	BatchSize       int
	BatchIntervalMS int
	// LogBodies 控制请求/上游请求/上游响应体是否落库（request_logs 与
	// log_events.data 的 *_body 字段）。默认 true（保持旧行为，排障需要能
	// 看到实际内容）。关闭后这些字段写入占位串而不是真实 prompt —— 面板的
	// Host 白名单已经把"谁能读到它"收紧了，但对合规敏感的部署，这给了一个
	// "彻底别落盘"的开关，而不用去动 MaxBodySizeKB（那只是截断长度）。
	LogBodies bool
}

func DefaultLogConfig() LogConfig {
	return LogConfig{
		QueueCapacity:   1000,
		MaxAgeDays:      30,
		MaxRecords:      100000,
		CleanupInterval: 1, // 小时。启动 1 分钟后先清一次，之后每小时一次（见 startCleanup）
		MaxBodySizeKB:   50,
		BatchSize:       100,
		BatchIntervalMS: 1000,
		LogBodies:       true,
	}
}
