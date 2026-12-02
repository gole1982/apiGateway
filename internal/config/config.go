package config

import (
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/ini.v1"
)

type Config struct {
	ProxyPort int
	WebPort   int

	// HTTP client timeouts
	// DialTimeoutSec is the TCP connect + TLS handshake deadline (default 30s).
	// ResponseTimeoutSec is the total deadline for a complete upstream response (default 300s).
	// For slow free APIs the first token can take 30-60 s; 300 s gives plenty of headroom.
	DialTimeoutSec     int
	ResponseTimeoutSec int

	// Scheduler behaviour
	// CooldownSec is the base cooldown after the first RAPI/key failure (default 10s).
	// MaxCooldownSec caps the exponential backoff (default 120s).
	// RequestMaxWaitSec is how long a request queues waiting for a free RAPI before giving up (default 120s).
	// BillingCooldownSec is the cooldown applied to recoverable billing errors
	// (欠费/积分不足), default 1800 (30 min). Longer than CooldownSec so an
	// out-of-credit key does not burn a failed upstream attempt on every request.
	CooldownSec        int
	MaxCooldownSec     int
	BillingCooldownSec int
	// CapabilityBlockSec is how long a key×model capability block lives after
	// the platform denied a key for a model (404 "model not found" etc.),
	// default 86400 (24 h). While blocked the pair is skipped; after expiry it
	// is retried automatically so a re-granted permission is picked up.
	CapabilityBlockSec int
	RequestMaxWaitSec  int
	// KeyCursorScope selects how PickAvailableKey rotates keys within a
	// platform's pool:
	//
	//   "session" (default) — one cursor per (platform, session). Every
	//     conversation sweeps the pool on its own cadence, so all keys enter
	//     cooldown — and the pool reports itself exhausted — as early as
	//     possible. Consecutive turns of one conversation always land on
	//     different keys. Costs cross-session fairness and upstream
	//     prompt-cache locality.
	//
	//   "platform" — one cursor per platform, shared by all models and
	//     sessions. Fairer quota spreading, but a conversation's turns are
	//     spaced nSessions x Ts apart on the same key.
	//
	// Requests without a connection-stable session id always use platform
	// scope regardless of this setting.
	KeyCursorScope string

	// Startup health recovery
	// RetryOnStartup, when true, makes the gateway probe every RAPI that is
	// persisted as unavailable (available=0) once the servers are up, and
	// restore the ones that respond. RetryConcurrency bounds parallelism,
	// RetryTimeoutSec is the per-RAPI probe deadline.
	RetryOnStartup   bool
	RetryConcurrency int
	RetryTimeoutSec  int

	// Structured console log settings.
	// LogLevel is one of "debug"/"info"/"warn"/"error" (default "info"). Maps to
	// the stdlib slog level that gates the JSON stderr stream.
	// LogFile, when true, additionally tees the JSON stream to LogFilePath
	// (default "logs/gateway.log") so operators can collect rotated files
	// without scraping stderr.
	LogLevel    string
	LogFile     bool
	LogFilePath string
	// LogMaxAgeDays / LogMaxRecords 是请求日志（request_logs / log_events /
	// sessions）的保留上限，默认 30 天 / 100000 条。每条请求最多存约 3×50KB
	// 的 body，按默认上限估算日志库可达数 GB，磁盘紧张时调小。
	LogMaxAgeDays int
	LogMaxRecords int
	// LogBodies 为 false 时 request_logs/log_events 不落 prompt/响应原文，
	// 只写占位串。默认 true（排障需要看到实际内容）。
	LogBodies bool

	// ClientKeys 是代理端口的下游访问密钥（[proxy] client_keys，逗号分隔；
	// 或环境变量 APIGATEWAY_CLIENT_KEYS）。为空 = 不鉴权（与旧行为一致）。
	// 非空时 /v1/*、/v1beta/*、/status、/metrics 都要求携带其中之一
	// （Authorization: Bearer / x-api-key / x-goog-api-key / ?key=），/health 始终开放。
	ClientKeys []string

	// Sync（代理端读路径，对应 [sync] 段）。配置了 source_url 才启用中心同步；
	// 否则网关以纯本地模式运行。设计：docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md
	Sync Sync

	// Management（管理端写路径，对应 [management] 段）。配置了 supabase_url 即
	// 管理模式：dashboard 定义类 CRUD 经 PostgREST 直写中心，本地仅作运行时镜像。
	// 勿与 [sync] 混用同一台机器两种角色：管理机配 [management]，转发机配 [sync]。
	Management Management
}

// Management 描述管理端直写中心的参数。
//
//   - SupabaseURL：项目根 URL（https://xxx.supabase.co）
//   - ServiceKey：Supabase secret key（sb_secret_…，旧称 service_role）——
//     绕过 RLS、读写全表；只放管理机，绝不外泄。管理端角色由此判定。
//   - 中心 token 一律存明文（访问安全由 Supabase RLS/API key 负责）。
type Management struct {
	SupabaseURL string
	ServiceKey  string
}

// Configured 表示是否启用管理模式。
func (m Management) Configured() bool {
	return strings.TrimSpace(m.SupabaseURL) != ""
}

// Sync 描述代理端从中心 Supabase 拉取定义快照的参数。
//
//   - SourceURL / VersionURL：Supabase PostgREST 的 get_bundle / get_version RPC 全 URL
//   - AnonKey：Supabase publishable key（sb_publishable_…，旧称 anon）——
//     受 RLS 约束、只读；可放代理端。代理端角色由此判定。
//   - 中心 token 一律存明文（访问安全由 Supabase RLS/API key 负责）。
//   - PollIntervalSec：代理轮询中心版本号的间隔（默认 60s）
type Sync struct {
	SourceURL       string
	VersionURL      string
	AnonKey         string
	PollIntervalSec int
}

// Enabled 表示是否启用中心同步（配了 source_url 即启用）。
func (s Sync) Enabled() bool {
	return strings.TrimSpace(s.SourceURL) != ""
}

func Load() (*Config, error) {
	exePath, err := os.Executable()
	if err != nil {
		return nil, err
	}
	exeDir := filepath.Dir(exePath)
	return LoadFrom(filepath.Join(exeDir, "proxy.cfg"))
}

// LoadFrom 从指定 ini 文件加载配置。文件缺失时返回全默认配置（与旧行为一致），
// 以便无头/容器启动无需挂载配置文件。抽出纯路径参数版本，使配置解析可单测
// （Load 写死 exe 目录，测试无法注入）。
func LoadFrom(cfgPath string) (*Config, error) {
	cfg, err := ini.Load(cfgPath)
	if err != nil {
		return &Config{
			ProxyPort:          9999,
			WebPort:            9998,
			DialTimeoutSec:     30,
			ResponseTimeoutSec: 300, CooldownSec: 10,
			MaxCooldownSec:     120,
			BillingCooldownSec: 1800,
			CapabilityBlockSec: 86400,
			RequestMaxWaitSec:  120,
			KeyCursorScope:     "session",
			RetryOnStartup:     true,
			RetryConcurrency:   8,
			RetryTimeoutSec:    15,
			LogLevel:           "info",
			LogFile:            false,
			LogFilePath:        "logs/gateway.log",
			LogMaxAgeDays:      30,
			LogMaxRecords:      100000,
			LogBodies:          true,
			ClientKeys:         parseClientKeys(os.Getenv("APIGATEWAY_CLIENT_KEYS")),
			Sync:               Sync{PollIntervalSec: 60},
			Management:         Management{},
		}, nil
	}

	c := &Config{
		ProxyPort:          cfg.Section("").Key("proxy_port").MustInt(9999),
		WebPort:            cfg.Section("").Key("web_port").MustInt(9998),
		DialTimeoutSec:     cfg.Section("").Key("dial_timeout_sec").MustInt(30),
		ResponseTimeoutSec: cfg.Section("").Key("response_timeout_sec").MustInt(300),
		CooldownSec:        cfg.Section("").Key("cooldown_sec").MustInt(10),
		MaxCooldownSec:     cfg.Section("").Key("max_cooldown_sec").MustInt(120),
		BillingCooldownSec: cfg.Section("").Key("billing_cooldown_sec").MustInt(1800),
		CapabilityBlockSec: cfg.Section("").Key("capability_block_sec").MustInt(86400),
		RequestMaxWaitSec:  cfg.Section("").Key("request_max_wait_sec").MustInt(120),
		KeyCursorScope:     cfg.Section("").Key("key_cursor_scope").MustString("session"),
		RetryOnStartup:     cfg.Section("health").Key("retry_on_startup").MustBool(true),
		RetryConcurrency:   cfg.Section("health").Key("retry_concurrency").MustInt(8),
		RetryTimeoutSec:    cfg.Section("health").Key("retry_timeout_sec").MustInt(15),
		LogLevel:           cfg.Section("log").Key("level").MustString("info"),
		LogFile:            cfg.Section("log").Key("file").MustBool(false),
		LogFilePath:        cfg.Section("log").Key("file_path").MustString("logs/gateway.log"),
		LogMaxAgeDays:      cfg.Section("log").Key("max_age_days").MustInt(30),
		LogMaxRecords:      cfg.Section("log").Key("max_records").MustInt(100000),
		LogBodies:          cfg.Section("log").Key("log_bodies").MustBool(true),
		Sync: Sync{
			SourceURL:       cfg.Section("sync").Key("source_url").MustString(""),
			VersionURL:      cfg.Section("sync").Key("version_url").MustString(""),
			AnonKey:         cfg.Section("sync").Key("anon_key").MustString(""),
			PollIntervalSec: cfg.Section("sync").Key("poll_interval_sec").MustInt(60),
		},
		Management: Management{
			SupabaseURL: cfg.Section("management").Key("supabase_url").MustString(""),
			ServiceKey:  cfg.Section("management").Key("service_key").MustString(""),
		},
	}
	// 未配置（缺键或显式留空）一律归一化为 session，与 scheduler.NewManager
	// 的空值处理一致 —— 配置层不把空串继续往下传，避免"空"在别处被误读。
	if c.KeyCursorScope == "" {
		c.KeyCursorScope = "session"
	}
	// 环境变量优先于配置文件：容器部署通常只改 .env。
	if env := parseClientKeys(os.Getenv("APIGATEWAY_CLIENT_KEYS")); len(env) > 0 {
		c.ClientKeys = env
	} else {
		c.ClientKeys = parseClientKeys(cfg.Section("proxy").Key("client_keys").MustString(""))
	}
	return c, nil
}

// parseClientKeys 解析逗号分隔的下游密钥列表，去空白、去空项。
func parseClientKeys(raw string) []string {
	var out []string
	for _, k := range strings.Split(raw, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, k)
		}
	}
	return out
}
