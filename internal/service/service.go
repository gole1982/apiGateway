package service

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"gateway/internal/apiformat"
	"gateway/internal/config"
	"gateway/internal/db"
	"gateway/internal/gateway"
	"gateway/internal/logger"
	"gateway/internal/models"
	"gateway/internal/notify"
	"gateway/internal/scheduler"
	"gateway/internal/store"
	"gateway/internal/supabase"
)

// platformWithObfuscate 是平台列表的响应形状：平台本体 + 多 Key 指纹混淆开关。
// 开关存在 settings 表（按 base_url），不占 platform 列，因此单独附上。
type platformWithObfuscate struct {
	models.Platform
	Obfuscate bool `json:"obfuscate"`
}

// ============ Security / Input Validation ============

// reUnsafeName rejects anything other than printable non-control ASCII and common Unicode.
// Bans shell metacharacters and SQL special sequences in the platform name field.
var reUnsafeName = regexp.MustCompile(`[<>"'` + "`" + `;|&$\\{}()*?\x00-\x1f]`)

// validatePlatformInput sanitizes and validates all user-supplied fields of a Platform.
// Returns a descriptive error if any field fails validation.
func validatePlatformInput(p *models.Platform) error {
	// --- Name ---
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return errors.New("平台名称不能为空")
	}
	if utf8.RuneCountInString(p.Name) > 100 {
		return errors.New("平台名称不能超过100个字符")
	}
	if reUnsafeName.MatchString(p.Name) {
		return errors.New("平台名称包含非法字符")
	}

	// --- Notes ---
	p.Notes = strings.TrimSpace(p.Notes)
	if utf8.RuneCountInString(p.Notes) > 500 {
		return errors.New("备注描述不能超过500个字符")
	}

	// --- Base URL ---
	p.BaseURL = strings.TrimSpace(p.BaseURL)
	if p.BaseURL == "" {
		return errors.New("Base URL 不能为空")
	}
	if len(p.BaseURL) > 512 {
		return errors.New("Base URL 长度不能超过512字符")
	}
	parsed, err := url.ParseRequestURI(p.BaseURL)
	if err != nil {
		return errors.New("Base URL 格式不合法")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("Base URL 必须以 http:// 或 https:// 开头")
	}
	// Reject URLs with embedded credentials (SSRF mitigation).
	if parsed.User != nil {
		return errors.New("Base URL 不允许包含用户名/密码信息")
	}

	// --- Login account (provider console login, optional) ---
	p.LoginAccount = strings.TrimSpace(p.LoginAccount)
	if utf8.RuneCountInString(p.LoginAccount) > 200 {
		return errors.New("登录账号不能超过200个字符")
	}

	// --- Supported formats (optional; empty = leave to detection/default) ---
	// The panel lets the operator pin the protocols a platform serves, so the
	// gateway never routes a request to a protocol the operator knows is not
	// available. Empty stays empty here (CreatePlatform/UpdatePlatform fill the
	// ["openai"] default); a non-empty value must be a valid, deduped list.
	if strings.TrimSpace(p.SupportedFormats) != "" {
		norm, err := apiformat.NormalizeFormatsJSON(p.SupportedFormats)
		if err != nil {
			return err
		}
		p.SupportedFormats = norm
	}

	return nil
}

// recordUnread appends an in-memory unread event routed to a UI menu.
// recordUnread 记一条未读。**仅用于系统事件与用户操作的连带效应**（冷却/
// 失败/恢复/级联影响）；用户自己在面板上做的增删改不记未读——操作者刚做完
// 的事不需要再提醒他看一遍。
func recordUnread(menu, kind string, entityID int64, title, detail string) {
	if notifySvc != nil {
		notifySvc.RecordUnread(menu, kind, title, detail, entityID)
	}
}

// parseKeyIDs parses a comma-separated RAPI key_ids whitelist into a slice.
func parseKeyIDs(s string) []int64 {
	parts := strings.Split(s, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		// 非法片段直接丢弃。parseID 比 Sscanf 严格："12abc" 不算 12。
		if id, ok := parseID(p); ok && id > 0 {
			out = append(out, id)
		}
	}
	return out
}

// intIn reports whether id is present in ids.
func intIn(ids []int64, id int64) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

type Service struct {
	stopCh    chan struct{}
	doneCh    chan struct{}
	isRunning bool
	mu        sync.Mutex
}

var (
	instance       *Service
	notifySvc      *notify.NotificationService
	proxyGateway   *gateway.ProxyGateway
	httpServer     *http.Server
	webServer      *http.Server
	logInstance    *logger.Logger
	sessionTracker *logger.SessionTracker
)

func New() *Service {
	if instance == nil {
		instance = &Service{
			stopCh: make(chan struct{}),
			doneCh: make(chan struct{}),
		}
	}
	return instance
}

// shutdownTimeout 是内部 http.Server.Shutdown 的最长等待；stopWaitTimeout 是
// Stop() 外层等待 Run() 跑完清理的最长等待，必须留出余量，不能跟内层相等
// （见 Run() 结尾的注释）。两者都明显小于 docker-compose 的 stop_grace_period，
// 真正兜底容器强杀的是 compose 配置，这里只负责不在中间卡死。
const (
	shutdownTimeout = 12 * time.Second
	stopWaitTimeout = 20 * time.Second
)

func (s *Service) Run() error {
	s.mu.Lock()
	if s.isRunning {
		s.mu.Unlock()
		return nil
	}
	s.isRunning = true
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.isRunning = false
		s.mu.Unlock()
	}()

	exePath, err := os.Executable()
	if err == nil {
		db.SetExePath(exePath)
	}

	if err := db.Init(); err != nil {
		logger.DefaultConsole().Error("service", "database init failed", "error", err.Error())
		return err
	}
	// 定义类持久层接缝：默认绑定本地 SQLite（经 edgeStore 包装，面板定义写
	// 自动标脏）；管理模式（[management] 配置）在后面换成 supabase Store
	// 直写中心（此时写穿透，无分歧，不标脏）。
	store.Use(wrapEdgeStore(db.Get()))
	// 冻结启动时本地定义表行数，供仪表盘「启动以来变化量」对比。
	captureStartupSnapshot()

	cfg, err := config.Load()
	if err != nil {
		// DefaultConsole() lazily sets up a stderr-only structured logger so even
		// the pre-config-load failure lands as JSON. We keep returning the error
		// to the caller for its existing shutdown behaviour.
		logger.DefaultConsole().Error("service", "config load failed", "error", err.Error())
		return err
	}

	// Initialise the process-wide structured console logger as early as possible
	// so every subsequent line (DB init, scheduler, gateway runtime) lands as
	// JSON Lines with consistent component/level fields. Until this call, early
	// loggers fall back to the stderr-only default via DefaultConsole().
	// Structured console logger settings may be overridden from the dashboard.
	// The settings table is the runtime source of truth; proxy.cfg remains the
	// initial fallback for headless/local startup.
	if saved := savedLogLevel(cfg.LogLevel); saved != "" {
		cfg.LogLevel = saved
	}
	// 默认路径是相对的 "logs/gateway.log"：容器里 cwd 是镜像层 /app，重建即丢，
	// 数据卷挂的是 APIGATEWAY_DATA_DIR（/app/data）。只在用户没有显式改过
	// file_path（仍是默认值）且数据目录已知时才接管，显式配置过的路径原样尊重。
	logFilePath := cfg.LogFilePath
	if logFilePath == "logs/gateway.log" {
		if dataDir := strings.TrimSpace(os.Getenv("APIGATEWAY_DATA_DIR")); dataDir != "" {
			logFilePath = filepath.Join(dataDir, "logs", "gateway.log")
		}
	}
	logger.InitConsoleLogger(logger.ConsoleOptions{
		Level:      logger.ParseLevel(cfg.LogLevel),
		EnableFile: cfg.LogFile,
		FilePath:   logFilePath,
	})

	notifySvc = notify.NewNotificationService()

	logConfig := logger.DefaultLogConfig()
	if cfg.LogMaxAgeDays > 0 {
		logConfig.MaxAgeDays = cfg.LogMaxAgeDays
	}
	if cfg.LogMaxRecords > 0 {
		logConfig.MaxRecords = cfg.LogMaxRecords
	}
	logConfig.LogBodies = cfg.LogBodies
	logStorage := logger.NewLogStorage(db.Get())
	if err := logStorage.InitTables(); err != nil {
		logger.DefaultConsole().Error("service", "log storage init failed", "error", err.Error())
	}
	logInstance = logger.NewLogger(logStorage, logConfig)
	logInstance.Start()

	sessionTracker = logger.NewSessionTracker(logInstance)

	schedulerCfg := scheduler.ConfigFromAppConfig(cfg.CooldownSec, cfg.MaxCooldownSec, cfg.RequestMaxWaitSec, cfg.BillingCooldownSec, cfg.CapabilityBlockSec, cfg.KeyCursorScope)
	proxyGateway = gateway.NewProxyGatewayWithConfig(notifySvc, logInstance, sessionTracker, cfg.DialTimeoutSec, cfg.ResponseTimeoutSec, schedulerCfg)

	proxyAddr := fmt.Sprintf("0.0.0.0:%d", cfg.ProxyPort)
	proxyMux := http.NewServeMux()
	proxyMux.HandleFunc("/v1/chat/completions", proxyGateway.HandleChatCompletions)
	proxyMux.HandleFunc("/v1/responses", proxyGateway.HandleChatCompletions)
	proxyMux.HandleFunc("/v1/messages", proxyGateway.HandleChatCompletions)
	proxyMux.HandleFunc("/v1beta/", proxyGateway.HandleChatCompletions)
	proxyMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"ok"}`)
	})
	// Prometheus 抓取端点。放在代理端口而非面板端口：面板默认只绑回环，
	// 而采集端通常与网关同机/同网段，绑到代理端口更省事。
	//
	// 必须注册在下面的 catch-all "/" 之前 —— ServeMux 按最长匹配前缀
	// 派发，"/metrics" 比 "/" 更长，所以顺序其实不敏感；但把它写在
	// catch-all 附近是为了让读者一眼看到"这些是真实端点，/ 不是"。
	proxyMux.HandleFunc("/metrics", handleMetrics)

	proxyMux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		// Bug 8.9: only expose enabled LAPIs.
		w.Header().Set("Content-Type", "application/json")
		lapis, _ := store.A().GetLAPIs()
		type modelEntry struct {
			ID      string `json:"id"`
			Object  string `json:"object"`
			Created int64  `json:"created"`
			OwnedBy string `json:"owned_by"`
		}
		data := make([]modelEntry, 0, len(lapis))
		for _, l := range lapis {
			if !l.Enabled {
				continue
			}
			data = append(data, modelEntry{
				ID:      l.Alias,
				Object:  "model",
				Created: l.CreatedAt.Unix(),
				OwnedBy: "api-gateway",
			})
		}
		resp := map[string]interface{}{"object": "list", "data": data}
		json.NewEncoder(w).Encode(resp)
	})
	// Catch-all: return JSON 404 for unregistered paths instead of Go's default plain text 404
	proxyMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		logger.DefaultConsole().Info("service", "proxy: unhandled endpoint",
			"method", r.Method, "path", r.URL.Path, "from", r.RemoteAddr)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]string{
				"message": fmt.Sprintf("Unknown endpoint: %s %s", r.Method, r.URL.Path),
				"type":    "invalid_request",
				"code":    "unknown_endpoint",
			},
		})
	})
	proxyMux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 只读本地镜像：管理模式下 store.A() 是远端 Supabase，这个无认证端点每次
		// 访问都会打 2 次中心请求（旧 compose 健康检查每 30s 一次）。本地镜像就是
		// 网关实际路由所用的数据。
		rapis, _ := db.Get().GetRAPIs()
		lapis, _ := db.Get().GetLAPIs()
		stats, _ := db.Get().GetRAPIStats()
		totalReq := 0
		for _, s := range stats {
			totalReq += s.TotalRequests
		}
		fmt.Fprintf(w, `{"proxy":"running","proxy_port":%d,"web_port":%d,"rapi_count":%d,"lapi_count":%d,"total_requests":%d}`, cfg.ProxyPort, cfg.WebPort, len(rapis), len(lapis), totalReq)
	})
	if len(cfg.ClientKeys) > 0 {
		logger.DefaultConsole().Info("service", "[STARTUP] proxy client auth enabled",
			"keys", len(cfg.ClientKeys))
	} else {
		logger.DefaultConsole().Warn("service",
			"[STARTUP] proxy client auth disabled: anyone who can reach the proxy port can spend upstream quota "+
				"(set [proxy] client_keys or APIGATEWAY_CLIENT_KEYS)")
	}
	httpServer = &http.Server{
		Addr:         proxyAddr,
		Handler:      clientAuth(cfg.ClientKeys, proxyMux),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
		ConnState:    sessionTracker.OnConnState,
		// 会话 id 入 context 的唯一通道（见 logger.ConnContext 注释）。
		// 缺了它 InjectSessionID 永远 stable=false，会话级 key 轮询不生效。
		ConnContext: sessionTracker.ConnContext,
	}

	// 面板监听地址。默认 127.0.0.1（只给本机，暴露面最小）。
	//
	// 容器里必须绑 0.0.0.0：Docker 的端口映射是转发到容器网卡的，映射到容器内
	// 的 127.0.0.1 上，宿主机/局域网都访问不到面板 —— 症状是"代理 9999 正常
	// 但面板打不开"。故检测到容器（/.dockerenv 或 cgroup 提到 docker）时改绑
	// 全网卡。APIGATEWAY_WEB_HOST 可显式覆盖（想让容器内面板只走回环时用）。
	webHost := strings.TrimSpace(os.Getenv("APIGATEWAY_WEB_HOST"))
	if webHost == "" {
		webHost = "127.0.0.1"
		if isContainerEnv() {
			webHost = "0.0.0.0"
			logger.DefaultConsole().Info("service",
				"[STARTUP] container detected, dashboard binds 0.0.0.0 (override with APIGATEWAY_WEB_HOST)")
		}
	}
	webAddr := fmt.Sprintf("%s:%d", webHost, cfg.WebPort)
	// 记录最终生效端口，供 /metrics 暴露（见 metrics.go 的 runtimePorts）。
	runtimePorts.proxy = cfg.ProxyPort
	runtimePorts.web = cfg.WebPort
	allowedHosts := webAllowedHosts(webHost)
	logger.DefaultConsole().Info("service", "[STARTUP] dashboard Host allowlist",
		"hosts", strings.Join(sortedKeys(allowedHosts), ","),
		"hint", "add more via APIGATEWAY_WEB_ALLOWED_HOSTS (comma-separated)")
	webServer = &http.Server{
		Addr:        webAddr,
		Handler:     hostGuard(allowedHosts, originGuard(createWebHandler())),
		ReadTimeout: 30 * time.Second,
		IdleTimeout: 120 * time.Second,
	}

	errCh := make(chan error, 2)

	go func() {
		logger.DefaultConsole().Info("service", "proxy server starting", "addr", proxyAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			if strings.Contains(err.Error(), "address already in use") {
				errCh <- fmt.Errorf("Proxy端口 %s 被占用，请先停止占用该端口的程序，或修改配置文件中的proxy_port", proxyAddr)
			} else {
				errCh <- fmt.Errorf("proxy server error: %v", err)
			}
		}
	}()

	go func() {
		logger.DefaultConsole().Info("service", "web dashboard starting", "addr", webAddr)
		if err := webServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			if strings.Contains(err.Error(), "address already in use") {
				logger.DefaultConsole().Warn("service", "Web端口被占用，Web管理界面不可用，但Proxy服务仍可正常运行", "addr", webAddr)
			} else {
				logger.DefaultConsole().Error("service", "Web服务启动失败", "error", err.Error())
			}
		}
	}()

	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			if err := db.Get().CleanupOldTrends(120); err != nil {
				logger.DefaultConsole().Warn("service", "[TRENDS] cleanup old trends failed",
					"error", err.Error())
			}
		}
	}()

	// 中心配置同步（读路径）+ 管理模式（写路径）。
	// 转发机配 [sync]（只读拉取）；管理机配 [management]（定义类 CRUD 直写中心，
	// 写后由后台 worker 刷新本地镜像；拉取配置由 [management] 派生）。
	syncCfg := cfg.Sync
	if cfg.Management.Configured() {
		sup, err := supabase.New(supabase.Config{
			URL:        cfg.Management.SupabaseURL,
			ServiceKey: cfg.Management.ServiceKey,
		}, func() {
			// 写后镜像刷新一律异步：保存只等中心写入本身，不等全量拉回。
			// 作用域内只记 pending，退出时由 worker 合并执行；作用域外
			// （单次写）同样交给 worker，避免任何一次写阻塞在 O(全局) 拉回上。
			// 见 sync_dirty.go 的 saveScope / scheduleMirrorRefresh。
			if noteSaveScopeWrite() {
				return
			}
			scheduleMirrorRefresh()
		})
		if err != nil {
			logger.DefaultConsole().Error("service", "[MGMT] invalid [management] config, falling back to local store",
				"error", err.Error())
		} else {
			store.Use(sup)
			manageMode.Store(true)
			base := strings.TrimSuffix(strings.TrimSpace(cfg.Management.SupabaseURL), "/")
			syncCfg = config.Sync{
				SourceURL:       base + "/rest/v1/rpc/get_bundle",
				VersionURL:      base + "/rest/v1/rpc/get_version",
				AnonKey:         cfg.Management.ServiceKey,
				PollIntervalSec: cfg.Sync.PollIntervalSec,
			}
			logger.DefaultConsole().Info("service", "[MGMT] management mode: definitions write through to center",
				"center", base)
			// 面板 sb-config 也存了一份（settings 表）。若与 proxy.cfg 不一致，
			// 启动以 proxy.cfg 为准，但 sb-config 页显示的是 settings 值 → 面板
			// 与实际生效连接不符。记系统日志让操作员能发现配置漂移。
			if sbURL, _, ok := loadSavedSBConfig(); ok {
				if normalizeSBURL(sbURL) != normalizeSBURL(cfg.Management.SupabaseURL) {
					msg := "[MGMT] 中心配置不一致：proxy.cfg [management] 生效（" + base +
						"），面板「中心配置」页显示的是另一份（" + normalizeSBURL(sbURL) + "）。以 proxy.cfg 为准。"
					logger.DefaultConsole().Warn("service", msg)
					_ = db.Get().InsertSystemLog("warn", "center", msg)
				}
			}
		}
	}
	// 回退：操作员若在仪表盘「中心配置」页录入了 Supabase URL+key（存 settings
	// 表）而非编辑 proxy.cfg [management]，则据此激活管理模式，使运行时 store、
	// 同步循环与仪表盘 sync-center 卡都与 sb-config 页一致（否则卡显示未连接）。
	if !manageMode.Load() {
		if sbURL, sbKey, ok := loadSavedSBConfig(); ok {
			sup, err := supabase.New(supabase.Config{
				URL:        sbURL,
				ServiceKey: sbKey,
			}, func() {
				// 同 [management] 分支：写后镜像刷新异步合并，保存不等全量拉回。
				if noteSaveScopeWrite() {
					return
				}
				scheduleMirrorRefresh()
			})
			if err != nil {
				logger.DefaultConsole().Error("service", "[MGMT] saved sb-config invalid, falling back to local store",
					"error", err.Error())
				_ = db.Get().InsertSystemLog("warn", "center",
					"管理模式启动激活失败（回退本地）: "+err.Error()+"——请在中心配置页检查后重新保存")
			} else {
				store.Use(sup)
				manageMode.Store(true)
				base := strings.TrimSuffix(strings.TrimSpace(sbURL), "/")
				syncCfg = config.Sync{
					SourceURL:       base + "/rest/v1/rpc/get_bundle",
					VersionURL:      base + "/rest/v1/rpc/get_version",
					AnonKey:         sbKey,
					PollIntervalSec: cfg.Sync.PollIntervalSec,
				}
				logger.DefaultConsole().Info("service", "[MGMT] management mode from saved sb-config",
					"center", base)
				msg := "[MGMT] 管理模式由面板「中心配置」页（settings 表）激活：" + base +
					"。如需固定/迁移请写入 proxy.cfg [management]（启动优先读 cfg）。"
				logger.DefaultConsole().Info("service", msg)
				_ = db.Get().InsertSystemLog("info", "center", msg)
			}
		}
	}
	startSyncLoop(s.stopCh, syncCfg)

	// 版本更新检查：后台定时拉 GitHub 最新 tag，面板右上角提示。
	go startUpdateChecker(context.Background())

	// Startup health recovery: probe every RAPI persisted as unavailable and
	// restore the ones that respond. Runs async so it never blocks serving.
	if cfg.RetryOnStartup {
		go func() {
			logger.DefaultConsole().Info("service", "[STARTUP] retrying unhealthy models",
				"concurrency", cfg.RetryConcurrency, "timeout_sec", cfg.RetryTimeoutSec)
			rep := proxyGateway.RecoverUnhealthyRAPIs(context.Background(), cfg.RetryConcurrency, cfg.RetryTimeoutSec)
			logger.DefaultConsole().Info("service", "[STARTUP] retry done",
				"probed", rep.Probed, "recovered", len(rep.Recovered), "failed", len(rep.Failed))
		}()
	}

	// 目录同步独立于启动健康重试：启动即跑一轮，之后周期重跑仍有不可用端点的平台。
	// 恢复要求连续 N 次确认，单轮无法完成，详见 catalog_sync.go。
	go startCatalogSyncLoop(s.stopCh)

	// 一次性：按四属性身份口径（厂商/系列/版本/后缀全参与匹配）重算存量模型的
	// 自动接口挂载关系：同属性模型归并到同一自动接口调用链，属性不同的摘到
	// 各自接口。后台跑，不阻塞启动。
	go reconcileAutoLAPIMappings()

	// 一次性：用存量模型的属性初始化属性词表（厂商/系列/版本/后缀的已知选项）。
	go seedModelAttrOptions()

	logger.DefaultConsole().Info("service", "Gateway service started successfully")

	select {
	case <-s.stopCh:
	case err := <-errCh:
		return err
	}

	// shutdownTimeout 必须明显小于 Stop() 外层等待 doneCh 的时限（见下方
	// Service.Stop），否则两者几乎同时到期：Run() 这边刚处理完，Stop() 已经
	// 判定超时返回错误——调用方看到"关闭失败"，但进程其实关得很干净。
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	// http.Server.Shutdown 不会在 ctx 到期时强行断开仍在处理的连接——它只是
	// 停止接受新连接、等待存量请求跑完，ctx 到期时原样返回其 Err()，连接
	// 继续在后台跑到自己结束。那样一来"Flush 最后几条日志"的承诺就是假的：
	// 还在跑的流式/SSE 请求的事件会在队列关闭后被静默丢弃。ctx 到期即视为
	// "没有体面关闭成功"，强制 Close() 切断剩余连接，让下面的日志落盘
	// 真正反映最终状态，也不留给进程退出之后的 goroutine。
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.DefaultConsole().Warn("service", "proxy server shutdown timed out, forcing close",
			"error", err.Error())
		_ = httpServer.Close()
	}
	if err := webServer.Shutdown(shutdownCtx); err != nil {
		logger.DefaultConsole().Warn("service", "web server shutdown timed out, forcing close",
			"error", err.Error())
		_ = webServer.Close()
	}

	// Flush in-flight request logs so the last requests before shutdown are not lost.
	if logInstance != nil {
		logInstance.Stop()
	}

	close(s.doneCh)
	return nil
}

func (s *Service) Stop() error {
	s.mu.Lock()
	if !s.isRunning {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	close(s.stopCh)

	select {
	case <-s.doneCh:
	case <-time.After(stopWaitTimeout):
		return fmt.Errorf("shutdown timeout")
	}

	return nil
}

// discoverUpstreamModels 拉取上游模型列表并解析出模型名（OpenAI /v1/models
// 与 Google 原生接口双分支）。返回 (names, errStatus, err)：成功 err==nil；
// 失败时 errStatus 是应返回给前端的 HTTP 状态（502 本地故障 / 上游原状态码）。
// 无 DB 依赖，可单测（见 discover_test.go）。
func discoverUpstreamModels(ctx context.Context, baseURL, fetchToken string) ([]string, int, error) {
	client := &http.Client{Timeout: 15 * time.Second}
	// Detect whether this is a real Google Generative Language API endpoint.
	// Google uses /v1beta/models with the x-goog-api-key header (never ?key=), and returns
	// {models:[{name:"models/..."}]} — completely different from OpenAI's
	// /v1/models + Bearer + {data:[{id}]}. Branching here is required; the OpenAI
	// path returns 401/404 against the genuine Google API.
	googleNative := apiformat.IsGoogleNativeBaseURL(baseURL)

	var modelsURL string
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, "", nil)
	if googleNative {
		modelsURL = apiformat.BuildGoogleListModelsURL(baseURL)
		httpReq.Header.Set(apiformat.GoogleAPIKeyHeader, fetchToken) // Google API key auth (not Bearer).
	} else {
		// OpenAI-compatible: normalise base URL and call /v1/models.
		modelsURL = apiformat.NormalizeModelsBaseURL(baseURL) + "/v1/models"
		httpReq.Header.Set("Authorization", "Bearer "+fetchToken)
	}
	httpReq.URL, _ = url.Parse(modelsURL)
	httpReq.Header.Set("Content-Type", "application/json")

	logger.DefaultConsole().Info("service", "[FETCH] fetching models", "url", modelsURL)
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, 502, fmt.Errorf("fetch models failed: %v", err)
	}

	// Anthropic 兼容站（Anthropic 官方 / messages 结构中转）不认 Bearer：
	// 401/403 时按 Anthropic 惯例换 x-api-key + anthropic-version 重试一次。
	// 响应体同为 {data:[{id}]}，解析分支无需动。
	if !googleNative && (resp.StatusCode == 401 || resp.StatusCode == 403) {
		resp.Body.Close()
		retryReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, modelsURL, nil)
		retryReq.Header.Set("x-api-key", fetchToken)
		retryReq.Header.Set("anthropic-version", "2023-06-01")
		retryReq.Header.Set("Content-Type", "application/json")
		logger.DefaultConsole().Info("service", "[FETCH] bearer rejected, retrying with x-api-key",
			"url", modelsURL, "status", resp.StatusCode)
		resp, err = client.Do(retryReq)
		if err != nil {
			return nil, 502, fmt.Errorf("fetch models failed: %v", err)
		}
	}

	if resp.StatusCode != 200 {
		// 上限封顶：这是未认证上游的响应，没有大小保证；不限制会让一个异常
		// 响应把整段内容塞进错误信息/日志。
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		logger.DefaultConsole().Warn("service", "[FETCH] models fetch failed",
			"url", modelsURL, "status", resp.StatusCode)
		return nil, resp.StatusCode, fmt.Errorf("upstream returned %d: %s", resp.StatusCode, string(body))
	}
	defer resp.Body.Close()

	var modelNames []string
	if googleNative {
		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		if readErr != nil {
			return nil, 502, fmt.Errorf("read models response failed: %v", readErr)
		}
		modelNames = apiformat.ParseGoogleListModelsResponse(bodyBytes)
		if modelNames == nil {
			return nil, 502, fmt.Errorf("parse google models response failed")
		}
	} else {
		var result struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
			return nil, 502, fmt.Errorf("parse models response failed: %v", err)
		}
		modelNames = make([]string, 0, len(result.Data))
		for _, m := range result.Data {
			if m.ID != "" {
				modelNames = append(modelNames, m.ID)
			}
		}
	}
	return modelNames, 0, nil
}

// isContainerEnv 判断是否跑在容器里。两种信号任一命中即算：
//   - /.dockerenv：Docker 官方镜像（含 compose）会在根目录放这个标记文件；
//   - /proc/1/cgroup 含 "docker"：containerd / 部分编排器没有该标记文件。
//
// 用来决定面板是否绑 0.0.0.0（见 Run 里的注释）。
func isContainerEnv() bool {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	if b, err := os.ReadFile("/proc/1/cgroup"); err == nil {
		s := strings.ToLower(string(b))
		if strings.Contains(s, "docker") || strings.Contains(s, "containerd") {
			return true
		}
	}
	return false
}

// webAllowedHosts 是面板接受的 Host 头白名单（只比主机名，不比端口）。
//
// 为什么需要：面板 API 无认证，唯一防线原本是"只绑回环"+ originGuard。但
// DNS 重绑定攻击下，恶意网页把自己的域名解析到 127.0.0.1 后，浏览器认为
// 是同源请求：GET 直接放行可读走全部明文 token，写请求的 Origin 与 Host
// 也是同一个攻击者域名、originGuard 的同源比对必然通过。校验 Host 是标准
// 防御 —— 重绑定后的请求 Host 必然是攻击者域名。
//
// 默认只放行回环名与显式绑定的地址；经局域网 IP / 反代域名访问时，用
// APIGATEWAY_WEB_ALLOWED_HOSTS 追加（逗号分隔；"*" 关闭校验，仅在前面已有
// 校验 Host 的认证反代时使用）。
func webAllowedHosts(bindHost string) map[string]bool {
	m := map[string]bool{"localhost": true, "127.0.0.1": true, "::1": true}
	if h := strings.ToLower(strings.Trim(strings.TrimSpace(bindHost), "[]")); h != "" && h != "0.0.0.0" && h != "::" {
		m[h] = true
	}
	for _, h := range strings.Split(os.Getenv("APIGATEWAY_WEB_ALLOWED_HOSTS"), ",") {
		h = strings.ToLower(strings.Trim(strings.TrimSpace(h), "[]"))
		if h != "" {
			m[h] = true
		}
	}
	return m
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// hostGuard 拒绝 Host 不在白名单内的请求（所有方法，含 GET）。
func hostGuard(allowed map[string]bool, next http.Handler) http.Handler {
	if allowed["*"] {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		host = strings.ToLower(strings.Trim(host, "[]"))
		if !allowed[host] {
			logger.DefaultConsole().Warn("service", "[HOST] blocked request with unexpected Host header",
				"method", r.Method, "path", r.URL.Path, "host", r.Host, "from", r.RemoteAddr)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"error": "host not allowed: 如需经该地址访问面板，请把它加入环境变量 APIGATEWAY_WEB_ALLOWED_HOSTS",
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// clientAuth 为代理端口加可选的下游密钥校验。keys 为空时原样放行（旧行为）。
// /health 始终开放（容器健康检查用）。密钥可从 Authorization: Bearer、
// x-api-key（Anthropic 客户端）、x-goog-api-key 或 ?key=（Gemini 客户端）携带。
// 这些头只用于本地校验，转发上游时网关用自己的凭据重建请求，不会透传。
func clientAuth(keys []string, next http.Handler) http.Handler {
	if len(keys) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" || clientKeyOK(r, keys) {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("WWW-Authenticate", `Bearer realm="api-gateway"`)
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]string{
				"message": "missing or invalid gateway API key",
				"type":    "authentication_error",
				"code":    "invalid_api_key",
			},
		})
	})
}

func clientKeyOK(r *http.Request, keys []string) bool {
	presented := []string{
		strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")),
		strings.TrimSpace(r.Header.Get("x-api-key")),
		strings.TrimSpace(r.Header.Get("x-goog-api-key")),
		strings.TrimSpace(r.URL.Query().Get("key")),
	}
	for _, p := range presented {
		if p == "" {
			continue
		}
		for _, k := range keys {
			if subtle.ConstantTimeCompare([]byte(p), []byte(k)) == 1 {
				return true
			}
		}
	}
	return false
}

// redactToken 把 token 打码后再交给面板（GET 列表接口一律不回明文）。
// 面板需要明文时（复制按钮）走 POST /api/keys/reveal 单取。
func redactToken(t string) string {
	if t == "" {
		return ""
	}
	return maskToken(t)
}

// isRedactedToken 判断客户端回传的是不是打码值（maskToken 输出必含 "***"）。
// 回写时遇到打码值一律视为"不修改"，绝不能把打码串当新 token 存进库。
func isRedactedToken(t string) bool {
	return strings.Contains(t, "***")
}

func redactKeys(keys []models.PlatformKey) {
	for i := range keys {
		keys[i].Token = redactToken(keys[i].Token)
	}
}

func redactRAPIs(rapis []models.RAPIWithPlatform) {
	for i := range rapis {
		rapis[i].Token = redactToken(rapis[i].Token)
		redactKeys(rapis[i].Keys)
	}
}

// originGuard 拒绝跨站发起的写操作（CSRF）。
//
// 背景：本项目的面板 API 全部无认证，且 handler 用 json.NewDecoder 直接解析
// body、**不校验 Content-Type**。浏览器发起的跨站简单请求可以用
// Content-Type: text/plain 而不触发预检，攻击者页面即可让受害者浏览器
// 以受害者身份调用 /api/rapis 等写端点，读取/篡改平台与 Key 配置。
//
// 判据（对齐现代浏览器的行为）：
//   - 写方法（POST/PUT/PATCH/DELETE）才拦，GET/HEAD 放行（它们按约定无副作用）。
//   - 有 Origin 时必须与 r.Host 同源；不同源直接 403。
//   - 无 Origin 但有 Referer 时按 Referer 判（老浏览器不发 Origin）。
//   - 两者都无 —— 放行。这不是"漏了防护"：真实浏览器发起的跨站写请求
//     必定带 Origin 或 Referer（除非 Referrer-Policy 刻意降级，且那种情况
//     下也拿不到有效来源）。而无 Origin 的调用方是 curl / Prometheus /
//     本地脚本这类非浏览器客户端，它们不受 CSRF 影响，拦掉只会误伤。
func originGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			next.ServeHTTP(w, r)
			return
		}

		source := strings.TrimSpace(r.Header.Get("Origin"))
		if source == "" {
			source = strings.TrimSpace(r.Header.Get("Referer"))
		}
		if source == "" {
			next.ServeHTTP(w, r)
			return
		}
		// 解析失败（畸形 Origin）按不同源处理：宁可误伤一次异常客户端，
		// 也不能让一个刻意构造的畸形 Origin 绕过检查。
		//
		// 比对必须同时看 scheme 与 host：只比 Host 的话，攻击者页面
		// https://127.0.0.1:9998（不同源，但 Host 字面量相同）会被放行。
		// 同源的定义就是 (scheme, host, port) 三者全等。
		u, err := url.Parse(source)
		if err != nil || u.Host == "" || !sameOrigin(u, r) {
			logger.DefaultConsole().Warn("service", "[CSRF] blocked cross-origin write",
				"method", r.Method, "path", r.URL.Path, "source", source, "host", r.Host)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "cross-origin request blocked"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// sameOrigin 判断请求来源是否与本服务同源。
//
// 同源 = (scheme, host, port) 三者全等，故必须同时比 scheme：
// 只比 Host 会让 https://127.0.0.1:9998 这样的跨源来源蒙混过关
// （Host 字面量与 http 的完全一样，只有 scheme 不同）。
//
// scheme 的基准取自请求本身：Go 的 http.Server 不"TLS 感知"，r.TLS 为 nil
// 时请求就是明文来的，故用 "http"；有 TLS 时用 "https"。
func sameOrigin(u *url.URL, r *http.Request) bool {
	if !strings.EqualFold(u.Host, r.Host) {
		return false
	}
	want := "http"
	if r.TLS != nil {
		want = "https"
	}
	return strings.EqualFold(u.Scheme, want)
}

func createWebHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"error":"not found"}`))
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Write([]byte(dashboardHTML))
	})
	mux.HandleFunc("/assets/vue.global.prod.js", serveAsset(assetVueJS))
	mux.HandleFunc("/assets/chart.umd.js", serveAsset(assetChartJS))

	// 中心同步状态 + 手动刷新（设计 §5.1）。只读，定义类 CRUD 在代理端按需只读化。
	mux.HandleFunc("/api/sync/state", handleSyncState)
	mux.HandleFunc("/api/sync/refresh", handleSyncRefresh)

	// key×model 授权探测（纯诊断：只写本地 key_model_probe 表，不改生效配置）。
	// POST 实跑一轮并返回"现状 vs 探测真相"的偏差；GET 只读已落库的记录。
	registerProbeRoutes(mux)
	mux.HandleFunc("/api/sync/pull-mode", handleSyncPullMode)
	// 排障：管理端无法上传/管理模式未激活的具体原因。
	mux.HandleFunc("/api/sync/diagnostics", handleSyncDiagnostics)
	// 中心连通性 + 各表统计 + 是否同步（仪表盘状态卡）。
	mux.HandleFunc("/api/sync/center", handleSyncCenter)
	// 本地→中心 整体覆盖推送（管理模式专用，破坏性，前端二次确认）。
	mux.HandleFunc("/api/sync/push", handleSyncPush)

	// RAPI endpoints
	mux.HandleFunc("/api/rapis", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			rapis, err := store.A().GetRAPIs()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if rapis == nil {
				rapis = []models.RAPIWithPlatform{}
			}
			redactRAPIs(rapis)
			data, _ := json.Marshal(rapis)
			w.Write(data)

		case http.MethodPost:
			var rapi models.RAPI
			if err := json.NewDecoder(r.Body).Decode(&rapi); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			trimRAPINaming(&rapi)
			// Alias 是显示名（设计 §2：可随便改）——用户显式填写则尊重；
			// 留空才按统一命名规则（厂商/系列-版本-后缀 → 备注 → 上游模型名）
			// 自动生成。统一小写以兼容 LAPI 兜底匹配；Model 保留上游原始大小写。
			rapi.Alias = strings.ToLower(strings.TrimSpace(rapi.Alias))
			if rapi.Alias == "" {
				rapi.Alias = deriveRAPIAlias(&rapi)
			}
			if rapi.Alias == "" {
				writeJSONError(w, 400, fmt.Errorf("请填写名称，或至少填写厂商/系列/版本/后缀、模型备注或上游模型名之一"))
				return
			}
			// 端点身份 = (base_url, model)：同平台同 model 重复即冲突（设计 §2）。
			if exists, err := store.A().RAPIModelExists(rapi.PlatformID, rapi.Model, 0); err != nil {
				writeJSONError(w, 500, err)
				return
			} else if exists {
				writeJSONError(w, 409, fmt.Errorf("该平台下模型 %q 已存在（同 base_url + model 视为同一端点，不建重复端点；如需让其它 Key 服务该模型，请在模型编辑页将其加入 Key 池）", rapi.Model))
				return
			}
			// 新建默认启用：关闭是显式运维动作，走 toggle/编辑页。
			rapi.Enabled = true
			rapi.Available = true
			// 一次新增包含多次写（CreateRAPI + 自动映射的 SetLAPIRAPIOrder 等），
			// 包进 saveScope 让写后拉回只跑一次，而不是每写一次拉一遍全量。
			endScope := beginSaveScope()
			if err := store.A().CreateRAPI(&rapi); err != nil {
				endScope()
				logger.DefaultConsole().Error("service", "[API] CreateRAPI failed",
					"alias", rapi.Alias, "platform_id", rapi.PlatformID, "error", err.Error())
				writeJSONError(w, 500, err)
				return
			}
			logger.DefaultConsole().Info("service", "[API] CreateRAPI success",
				"id", rapi.ID, "alias", rapi.Alias, "model", rapi.Model, "platform_id", rapi.PlatformID)
			// Auto-map: if model identity matches a LAPI, add to its routing chain
			syncRAPILAPIMapping(&rapi)
			endScope()
			w.Write([]byte(`{"success":true}`))

		case http.MethodPut:
			var rapi models.RAPI
			if err := json.NewDecoder(r.Body).Decode(&rapi); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			trimRAPINaming(&rapi)
			// 编辑前的命名行（轻量读）：判断回传的 alias 是不是旧属性派生名、
			// 这次编辑有没有改动命名属性。读不到就按无前值处理。
			var prevNaming *models.RAPI
			if ns, ok := store.RAPINamingStoreOf(store.A()); ok {
				if prev, err := ns.GetRAPINaming(rapi.ID); err == nil {
					prevNaming = prev
				}
			} else if prev, err := store.A().GetRAPIByID(rapi.ID); err == nil && prev != nil {
				prevNaming = &models.RAPI{Alias: prev.Alias, Model: prev.Model, Notes: prev.Notes,
					Vendor: prev.Vendor, Series: prev.Series, Version: prev.Version, Suffix: prev.Suffix}
			}
			// Alias 规则同 POST：显式填写优先，留空才自动生成。
			rapi.Alias = strings.ToLower(strings.TrimSpace(rapi.Alias))
			if rapi.Alias == "" {
				rapi.Alias = deriveRAPIAlias(&rapi)
			} else if isDerivedRAPIAlias(prevNaming, rapi.Alias) {
				// 回传的是编辑前的派生名（不是用户手工起的自定义名）：属性改了
				// 就按新属性重算；属性没改算出来与原值相同，等于原样保留。
				if derived := deriveRAPIAlias(&rapi); derived != "" {
					rapi.Alias = derived
				}
			}
			if rapi.Alias == "" {
				writeJSONError(w, 400, fmt.Errorf("请填写名称，或至少填写厂商/系列/版本/后缀、模型备注或上游模型名之一"))
				return
			}
			// 端点身份冲突校验（excludeID 排除自身行）。
			if exists, err := store.A().RAPIModelExists(rapi.PlatformID, rapi.Model, rapi.ID); err != nil {
				writeJSONError(w, 500, err)
				return
			} else if exists {
				writeJSONError(w, 409, fmt.Errorf("该平台下模型 %q 已存在（同 base_url + model 视为同一端点，不建重复端点；如需让其它 Key 服务该模型，请在模型编辑页将其加入 Key 池）", rapi.Model))
				return
			}
			// Remember whether the model was unavailable before the edit, so a
			// key_ids whitelist change that adds a usable key can trigger an
			// automatic re-probe (previously it stayed dead until manual retry).
			//
			// 中心模式下走轻量读（只取 enabled/available，不拉平台 Key 列表 +
			// 绑定表），通用 GetRAPIByID 会多两次全表读（各约 1 秒），而这里只用
			// 得到“改之前是否失效”这一个布尔。
			wasUnavailable := false
			if av, ok := store.RAPIAvailabilityStoreOf(store.A()); ok {
				if en, avail, found, err := av.GetRAPIAvailability(rapi.ID); err == nil && found {
					wasUnavailable = en && !avail
				}
			} else if prev, err := store.A().GetRAPIByID(rapi.ID); err == nil && prev != nil {
				wasUnavailable = prev.Enabled && !prev.Available
			}
			// 一次编辑包含多次写（UpdateRAPI + 自动映射的 SetLAPIRAPIOrder 等），
			// 包进 saveScope 让写后拉回只跑一次。
			endScope := beginSaveScope()
			if err := store.A().UpdateRAPI(&rapi); err != nil {
				endScope()
				writeJSONError(w, 500, err)
				return
			}
			// 四段属性可能刚被改过：按新四段找对应的自动接口（同属性接口已存在
			// 就把模型追加到其调用链末尾），旧接口该摘的摘；找不到才新建接口。
			syncRAPILAPIMapping(&rapi)
			endScope()
			if wasUnavailable {
				// 重探测放后台：上游探测（多格式 × 多候选 URL，超时可达数十秒）
				// 不能挡住保存响应，否则纯改名也要等很久。
				go recoverRAPIsAsyncDetail([]int64{rapi.ID}, "whitelist edit", rapi.Alias)
			}
			w.Write([]byte(`{"success":true}`))

		case http.MethodDelete:
			id := r.URL.Query().Get("id")
			force := r.URL.Query().Get("force") == "true"
			// sync=true is used by the discovery wizard when a previously
			// auto-discovered model is no longer returned by the platform. It
			// bypasses the enabled/available guard (the model may still be
			// "effective") and always cascades (removes LAPI refs + metrics).
			sync := r.URL.Query().Get("sync") == "true"
			// confirm=true is sent by the console after the user explicitly
			// confirms deletion of an enabled+available manual model: skip the
			// enabled/available guard and delete immediately.
			confirm := r.URL.Query().Get("confirm") == "true"
			// 非法 id 答 400 而不是拿着 id=0 去查库再答 404 —— "不存在"
			// 会误导调用方以为 id 合法只是没这条记录。
			rapiID, ok := parseID(id)
			if !ok {
				writeJSONError(w, 400, fmt.Errorf("invalid id"))
				return
			}

			// State-based delete: active RAPIs cannot be deleted
			rapiInfo, err := store.A().GetRAPIByID(rapiID)
			if err != nil {
				writeJSONError(w, 404, fmt.Errorf("模型不存在"))
				return
			}
			if !sync && !confirm && rapiInfo.Enabled && rapiInfo.Available {
				writeJSONError(w, 403, fmt.Errorf("生效状态的模型不能删除，请先禁用"))
				return
			}

			// 删前先反查它挂在哪些接口上：删完归属就没了，空自动接口清理要用。
			affectedLAPIs := lapiIDsForRAPIs([]int64{rapiID})
			if force || sync {
				// Cascade delete: remove LAPI references + metrics + RAPI
				if err := store.A().DeleteRAPICascade(rapiID); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				proxyGateway.InvalidateRAPI(rapiID)
			} else {
				// Non-force: only succeeds if no LAPI references exist
				if err := store.A().DeleteRAPI(rapiID); err != nil {
					writeJSONError(w, 409, err)
					return
				}
				proxyGateway.InvalidateRAPI(rapiID)
			}
			pruneEmptyAutoLAPIs(affectedLAPIs)
			w.Write([]byte(`{"success":true}`))
		}
	})

	// Key-model direct test: POST /api/rapis/test {rapi_id, key_id, body}
	// Sends a real chat/completions request straight to the upstream platform with
	// the chosen key, bypassing the routing chain — for verifying a specific
	// key-model pairing (e.g. after billing cooldown or whitelist edits).
	mux.HandleFunc("/api/rapis/test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			RAPIID         int64  `json:"rapi_id"`
			PlatformID     int64  `json:"platform_id"`
			Model          string `json:"model"`
			KeyID          int64  `json:"key_id"`
			Body           string `json:"body"`
			Format         string `json:"format"`
			CustomHeaders  string `json:"custom_headers"`
			ClearOnSuccess bool   `json:"clear_on_success"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		target, status, err := resolveRAPITestTarget(req.RAPIID, req.PlatformID, req.KeyID, req.Model, req.Format, req.CustomHeaders)
		if err != nil {
			writeJSONError(w, status, err)
			return
		}
		rapi, platform := target.rapi, target.platform

		// Default minimal test body when none is provided.
		body := req.Body
		if strings.TrimSpace(body) == "" {
			body = defaultTestBody(rapi.Model, target.format, false)
		}
		if converted, convErr := convertTestBody(body, target.format); convErr != nil {
			writeJSONError(w, 400, convErr)
			return
		} else {
			body = converted
		}

		client := &http.Client{Timeout: 60 * time.Second}
		httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target.upstreamURL, strings.NewReader(body))
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		applyRAPITestAuth(httpReq, target)

		start := time.Now()
		resp, err := client.Do(httpReq)
		if err != nil {
			writeJSONError(w, 502, fmt.Errorf("上游请求失败: %v", err))
			return
		}
		defer resp.Body.Close()
		respBody, _ := io.ReadAll(resp.Body)
		if len(respBody) > 60*1024 {
			respBody = respBody[:60*1024]
		}
		latency := time.Since(start).Milliseconds()

		logger.DefaultConsole().Info("service", "[RAPI-TEST] direct key-model test",
			"rapi_id", rapi.ID, "key_id", req.KeyID, "model", rapi.Model,
			"url", target.upstreamURL, "status", resp.StatusCode, "latency_ms", latency)

		// One-click recovery: on a 2xx response, clear the key's failure marker so
		// the scheduler stops skipping it and it re-enters the pool immediately.
		// A successful direct test also proves this key serves this model — clear
		// any key×model capability block for the pair.
		cleared := false
		if req.ClearOnSuccess && req.KeyID > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if err := clearKeyFailureState(platform.ID, req.KeyID); err == nil {
				cleared = true
			}
			proxyGateway.UnblockKeyForModel(req.KeyID, rapi.ID)
		}

		data, _ := json.Marshal(map[string]any{
			"status":     resp.StatusCode,
			"latency_ms": latency,
			"body":       string(respBody),
			"cleared":    cleared,
		})
		w.Write(data)
	})

	// Streaming twin of /api/rapis/test. The buffered endpoint above only returns
	// after the last byte, so sending `stream:true` through it gains nothing — the
	// panel gets assembled text at the end, exactly like a non-streaming call.
	// This one relays upstream bytes as they arrive so the playground can render
	// tokens live.
	//
	// Wire format is our own SSE envelope (open / meta / chunk / done / error)
	// instead of raw upstream frames: the panel needs status, latency and the
	// clear-on-success outcome without a second round trip, and framing payloads
	// as JSON keeps multi-byte UTF-8 and stray newlines from corrupting the stream.
	mux.HandleFunc("/api/rapis/test/stream", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			RAPIID         int64  `json:"rapi_id"`
			PlatformID     int64  `json:"platform_id"`
			Model          string `json:"model"`
			KeyID          int64  `json:"key_id"`
			Body           string `json:"body"`
			Format         string `json:"format"`
			CustomHeaders  string `json:"custom_headers"`
			ClearOnSuccess bool   `json:"clear_on_success"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSONError(w, 400, fmt.Errorf("invalid json"))
			return
		}
		target, status, err := resolveRAPITestTarget(req.RAPIID, req.PlatformID, req.KeyID, req.Model, req.Format, req.CustomHeaders)
		if err != nil {
			writeJSONError(w, status, err)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSONError(w, 500, fmt.Errorf("当前连接不支持流式输出"))
			return
		}

		body := req.Body
		if strings.TrimSpace(body) == "" {
			body = defaultTestBody(target.rapi.Model, target.format, true)
		}
		if converted, convErr := convertTestBody(body, target.format); convErr != nil {
			writeJSONError(w, 400, convErr)
			return
		} else {
			body = converted
		}
		// A streaming relay must not inherit the buffered call's 60s ceiling: long
		// generations legitimately exceed it. r.Context() still tears the upstream
		// read down the moment the browser disconnects.
		client := &http.Client{Timeout: 10 * time.Minute}
		httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target.upstreamURL, strings.NewReader(body))
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		applyRAPITestAuth(httpReq, target)

		// Every check above can still answer with plain JSON. From here the response
		// is committed to SSE, so failures travel as events instead of status codes.
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		sse := &sseStream{w: w, f: flusher}
		sse.event("open", map[string]any{"upstream": target.upstreamURL})

		start := time.Now()
		resp, err := client.Do(httpReq)
		if err != nil {
			sse.event("error", map[string]any{"error": "上游请求失败: " + err.Error()})
			return
		}
		defer resp.Body.Close()
		sse.event("meta", map[string]any{"status": resp.StatusCode})

		buf := make([]byte, 4096)
		var pend []byte
		var total int
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				pend = append(pend, buf[:n]...)
				head, tail := utf8SafeSplit(pend)
				if len(head) > 0 {
					total += len(head)
					sse.event("chunk", map[string]any{"c": string(head)})
				}
				pend = append(pend[:0], tail...)
			}
			if readErr != nil {
				if readErr != io.EOF {
					sse.event("error", map[string]any{"error": "读取上游响应失败: " + readErr.Error()})
					return
				}
				break
			}
		}
		if len(pend) > 0 {
			total += len(pend)
			sse.event("chunk", map[string]any{"c": string(pend)})
		}
		latency := time.Since(start).Milliseconds()

		cleared := false
		if req.ClearOnSuccess && req.KeyID > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if err := clearKeyFailureState(target.platform.ID, req.KeyID); err == nil {
				cleared = true
			}
			proxyGateway.UnblockKeyForModel(req.KeyID, target.rapi.ID)
		}

		logger.DefaultConsole().Info("service", "[RAPI-TEST] direct key-model stream test",
			"rapi_id", target.rapi.ID, "key_id", req.KeyID, "model", target.rapi.Model,
			"url", target.upstreamURL, "status", resp.StatusCode,
			"latency_ms", latency, "bytes", total)

		sse.event("done", map[string]any{
			"status":     resp.StatusCode,
			"latency_ms": latency,
			"bytes":      total,
			"cleared":    cleared,
		})
	})

	// Playground relay: POST /api/playground/relay {alias, body, stream}
	//
	// The panel listens on web_port and the proxy on proxy_port, so a browser
	// fetch from the panel straight to the proxy is cross-origin — and the proxy
	// deliberately sends no CORS headers (adding them would let any website spend
	// upstream quota). The "接口" channel of the playground was therefore dead in
	// the browser. Relaying from the panel origin keeps the proxy's posture while
	// still exercising the real routing chain.
	mux.HandleFunc("/api/playground/relay", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			Alias  string `json:"alias"`
			Body   string `json:"body"`
			Stream bool   `json:"stream"`
			// Format selects which gateway ingress path to exercise: "" or
			// "openai" → /v1/chat/completions, "openai_responses" → /v1/responses,
			// "anthropic" → /v1/messages, "gemini" → /v1beta/models/{model}:generateContent.
			Format string `json:"format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSONError(w, 400, fmt.Errorf("invalid json"))
			return
		}
		if strings.TrimSpace(req.Body) == "" {
			writeJSONError(w, 400, fmt.Errorf("body 不能为空"))
			return
		}
		cfg, cfgErr := config.Load()
		if cfgErr != nil {
			writeJSONError(w, 500, fmt.Errorf("读取配置失败: %v", cfgErr))
			return
		}
		port := cfg.ProxyPort
		if port <= 0 {
			port = 9999
		}
		ingressPath, pathErr := playgroundIngressPath(req.Format, req.Alias, req.Body, req.Stream)
		if pathErr != nil {
			writeJSONError(w, 400, pathErr)
			return
		}
		// The panel builds a canonical chat/completions body; when the operator
		// picked another protocol, rewrite it into that protocol so the gateway
		// ingress sees the shape it expects.
		relayBody := req.Body
		if f := strings.TrimSpace(req.Format); f != "" && f != string(apiformat.FormatOpenAI) {
			converted, convErr := convertTestBody(req.Body, f)
			if convErr != nil {
				writeJSONError(w, 400, convErr)
				return
			}
			relayBody = converted
		}
		target := fmt.Sprintf("http://127.0.0.1:%d%s", port, ingressPath)
		httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target, strings.NewReader(relayBody))
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if len(cfg.ClientKeys) > 0 {
			httpReq.Header.Set("Authorization", "Bearer "+cfg.ClientKeys[0])
		}

		client := &http.Client{Timeout: 10 * time.Minute}
		start := time.Now()
		resp, err := client.Do(httpReq)
		if err != nil {
			writeJSONError(w, 502, fmt.Errorf("本地网关不可达: %v", err))
			return
		}
		defer resp.Body.Close()

		if !req.Stream {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			data, _ := json.Marshal(map[string]any{
				"status":     resp.StatusCode,
				"latency_ms": time.Since(start).Milliseconds(),
				"body":       string(body),
			})
			w.Header().Set("Content-Type", "application/json")
			w.Write(data)
			return
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSONError(w, 500, fmt.Errorf("当前连接不支持流式输出"))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		sse := &sseStream{w: w, f: flusher}
		sse.event("open", map[string]any{"upstream": target})
		sse.event("meta", map[string]any{"status": resp.StatusCode})

		buf := make([]byte, 4096)
		var pend []byte
		var total int
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				pend = append(pend, buf[:n]...)
				head, tail := utf8SafeSplit(pend)
				if len(head) > 0 {
					total += len(head)
					sse.event("chunk", map[string]any{"c": string(head)})
				}
				pend = append(pend[:0], tail...)
			}
			if readErr != nil {
				if readErr != io.EOF {
					sse.event("error", map[string]any{"error": "读取本地网关响应失败: " + readErr.Error()})
					return
				}
				break
			}
		}
		if len(pend) > 0 {
			total += len(pend)
			sse.event("chunk", map[string]any{"c": string(pend)})
		}
		latency := time.Since(start).Milliseconds()
		logger.DefaultConsole().Info("service", "[PLAYGROUND] relay via local gateway",
			"alias", req.Alias, "status", resp.StatusCode, "latency_ms", latency, "bytes", total)
		sse.event("done", map[string]any{
			"status":     resp.StatusCode,
			"latency_ms": latency,
			"bytes":      total,
		})
	})

	// 多 Key 指纹混淆开关：POST /api/platforms/obfuscate {base_url, enabled}
	// 开关按平台 base_url 存在 settings 表（不新增列、不动 bundle 契约）。
	mux.HandleFunc("/api/platforms/obfuscate", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			BaseURL string `json:"base_url"`
			Enabled bool   `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSONError(w, 400, fmt.Errorf("invalid json"))
			return
		}
		baseURL := strings.TrimSpace(req.BaseURL)
		if baseURL == "" {
			writeJSONError(w, 400, fmt.Errorf("base_url 不能为空"))
			return
		}
		val := ""
		if req.Enabled {
			val = "1"
		}
		if err := db.Get().SetSetting(gateway.ObfuscateSettingKey(baseURL), val); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		gateway.InvalidateObfuscateCache(baseURL)
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obfuscate": req.Enabled})
	})

	// Harness（训练场）：最基本的 agent 循环。模型可调用工具（列目录 / 读文件 /
	// 写文件 / 运行命令），服务端执行工具并把结果回填进上下文，直到模型给出
	// 最终回答或步数用尽。循环跑在服务端（工具操作的是网关所在机器），面板通过
	// SSE 事件流实时看到每一步。
	mux.HandleFunc("/api/harness/run", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req harnessRunRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSONError(w, 400, fmt.Errorf("invalid json"))
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeJSONError(w, 500, fmt.Errorf("当前连接不支持流式输出"))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		sse := &sseStream{w: w, f: flusher}
		runHarness(r.Context(), req, sse.event)
	})

	// Key×model capability block management (the platform revoked a key's access
	// to a model). GET lists all blocks; DELETE removes one (operator cleared it
	// or the platform re-granted access) and re-probes the model.
	mux.HandleFunc("/api/key-model-blocks", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			blocks, err := db.Get().GetKeyModelBlocks()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if blocks == nil {
				blocks = []models.KeyModelBlock{}
			}
			now := time.Now()
			type blockView struct {
				models.KeyModelBlock
				Expired bool `json:"expired"`
			}
			view := make([]blockView, 0, len(blocks))
			for _, b := range blocks {
				view = append(view, blockView{KeyModelBlock: b, Expired: !b.ExpiresAt.IsZero() && !b.ExpiresAt.After(now)})
			}
			json.NewEncoder(w).Encode(view)
		case http.MethodDelete:
			keyIDStr := r.URL.Query().Get("key_id")
			rapiIDStr := r.URL.Query().Get("rapi_id")
			keyID, keyOK := parseID(keyIDStr)
			rapiID, rapiOK := parseID(rapiIDStr)
			if !keyOK || !rapiOK || keyID == 0 || rapiID == 0 {
				http.Error(w, `{"error":"missing key_id or rapi_id"}`, 400)
				return
			}
			proxyGateway.UnblockKeyForModel(keyID, rapiID)
			// If the model was persisted unavailable because its pool was all
			// blocked, re-probe it now that a key is unblocked. 探测放后台：
			// 同步探测会让"解除限制"按钮等上游最多 8 秒。
			go recoverRAPIsAsync([]int64{rapiID}, "block resolved")
			w.Write([]byte(`{"success":true}`))
		default:
			http.Error(w, `{"error":"method not allowed"}`, 405)
		}
	})

	// Status toggle endpoints
	mux.HandleFunc("/api/platforms/toggle", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID      int64 `json:"id"`
			Enabled bool  `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if err := store.A().SetPlatformEnabled(req.ID, req.Enabled); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		// Sync all RAPIs for this platform: disable+invalidate or enable+revalidate.
		rapis, _ := store.A().GetRAPIsByPlatform(req.ID)
		for _, r := range rapis {
			// 级联开关：中途失败直接 500 而不是继续把剩下的一半也改了还报成功。
			if !req.Enabled {
				if err := store.A().SetRAPIEnabled(r.ID, false); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				proxyGateway.InvalidateRAPI(r.ID)
			} else {
				if err := store.A().SetRAPIEnabled(r.ID, true); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				proxyGateway.RevalidateRAPI(r.ID)
			}
		}
		w.Write([]byte(`{"success":true}`))
	})

	mux.HandleFunc("/api/rapis/toggle", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID      int64 `json:"id"`
			Enabled bool  `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if err := store.A().SetRAPIEnabled(req.ID, req.Enabled); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		// Sync in-memory scheduler state with the new enabled value.
		if !req.Enabled {
			proxyGateway.InvalidateRAPI(req.ID)
		} else {
			proxyGateway.RevalidateRAPI(req.ID)
		}
		w.Write([]byte(`{"success":true}`))
	})

	// Restore a platform-failed RAPI: clears available=false and unavailable_reason.
	mux.HandleFunc("/api/rapis/restore", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID int64 `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		rapi, err := store.A().GetRAPIByID(req.ID)
		if err != nil {
			writeJSONError(w, 404, fmt.Errorf("模型不存在"))
			return
		}
		// Real probe: detect supported formats against the upstream using the same
		// credentials real requests use — the first usable platform key, not the
		// often-empty legacy platform token (the JD recovery blind spot). If any
		// format responds, the model is reachable. Only then do we clear
		// unavailable and revalidate. This avoids "recovering" a model that
		// fails again instantly.
		probeClient := &http.Client{Timeout: 15 * time.Second}
		probeCtx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		probeToken := platformKeyToken(rapi.PlatformID, rapi.Token)
		results := apiformat.DetectFormats(probeCtx, rapi.BaseURL, rapi.Model, probeToken, probeClient)
		var supported []apiformat.APIFormat
		for _, res := range results {
			if res.Supported {
				supported = append(supported, res.Format)
			}
		}
		if len(supported) == 0 {
			writeJSONError(w, 502, fmt.Errorf("连通测试失败：上游无响应或不支持任何协议"))
			return
		}
		if err := db.Get().SetRAPIUnavailableWithReason(req.ID, true, ""); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		if len(supported) > 0 {
			// 探测出的协议 support 已返回给调用方，这里落库失败不能静默：
			// 否则面板显示"支持"而网关行为还是旧的。
			if err := store.A().UpdateRAPIFormats(req.ID, apiformat.FormatsToJSON(supported)); err != nil {
				writeJSONError(w, 500, err)
				return
			}
		}
		proxyGateway.RevalidateRAPI(req.ID)
		logger.DefaultConsole().Info("service", "[API] restoreRAPI probed ok",
			"rapi_id", req.ID, "alias", rapi.Alias, "formats", fmt.Sprint(supported))
		resp, _ := json.Marshal(map[string]interface{}{
			"success": true,
			"formats": supported,
		})
		w.Write(resp)
	})

	// Probe and recover every RAPI currently persisted as unavailable.
	// Powers the dashboard "retry all unhealthy models" action.
	mux.HandleFunc("/api/system/retry-unhealthy", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		cfg, err := config.Load()
		if err != nil {
			cfg = &config.Config{RetryConcurrency: 8, RetryTimeoutSec: 15}
		}
		logger.DefaultConsole().Info("service", "[API] retry-unhealthy triggered")
		rep := proxyGateway.RecoverUnhealthyRAPIs(r.Context(), cfg.RetryConcurrency, cfg.RetryTimeoutSec)
		logger.DefaultConsole().Info("service", "[API] retry-unhealthy done",
			"probed", rep.Probed, "recovered", len(rep.Recovered), "failed", len(rep.Failed))
		json.NewEncoder(w).Encode(rep)
	})

	// Restore an invalidated platform: re-fetch /v1/models to verify connectivity.
	// On success: set available=true and revalidate all child RAPIs.
	mux.HandleFunc("/api/platforms/restore", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID int64 `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		platform, err := store.A().GetPlatformByID(req.ID)
		if err != nil {
			writeJSONError(w, 404, fmt.Errorf("platform not found"))
			return
		}

		// Build the list-models URL. Real Google Generative Language endpoints
		// require /v1beta/models + x-goog-api-key; the OpenAI /v1/models + Bearer
		// path 404s/401s there. Branch exactly like fetch-models / probePlatform.
		// Use the first usable key (skips disabled/permanently-failed/expired).
		fetchToken := platformKeyToken(platform.ID, platform.Token)

		client := &http.Client{Timeout: 15 * time.Second}
		httpReq, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, "", nil)
		if apiformat.IsGoogleNativeBaseURL(platform.BaseURL) {
			modelsURL := apiformat.BuildGoogleListModelsURL(platform.BaseURL)
			httpReq.URL, _ = url.Parse(modelsURL)
			httpReq.Header.Set(apiformat.GoogleAPIKeyHeader, fetchToken)
		} else {
			modelsURL := apiformat.NormalizeModelsBaseURL(platform.BaseURL) + "/v1/models"
			httpReq.URL, _ = url.Parse(modelsURL)
			httpReq.Header.Set("Authorization", "Bearer "+fetchToken)
		}
		httpReq.Header.Set("Content-Type", "application/json")

		logger.DefaultConsole().Info("service", "[RESTORE] testing platform",
			"platform_id", req.ID, "url", httpReq.URL.String())
		resp, err := client.Do(httpReq)
		if err != nil {
			writeJSONError(w, 502, fmt.Errorf("连接失败: %v", err))
			return
		}
		defer resp.Body.Close()
		// Drain for connection reuse; only the status code matters here.
		_, _ = io.ReadAll(resp.Body)

		if resp.StatusCode != 200 {
			writeJSONError(w, 502, fmt.Errorf("平台返回 %d，恢复失败", resp.StatusCode))
			return
		}

		// Success: restore platform and all child RAPIs. The Platform entity
		// persists available=true as its transition effect; then every child
		// RAPI is cleared + revalidated.
		pe := proxyGateway.Scheduler().PlatformEntity(req.ID, false)
		pe.OnDetectSuccess()
		rapis, _ := store.A().GetRAPIsByPlatform(req.ID)
		for _, rapi := range rapis {
			if err := db.Get().SetRAPIUnavailableWithReason(rapi.ID, true, ""); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			proxyGateway.RevalidateRAPI(rapi.ID)
		}
		logger.DefaultConsole().Info("service", "[RESTORE] platform restored",
			"platform_id", req.ID, "rapis_revalidated", len(rapis))
		w.Write([]byte(`{"success":true}`))
	})

	// Custom headers endpoint: GET/PUT /api/rapis/headers?id=N
	mux.HandleFunc("/api/rapis/headers", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		id := r.URL.Query().Get("id")
		rapiID, ok := parseID(id)
		if !ok || rapiID == 0 {
			http.Error(w, `{"error":"missing id"}`, 400)
			return
		}

		switch r.Method {
		case http.MethodGet:
			rapi, err := store.A().GetRAPIByID(rapiID)
			if err != nil {
				writeJSONError(w, 404, fmt.Errorf("RAPI not found"))
				return
			}
			resp, _ := json.Marshal(map[string]string{"custom_headers": rapi.CustomHeaders})
			w.Write(resp)

		case http.MethodPut:
			var body struct {
				CustomHeaders string `json:"custom_headers"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			if err := store.A().UpdateRAPIHeaders(rapiID, body.CustomHeaders); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			w.Write([]byte(`{"success":true}`))

		default:
			http.Error(w, `{"error":"method not allowed"}`, 405)
		}
	})

	// 模型属性词表：GET 列表 / POST 新增一条路径 / DELETE 删除匹配前缀的路径及其下属。
	// 路径 = 厂商/系列/版本/后缀，比较一律不区分大小写。词表只存"已知选项"，
	// 模型自身的属性仍存在 rapi 表；词表用于下拉候选与"保存成选项"。
	mux.HandleFunc("/api/model-attrs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			opts, err := db.Get().GetModelAttrOptions()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if opts == nil {
				opts = []models.ModelAttrOption{}
			}
			json.NewEncoder(w).Encode(opts)

		case http.MethodPost:
			var o models.ModelAttrOption
			if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			if o.IsEmpty() {
				writeJSONError(w, 400, fmt.Errorf("属性不能全空"))
				return
			}
			opts, err := db.Get().GetModelAttrOptions()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			opts = models.AddModelAttrOption(opts, o)
			if err := db.Get().SetModelAttrOptions(opts); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"success": true, "options": opts})

		case http.MethodDelete:
			var f models.ModelAttrOption
			// 支持 query 参数（?vendor=&series=&version=&suffix=）或 JSON body。
			q := r.URL.Query()
			f = models.ModelAttrOption{
				Vendor: q.Get("vendor"), Series: q.Get("series"),
				Version: q.Get("version"), Suffix: q.Get("suffix"),
			}
			if f.IsEmpty() {
				_ = json.NewDecoder(r.Body).Decode(&f)
			}
			if f.IsEmpty() {
				writeJSONError(w, 400, fmt.Errorf("删除条件不能全空"))
				return
			}
			opts, err := db.Get().GetModelAttrOptions()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			opts = models.RemoveModelAttrOptions(opts, f)
			if err := db.Get().SetModelAttrOptions(opts); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"success": true, "options": opts})

		default:
			http.Error(w, `{"error":"method not allowed"}`, 405)
		}
	})

	// Format detection endpoint
	mux.HandleFunc("/api/rapis/detect-formats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID int64 `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		rapi, err := store.A().GetRAPIByID(req.ID)
		if err != nil {
			writeJSONError(w, 404, fmt.Errorf("RAPI not found"))
			return
		}
		logger.DefaultConsole().Info("service", "[DETECT] starting format detection",
			"rapi", rapi.Alias, "model", rapi.Model, "base_url", rapi.BaseURL)
		results := apiformat.DetectFormats(r.Context(), rapi.BaseURL, rapi.Model, rapi.Token, nil)
		var supported []apiformat.APIFormat
		for _, res := range results {
			if res.Supported {
				supported = append(supported, res.Format)
			}
		}
		formatsJSON := apiformat.FormatsToJSON(supported)
		if err := store.A().UpdateRAPIFormats(req.ID, formatsJSON); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		logger.DefaultConsole().Info("service", "[DETECT] formats detected",
			"rapi", rapi.Alias, "formats", formatsJSON)
		resp, _ := json.Marshal(map[string]interface{}{
			"success": true,
			"formats": supported,
			"results": results,
		})
		w.Write(resp)
	})

	// Platform formats: POST /api/platforms/formats {id, formats:["openai",...]}
	//
	// Lets the operator pin which protocols a platform serves, instead of relying
	// solely on detection. The gateway routes to a format only when it is in this
	// list, so pinning is also how you stop it from trying (say) chat/completions
	// against a Responses-only endpoint. Endpoints recorded by a previous
	// detection are kept for formats that remain in the list and dropped for
	// formats that were removed.
	mux.HandleFunc("/api/platforms/formats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID      int64    `json:"id"`
			Formats []string `json:"formats"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		platform, err := store.A().GetPlatformByID(req.ID)
		if err != nil || platform == nil {
			writeJSONError(w, 404, fmt.Errorf("平台不存在"))
			return
		}
		raw, _ := json.Marshal(req.Formats)
		formatsJSON, err := apiformat.NormalizeFormatsJSON(string(raw))
		if err != nil {
			writeJSONError(w, 400, err)
			return
		}
		// Prune recorded endpoints for formats the operator just removed.
		endpointsJSON := ""
		if platform.FormatEndpoints != "" && platform.FormatEndpoints != "{}" {
			var endpoints map[string]string
			if json.Unmarshal([]byte(platform.FormatEndpoints), &endpoints) == nil {
				kept := make(map[string]string, len(endpoints))
				for _, f := range apiformat.ParseFormats(formatsJSON) {
					if u, ok := endpoints[string(f)]; ok && u != "" {
						kept[string(f)] = u
					}
				}
				if len(kept) > 0 {
					b, _ := json.Marshal(kept)
					endpointsJSON = string(b)
				}
			}
		}
		if err := store.A().UpdatePlatformFormats(req.ID, formatsJSON, true, endpointsJSON); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		logger.DefaultConsole().Info("service", "[API] platform formats pinned",
			"platform_id", req.ID, "formats", formatsJSON)
		json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"formats": apiformat.ParseFormats(formatsJSON),
		})
	})

	// Probe platform formats: POST /api/platforms/probe-formats {id, base_url?}
	//
	// 面板在让用户勾选协议之前，先用平台当前密钥/模型探测上游真实支持的协议
	// 范围：只把探测通过的协议交给用户选择，避免"勾了什么不代表平台支持什么"。
	// 探测结果里的端点 URL 会顺手记进 format_endpoints（仅当探测用的 base_url
	// 与库中一致，防止把未保存地址的探测结果写进库）。
	mux.HandleFunc("/api/platforms/probe-formats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID      int64  `json:"id"`
			BaseURL string `json:"base_url"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if req.ID == 0 {
			writeJSONError(w, 400, fmt.Errorf("缺少平台 id"))
			return
		}
		platform, err := store.A().GetPlatformByID(req.ID)
		if err != nil || platform == nil {
			writeJSONError(w, 404, fmt.Errorf("平台不存在"))
			return
		}
		baseURL := strings.TrimSpace(req.BaseURL)
		if baseURL == "" {
			baseURL = platform.BaseURL
		}
		token := strings.TrimSpace(platformKeyToken(platform.ID, platform.Token))
		if token == "" {
			writeJSONError(w, 400, fmt.Errorf("平台没有可用密钥，无法探测协议"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()

		// 探测需要一个模型名：优先用平台下已有模型，没有就从 /v1/models 取第一个。
		model := ""
		if rapis, err := store.A().GetRAPIsByPlatform(platform.ID); err == nil {
			for _, ra := range rapis {
				if m := strings.TrimSpace(ra.Model); m != "" {
					model = m
					break
				}
			}
		}
		if model == "" {
			names, _, derr := discoverUpstreamModels(ctx, baseURL, token)
			if derr != nil {
				writeJSONError(w, 400, fmt.Errorf("平台暂无可探测的模型，拉取模型列表也失败：%v", derr))
				return
			}
			if len(names) == 0 {
				writeJSONError(w, 400, fmt.Errorf("平台暂无可探测的模型（模型列表为空），无法探测协议"))
				return
			}
			sort.Strings(names)
			model = names[0]
		}

		results := apiformat.DetectFormats(ctx, baseURL, model, token, nil)
		byFormat := make(map[apiformat.APIFormat]apiformat.DetectResult, len(results))
		for _, res := range results {
			byFormat[res.Format] = res
		}
		// 按 AllFormats 顺序输出，探测并发返回的顺序不稳定。
		supported := make([]apiformat.APIFormat, 0, len(results))
		endpoints := make(map[string]string, len(results))
		for _, f := range apiformat.AllFormats() {
			if res, ok := byFormat[f]; ok && res.Supported {
				supported = append(supported, f)
				if res.URL != "" {
					endpoints[string(f)] = res.URL
				}
			}
		}
		// 只记录探测端点，不改用户已选的 supported_formats：
		// 选择权在面板勾选（保存时提交），这里写的是"探测证明了哪些 URL 可用"。
		if baseURL == platform.BaseURL && len(endpoints) > 0 {
			if b, merr := json.Marshal(endpoints); merr == nil && string(b) != platform.FormatEndpoints {
				existing := strings.TrimSpace(platform.SupportedFormats)
				if existing == "" {
					existing = `["openai"]`
				}
				if uerr := store.A().UpdatePlatformFormats(platform.ID, existing, false, string(b)); uerr != nil {
					logger.DefaultConsole().Warn("service", "[PROBE] persist format endpoints failed",
						"platform_id", platform.ID, "error", uerr.Error())
				}
			}
		}
		logger.DefaultConsole().Info("service", "[PROBE] platform formats probed",
			"platform_id", platform.ID, "model", model, "formats", fmt.Sprint(supported))
		json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"model":   model,
			"formats": supported,
			"results": results,
		})
	})

	// Platform endpoints
	mux.HandleFunc("/api/platforms", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			platforms, err := store.A().GetPlatforms()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if platforms == nil {
				platforms = []models.Platform{}
			}
			for i := range platforms {
				platforms[i].Token = redactToken(platforms[i].Token)
			}
			// 多 Key 指纹混淆开关按平台 base_url 存在 settings 表里（不新增列，
			// 避免动 bundle 契约）；这里把它附在平台对象上，面板直接读。
			out := make([]platformWithObfuscate, 0, len(platforms))
			for i := range platforms {
				out = append(out, platformWithObfuscate{
					Platform:  platforms[i],
					Obfuscate: gateway.ObfuscateEnabled(db.Get(), platforms[i].BaseURL),
				})
			}
			data, _ := json.Marshal(out)
			w.Write(data)

		case http.MethodPost:
			var p models.Platform
			if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			if err := validatePlatformInput(&p); err != nil {
				writeJSONError(w, 400, err)
				return
			}
			// 新建默认启用：关闭是显式运维动作，走 toggle/编辑页。
			p.Enabled = true
			p.Available = true
			if err := store.A().CreatePlatform(&p); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			p.Token = redactToken(p.Token)
			data, _ := json.Marshal(p)
			w.Write(data)

		case http.MethodPut:
			var p models.Platform
			if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			if err := validatePlatformInput(&p); err != nil {
				writeJSONError(w, 400, err)
				return
			}
			// GET 只回打码 token：客户端原样回写打码值时保留库中原值。
			if isRedactedToken(p.Token) {
				prev, err := store.A().GetPlatformByID(p.ID)
				if err != nil {
					writeJSONError(w, 404, fmt.Errorf("平台不存在"))
					return
				}
				p.Token = prev.Token
			}
			// 面板编辑表单不带 supported_formats/format_endpoints 时保留库中原值：
			// UpdatePlatform 会把空值写成 ["openai"]，那会把已探测出的协议和精确
			// 端点一并抹掉，网关随即退回 chat/completions 拼接 URL。
			if strings.TrimSpace(p.SupportedFormats) == "" || p.FormatEndpoints == "" {
				prev, err := store.A().GetPlatformByID(p.ID)
				if err != nil {
					writeJSONError(w, 404, fmt.Errorf("平台不存在"))
					return
				}
				if strings.TrimSpace(p.SupportedFormats) == "" {
					p.SupportedFormats = prev.SupportedFormats
				}
				if p.FormatEndpoints == "" {
					p.FormatEndpoints = prev.FormatEndpoints
				}
			}
			if err := store.A().UpdatePlatform(&p); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			w.Write([]byte(`{"success":true}`))

		case http.MethodDelete:
			id := r.URL.Query().Get("id")
			force := r.URL.Query().Get("force") == "true"
			pID, ok := parseID(id)
			if !ok {
				writeJSONError(w, 400, fmt.Errorf("invalid id"))
				return
			}

			// State-based delete: active platforms cannot be deleted
			platform, err := store.A().GetPlatformByID(pID)
			if err != nil {
				writeJSONError(w, 404, fmt.Errorf("平台不存在"))
				return
			}
			if platform.Enabled && platform.Available {
				writeJSONError(w, 403, fmt.Errorf("生效状态的平台不能删除，请先禁用"))
				return
			}

			if force {
				// Cascade delete: platform + all child RAPIs + references + keys
				// Invalidate all child RAPIs in scheduler first
				rapis, _ := store.A().GetRAPIsByPlatform(pID)
				rapiIDs := make([]int64, 0, len(rapis))
				for _, rapi := range rapis {
					proxyGateway.InvalidateRAPI(rapi.ID)
					rapiIDs = append(rapiIDs, rapi.ID)
				}
				// 级联删模型前先记下受影响接口：删完就查不到归属了。
				affectedLAPIs := lapiIDsForRAPIs(rapiIDs)
				if err := store.A().DeletePlatformCascade(pID); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				pruneEmptyAutoLAPIs(affectedLAPIs)
			} else {
				// Non-force: only succeeds if no child RAPIs exist
				if err := store.A().DeletePlatform(pID); err != nil {
					writeJSONError(w, 409, err)
					return
				}
			}
			w.Write([]byte(`{"success":true}`))
		}
	})

	// Upstream test for the unified add wizard: probes an arbitrary base_url+token
	// (with optional model) without saving anything. model empty = /v1/models
	// connectivity probe; model set = minimal chat completion against that model.
	mux.HandleFunc("/api/upstream/test", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			BaseURL string `json:"base_url"`
			Token   string `json:"token"`
			Model   string `json:"model"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		req.BaseURL = strings.TrimSpace(req.BaseURL)
		if req.BaseURL == "" {
			writeJSONError(w, 400, fmt.Errorf("base_url 不能为空"))
			return
		}
		if strings.TrimSpace(req.Token) == "" {
			writeJSONError(w, 400, fmt.Errorf("token 不能为空"))
			return
		}

		googleNative := apiformat.IsGoogleNativeBaseURL(req.BaseURL)
		client := &http.Client{Timeout: 30 * time.Second}
		start := time.Now()

		if strings.TrimSpace(req.Model) == "" {
			// Connectivity probe: GET /v1/models (or Google /v1beta/models).
			var modelsURL string
			hreq, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, "", nil)
			if googleNative {
				modelsURL = apiformat.BuildGoogleListModelsURL(req.BaseURL)
				hreq.Header.Set(apiformat.GoogleAPIKeyHeader, req.Token)
			} else {
				modelsURL = apiformat.NormalizeModelsBaseURL(req.BaseURL) + "/v1/models"
				hreq.Header.Set("Authorization", "Bearer "+req.Token)
			}
			hreq.URL, _ = url.Parse(modelsURL)
			resp, err := client.Do(hreq)
			if err != nil {
				writeJSONError(w, 502, fmt.Errorf("连接失败: %v", err))
				return
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if len(body) > 8192 {
				body = body[:8192]
			}
			json.NewEncoder(w).Encode(map[string]any{
				"ok":         resp.StatusCode >= 200 && resp.StatusCode < 300,
				"status":     resp.StatusCode,
				"latency_ms": time.Since(start).Milliseconds(),
				"body":       string(body),
			})
			return
		}

		// Model test: minimal chat completion.
		format := apiformat.FormatOpenAI
		if googleNative {
			format = apiformat.FormatGemini
		}
		upstreamURL := apiformat.BuildURLs(req.BaseURL, req.Model, format)[0]
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":16}`, req.Model)
		hreq, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, upstreamURL, strings.NewReader(body))
		if googleNative {
			hreq.Header.Set(apiformat.GoogleAPIKeyHeader, req.Token)
		} else {
			hreq.Header.Set("Authorization", "Bearer "+req.Token)
		}
		hreq.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(hreq)
		if err != nil {
			writeJSONError(w, 502, fmt.Errorf("请求失败: %v", err))
			return
		}
		defer resp.Body.Close()
		respBody, _ := io.ReadAll(resp.Body)
		if len(respBody) > 8192 {
			respBody = respBody[:8192]
		}
		json.NewEncoder(w).Encode(map[string]any{
			"ok":         resp.StatusCode >= 200 && resp.StatusCode < 300,
			"status":     resp.StatusCode,
			"latency_ms": time.Since(start).Milliseconds(),
			"body":       string(respBody),
		})
	})

	// Fetch models from platform's /v1/models endpoint
	mux.HandleFunc("/api/platforms/fetch-models", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID int64 `json:"id"`
			// 一次性发现（新增向导里的新平台，尚未入库）：直接给 base_url + token
			// 探测，不读 DB。id 与 base_url 二选一，id 优先。
			BaseURL string `json:"base_url"`
			Token   string `json:"token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		var baseURL, fetchToken, platName string
		if req.ID != 0 {
			platform, err := store.A().GetPlatformByID(req.ID)
			if err != nil {
				writeJSONError(w, 404, fmt.Errorf("platform not found"))
				return
			}
			baseURL, platName = platform.BaseURL, platform.Name
			// Task 19: Use the first (index=0) PlatformKey token instead of platform.Token.
			fetchToken = platform.Token
			if keys, err := store.A().GetPlatformKeys(platform.ID); err == nil && len(keys) > 0 {
				fetchToken = keys[0].Token
			}
		} else {
			baseURL = strings.TrimSpace(req.BaseURL)
			// 向导粘贴的 key 常带首尾空白/换行：入库前已 trim，这里同样处理，
			// 否则 Bearer 尾随空格直接 401，而入库后反而能用，造成
			// “新建发现失败、入库后发现成功”的假象。
			fetchToken = strings.TrimSpace(req.Token)
			platName = baseURL
			if baseURL == "" || fetchToken == "" {
				writeJSONError(w, http.StatusBadRequest,
					errors.New("一次性发现需要 base_url 与 token（请在向导第①步填地址、第②步填密钥）"))
				return
			}
		}

		modelNames, errStatus, ferr := discoverUpstreamModels(r.Context(), baseURL, fetchToken)
		if ferr != nil {
			writeJSONError(w, errStatus, ferr)
			return
		}

		sort.Strings(modelNames)

		logger.DefaultConsole().Info("service", "[FETCH] models fetched",
			"count", len(modelNames), "platform", platName)
		resp2, _ := json.Marshal(map[string]interface{}{
			"success": true,
			"models":  modelNames,
		})
		w.Write(resp2)
	})

	// Batch create RAPIs + platform-level format detection
	mux.HandleFunc("/api/rapis/batch", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			PlatformID int64    `json:"platform_id"`
			Models     []string `json:"models"`
			// Source: "auto_discover" (from discovery wizard) or "manual". Defaults to
			// "manual" for backward compatibility. Auto-discovered models may be pruned
			// by a later re-sync; manual models are never auto-pruned.
			Source string `json:"source"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if len(req.Models) == 0 {
			writeJSONError(w, 400, fmt.Errorf("no models specified"))
			return
		}
		source := req.Source
		if source == "" {
			source = "manual"
		}
		platform, err := store.A().GetPlatformByID(req.PlatformID)
		if err != nil {
			writeJSONError(w, 404, fmt.Errorf("platform not found"))
			return
		}

		// Platform-level format detection (once for all RAPIs). The result becomes
		// the platform-level authority (platform.supported_formats) and is also
		// cached on each created RAPI for the gateway's routing checks. We also
		// record each format's first working URL in platform.format_endpoints so
		// the gateway can forward to the exact endpoint detection proved works
		// (important for aggregators with non-standard paths).
		logger.DefaultConsole().Info("service", "[BATCH] detecting formats for platform", "platform", platform.Name)
		// Use the first usable platform key (not platform.Token, which may be empty
		// when keys live in credential) so format detection exercises the same
		// credentials as real requests.
		detectResults := apiformat.DetectFormats(r.Context(), platform.BaseURL, req.Models[0], platformKeyToken(req.PlatformID, platform.Token), nil)
		var supportedFormats []apiformat.APIFormat
		endpoints := make(map[string]string, len(detectResults))
		for _, res := range detectResults {
			if res.Supported {
				supportedFormats = append(supportedFormats, res.Format)
				if res.URL != "" {
					endpoints[string(res.Format)] = res.URL
				}
			}
		}
		formatsJSON := apiformat.FormatsToJSON(supportedFormats)
		var endpointsJSON string
		if len(endpoints) > 0 {
			b, _ := json.Marshal(endpoints)
			endpointsJSON = string(b)
		}
		// Persist as the platform-level authority (propagate to child RAPIs below).
		if formatsJSON != "" {
			if err := store.A().UpdatePlatformFormats(req.PlatformID, formatsJSON, false, endpointsJSON); err != nil {
				logger.DefaultConsole().Error("service", "[BATCH] UpdatePlatformFormats failed",
					"platform_id", req.PlatformID, "error", err.Error())
			}
		}
		logger.DefaultConsole().Info("service", "[BATCH] platform formats detected",
			"platform", platform.Name, "formats", formatsJSON, "endpoints", endpointsJSON)

		// Create RAPIs
		created := make([]map[string]interface{}, 0)
		var errors []string
		// 批量导入是复合保存的最坏情况：N 个模型 × (CreateRAPI + 自动映射多次写)，
		// 不抑制的话每个模型都要拉一遍全量 bundle。整批包进一个 saveScope。
		endScope := beginSaveScope()
		for _, modelName := range req.Models {
			modelName = strings.TrimSpace(modelName)
			// Alias is lowercase for matching; Model preserves original casing from
			// platform. The provider's original name also becomes the model remark
			// (模型备注) so the auto-derived display name falls back to it.
			rapi := models.RAPI{
				Alias:            strings.ToLower(modelName),
				Model:            modelName,
				Notes:            modelName,
				PlatformID:       req.PlatformID,
				Enabled:          true,
				Available:        true,
				SupportedFormats: formatsJSON,
				Source:           source,
			}
			if err := store.A().CreateRAPI(&rapi); err != nil {
				errors = append(errors, fmt.Sprintf("%s: %v", modelName, err))
				logger.DefaultConsole().Error("service", "[BATCH] create RAPI failed",
					"model", modelName, "error", err.Error())
			} else {
				syncRAPILAPIMapping(&rapi)
				created = append(created, map[string]interface{}{
					"id":     rapi.ID,
					"alias":  rapi.Alias,
					"model":  rapi.Model,
					"source": rapi.Source,
				})
			}
		}

		logger.DefaultConsole().Info("service", "[BATCH] RAPIs created",
			"count", len(created), "platform", platform.Name, "formats", formatsJSON)
		endScope()
		resp, _ := json.Marshal(map[string]interface{}{
			"success":        true,
			"created":        len(created),
			"failed":         len(errors),
			"errors":         errors,
			"formats":        supportedFormats,
			"detect_results": detectResults,
			"rapis":          created,
		})
		w.Write(resp)
	})

	// Platform Keys CRUD + probe endpoint: /api/platforms/{id}/keys[/{keyId}/probe]
	mux.HandleFunc("/api/platforms/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		// Only handle paths that look like /api/platforms/{id}/keys
		path := strings.TrimPrefix(r.URL.Path, "/api/platforms/")
		parts := strings.Split(path, "/")
		if len(parts) < 2 || parts[1] != "keys" {
			http.Error(w, `{"error":"not found"}`, 404)
			return
		}

		platformID, ok := parseID(parts[0])
		if !ok || platformID == 0 {
			http.Error(w, `{"error":"invalid platform id"}`, 400)
			return
		}

		// Sub-path: /api/platforms/{id}/keys/{keyId}/probe
		if len(parts) == 4 && parts[3] == "probe" {
			handleKeyProbe(w, r, platformID, parts[2])
			return
		}

		switch r.Method {
		case http.MethodGet:
			keys, err := store.A().GetPlatformKeys(platformID)
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if keys == nil {
				keys = []models.PlatformKey{}
			}
			redactKeys(keys)
			data, _ := json.Marshal(keys)
			w.Write(data)

		case http.MethodPost:
			var k models.PlatformKey
			if err := json.NewDecoder(r.Body).Decode(&k); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			k.PlatformID = platformID
			if isRedactedToken(k.Token) {
				writeJSONError(w, 400, fmt.Errorf("token 看起来是打码值（含 ***），请填写完整密钥"))
				return
			}
			// 新建默认启用：关闭是显式运维动作，走 toggle/编辑页。
			k.Enabled = true
			if err := store.A().AddPlatformKey(&k); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			// A usable key was added: automatically re-probe any models of this
			// platform that were marked unavailable because all their keys were
			// dead, and restore the ones that actually respond with the new key.
			// Models whose pool is still dead stay marked unavailable.
			if strings.TrimSpace(k.Token) != "" {
				// 探测放后台：上游探测（多格式 × 多候选 URL）每个模型最多等 8 秒，
				// 放在这里会让"添加密钥"响应被上游的慢响应拖住。
				go recoverPlatformRAPIsAsync(platformID, "key add")
			}
			k.Token = redactToken(k.Token)
			data, _ := json.Marshal(k)
			w.Write(data)

		case http.MethodPut:
			// Single-key update when ?key_id=N is given (edit label/free/expiry/enabled
			// without replacing the whole list). An empty token keeps the stored one,
			// so the client never has to echo the plaintext secret back.
			if keyIDStr := r.URL.Query().Get("key_id"); keyIDStr != "" {
				kid, ok := parseID(keyIDStr)
				if !ok {
					http.Error(w, `{"error":"invalid key_id"}`, 400)
					return
				}
				var k models.PlatformKey
				if err := json.NewDecoder(r.Body).Decode(&k); err != nil {
					http.Error(w, `{"error":"invalid json"}`, 400)
					return
				}
				k.ID = kid
				k.PlatformID = platformID
				if isRedactedToken(k.Token) {
					k.Token = "" // 打码值 = 不修改，走下面"保留库中原值"分支
				}
				if strings.TrimSpace(k.Token) == "" {
					keys, err := store.A().GetPlatformKeys(platformID)
					if err != nil {
						writeJSONError(w, 500, err)
						return
					}
					for i := range keys {
						if keys[i].ID == kid {
							k.Token = keys[i].Token
							break
						}
					}
					if k.Token == "" {
						writeJSONError(w, 404, fmt.Errorf("key not found"))
						return
					}
				}
				if err := store.A().UpdatePlatformKey(&k); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				w.Write([]byte(`{"success":true}`))
				return
			}

			// Replace entire key list.
			var keys []models.PlatformKey
			if err := json.NewDecoder(r.Body).Decode(&keys); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			// Adopt stable ids and preserve failure state (failure_type/reason/failed_at)
			// across the whole-list replace: saving the platform edit form must never
			// re-id keys (that would break RAPI key_ids whitelists) nor silently clear
			// cooldowns / permanent-failure markers. Clients that send ids (current
			// dashboard) match directly; id-less clients (old cached pages, raw API
			// callers) fall back to matching by decrypted token to keep identity.
			existing, _ := store.A().GetPlatformKeys(platformID)
			byID := make(map[int64]models.PlatformKey, len(existing))
			byToken := make(map[string]models.PlatformKey, len(existing))
			for _, ek := range existing {
				byID[ek.ID] = ek
				if t := strings.TrimSpace(ek.Token); t != "" {
					byToken[t] = ek
				}
			}
			for i := range keys {
				// 打码值 = 不修改：按 id 取回库中原值；找不到原值的打码 token 拒收，
				// 绝不能把 "sk-xxxx***yyyy" 当新密钥存进库。
				if isRedactedToken(keys[i].Token) {
					prev, ok := byID[keys[i].ID]
					if !ok || keys[i].ID <= 0 {
						writeJSONError(w, 400, fmt.Errorf("第 %d 个 key 的 token 是打码值且无法对应已有密钥，请填写完整密钥", i+1))
						return
					}
					keys[i].Token = prev.Token
				}
				if keys[i].ID > 0 {
					if prev, ok := byID[keys[i].ID]; ok {
						keys[i].FailureType = prev.FailureType
						keys[i].FailureReason = prev.FailureReason
						keys[i].FailedAt = prev.FailedAt
					}
					continue
				}
				// id-less key: match by token to keep identity (and failure state).
				if t := strings.TrimSpace(keys[i].Token); t != "" {
					if prev, ok := byToken[t]; ok {
						keys[i].ID = prev.ID
						keys[i].FailureType = prev.FailureType
						keys[i].FailureReason = prev.FailureReason
						keys[i].FailedAt = prev.FailedAt
					}
				}
			}
			if err := store.A().SetPlatformKeys(platformID, keys); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			// Mirrors POST: a non-empty key list restores the platform.
			hasNonEmpty := false
			for _, k := range keys {
				if strings.TrimSpace(k.Token) != "" {
					hasNonEmpty = true
					break
				}
			}
			if hasNonEmpty {
				// 探测放后台：整平台所有失活模型一起探，同步做会让"保存密钥列表"
				// 的响应被上游慢响应整段拖住。
				go recoverPlatformRAPIsAsync(platformID, "key list replace")
			}
			w.Write([]byte(`{"success":true}`))

		case http.MethodDelete:
			keyID := r.URL.Query().Get("key_id")
			kid, ok := parseID(keyID)
			if !ok || kid == 0 {
				http.Error(w, `{"error":"missing key_id"}`, 400)
				return
			}
			// Strip the deleted key from every RAPI key_ids whitelist first so no
			// model keeps a dangling reference (silent pool shrink). Report the
			// affected models back to the UI for the confirmation toast.
			removedFrom, err := store.A().DetachKeyFromRAPIs(kid)
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if err := store.A().DeletePlatformKey(kid); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			// Drop the in-memory scheduler entity (cooldown / recovery scan).
			proxyGateway.RemoveKey(kid)
			// 连带效应未读（用户操作本身不记，但删 key 导致模型失去绑定的
			// 隐性后果需要浮出）：有多少模型被摘掉了这把 key。
			if len(removedFrom) > 0 {
				detail := strings.Join(removedFrom, "、")
				if len([]rune(detail)) > 120 {
					detail = string([]rune(detail)[:120]) + "…"
				}
				recordUnread(notify.MenuModels, "cascade", 0,
					fmt.Sprintf("删除密钥连带：%d 个模型失去密钥绑定", len(removedFrom)), detail)
			}
			data, _ := json.Marshal(map[string]interface{}{
				"success":      true,
				"removed_from": removedFrom,
			})
			w.Write(data)

		default:
			http.Error(w, `{"error":"method not allowed"}`, 405)
		}
	})

	// Sort-order endpoints
	mux.HandleFunc("/api/platforms/reorder", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var ids []int64
		if err := json.NewDecoder(r.Body).Decode(&ids); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if err := store.A().SetPlatformSortOrder(ids); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})

	mux.HandleFunc("/api/rapis/reorder", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var ids []int64
		if err := json.NewDecoder(r.Body).Decode(&ids); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if err := store.A().SetRAPISortOrder(ids); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})

	// LAPI endpoints
	mux.HandleFunc("/api/lapis", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			lapis, err := store.A().GetLAPIs()
			if err != nil {
				writeJSONError(w, 500, err)
				return
			}
			if lapis == nil {
				lapis = []models.LAPI{}
			}
			data, _ := json.Marshal(lapis)
			w.Write(data)

		case http.MethodPost:
			var lapi models.LAPI
			if err := json.NewDecoder(r.Body).Decode(&lapi); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			// Enforce lowercase: LAPI alias must be lowercase to match incoming request model names
			lapi.Alias = strings.ToLower(strings.TrimSpace(lapi.Alias))
			// 新建默认启用：关闭是显式运维动作，走 toggle/编辑页。
			lapi.Enabled = true
			// 面板手工创建的接口一律记为 custom（可编辑/禁用/删除调用链）；
			// auto 接口只由模型补全身份后的自动映射产生（ensureRAPILAPI）。
			lapi.Source = "custom"
			if err := store.A().CreateLAPI(&lapi); err != nil {
				logger.DefaultConsole().Error("service", "[API] CreateLAPI failed",
					"alias", lapi.Alias, "error", err.Error())
				writeJSONError(w, 500, err)
				return
			}
			logger.DefaultConsole().Info("service", "[API] CreateLAPI success",
				"id", lapi.ID, "alias", lapi.Alias)
			data, _ := json.Marshal(lapi)
			w.Write(data)

		case http.MethodPut:
			var lapi models.LAPI
			if err := json.NewDecoder(r.Body).Decode(&lapi); err != nil {
				http.Error(w, `{"error":"invalid json"}`, 400)
				return
			}
			// Enforce lowercase: LAPI alias must be lowercase to match incoming request model names
			lapi.Alias = strings.ToLower(strings.TrimSpace(lapi.Alias))
			if err := store.A().UpdateLAPI(&lapi); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			w.Write([]byte(`{"success":true}`))

		case http.MethodDelete:
			id := r.URL.Query().Get("id")
			lapiID, ok := parseID(id)
			if !ok {
				writeJSONError(w, 400, fmt.Errorf("invalid id"))
				return
			}

			// State-based delete: active LAPIs cannot be deleted
			lapiInfo, err := store.A().GetLAPIByID(lapiID)
			if err != nil {
				writeJSONError(w, 404, fmt.Errorf("路由不存在"))
				return
			}
			if lapiInfo.Enabled {
				writeJSONError(w, 403, fmt.Errorf("生效状态的路由不能删除，请先禁用"))
				return
			}

			if err := store.A().DeleteLAPI(lapiID); err != nil {
				writeJSONError(w, 500, err)
				return
			}
			w.Write([]byte(`{"success":true}`))
		}
	})

	// LAPI toggle endpoint
	mux.HandleFunc("/api/lapis/toggle", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			ID      int64 `json:"id"`
			Enabled bool  `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		if err := store.A().SetLAPIEnabled(req.ID, req.Enabled); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})

	// LAPI-RAPI mapping endpoint
	mux.HandleFunc("/api/lapis/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		// Extract lapi ID from path: /api/lapis/{id}/rapis
		path := strings.TrimPrefix(r.URL.Path, "/api/lapis/")
		parts := strings.Split(path, "/")
		if len(parts) < 1 {
			http.Error(w, `{"error":"invalid path"}`, 400)
			return
		}

		// 路径首段非数字时答 400：之前会拿着 lapiID=0 继续走，
		// 在 GET 分支里变成 500（GetRAPIsForLAPI(0) 的错误直接 500）。
		lapiID, ok := parseID(parts[0])
		if !ok {
			http.Error(w, `{"error":"invalid path"}`, 400)
			return
		}

		// 自定义接口调用节点：/api/lapis/{id}/nodes
		//（平台 / Key / 自生成接口 引用；模型节点仍走 /rapis）
		if len(parts) >= 2 && parts[1] == "nodes" {
			handleLAPIChainNodes(w, r, lapiID)
			return
		}

		if strings.Contains(r.URL.Path, "/rapis") {
			if r.Method == http.MethodGet {
				rapis, err := store.A().GetRAPIsForLAPI(lapiID)
				if err != nil {
					writeJSONError(w, 500, err)
					return
				}
				redactRAPIs(rapis)
				data, _ := json.Marshal(rapis)
				w.Write(data)
			} else if r.Method == http.MethodPut {
				var rapiIDs []int64
				if err := json.NewDecoder(r.Body).Decode(&rapiIDs); err != nil {
					http.Error(w, `{"error":"invalid json"}`, 400)
					return
				}
				if err := store.A().SetLAPIRAPIOrder(lapiID, rapiIDs); err != nil {
					writeJSONError(w, 500, err)
					return
				}
				w.Write([]byte(`{"success":true}`))
			}
		}
	})

	// Stats endpoints
	mux.HandleFunc("/api/stats/rapis", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats, err := db.Get().GetRAPIStats()
		if err != nil {
			errorResp, _ := json.Marshal(map[string]string{"error": err.Error()})
			w.WriteHeader(500)
			w.Write(errorResp)
			return
		}
		data, _ := json.Marshal(stats)
		w.Write(data)
	})

	mux.HandleFunc("/api/stats/lapis", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats, err := db.Get().GetLAPIStats()
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}

		// Enrich with RAPI stats for each LAPI.
		// 查失败不能再静默跳过：这会把整条链的模型明细吞成空数组，面板上
		// 表现为"接口没有任何节点"，而真实原因是查询出错（历史事故：LEFT
		// JOIN 的 NULL 扫描失败就是这么被吃掉、长期没人发现的）。
		if err := enrichLAPIStats(stats, store.A()); err != nil {
			writeJSONError(w, 500, err)
			return
		}

		data, _ := json.Marshal(stats)
		w.Write(data)
	})

	// Insights endpoint — three-layer analysis: health, efficiency, capacity
	mux.HandleFunc("/api/insights", handleInsights)

	// 仪表盘单屏指标：4 维度 × 10 指标 TOP3 × 今日/本月 + 待处理 + 近期错误。
	mux.HandleFunc("/api/dashboard/metrics", handleDashboardMetrics)

	// 下游客户端用量（按 client_ip 聚合）。与上面那条的区别：那条按
	// 上游对象（平台/Key/模型/接口）切，这条按**调用方**切。
	mux.HandleFunc("/api/analytics/clients", handleClientUsage)

	// 单个模型/接口的调用统计（详情页下方图表）：时间序列 + 状态分布 + 分流构成。
	mux.HandleFunc("/api/analytics/entity", handleEntityUsage)

	// 中心配置（Supabase）：URL + API key 加密保存 + 角色自动探测。
	mux.HandleFunc("/api/sb-config", handleSBConfig)
	// 进程日志级别：GET 查询，POST/PUT 即时切换并持久化。
	mux.HandleFunc("/api/logs/level", handleLogLevel)
	// 系统/中心互联日志（syncOnce 成败、直写成败、池冷却等）。
	mux.HandleFunc("/api/logs/system", handleSystemLogs)

	// Analytics: 24h hourly distribution for traffic chart
	mux.HandleFunc("/api/analytics/hourly", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		days := 7
		if d := r.URL.Query().Get("days"); d != "" {
			// 非法值保留默认 7（面板日期框只会发数字，这里是容错不是校验）。
			if v, ok := parseID(d); ok {
				days = int(v)
			}
		}
		buckets, err := db.Get().GetHourlyDistribution(days)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		// Also return scheduler counters for live utilization
		snap := proxyGateway.Scheduler().Snapshot()
		resp := map[string]interface{}{
			"hourly":   buckets,
			"counters": snap.Counters,
		}
		data, _ := json.Marshal(resp)
		w.Write(data)
	})

	// Analytics: daily token trend
	mux.HandleFunc("/api/analytics/daily", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		days := 7
		if d := r.URL.Query().Get("days"); d != "" {
			// 非法值保留默认 7（同 /api/analytics/hourly）。
			if v, ok := parseID(d); ok {
				days = int(v)
			}
		}
		trends, err := db.Get().GetDailyTokenTrend(days)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		data, _ := json.Marshal(trends)
		w.Write(data)
	})

	// 版本更新检查 & 一键更新（面板右上角 GitHub 图标改造）。
	mux.HandleFunc("/api/update/check", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(getUpdateInfo())
	})
	mux.HandleFunc("/api/update/apply", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		if updateModeName() == "container" {
			http.Error(w, `{"error":"容器部署无法从面板更新，请在服务器执行 bash update.sh"}`, http.StatusConflict)
			return
		}
		// 已在更新中就不要再假装"已触发"——第二次调用会被 applyUpdate 内部
		// 的锁直接丢弃，但调用方看到的却会是一个成功响应。
		if updateInProgress() {
			writeJSONError(w, http.StatusConflict, errors.New("更新正在进行中，请稍候"))
			return
		}
		// 本地直运时异步执行；脚本会重启服务，HTTP 响应未必能正常返回。
		go applyUpdate()
		json.NewEncoder(w).Encode(map[string]any{
			"accepted": true,
			"message":  "更新已触发，服务将短暂重启。",
		})
	})

	// 状态接口 - 用于Dashboard显示
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 读路径只读本地镜像：管理模式下 store.A() 是远端 Supabase，原先逐 lapi
		// 查一次映射会变成 N+1 次 HTTPS 往返（实测 ~14s，且面板每 10s 轮询）。本地
		// 镜像就是网关实际路由所用的数据；非管理模式下 store.A() 本就等于本地 db。
		rapis, _ := db.Get().GetRAPIs()
		lapis, _ := db.Get().GetLAPIs()
		stats, _ := db.Get().GetRAPIStats()

		// 获取刷新间隔参数（默认10秒）
		refreshInterval := 10
		if intervalStr := r.URL.Query().Get("interval"); intervalStr != "" {
			// 非法值保留默认 10（面板只会发数字，这里是容错不是校验）。
			if v, ok := parseID(intervalStr); ok {
				refreshInterval = int(v)
			}
		}

		// 计算时间窗口：当前时间往前推刷新间隔
		timeWindow := time.Now().Add(-time.Duration(refreshInterval) * time.Second)

		// 计算总请求数和时间窗口内被请求的API数量
		totalReq := 0
		rapiRequested := 0
		requestedRAPIIds := make(map[int64]bool)
		for _, s := range stats {
			totalReq += s.TotalRequests
			if s.TotalRequests > 0 {
				// 检查是否在时间窗口内被请求
				if s.LastUsed != "Never" {
					if lastUsedTime, err := parseTime(s.LastUsed); err == nil && lastUsedTime.After(timeWindow) {
						rapiRequested++
						requestedRAPIIds[s.RapiID] = true
					}
				}
			}
		}

		// 计算lapi被请求数量（通过检查关联的rapi是否在时间窗口内有请求）
		lapiRequested := 0
		for _, u := range lapis {
			rapiIds, _ := db.Get().GetLAPIRAPIMapping(u.ID)
			for _, rapiId := range rapiIds {
				if requestedRAPIIds[rapiId] {
					lapiRequested++
					break
				}
			}
		}

		// 获取真实趋势数据（最近30分钟）
		trends, _ := db.Get().GetRequestTrends(30)
		trendMap := make(map[string]int)
		for _, t := range trends {
			// 格式化为 HH:MM
			if len(t.MinuteBucket) >= 16 {
				trendMap[t.MinuteBucket[11:16]] += t.RequestCount
			}
		}
		history := make([]map[string]interface{}, 0)
		now := time.Now()
		for i := 29; i >= 0; i-- {
			t := now.Add(-time.Duration(i) * time.Minute)
			key := t.Format("15:04")
			count := trendMap[key]
			history = append(history, map[string]interface{}{
				"time":  key,
				"count": count,
			})
		}

		cfg, _ := config.Load()
		fmt.Fprintf(w, `{"version":%q,"proxy_port":%d,"web_port":%d,"rapi_count":%d,"lapi_count":%d,"total_requests":%d,"rapi_requested":%d,"lapi_requested":%d,"rapi_stats":{"requested_count":%d,"configured_count":%d},"lapi_stats":{"requested_count":%d,"configured_count":%d},"db_audit":{"written":%d,"dropped":%d},"history":[`, Version, cfg.ProxyPort, cfg.WebPort, len(rapis), len(lapis), totalReq, rapiRequested, lapiRequested, rapiRequested, len(rapis), lapiRequested, len(lapis), db.AuditWritten(), db.AuditDropped())

		for i, h := range history {
			if i > 0 {
				fmt.Fprint(w, ",")
			}
			fmt.Fprintf(w, `{"time":"%s","count":%v}`, h["time"], h["count"])
		}
		fmt.Fprint(w, "]}")
	})

	// Notification SSE stream for browser clients
	mux.HandleFunc("/api/notify/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming not supported", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		id, ch := notifySvc.Subscribe()
		defer notifySvc.Unsubscribe(id)

		// Send initial keepalive.
		fmt.Fprintf(w, ": connected\n\n")
		flusher.Flush()

		// Keepalive ticker: without periodic writes, a silently-dropped TCP connection
		// (proxy/LB/browser closed without FIN) can leave this goroutine blocked on
		// r.Context().Done() for minutes. Meanwhile the subscriber stays in
		// notifySvc.subscribers forever — a memory/connection leak that grows under
		// realistic browser use. The ping probes the connection and, on write failure,
		// lets us exit and run the deferred Unsubscribe.
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case n, ok := <-ch:
				if !ok {
					return
				}
				data, _ := json.Marshal(n)
				// Check write errors: a failed write means the client is gone, so exit
				// (the deferred Unsubscribe will clean up the subscriber).
				if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
					return
				}
				flusher.Flush()
			case <-ticker.C:
				// SSE comment frame — ignored by clients but keeps the connection alive
				// and detects dead peers via write error.
				if _, err := fmt.Fprintf(w, ": ping\n\n"); err != nil {
					return
				}
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})

	// Logs endpoints
	mux.HandleFunc("/api/logs/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if logInstance == nil || logInstance.Storage == nil {
			w.Write([]byte(`{"sessions":[]}`))
			return
		}

		filter := logger.SessionFilter{
			Limit:  50,
			Offset: 0,
		}
		sessions, err := logInstance.Storage.GetSessions(filter)
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		data, _ := json.Marshal(map[string]interface{}{"sessions": sessions})
		w.Write(data)
	})

	mux.HandleFunc("/api/logs/requests", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if logInstance == nil || logInstance.Storage == nil {
			w.Write([]byte(`{"requests":[]}`))
			return
		}

		filter := logger.RequestLogFilter{
			Limit:  50,
			Offset: 0,
		}

		if sessionID := r.URL.Query().Get("session_id"); sessionID != "" {
			filter.SessionID = sessionID
		}
		if lapi := r.URL.Query().Get("lapi"); lapi != "" {
			filter.LapiAlias = lapi
		}
		if status := r.URL.Query().Get("status"); status != "" {
			filter.Status = status
		}

		requests, err := logInstance.Storage.GetRequestLogs(filter)
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		data, _ := json.Marshal(map[string]interface{}{"requests": requests})
		w.Write(data)
	})

	mux.HandleFunc("/api/logs/request/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if logInstance == nil || logInstance.Storage == nil {
			http.Error(w, `{"error":"logger not available"}`, 500)
			return
		}

		reqID := strings.TrimPrefix(r.URL.Path, "/api/logs/request/")
		if reqID == "" {
			http.Error(w, `{"error":"missing request id"}`, 400)
			return
		}
		reqLog, err := logInstance.Storage.GetRequestDetail(reqID)
		if err != nil {
			http.Error(w, `{"error":"request not found"}`, 404)
			return
		}
		data, _ := json.Marshal(reqLog)
		w.Write(data)
	})

	mux.HandleFunc("/api/logs/clear", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodDelete {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}

		if logInstance == nil || logInstance.Storage == nil {
			w.Write([]byte(`{"success":true}`))
			return
		}

		err := logInstance.Storage.CleanupOldRecords(0, 0)
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		w.Write([]byte(`{"success":true}`))
	})

	// Peek token endpoint — GET /api/platforms/peek-token/{id}
	// Returns a masked preview of the current token for admin display (never the full secret).
	mux.HandleFunc("/api/platforms/peek-token/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		idStr := strings.TrimPrefix(r.URL.Path, "/api/platforms/peek-token/")
		platformID, ok := parseID(idStr)
		if !ok || platformID == 0 {
			http.Error(w, `{"error":"invalid platform id"}`, 400)
			return
		}
		platform, err := store.A().GetPlatformByID(platformID)
		if err != nil {
			writeJSONError(w, 404, fmt.Errorf("platform not found"))
			return
		}
		hasToken := platform.Token != ""
		preview := ""
		if hasToken {
			preview = maskToken(platform.Token)
		}
		resp := map[string]interface{}{
			"has_token": hasToken,
			"token":     preview,
		}
		data, _ := json.Marshal(resp)
		w.Write(data)
	})

	// Flat key list for the independent "密钥管理" menu: every key joined with
	// its platform name and the models it may serve (reverse of RAPI.key_ids),
	// plus the key×model capability-block state so a broken key↔model pair shows
	// in both the key and model views.
	// POST /api/keys/reveal {"id": N} → {"token": "<明文>"}。列表接口只回打码
	// token，面板"复制密钥"按钮按需单取。只收 POST：受 originGuard（同源）与
	// hostGuard（防 DNS 重绑定）双重保护。
	mux.HandleFunc("/api/keys/reveal", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		var body struct {
			ID int64 `json:"id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<10)).Decode(&body); err != nil || body.ID <= 0 {
			writeJSONError(w, http.StatusBadRequest, errors.New(`请求体须为 {"id": <key id>}`))
			return
		}
		keys, err := store.A().GetAllPlatformKeys()
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		for _, k := range keys {
			if k.ID == body.ID {
				_ = json.NewEncoder(w).Encode(map[string]string{"token": k.Token})
				return
			}
		}
		writeJSONError(w, http.StatusNotFound, errors.New("key not found"))
	})

	mux.HandleFunc("/api/keys", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		// These four reads are independent of each other. Each store call can be a
		// remote round trip (the active store is Supabase in management mode), so
		// issuing them sequentially dominated this endpoint's latency.
		var (
			keys      []models.PlatformKey
			keysErr   error
			platforms []models.Platform
			rapis     []models.RAPIWithPlatform
			blocks    []models.KeyModelBlock
			wg        sync.WaitGroup
		)
		wg.Add(4)
		go func() { defer wg.Done(); keys, keysErr = store.A().GetAllPlatformKeys() }()
		go func() { defer wg.Done(); platforms, _ = store.A().GetPlatforms() }()
		go func() { defer wg.Done(); rapis, _ = store.A().GetRAPIs() }()
		go func() { defer wg.Done(); blocks, _ = db.Get().GetKeyModelBlocks() }()
		wg.Wait()
		if keysErr != nil {
			writeJSONError(w, 500, keysErr)
			return
		}
		if keys == nil {
			keys = []models.PlatformKey{}
		}
		platName := make(map[int64]string, len(platforms))
		for _, p := range platforms {
			platName[p.ID] = p.Name
		}

		// Composite struct key instead of a fmt.Sprintf'd string: avoids one
		// allocation + formatting call per key×model pair.
		type blockKey struct{ key, rapi int64 }
		blockSet := make(map[blockKey]models.KeyModelBlock, len(blocks))
		for _, b := range blocks {
			blockSet[blockKey{b.KeyID, b.RAPIID}] = b
		}

		// Bucket models by platform and parse each model's key whitelist exactly
		// once. The previous nested loop re-parsed KeyIDs for every key×model pair
		// (O(keys×models) Sscanf calls), which was the real hot spot.
		type rapiRef struct {
			rapi    models.RAPIWithPlatform
			keyIDs  []int64
			allKeys bool // empty whitelist => every key of the platform serves it
		}
		rapisByPlatform := make(map[int64][]rapiRef, len(platforms))
		for _, ra := range rapis {
			ids := parseKeyIDs(ra.KeyIDs)
			rapisByPlatform[ra.PlatformID] = append(rapisByPlatform[ra.PlatformID],
				rapiRef{rapi: ra, keyIDs: ids, allKeys: len(ids) == 0})
		}

		type keyModelView struct {
			ID      int64  `json:"id"`
			Alias   string `json:"alias"`
			Model   string `json:"model"`
			Blocked bool   `json:"blocked"`
			Reason  string `json:"reason,omitempty"`
		}
		type keyView struct {
			models.PlatformKey
			PlatformName  string         `json:"platform_name"`
			Models        []keyModelView `json:"models"`
			Cooling       bool           `json:"cooling"`
			RecoverAt     *time.Time     `json:"recover_at,omitempty"`
			RuntimeReason string         `json:"runtime_reason,omitempty"`
		}

		// The persisted failure_type is durable configuration state, while the
		// scheduler owns the live cooldown timer. Merge the latter into the
		// dashboard projection so a key that is cooling in memory is visible
		// immediately (and remains distinguishable from a permanent failure).
		runtimeKeys := make(map[int64]scheduler.KeySnapshot)
		if proxyGateway != nil {
			for _, ks := range proxyGateway.Scheduler().Snapshot().Keys {
				runtimeKeys[ks.ID] = ks
			}
		}

		out := make([]keyView, 0, len(keys))
		for _, k := range keys {
			k.Token = redactToken(k.Token)
			ks, cooling := runtimeKeys[k.ID]
			cooling = cooling && ks.Cooling
			var recoverAt *time.Time
			if cooling {
				recoverAt = &ks.RecoverAt
			}
			kv := keyView{
				PlatformKey: k, PlatformName: platName[k.PlatformID], Models: []keyModelView{},
				Cooling: cooling, RecoverAt: recoverAt, RuntimeReason: ks.Reason,
			}
			if refs := rapisByPlatform[k.PlatformID]; len(refs) > 0 {
				kv.Models = make([]keyModelView, 0, len(refs))
				for _, ref := range refs {
					if !ref.allKeys && !intIn(ref.keyIDs, k.ID) {
						continue
					}
					b, blocked := blockSet[blockKey{k.ID, ref.rapi.ID}]
					mv := keyModelView{ID: ref.rapi.ID, Alias: ref.rapi.Alias, Model: ref.rapi.Model, Blocked: blocked}
					if blocked {
						mv.Reason = b.Reason
					}
					kv.Models = append(kv.Models, mv)
				}
			}
			out = append(out, kv)
		}
		json.NewEncoder(w).Encode(out)
	})

	// In-memory unread notifications (per-menu badges in the fixed top bar).
	// GET  /api/unread        → items + per-menu counts + total
	// POST /api/unread/read   → {menu: "keys"} or {all: true} marks read
	mux.HandleFunc("/api/unread", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var items []notify.UnreadItem
		var counts map[string]int
		var total int
		if notifySvc != nil {
			items = notifySvc.UnreadItems()
			counts = notifySvc.UnreadCounts()
			total = notifySvc.TotalUnread()
		}
		if items == nil {
			items = []notify.UnreadItem{}
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"items": items, "counts": counts, "total": total})
	})

	mux.HandleFunc("/api/unread/read", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, 405)
			return
		}
		var req struct {
			Menu string `json:"menu"`
			All  bool   `json:"all"`
			ID   int64  `json:"id"` // 单条已读（点击条目/逐条关闭）
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if notifySvc != nil {
			switch {
			case req.ID != 0:
				notifySvc.MarkItemRead(req.ID)
			case req.All || req.Menu == "":
				notifySvc.MarkAllRead()
			default:
				notifySvc.MarkMenuRead(req.Menu)
			}
		}
		w.Write([]byte(`{"success":true}`))
	})

	// 代理可本地写（应急改本地 SQLite，不推中心，无害）；管理端直写中心由 store.Use(sup) 保证。
	// 历史的只读守卫已移除——代理写本地 db.DB 不影响中心权威。
	return mux
}

//go:embed dashboard.html
var dashboardHTML string

// 面板前端依赖随二进制分发（见 dashboard.html <head> 注释）。
//
//go:embed assets/vue.global.prod.js
var assetVueJS []byte

//go:embed assets/chart.umd.js
var assetChartJS []byte

func serveAsset(body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write(body)
	}
}

// trimRAPINaming trims whitespace from the unified naming fields.
func trimRAPINaming(rapi *models.RAPI) {
	rapi.Vendor = strings.TrimSpace(rapi.Vendor)
	rapi.Series = strings.TrimSpace(rapi.Series)
	rapi.ModelName = strings.TrimSpace(rapi.ModelName)
	rapi.Version = strings.TrimSpace(rapi.Version)
	rapi.Suffix = strings.TrimSpace(rapi.Suffix)
	rapi.Notes = strings.TrimSpace(rapi.Notes)
	rapi.Model = strings.TrimSpace(rapi.Model)
}

// deriveRAPIAlias computes the display alias from the unified naming rule:
// lower(计算名 || 模型备注 || 上游模型名). 自然键身份模型下 alias 只是显示名
// （无唯一约束，不再追加 -2/-3 去重后缀）；端点身份冲突由 handler 层用
// RAPIModelExists 按 (base_url, model) 拒绝。Returns "" when nothing names
// the model.
func deriveRAPIAlias(rapi *models.RAPI) string {
	name := models.ComputeModelName(rapi.Vendor, rapi.Series, rapi.Version, rapi.Suffix, rapi.Notes, rapi.Model)
	return strings.ToLower(strings.TrimSpace(name))
}

// isDerivedRAPIAlias 报告 alias 是否只是旧模型的派生显示名：等于旧属性算出的
// 名字、旧上游模型名或旧备注（统一小写）三者之一。这类名字不是用户手工起的
// 自定义名，属性修改后应当跟着重算；其它名字（自定义名）原样保留。
// 口径与面板的 rapiDisplayName 一致（“自动生成的 alias 不算自定义名”）。
func isDerivedRAPIAlias(prev *models.RAPI, alias string) bool {
	if prev == nil {
		return false
	}
	a := strings.ToLower(strings.TrimSpace(alias))
	if a == "" {
		return false
	}
	computed := strings.ToLower(strings.TrimSpace(models.ComputeModelName(
		prev.Vendor, prev.Series, prev.Version, prev.Suffix, prev.Notes, prev.Model)))
	if computed != "" && a == computed {
		return true
	}
	if m := strings.ToLower(strings.TrimSpace(prev.Model)); m != "" && a == m {
		return true
	}
	if n := strings.ToLower(strings.TrimSpace(prev.Notes)); n != "" && a == n {
		return true
	}
	return false
}

// syncRAPILAPIMapping 重建模型与接口的挂载关系：按四段身份（vendor /
// series / version / suffix）找到目标接口，没有就新建一个，再把这个模型
// 从其余接口里摘掉。返回最终挂载的接口 ID（0 = 身份不完整，没挂接口）。
//
// 两个时间节点都会调它：
//   - 模型新增（单条 POST 与批量导入）后
//   - 模型属性编辑（PUT）后 —— 身份变了就要换接口，旧接口该摘的摘、
//     该删的删，否则同一个模型会同时挂在两个接口上，路由链互相污染。
//
// recoverRAPIsAsyncDetail / recoverRAPIsAsync / recoverPlatformRAPIsAsync 是
// 保存类 handler 的"写成功后自动重探测"后台入口。上游探测（多格式 × 多候选
// URL）每个模型最多等 perProbeTimeout 秒，放在写请求里会按探测耗时把保存响应
// 一起拖住——纯改个模型名也可能等十几秒。用独立 context：handler 返回后
// r.Context() 会取消，不能直接传下去。
func recoverRAPIsAsyncDetail(rapiIDs []int64, reason, alias string) {
	if proxyGateway == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rep := proxyGateway.RecoverRAPIs(ctx, rapiIDs, 1, 8)
	if len(rep.Recovered) > 0 {
		logger.DefaultConsole().Info("service", "[RECOVER] model auto-recovered after "+reason,
			"rapi_ids", rapiIDs, "alias", alias)
	}
}

func recoverRAPIsAsync(rapiIDs []int64, reason string) {
	recoverRAPIsAsyncDetail(rapiIDs, reason, "")
}

func recoverPlatformRAPIsAsync(platformID int64, reason string) {
	if proxyGateway == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rep := proxyGateway.RecoverPlatformRAPIs(ctx, platformID, 4, 8)
	if len(rep.Recovered) > 0 {
		logger.DefaultConsole().Info("service", "[RECOVER] models auto-recovered after "+reason,
			"platform_id", platformID, "recovered", len(rep.Recovered))
	}
}

func syncRAPILAPIMapping(rapi *models.RAPI) {
	if rapi == nil || rapi.ID == 0 {
		return
	}
	target := ensureRAPILAPI(rapi)
	detachRAPIFromOtherLAPIs(rapi.ID, target)
}

// ensureRAPILAPI 让模型落到某个接口上：身份匹配已有接口就加入其路由链，
// 匹配不到就按身份新建接口。返回最终挂载的接口 ID（0 = 身份不完整，不参与）。
//
// 身份 = 厂商 + 系列 + 版本 + 后缀（四个属性全参与匹配；厂商/后缀可空，空串
// 也是一个值）。系列或版本缺一段时先从上游模型名解析补齐（只补空字段，用户
// 手工填过的身份优先）；补齐后仍不完整就不挂接口。命中已存在的同属性自动接口
// 时把模型追加到该接口调用链末尾；没有同属性接口才新建。
func ensureRAPILAPI(rapi *models.RAPI) int64 {
	if strings.TrimSpace(rapi.Series) == "" || strings.TrimSpace(rapi.Version) == "" {
		vendor, series, version, suffix := models.SplitModelName(rapi.Model)
		changed := false
		if strings.TrimSpace(rapi.Vendor) == "" && vendor != "" {
			rapi.Vendor, changed = vendor, true
		}
		if strings.TrimSpace(rapi.Series) == "" && series != "" {
			rapi.Series, changed = series, true
		}
		if strings.TrimSpace(rapi.Version) == "" && version != "" {
			rapi.Version, changed = version, true
		}
		if strings.TrimSpace(rapi.Suffix) == "" && suffix != "" {
			rapi.Suffix, changed = suffix, true
		}
		if changed {
			if err := store.A().UpdateRAPI(rapi); err != nil {
				logger.DefaultConsole().Error("service", "[AUTO-MAP] persist derived identity failed",
					"rapi_id", rapi.ID, "model", rapi.Model, "error", err.Error())
			}
		}
	}
	if !models.IdentityComplete(rapi.Vendor, rapi.Series, rapi.Version, rapi.Suffix) {
		return 0
	}

	lapi, err := store.A().FindLAPIByModelIdentity(rapi.Vendor, rapi.Series, rapi.Version, rapi.Suffix)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] find lapi failed",
			"rapi_id", rapi.ID, "error", err.Error())
		return 0
	}
	if lapi == nil {
		lapi = createLAPIForIdentity(rapi)
		if lapi == nil {
			return 0
		}
	}

	existing, err := store.A().GetLAPIRAPIMapping(lapi.ID)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] read lapi chain failed",
			"lapi_id", lapi.ID, "error", err.Error())
		return lapi.ID
	}
	for _, id := range existing {
		if id == rapi.ID {
			return lapi.ID // 已在链上
		}
	}
	if err := store.A().SetLAPIRAPIOrder(lapi.ID, append(existing, rapi.ID)); err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] attach rapi failed",
			"rapi_id", rapi.ID, "lapi", lapi.Alias, "error", err.Error())
		return lapi.ID
	}
	logger.DefaultConsole().Info("service", "[AUTO-MAP] rapi attached to lapi",
		"rapi", rapi.Alias, "vendor", rapi.Vendor, "series", rapi.Series,
		"version", rapi.Version, "suffix", rapi.Suffix, "lapi", lapi.Alias)
	return lapi.ID
}

// seedModelAttrOptions 一次性把存量模型的属性组合灌进属性词表，让面板的
// 级联下拉一开始就有候选。已有词表（用户手工维护过）时不覆盖。
func seedModelAttrOptions() {
	if db.Get().ModelAttrSeeded() {
		return
	}
	opts, err := db.Get().GetModelAttrOptions()
	if err != nil {
		logger.DefaultConsole().Error("service", "[ATTR] seed: read options failed", "error", err.Error())
		return
	}
	rapis, err := store.A().GetRAPIs()
	if err != nil {
		logger.DefaultConsole().Error("service", "[ATTR] seed: read rapis failed", "error", err.Error())
		return
	}
	for _, r := range rapis {
		o := models.ModelAttrOption{
			Vendor: r.Vendor, Series: r.Series, Version: r.Version, Suffix: r.Suffix,
		}
		if o.IsEmpty() {
			continue
		}
		opts = models.AddModelAttrOption(opts, o)
	}
	if err := db.Get().SetModelAttrOptions(opts); err != nil {
		logger.DefaultConsole().Error("service", "[ATTR] seed: write options failed", "error", err.Error())
		return
	}
	if err := db.Get().MarkModelAttrSeeded(); err != nil {
		logger.DefaultConsole().Warn("service", "[ATTR] seed: persist flag failed", "error", err.Error())
	}
	logger.DefaultConsole().Info("service", "[ATTR] options seeded", "options", len(opts))
}

// rapiFromWithPlatform 把带平台信息的模型行还原成 models.RAPI，供自动映射
// 路径（ensureRAPILAPI / UpdateRAPI）使用。
func rapiFromWithPlatform(w models.RAPIWithPlatform) *models.RAPI {
	return &models.RAPI{
		ID: w.ID, Alias: w.Alias, Model: w.Model, Notes: w.Notes,
		Vendor: w.Vendor, Series: w.Series, ModelName: w.ModelName,
		Version: w.Version, Suffix: w.Suffix, PlatformID: w.PlatformID,
		Enabled: w.Enabled, Available: w.Available,
		BaseCost: w.BaseCost, HighCost: w.HighCost,
		RPMLimit: w.RPMLimit, RPHLimit: w.RPHLimit, RPDLimit: w.RPDLimit,
		TPMLimit: w.TPMLimit, TPHLimit: w.TPHLimit, TPDLimit: w.TPDLimit,
		SupportedFormats: w.SupportedFormats, TimePeriodRules: w.TimePeriodRules,
		Source: w.Source, CustomHeaders: w.CustomHeaders, KeyIDs: w.KeyIDs, MUID: w.MUID,
	}
}

// reconcileAutoLAPIMappings 一次性把存量模型的自动接口挂载关系按身份口径
// （vendor/series/version/suffix 四个属性全参与匹配）重算：同属性模型归并到
// 同一个自动接口的调用链（追加在链尾），属性不同的模型从旧接口摘到对应接口，
// 重复/清空的自动接口删除。只动 source=auto 的接口 —— 自定义接口的调用链
// 是用户手工编排的，不在这里被摘。身份仍不完整的模型保持现状。
// 由 settings 标记保证只跑一次（v3：四属性口径）。
func reconcileAutoLAPIMappings() {
	const flag = "migrations.auto_lapi_identity_v3"
	if done, _ := db.Get().GetSetting(flag); done != "" {
		return
	}
	rapis, err := store.A().GetRAPIs()
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: read rapis failed", "error", err.Error())
		return
	}
	lapis, err := store.A().GetLAPIs()
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: read lapis failed", "error", err.Error())
		return
	}
	autoLAPI := make(map[int64]bool, len(lapis))
	for _, l := range lapis {
		if l.Source == "auto" || (l.Source == "" && (l.Vendor != "" || l.Series != "" || l.Version != "" || l.Suffix != "")) {
			autoLAPI[l.ID] = true
		}
	}
	attached := 0
	for i := range rapis {
		rapi := rapiFromWithPlatform(rapis[i])
		target := ensureRAPILAPI(rapi)
		if target == 0 {
			continue // 身份不完整：保持现状，不摘链
		}
		detachRAPIFromOtherAutoLAPIs(rapi.ID, target, autoLAPI)
		attached++
	}
	if err := db.Get().SetSetting(flag, "1"); err != nil {
		logger.DefaultConsole().Warn("service", "[AUTO-MAP] reconcile: persist flag failed", "error", err.Error())
	}
	logger.DefaultConsole().Info("service", "[AUTO-MAP] reconcile done",
		"rapis", len(rapis), "attached", attached)
}

// detachRAPIFromOtherAutoLAPIs 与 detachRAPIFromOtherLAPIs 同逻辑，但只从
// source=auto 的接口里摘除模型（自定义接口的链不动）。空了的自动接口删除。
func detachRAPIFromOtherAutoLAPIs(rapiID, keepLAPIID int64, autoLAPI map[int64]bool) {
	lapiIDs, err := store.A().GetLAPIIDsForRAPI(rapiID)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: reverse lookup failed",
			"rapi_id", rapiID, "error", err.Error())
		return
	}
	affected := make([]int64, 0, len(lapiIDs))
	for _, lapiID := range lapiIDs {
		if lapiID != keepLAPIID && autoLAPI[lapiID] {
			affected = append(affected, lapiID)
		}
	}
	if len(affected) == 0 {
		return
	}
	orders, err := store.A().GetLAPIRAPIOrdersForLAPIs(affected)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: read chains failed",
			"rapi_id", rapiID, "error", err.Error())
		return
	}
	chainByLAPI := make(map[int64][]int64, len(affected))
	for _, o := range orders {
		chainByLAPI[o.LapiID] = append(chainByLAPI[o.LapiID], o.RAPIID)
	}
	for _, lapiID := range affected {
		ids := chainByLAPI[lapiID]
		kept := make([]int64, 0, len(ids))
		removed := false
		for _, id := range ids {
			if id == rapiID {
				removed = true
				continue
			}
			kept = append(kept, id)
		}
		if !removed {
			continue
		}
		if len(kept) == 0 {
			if err := store.A().DeleteLAPI(lapiID); err != nil {
				logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: delete empty lapi failed",
					"lapi_id", lapiID, "error", err.Error())
			}
			continue
		}
		if err := store.A().SetLAPIRAPIOrder(lapiID, kept); err != nil {
			logger.DefaultConsole().Error("service", "[AUTO-MAP] reconcile: detach failed",
				"rapi_id", rapiID, "lapi_id", lapiID, "error", err.Error())
		}
	}
}

// createLAPIForIdentity 按模型身份新建接口。同名 alias 已存在时直接复用
// （用户可能手工建过同名接口，但四段没填，补上身份即可）。
func createLAPIForIdentity(rapi *models.RAPI) *models.LAPI {
	display := models.ComputeModelName(rapi.Vendor, rapi.Series, rapi.Version, rapi.Suffix, rapi.Notes, rapi.Model)
	alias := strings.ToLower(strings.TrimSpace(display))
	if alias == "" {
		return nil
	}
	if prev, err := store.A().GetLAPIByAlias(alias); err == nil && prev != nil {
		prev.Vendor, prev.Series, prev.Version, prev.Suffix = rapi.Vendor, rapi.Series, rapi.Version, rapi.Suffix
		// 同名手工接口补上身份后升格为 auto：它已经是模型自动映射的落点。
		if prev.Source == "" || prev.Source == "custom" {
			prev.Source = "auto"
		}
		if err := store.A().UpdateLAPI(prev); err != nil {
			logger.DefaultConsole().Error("service", "[AUTO-MAP] backfill lapi identity failed",
				"lapi", prev.Alias, "error", err.Error())
		}
		return prev
	}

	lapi := &models.LAPI{
		Alias:   alias,
		Notes:   display,
		Vendor:  rapi.Vendor,
		Series:  rapi.Series,
		Version: rapi.Version,
		Suffix:  rapi.Suffix,
		Enabled: true,
		Source:  "auto",
	}
	if err := store.A().CreateLAPI(lapi); err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] create lapi failed",
			"alias", alias, "error", err.Error())
		return nil
	}
	logger.DefaultConsole().Info("service", "[AUTO-MAP] lapi auto-created",
		"lapi", lapi.Alias, "vendor", rapi.Vendor, "series", rapi.Series,
		"version", rapi.Version, "suffix", rapi.Suffix)
	return lapi
}

// detachRAPIFromOtherLAPIs 把模型从除 keepLAPIID 之外的所有接口里摘掉。
// 接口因此变空时一并删除 —— 身份改过之后留下的空壳接口没有意义，
// 而且会让面板的接口列表越来越长。
//
// 读取固定两次往返：一次按 rapi_id 反查受影响的接口，一次 in.(...) 把
// 这些接口的完整路由链读回。不再拉全表接口 + 全表路由链（旧实现各约 1 秒），
// 也不再逐接口 GetLAPIRAPIMapping（每条链一次往返）。
func detachRAPIFromOtherLAPIs(rapiID, keepLAPIID int64) {
	lapiIDs, err := store.A().GetLAPIIDsForRAPI(rapiID)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] reverse lookup chains failed",
			"rapi_id", rapiID, "error", err.Error())
		return
	}
	// 目标接口不回写；模型不在其它链上时直接返回，一次读都不发。
	affected := make([]int64, 0, len(lapiIDs))
	for _, lapiID := range lapiIDs {
		if lapiID != keepLAPIID {
			affected = append(affected, lapiID)
		}
	}
	if len(affected) == 0 {
		return
	}
	// 一次读回受影响链的全部行。读失败要报出来并整体放弃：只改了一半的链
	// 比不改更糟（模型会同时留在新旧接口里，正是这套自动映射要避免的状态）。
	orders, err := store.A().GetLAPIRAPIOrdersForLAPIs(affected)
	if err != nil {
		logger.DefaultConsole().Error("service", "[AUTO-MAP] read affected chains failed",
			"rapi_id", rapiID, "lapi_ids", affected, "error", err.Error())
		return
	}
	chainByLAPI := make(map[int64][]int64, len(affected))
	for _, o := range orders {
		chainByLAPI[o.LapiID] = append(chainByLAPI[o.LapiID], o.RAPIID)
	}

	for _, lapiID := range affected {
		ids := chainByLAPI[lapiID]
		kept := make([]int64, 0, len(ids))
		removed := false
		for _, id := range ids {
			if id == rapiID {
				removed = true
				continue
			}
			kept = append(kept, id)
		}
		if !removed {
			continue
		}
		if len(kept) == 0 {
			if err := store.A().DeleteLAPI(lapiID); err != nil {
				logger.DefaultConsole().Error("service", "[AUTO-MAP] delete empty lapi failed",
					"lapi_id", lapiID, "error", err.Error())
			} else {
				logger.DefaultConsole().Info("service", "[AUTO-MAP] empty lapi removed",
					"lapi_id", lapiID, "rapi_id", rapiID)
			}
			continue
		}
		if err := store.A().SetLAPIRAPIOrder(lapiID, kept); err != nil {
			logger.DefaultConsole().Error("service", "[AUTO-MAP] detach rapi failed",
				"rapi_id", rapiID, "lapi_id", lapiID, "error", err.Error())
			continue
		}
		logger.DefaultConsole().Info("service", "[AUTO-MAP] rapi detached from lapi",
			"rapi_id", rapiID, "lapi_id", lapiID)
	}
}

// pruneEmptyAutoLAPIs 删除删完模型后变空的自动接口。
//
// 背景：模型被删除（含级联删平台）后，它在自动接口调用链里的那行随
// lapi_rapi_order 一起消失，但接口本身还留着一条零成员的自动接口 ——
// 面板的接口列表越用越长，全是空壳。自动接口（source=auto）是模型身份
// 派生的产物，没有成员就没有存在意义；自定义接口（source=custom）是用户
// 手工建的，链空了也保留。
//
// lapiIDs 是删除前反查到的受影响接口（删完就查不到归属了，所以调用方要先取）。
// 读该接口的链判断是否为空；空则删接口。任何一步失败只记日志、不阻断删除
// （模型已经删了，清理是善后）。
func pruneEmptyAutoLAPIs(lapiIDs []int64) {
	if len(lapiIDs) == 0 {
		return
	}
	seen := make(map[int64]bool, len(lapiIDs))
	for _, lapiID := range lapiIDs {
		if seen[lapiID] {
			continue
		}
		seen[lapiID] = true
		lapi, err := store.A().GetLAPIByID(lapiID)
		if err != nil || lapi == nil {
			continue // 接口已不存在（或读失败）——没什么可清
		}
		if lapi.Source == "custom" {
			continue // 自定义接口是用户手工编的，链空也不删
		}
		chain, err := store.A().GetLAPIRAPIMapping(lapiID)
		if err != nil {
			logger.DefaultConsole().Error("service", "[AUTO-MAP] prune empty: read chain failed",
				"lapi_id", lapiID, "error", err.Error())
			continue
		}
		if len(chain) > 0 {
			continue // 链上还有别的模型
		}
		if err := store.A().DeleteLAPI(lapiID); err != nil {
			logger.DefaultConsole().Error("service", "[AUTO-MAP] prune empty: delete failed",
				"lapi_id", lapiID, "error", err.Error())
			continue
		}
		logger.DefaultConsole().Info("service", "[AUTO-MAP] empty auto lapi pruned",
			"lapi_id", lapiID, "alias", lapi.Alias)
	}
}

// lapiIDsForRAPIs 删除前批量反查一批模型挂在哪些接口上（清理空自动接口用）。
// 单个模型反查失败只跳过它；全失败就返回已取到的部分。
func lapiIDsForRAPIs(rapiIDs []int64) []int64 {
	if len(rapiIDs) == 0 {
		return nil
	}
	var out []int64
	for _, rapiID := range rapiIDs {
		ids, err := store.A().GetLAPIIDsForRAPI(rapiID)
		if err != nil {
			continue
		}
		out = append(out, ids...)
	}
	return out
}

func writeJSONError(w http.ResponseWriter, status int, err error) {
	w.Header().Set("Content-Type", "application/json")
	errResp, _ := json.Marshal(map[string]string{"error": err.Error()})
	w.WriteHeader(status)
	w.Write(errResp)
}

// handleLAPIChainNodes 读写自定义接口的非模型调用节点
// （platform / key / lapi 引用）。节点表是纯本地定义数据，中心侧
// Store 不实现它（见 store.ChainNodeStore 的说明），管理模式下
// 写节点会被明确拒绝而不是静默丢失。
func handleLAPIChainNodes(w http.ResponseWriter, r *http.Request, lapiID int64) {
	cns, ok := store.ChainNodeStoreOf(store.A())
	if !ok {
		writeJSONError(w, 501, fmt.Errorf("中心模式不支持自定义接口调用节点（lapi_chain_node 仅本地）"))
		return
	}
	switch r.Method {
	case http.MethodGet:
		nodes, err := cns.GetLAPIChainNodes(lapiID)
		if err != nil {
			writeJSONError(w, 500, err)
			return
		}
		data, _ := json.Marshal(nodes)
		w.Write(data)
	case http.MethodPut:
		var nodes []models.LAPIChainNode
		if err := json.NewDecoder(r.Body).Decode(&nodes); err != nil {
			http.Error(w, `{"error":"invalid json"}`, 400)
			return
		}
		// 引用完整性：节点类型决定必须携带哪个引用字段。
		ownAlias := ""
		if l, err := store.A().GetLAPIByID(lapiID); err == nil && l != nil {
			ownAlias = l.Alias
		}
		for _, n := range nodes {
			switch n.NodeKind {
			case "platform":
				if n.PlatformID <= 0 {
					writeJSONError(w, 400, fmt.Errorf("平台节点缺少 platform_id"))
					return
				}
			case "key":
				if n.CredentialID <= 0 {
					writeJSONError(w, 400, fmt.Errorf("Key 节点缺少 credential_id"))
					return
				}
			case "lapi":
				if strings.TrimSpace(n.LAPIAlias) == "" {
					writeJSONError(w, 400, fmt.Errorf("接口节点缺少 lapi_alias"))
					return
				}
				// 不允许把接口挂进自己的链（自引用）。
				if ownAlias != "" && strings.EqualFold(n.LAPIAlias, ownAlias) {
					writeJSONError(w, 400, fmt.Errorf("接口不能作为自己的调用节点"))
					return
				}
			default:
				writeJSONError(w, 400, fmt.Errorf("未知节点类型 %q（platform / key / lapi）", n.NodeKind))
				return
			}
		}
		if err := cns.SetLAPIChainNodes(lapiID, nodes); err != nil {
			writeJSONError(w, 500, err)
			return
		}
		w.Write([]byte(`{"success":true}`))
	default:
		http.Error(w, `{"error":"method not allowed"}`, 405)
	}
}

// enrichLAPIStats 为每个接口补上其路由链的模型明细。
//
// 任何一条查询失败都必须向上报错，不能像旧实现那样 `if err == nil` 静默
// 跳过：那会把整条链吞成空数组，面板显示"该接口没有任何节点"，而运维完全
// 看不到真实原因（LEFT JOIN 的 NULL 扫描失败就是这样被吞了很久）。
func enrichLAPIStats(stats []db.LAPIStat, st store.Store) error {
	for i := range stats {
		rapis, err := st.GetRAPIsForLAPIWithStats(stats[i].LapiID)
		if err != nil {
			logger.DefaultConsole().Error("service", "[STATS] enrich lapi rapi stats failed",
				"lapi_id", stats[i].LapiID, "alias", stats[i].Alias, "error", err.Error())
			return fmt.Errorf("读取接口 %s 的模型统计失败: %w", stats[i].Alias, err)
		}
		stats[i].RAPIs = rapis
	}
	return nil
}

// rapiTestTarget is everything a direct key-model test needs before dialing
// upstream: the resolved RAPI, its platform, the bearer token and the endpoint.
// Both /api/rapis/test and /api/rapis/test/stream resolve through this so the
// buffered and streaming paths can never drift apart.
type rapiTestTarget struct {
	rapi        *models.RAPIWithPlatform
	platform    *models.Platform
	token       string
	upstreamURL string
	// format is the wire protocol the test request is sent in. Empty means the
	// legacy default (openai, or gemini for Google-native base URLs).
	format string
}

// resolveRAPITestTarget turns a RAPI id + key id (+ optional protocol) into a
// concrete upstream target. The returned status is the HTTP status to report
// when err != nil (0 on success). keyID=0 falls back to the platform-level token.
// format="" keeps the legacy behaviour: openai, or gemini for Google-native.
//
// An unsaved model can be tested before its RAPI row exists: pass platformID
// plus the upstream model name (rapiID=0). That is how the panel verifies a
// model name straight from the edit modal — a model that is not configured yet
// cannot be probed by id, and saving it first to find out it is wrong is the
// round trip this avoids. customHeaders mirrors the modal's header editor so
// the probe dials the same way a saved RAPI would.
func resolveRAPITestTarget(rapiID, platformID, keyID int64, modelName, format, customHeaders string) (*rapiTestTarget, int, error) {
	var (
		rapi     *models.RAPIWithPlatform
		platform *models.Platform
		err      error
	)
	if rapiID > 0 {
		rapi, err = store.A().GetRAPIByID(rapiID)
		if err != nil || rapi == nil {
			return nil, 404, fmt.Errorf("模型不存在")
		}
		platform, err = store.A().GetPlatformByID(rapi.PlatformID)
		if err != nil || platform == nil {
			return nil, 404, fmt.Errorf("平台不存在")
		}
		// The panel sends the modal's current form values: editing a saved model
		// and pressing 测试 must probe what is in the form, not what was saved
		// last time. Empty means "not provided" (harness and other callers), so
		// the stored row is used as-is.
		if m := strings.TrimSpace(modelName); m != "" {
			rapi.Model = m
		}
		if strings.TrimSpace(customHeaders) != "" {
			rapi.CustomHeaders = customHeaders
		}
	} else {
		modelName = strings.TrimSpace(modelName)
		if platformID <= 0 || modelName == "" {
			return nil, 400, fmt.Errorf("请选择平台并填写上游模型名")
		}
		platform, err = store.A().GetPlatformByID(platformID)
		if err != nil || platform == nil {
			return nil, 404, fmt.Errorf("平台不存在")
		}
		// Synthetic RAPI for the unsaved model: only the fields the probe needs.
		rapi = &models.RAPIWithPlatform{
			Model:                    modelName,
			Alias:                    strings.ToLower(modelName),
			PlatformID:               platform.ID,
			PlatformName:             platform.Name,
			BaseURL:                  platform.BaseURL,
			PlatformSupportedFormats: platform.SupportedFormats,
			PlatformFormatEndpoints:  platform.FormatEndpoints,
			CustomHeaders:            customHeaders,
			Enabled:                  true,
			Available:                true,
		}
	}
	var token string
	if keyID > 0 {
		keys, err := store.A().GetPlatformKeys(platform.ID)
		if err != nil {
			return nil, 500, err
		}
		var found bool
		for i := range keys {
			if keys[i].ID == keyID {
				token = keys[i].Token
				found = true
				break
			}
		}
		if !found {
			return nil, 404, fmt.Errorf("key not found")
		}
	} else {
		token = platform.Token
	}
	if token == "" {
		return nil, 400, fmt.Errorf("所选 Key 的 token 为空")
	}

	// Resolve the wire protocol: explicit request wins, else the platform's
	// declared protocols (preferring openai, then the rest), else the legacy
	// Google-native default.
	f := strings.TrimSpace(format)
	if f != "" {
		if !apiformat.ValidFormat(f) {
			return nil, 400, fmt.Errorf("不支持的协议: %s", f)
		}
	} else {
		f = defaultTestFormat(platform, rapi)
	}

	// Prefer the exact endpoint detection recorded for this protocol; fall back
	// to the canonical URL built from the platform base + model.
	upstreamURL := ""
	if platform.FormatEndpoints != "" && platform.FormatEndpoints != "{}" {
		var endpoints map[string]string
		if json.Unmarshal([]byte(platform.FormatEndpoints), &endpoints) == nil {
			if u, ok := endpoints[f]; ok && u != "" {
				upstreamURL = u
			}
		}
	}
	if upstreamURL == "" {
		upstreamURL = apiformat.BuildURLs(platform.BaseURL, rapi.Model, apiformat.APIFormat(f))[0]
	}
	return &rapiTestTarget{rapi: rapi, platform: platform, token: token, upstreamURL: upstreamURL, format: f}, 0, nil
}

// defaultTestFormat picks the protocol a direct test should use when the caller
// did not name one: the platform's first supported protocol (openai preferred),
// or the legacy Google-native/OpenAI default when the platform declares none.
func defaultTestFormat(platform *models.Platform, rapi *models.RAPIWithPlatform) string {
	formats := apiformat.ParseFormats(platform.SupportedFormats)
	if len(formats) > 0 {
		for _, want := range []apiformat.APIFormat{apiformat.FormatOpenAI, apiformat.FormatAnthropic, apiformat.FormatGemini, apiformat.FormatOpenAIResponses} {
			if apiformat.SupportsFormat(formats, want) {
				return string(want)
			}
		}
		return string(formats[0])
	}
	if apiformat.IsGoogleNativeBaseURL(platform.BaseURL) {
		return string(apiformat.FormatGemini)
	}
	return string(apiformat.FormatOpenAI)
}

// defaultTestBody builds the minimal probe body for the given protocol.
func defaultTestBody(model, format string, stream bool) string {
	switch apiformat.APIFormat(format) {
	case apiformat.FormatOpenAIResponses:
		if stream {
			return fmt.Sprintf(`{"model":%q,"input":"ping","stream":true}`, model)
		}
		return fmt.Sprintf(`{"model":%q,"input":"ping","max_output_tokens":512}`, model)
	case apiformat.FormatAnthropic:
		if stream {
			return fmt.Sprintf(`{"model":%q,"max_tokens":512,"messages":[{"role":"user","content":"ping"}],"stream":true}`, model)
		}
		return fmt.Sprintf(`{"model":%q,"max_tokens":512,"messages":[{"role":"user","content":"ping"}]}`, model)
	case apiformat.FormatGemini:
		return fmt.Sprintf(`{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}`)
	default:
		if stream {
			return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"stream":true}`, model)
		}
		return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":512}`, model)
	}
}

// convertTestBody rewrites a test body from the canonical chat/completions shape
// into the selected protocol. A body that already matches the target protocol
// passes through untouched (we only detect the obvious canonical shape).
func convertTestBody(body, format string) (string, error) {
	if format == "" || format == string(apiformat.FormatOpenAI) {
		return body, nil
	}
	// Only convert when the body looks like a chat/completions payload (has
	// "messages"); otherwise assume the operator wrote it for the target format.
	var probe map[string]interface{}
	if err := json.Unmarshal([]byte(body), &probe); err != nil {
		return "", fmt.Errorf("请求体不是合法 JSON: %v", err)
	}
	if _, hasMessages := probe["messages"]; !hasMessages {
		return body, nil
	}
	// Carry the model through: Anthropic (and Responses) require it in the body,
	// and an empty model would erase the one the operator already set.
	model, _ := probe["model"].(string)
	converted, err := apiformat.ConvertRequest([]byte(body), apiformat.FormatOpenAI, apiformat.APIFormat(format), model)
	if err != nil {
		return "", err
	}
	return string(converted), nil
}

// playgroundIngressPath maps a playground protocol choice to the gateway
// ingress path that speaks it, and rewrites the body into that protocol when
// the operator wrote it in the canonical chat/completions shape.
func playgroundIngressPath(format, alias, body string, stream bool) (string, error) {
	f := strings.TrimSpace(format)
	switch apiformat.APIFormat(f) {
	case "", apiformat.FormatOpenAI:
		return "/v1/chat/completions", nil
	case apiformat.FormatOpenAIResponses:
		return "/v1/responses", nil
	case apiformat.FormatAnthropic:
		return "/v1/messages", nil
	case apiformat.FormatGemini:
		model := alias
		var probe map[string]interface{}
		if json.Unmarshal([]byte(body), &probe) == nil {
			if m, ok := probe["model"].(string); ok && m != "" {
				model = m
			}
		}
		if model == "" {
			return "", fmt.Errorf("Gemini 通道需要模型名")
		}
		// Gemini signals streaming via the URL suffix, not a body flag.
		if stream {
			return fmt.Sprintf("/v1beta/models/%s:streamGenerateContent", model), nil
		}
		return fmt.Sprintf("/v1beta/models/%s:generateContent", model), nil
	default:
		return "", fmt.Errorf("不支持的协议: %s", f)
	}
}

// applyRAPITestAuth attaches the platform credential plus any per-RAPI custom
// headers (JSON array of {key,value}) to an upstream test request.
func applyRAPITestAuth(req *http.Request, target *rapiTestTarget) {
	switch apiformat.APIFormat(target.format) {
	case apiformat.FormatAnthropic:
		req.Header.Set("x-api-key", target.token)
		req.Header.Set("anthropic-version", "2023-06-01")
	case apiformat.FormatGemini:
		if apiformat.IsGoogleNativeBaseURL(target.platform.BaseURL) {
			req.Header.Set(apiformat.GoogleAPIKeyHeader, target.token)
		} else {
			req.Header.Set("Authorization", "Bearer "+target.token)
		}
	default: // openai, openai_responses
		if apiformat.IsGoogleNativeBaseURL(target.platform.BaseURL) {
			req.Header.Set(apiformat.GoogleAPIKeyHeader, target.token)
		} else {
			req.Header.Set("Authorization", "Bearer "+target.token)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	if target.rapi.CustomHeaders == "" {
		return
	}
	var hs []struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if json.Unmarshal([]byte(target.rapi.CustomHeaders), &hs) != nil {
		return
	}
	for _, h := range hs {
		if h.Key != "" {
			req.Header.Set(h.Key, h.Value)
		}
	}
}

// sseStream writes Server-Sent Events, flushing after every frame so the panel
// sees each one the moment it is produced rather than when the buffer fills.
type sseStream struct {
	w http.ResponseWriter
	f http.Flusher
}

// event emits one named SSE frame with a JSON payload.
func (s *sseStream) event(name string, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	if _, err := fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", name, data); err != nil {
		return
	}
	s.f.Flush()
}

// utf8SafeSplit splits b at the last complete rune boundary, returning the
// decodable prefix and the trailing partial rune to carry into the next read.
// Upstream chunk boundaries fall anywhere; a multi-byte rune cut in half would
// otherwise be JSON-encoded as U+FFFD and corrupt CJK output.
func utf8SafeSplit(b []byte) (head, tail []byte) {
	if utf8.Valid(b) {
		return b, nil
	}
	// Only the last few bytes can hold a partial rune; scan back one rune width.
	for i := len(b) - 1; i >= 0 && i >= len(b)-utf8.UTFMax; i-- {
		if !utf8.RuneStart(b[i]) {
			continue
		}
		if utf8.FullRune(b[i:]) {
			return b, nil
		}
		return b[:i], b[i:]
	}
	return b, nil
}

// platformKeyToken returns the first usable platform key token for probing,
// preferring the gateway's shared helper (which skips disabled/permanently-
// failed/expired keys) and falling back to the platform-level token.
func platformKeyToken(platformID int64, platformToken string) string {
	if proxyGateway != nil {
		return proxyGateway.FirstUsableKey(platformID, platformToken)
	}
	return platformToken
}

// restorePlatformAvailability revalidates every child RAPI in the scheduler after a
// key is added/replaced. Previously this also flipped platform.available=true, but
// that's now decoupled: platform.available only reflects base_url reachability
// (set by detect-formats / restore endpoint), not key presence.
func restorePlatformAvailability(platformID int64) {
	plat, err := store.A().GetPlatformByID(platformID)
	if err != nil || plat == nil {
		return
	}
	if proxyGateway != nil {
		rapis, _ := store.A().GetRAPIsByPlatform(platformID)
		for _, ra := range rapis {
			// Clear persisted unavailable state (written by the gateway when all keys
			// were dead) so the RAPI re-enters GetEnabledRAPIsForLAPI immediately.
			// Best-effort in background: no caller to report to, so failures
			// go to the process log instead of vanishing.
			if err := db.Get().SetRAPIUnavailableWithReason(ra.ID, true, ""); err != nil {
				logger.DefaultConsole().Warn("service", "[KEY] clear unavailable state failed",
					"rapi_id", ra.ID, "error", err.Error())
				continue
			}
			proxyGateway.RevalidateRAPI(ra.ID)
		}
	}
	logger.DefaultConsole().Info("service", "[KEY] RAPIs revalidated after key change",
		"platform", plat.Name, "platform_id", platformID)
}

// handleKeyProbe tests a specific platform key by calling /v1/models (or /v1beta/models
// for Google native). On success: clears key failure_type. On failure: keeps failure_type=2.
func handleKeyProbe(w http.ResponseWriter, r *http.Request, platformID int64, keyIDStr string) {
	keyID, ok := parseID(keyIDStr)
	if !ok || keyID == 0 {
		writeJSONError(w, 400, fmt.Errorf("invalid key id"))
		return
	}

	platform, err := store.A().GetPlatformByID(platformID)
	if err != nil || platform == nil {
		writeJSONError(w, 404, fmt.Errorf("platform not found"))
		return
	}

	// Find the specific key
	keys, err := store.A().GetPlatformKeys(platformID)
	if err != nil {
		writeJSONError(w, 500, err)
		return
	}
	var targetKey *models.PlatformKey
	for i := range keys {
		if keys[i].ID == keyID {
			targetKey = &keys[i]
			break
		}
	}
	if targetKey == nil {
		writeJSONError(w, 404, fmt.Errorf("key not found"))
		return
	}
	if targetKey.Token == "" {
		writeJSONError(w, 400, fmt.Errorf("key token is empty"))
		return
	}

	// Build the list-models URL (same logic as /api/platforms/restore).
	client := &http.Client{Timeout: 15 * time.Second}
	httpReq, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, "", nil)
	if apiformat.IsGoogleNativeBaseURL(platform.BaseURL) {
		modelsURL := apiformat.BuildGoogleListModelsURL(platform.BaseURL)
		httpReq.URL, _ = url.Parse(modelsURL)
		httpReq.Header.Set(apiformat.GoogleAPIKeyHeader, targetKey.Token)
	} else {
		modelsURL := apiformat.NormalizeModelsBaseURL(platform.BaseURL) + "/v1/models"
		httpReq.URL, _ = url.Parse(modelsURL)
		httpReq.Header.Set("Authorization", "Bearer "+targetKey.Token)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	logger.DefaultConsole().Info("service", "[PROBE] testing key",
		"key_id", keyID, "platform", platform.Name, "url", httpReq.URL.String())
	resp, err := client.Do(httpReq)
	if err != nil {
		writeJSONError(w, 502, fmt.Errorf("连接失败: %v", err))
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if len(respBody) > 2048 {
		respBody = respBody[:2048]
	}

	if resp.StatusCode != 200 {
		// Surface the upstream body so operators can see the real rejection reason
		// (e.g. a path-allowlist message from a serverless gateway) and fix the
		// platform baseURL accordingly — instead of a generic "平台返回 502".
		hint := strings.TrimSpace(string(respBody))
		if hint == "" {
			hint = http.StatusText(resp.StatusCode)
		}
		logger.DefaultConsole().Warn("service", "[PROBE] key probe rejected",
			"key_id", keyID, "platform", platform.Name, "url", httpReq.URL.String(),
			"status", resp.StatusCode, "body", hint)
		writeJSONError(w, 502, fmt.Errorf("密钥测试失败（HTTP %d）：%s", resp.StatusCode, hint))
		return
	}

	// Success: clear failure_type + notify scheduler
	if err := clearKeyFailureState(platformID, keyID); err != nil {
		writeJSONError(w, 500, err)
		return
	}
	logger.DefaultConsole().Info("service", "[PROBE] key restored, failure_type cleared", "key_id", keyID)
	w.Write([]byte(`{"success":true}`))
}

// clearKeyFailureState resets a key's failure state (DB + scheduler) and revives
// any child RAPIs that were persisted unavailable because all their keys were
// dead. Shared by handleKeyProbe and the key-model direct test (clear_on_success).
func clearKeyFailureState(platformID, keyID int64) error {
	if err := db.Get().ClearKeyFailure(keyID); err != nil {
		return err
	}
	if proxyGateway != nil {
		proxyGateway.Scheduler().MarkKeySuccess(keyID)
	}
	// A probed-good key means the platform can serve again: revive any child RAPIs
	// that were persisted unavailable because all their keys were dead.
	restorePlatformAvailability(platformID)
	logger.DefaultConsole().Info("service", "[KEY] failure state cleared", "key_id", keyID, "platform_id", platformID)
	return nil
}

// maskToken returns a masked preview of a token for safe display.
// Shows the first 8 and last 4 characters with "***" in between.
// Short tokens (≤12 chars) are fully masked.
func maskToken(token string) string {
	if len(token) <= 12 {
		return "***"
	}
	return token[:8] + "***" + token[len(token)-4:]
}

func parseTime(tStr string) (time.Time, error) {
	layouts := []string{
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999Z",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05Z",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999-07:00",
	}
	var lastErr error
	for _, layout := range layouts {
		if t, err := time.Parse(layout, tStr); err == nil {
			return t, nil
		} else {
			lastErr = err
		}
	}
	return time.Time{}, lastErr
}
