# AGENTS.md

本仓库的持久记忆。新会话先读本文件，再读 [docs/安全模型.md](docs/安全模型.md)。

## 项目

多 LLM API 代理网关（Go）。同一份二进制按「是否连中心 + 录入 key 的权限」自动判定三种角色：
管理端（secret key，直写中心）/ 代理端（publishable key，只读同步）/ 独立模式（纯本地 SQLite）。

## 环境与命令

```bash
# Go 不一定预装；缺失时报 go: command not found，重装：
sudo apt-get update -qq && sudo apt-get install -y golang-go

go vet ./...
# crypto 只认 APIGATEWAY_KEY（无文件兜底），缺则 db.Init fatal —— CI 已在
# workflow 级注入同一把固定测试 key，本地跑测试也要显式带上。
APIGATEWAY_KEY=000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f \
  go test ./... -count=1
gofmt -l internal scripts          # CI 只检查改动文件的格式
CGO_ENABLED=0 go build -o /tmp/gateway ./cmd/gateway
```

- CI 见 `.github/workflows/ci.yml`：`test` / `coverage` / `gofmt` 阻断，`lint` 当前允许失败。
- **工具链统一 Go 1.25**（go.mod `go 1.25.0`；CI 全部 job、Dockerfile、README 均 1.25）。
  `modernc.org/sqlite` ≥ 1.49 硬性要求 Go 1.25，升 Go 是升 sqlite 的前提。
- **golangci-lint 必须 v2.x**：v1.60.3 由 go1.23 构建，目标 Go 1.25 时直接拒绝运行
  （"the Go language version used to build golangci-lint is lower than the targeted Go version"）。
  现用 `golangci-lint-action@v9` + `v2.12`，`.golangci.yml` 为 `version: "2"` 格式。
  `run.timeout` 在 v2 已废弃，别再传 `--timeout`。
- **gosec 的 G704/G705 是代理网关的架构性误报**（SSRF/XSS taint 分析，v2.12 起新增）：
  上游 url 来自管理员配置的 `platform.format_endpoints`/`BaseURL`，非客户端输入；
  已在 `internal/gateway/gateway.go` 三处内联 `#nosec` 并写明理由。**不要在配置里整条
  禁用 SSRF/XSS 规则**，那会同时放过未来代码的真问题。
- `Lint` job 的存量（`continue-on-error`，非阻断）：gofmt×2 + unparam×2 + unused×1。
- `gofmt` 全量会报 4 个文件：`internal/gateway/gateway_test.go`、`internal/service/metrics_test.go`、
  `internal/service/insights.go`、`internal/crypto/crypto_test.go`
  —— 这些**本来就未格式化**（Go 1.25 gofmt 对结构体字段对齐更严），非改动引入，不要顺手改。
  它们不在 lint job 的存量清单里（该 job 的 gofmt 只扫它自己启用的路径）。
  `internal/models/models.go` 已修好（2026-10-30，`LoginAccount` 字段对齐）——它曾在清单里，
  但 `gofmt (changed files)` 只扫本次改动，一改这个文件就会红，顺手修掉是必要的。
- 仓库是**浅克隆**（`git rev-parse --is-shallow-repository`）。`master` 落后 `origin/master`；**不要擅自推送或开 PR**。
- git user 已配置（gole1982）。提交信息末尾加 `Co-authored-by: openhands <openhands@all-hands.dev>`。

## 权威文档（勿重复推导）

| 主题 | 权威位置 |
|------|---------|
| 信任边界 / 写隔离 / token 保密 / 为什么不做 RBAC | **[docs/安全模型.md](docs/安全模型.md)** |
| 搭建、隔离 SQL、FAQ | [docs/初次配置指南.md](docs/初次配置指南.md) |
| 运维流程 | [docs/日常操作手册.md](docs/日常操作手册.md) |
| 编码规范 / 常见错误模式 | [dev-guide.md](dev-guide.md) |
| 中心-边缘同步设计 | [docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md](docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md) |

讨论安全相关话题时**直接引用 docs/安全模型.md 的结论**，不要从零重新论证。

## 关键约定（易踩坑）

- **角色判定靠写探测，不靠配置段名**。`probeSBRole` 做 `PATCH /rest/v1/platform?id=eq.-1`；
  并用 key 前缀（意图）交叉校验写探测结果（事实）。`sb_publishable_` 却能写 = 中心没做写隔离
  → 返回代理端 + 显式报错，**绝不静默当管理端**。
- **控制台密码/计费网址字段已删除**。`platform` 表不再有 `billing_address` /
  `login_password` 列（本地删列迁移 + 中心 v2 schema 已移除）；面板不再录入，
  `get_bundle` 不再下发。历史残留以删列为准，不要再加回来。
- **同步动作由 `syncAction` 四分支决定**：skip（版本一致，不打扰）/ pending（manual
  非强制，只记待拉取）/ merge（版本不一致 + 本地脏 → 并集合并）/ pull（版本不一致 +
  本地干净 → 直接拉取覆盖）。
- **并集合并（`sync_merge.go`，纯函数）**：自然键取并集，同键冲突**本地胜**；
  `AddsToCenter` 为真才回推中心（否则只空转 bump 版本号）；只读 key 只合本地、
  保留脏标记；**合并不传播删除**（删行走推送发布）。时间戳只比到秒（亚秒级差异不算冲突）。
- **脏标记经 Store 接缝自动标**（`edgeStore` 包装本地实现，`store.Use(wrapEdgeStore(...))`）：
  管理模式（直写中心）不标、离线不标、网关运行时写（走 db 直写）不标。
  **面板定义写必须走 `store.A()`**，绕过 store 直接调 db 会漏标。
- **`/api/sync/refresh` 是异步触发**（回 `{"accepted":true}`，后台执行），面板 toast
  不要写"拉取成功"；进度看状态接口 `merging` 字段。`syncOpMu` 串行化应用类操作。
- **`token` 可被 publishable key 读取**——设计内行为（代理端转发必需）。publishable key 等价于
  「全部上游 token 的钥匙」，按高价值密钥管理。
- **写隔离（中心 RLS）只落实权限约定，不是身份层**；准入靠人工分发 key。不要把它读成引入 RBAC。
- **`scripts/supabase_verify_v2.sql` 必须保持只读**：它是唯一会在生产中心上跑的脚本，
  `scripts/sql_contract_test.go` 有机器校验（关键字扫描会先剥离字符串字面量，权限名 `'UPDATE'` 不算关键字）。
- **v2 schema 契约**：`SchemaVersion = 2`；凭据身份 = `token_hash`（非 `platform_keys.key_index`）；
  端点↔凭据绑定走 `endpoint_credential` 表（非 `rapi.key_ids` CSV）。旧的 `scripts/supabase_schema.sql` 是 v1，**不要跑**。
- **发版全自动**：push master → `tag` job 读根目录 `VERSION`（只写大版本号，如 `1`）
  打 `v<大>.<小>.<YYYYMMDD>`：小版本在大版本未变时自动 +1，大版本变则归零。
  上一次发布从远端 tag 推导；重跑同一 commit 复用已有 tag。
- **`paths-ignore` 只能在 trigger 层**（job 层不支持，写错整个 workflow 解析失败）；
  且 GitHub **不对 tag push 评估 paths 过滤**。
- **Docker 更新两条路**：`update.sh`（拉镜像，服务器用）/ `local-update.sh`（只换
  容器内二进制，约 6 秒）。后者可行的前提是**镜像运行时层只有 `/app/gateway`
  一个文件**——前端 `dashboard.html` 是 `go:embed` 编译进二进制的，运行时依赖
  `ca-certificates`/`tzdata` 在基础镜像里。若将来新增运行时外部文件（模板、
  静态资源、新依赖），`local-update.sh` 会静默失效，必须同步改。
- **备份要放宿主机**（`bin/gateway.bak`），不要放容器内：容器崩溃进
  `Restarting` 循环后 `docker exec` 全部失败，容器内备份取不出来。停止态容器
  仍可用 `docker cp` 读写，这是回滚路径的基础。
- **`docker cp` 保留源文件权限**：拷贝前在宿主机 `chmod +x`，别在容器内
  `exec chmod`（停止态会失败）。
- **`Version` 由 ldflags 注入**（`gateway/internal/service.Version`），`/api/status`
  的 `version` 字段自报。Dockerfile 用 `ARG VERSION`、CI 用 `build-args`/`env` 传入；
  不传则为 `dev`。
- `.env` 存 `APIGATEWAY_KEY` 主密钥，已在 `.gitignore`；**切勿提交**。
- **测试主密钥由 CI 在 workflow 级注入**（`ci.yml` 顶层 `env.APIGATEWAY_KEY`，固定测试值）。
  它保证任何跑 `go test` 的 job 都不会因缺 `APIGATEWAY_KEY` 而红；**不要删**，新增 job 也无需重复声明。
  新增会调 `db.Init()` 的测试仍应 `t.Setenv` 自带 key（见 `logger_test.go`），以支持本地无 env 直跑。
- 改过 `ci.yml` 后用 `actionlint .github/workflows/ci.yml` 自检（本地已装于 /tmp/actionlint）。
- **管理端下 `store.A()` 与 `db.Get()` 是两套 id 空间**。`store.A()` 返回中心侧 id
  （实测 key_id=72/74），本地 SQLite 镜像的 `credential.id` 是另一套自增序列
  （实测只有 1..38，且本地镜像可能根本不含该平台）。**任何要落本地表的诊断数据
  必须用 `token_hash` 做主键**（`models.TokenHash(token)`，凭据自然键，中心/本地一致）。
  用 `credential.id` 做主键会让整表悬空、标记列永远匹配不到。
- **上游 `/v1/models` 可能返回 200 + 空 `data`**（聚合站常见，无维护白名单）。
  空目录 ≠ 全部模型缺席——**不能据此判定 over-grant**，否则满屏误报。判定前必须
  区分"目录非空但模型缺席"（真实偏差）与"目录为空"（无从判断）。
- **上游目录可能含重复模型名**（实测 unorouter / TokenRouter 均有）。写探测表时
  必须去重 + `INSERT OR IGNORE`，否则一个重复项撞 PRIMARY KEY 会回滚整个事务，
  让该平台整轮探测白跑。
- **`source='manual'` 的模型不参与任何可用性判定**。它们不进 `/v1/models`，
  用目录判定必然得出 over-grant 的假结论（实测 LLM7 `default`、AIHUBMIX
  `gpt-5.5-free`、灵码 `Ling-*`）。**也没有"失效/有效"两态，只有启用/禁用**——
  真实调用探测会烧钱，已被需求方明确否决。因此：目录同步整类跳过、运行时
  `handleAllKeysUnavailable` 不持久化 `available=false`（只做冷却）、
  `LocalUnavailableRAPIModels` 排除它们（否则平台会被永久判为"待恢复"，
  每 30 分钟白打一次上游）。`db.Init` 有一次性修复把历史 `available=0` 复位。
- **`docker cp` 只拷主 DB 文件会读到陈旧状态**：必须同时拷 `gateway.db`、
  `gateway.db-wal`、`gateway.db-shm` 三个文件，否则读到的是上次 checkpoint 的旧数据。
- **`modernc.org/sqlite` 的 DATETIME 列以字符串返回**，不能直接 `Scan` 进
  `sql.NullTime`（报 unsupported Scan）。先接 `sql.NullString` 再 `time.Parse(time.RFC3339, ...)`。
- **迁移不能每次启动都 DROP + CREATE 业务表**：`key_model_probe` 旧实现每次
  `db.Init()` 都 DROP + CREATE，清空所有已探测数据，导致"该平台是否已探测过"永远为假
  → 每轮启动都全量重探。迁移必须先检查 schema 是否已正确，已正确就什么都不做。
- **诊断表不进 store 接缝**：`key_model_probe` 是纯本地诊断数据，刻意不走
  `store.A()`——否则会触发 sync 脏标记、进 bundle 契约、需要中心 schema 迁移。
  它只写 `db.Get()`，与 `endpoint_credential` 完全解耦，因此**写它绝不改变网关行为**。
- **目录同步只在状态翻转时发通知**：`applyJudgment` 先读 `rapi.available` 旧值再写，
  只有 true→false / false→true 才进 `catalogChange`。恢复轮每 30 分钟重跑，
  不区分就会把同一批已失效模型反复通知一遍。通知按平台汇总成一条
  （`notifyCatalogChanges`），逐模型发会在上游一次下架几十个模型时刷屏。
- **判定只采信"服务该模型的 Key"**（`rapi.key_ids` 白名单，空=全部）：
  模型只绑 Key A 时，Key B 目录里有它不代表 A 还能服务；不过滤会让这类端点
  **永远失效不掉**（网关只会拿 A 去请求）。
- **新增 Key 只并入「零绑定」端点，绝不并入已有绑定**（`unboundRAPITx`）。
  本地 `key_ids` 在写入时就被物化成 `endpoint_credential` 行，所以"用户只勾了
  平台唯一那把 Key"与"留空=全部"在数据上完全同形（1 行 / 1 把）。按"绑定数
  等于凭据数"判全池会静默扩权——面板显示的是明确勾选集，扩权却发生在用户看不见
  的地方。宁窄不宽：多勾一把是可见的一次操作。中心侧对应规则：`AddPlatformKey`
  不写绑定（零行 = 全部，自动覆盖未设白名单的端点，与本地同结果）。
- **中心 `SetPlatformKeys` 必须先快照再删**：DELETE 平台全部 credential 会经
  `ON DELETE CASCADE` 带走 `endpoint_credential`，而插入不带 id → 中心重新分配
  id。不重建绑定 = 每保存一次 Key 列表就把所有端点退回"全部凭据"。重建只还原
  原本非空的绑定（按旧 id，再按 `token_hash` 兜底）；成员被删光的白名单写不出
  零行，只能退回全池，日志有 `[BIND] whitelist drained` 告警。
- **写 available 必须同步内存态**：失效后调 `proxyGateway.InvalidateRAPI(localID)`
  （请求持有的 rapis 快照可能是旧行，只改 DB 挡不住它），恢复后调 `RevalidateRAPI`
  （否则实体停在 Invalidated，DB 已是 available=1 也照样被 `PickAvailable` 跳过）。
- **面板 Host 白名单（`hostGuard`）是防 DNS 重绑定的唯一闸**：重绑定后 Origin 与 Host 同为攻击者域名，
  `originGuard` 的同源比对必然通过。默认只认 `localhost/127.0.0.1/::1` + 显式绑定地址，
  其余用 `APIGATEWAY_WEB_ALLOWED_HOSTS` 追加（`*` 关闭，仅限前面有认证反代时）。对 GET 同样生效。
- **面板 GET 接口一律回打码 token**（`redactToken`，`/api/rapis`、`/api/platforms`、`/api/platforms/{id}/keys`、
  `/api/keys`、`/api/lapis/{id}/rapis`）。回写带打码值（含 `***`，`isRedactedToken`）= 不修改，绝不入库；
  明文只经 `POST /api/keys/reveal` 单取。新增返回凭据的接口必须同样打码。
- **`supabase.Store.ReplaceAll` 绝不能调 `s.changed()`**：调用方（`handleSyncPush` / `applyMerge→pushBackMerged`）
  持有 `syncOpMu`，`onChanged` 是 `syncOnce(true)`，再取同一把锁即永久死锁（`TestReplaceAllDoesNotFireOnChanged`）。
- **推送前本地读取必须全成功且平台非空**（`doSyncPushCore`）：ReplaceAll 第一步删光中心，读失败当空表推上去 = 清空中心。
- **请求 context 结束不是上游故障**：`tryKeyForRAPI` 遇 `ctx.Err()` 直接返回、不标 key；两个 handler 见客户端断开回 499
  （`statusClientClosedRequest`，只进日志/指标）。非流式整体截止回 504，只给当前节点记一次超时。
- **合成 key（旧式 platform.token）ID = `-platformID`**：共用 -1 会让不同平台共享冷却。entity 层 id<=0 不落库。
- **Google API key 只走 `x-goog-api-key` 头**，`BuildGoogleListModelsURL` 不再拼 `?key=`（URL 会进日志与错误信息）。
- **代理端口可选下游鉴权**：`[proxy] client_keys` / `APIGATEWAY_CLIENT_KEYS`（环境变量优先）。为空不鉴权（旧行为）；
  非空时除 `/health` 外全部校验。compose 健康检查因此改用 `/health`。
- **`/metrics` 流量计数来自进程内单调计数器**（`logger.Counters()`），不再 SUM `request_logs`；重启归零，由
  `apigateway_process_start_time_seconds` 标识。`apigateway_requests_total` 只出带 `result` 标签的分项（无无标签总量）；
  `apigateway_rapi_cooling` 的 `reason` 只取有限分类（`coolingReasonClass`）。定义对象读 `db.Get()` 本地镜像。
- **日志清理启动 1 分钟后先跑一次、之后每小时**（`CleanupInterval` 单位小时，默认 1）；保留上限
  `[log] max_age_days / max_records`。`log_events` 不再重复存 `request_body`（`compactEventForStorage`），有 `request_id` 索引。
  会话写库：开始 `ON CONFLICT DO NOTHING`、结束 `FinishSession` upsert（与异步先后无关），计数每 10 次落一次。
- **数据库变动必须留痕（2026-12-12 需求：含同步操作）**：定义类写入统一走 `db.AuditChange` ——
  进程日志（`slog`，component=db/center，字段 op/table/actor/id/detail）+ 本地 `system_logs`
  （category=`db`，面板「系统/中心互联日志」可筛）。新增一个定义写函数就要补一条，否则面板上
  “数据自己变了”。
  - 审计落库是独立 goroutine + 有界队列（`audit.go`）：写函数都持 `db.mu`，直接 `InsertSystemLog` 会自锁死；
    队列满宁可丢弃并计数（`/api/status` 的 `db_audit.dropped`），也不阻塞业务写入。
  - **不审计**：运行时健康态（available/unavailable_reason）、token 缓存、`request_logs`/`rapi_metrics`/
    `request_trends` 等逐请求遥测，以及同步内部记账 settings（`pending_remote_version`、`sync_dirty*`、
    `sync_last_merge*`、`center_backup_latest`）——这些每轮都在变，记下来只会淹掉真正的定义变更。
  - **同步要报分表增/改/删**：`ApplyBundleWithStats` 返回 `ApplyStats`（平台/凭据/模型/接口/路由链 +
    绑定数），同步日志与 system_logs 都带这行；平台被删时其级联的子表行数在删除前先数出来计入 delta。
  - `supabase.Store` 在 `call()` 里对 POST/PATCH/DELETE 审计（actor=center）；`ReplaceAll` 期间
    `auditMuted` 静默逐行，只由推送接口记一条汇总。detail 里**绝不放 token/密码**。
- **面板前端依赖 vendored**：`internal/service/assets/`（Vue 3.5.46、Chart.js 4.6.2）`go:embed` 进二进制，
  `/assets/*` 提供。升级时替换文件并改 `dashboard.html` 头部注释；不要改回 CDN。
- **中心推送前备份 `settings.center_backup_latest` 已用本地主密钥加密**（`crypto.Decrypt` 后为 JSON）。
- **详情页调用统计（`/api/analytics/entity`）按日志里的名称匹配，不是 id**：模型键是
  `selected_rapi`（网关写的 `"alias [平台名]"`），接口键是 `lapi_alias`。改名/换平台名
  后历史调用立刻对不上，面板显示"暂无调用记录"并回显匹配键——这是刻意的，别改成模糊匹配
  （同 alias 跨平台会串数据）。分桶用 `strftime(..., 'localtime')`，SQLite 默认是 UTC
  （`GetHourlyDistribution` 的历史口径就是 UTC，别照抄）。
- **Playground 两个通道各有专属端点，浏览器绝不直连 `proxy_port`**：直测上游走
  `/api/rapis/test`（同步 JSON）/ `/api/rapis/test/stream`（SSE 信封）；接口通道走
  `/api/playground/relay`（服务端转发到 `127.0.0.1:proxy_port`，有 `client_keys` 时自动带上）。
  **代理端口刻意不发 CORS 头**——放开等于让任意网站花上游额度。历史上「接口」通道直接在
  浏览器里 `fetch('http://localhost:proxy_port/...')`，跨端口必被 CORS 拦死（`No
  'Access-Control-Allow-Origin'`），该通道其实一直是坏的；改成同源中继后才真正可用。
- **两个流式端点的 chunk 必须过 `utf8SafeSplit`**：上游 chunk 边界可以落在多字节字符中间，
  直接 `string(buf)` 会被 `json.Marshal` 替换成 U+FFFD，中文回复整段花掉。
  `TestUTF8SafeSplit` 覆盖逐字节喂入的最坏情况。
- **SSE 信封是自定的 `open/meta/chunk/done/error`**，不是裸转发上游帧：面板要靠它拿到状态码、
  延迟和 `cleared` 结果，一次往返搞定；chunk 内容用 JSON 包装，避免上游帧里的换行拆散事件流。
- **对话渲染绝不回退成原始报文**：`content` 为空时按顺序回退 `reasoning_content`/`reasoning`，
  再不行才给一句人话提示。早期实现正文取不到就把整段 JSON 糊在气泡里，用户完全看不懂
  （典型场景：推理模型 + 小 max_tokens，正文没开始就被 `finish_reason=length` 截断）。
- **`testRapiInPlayground` 的 maxTokens 不能写死小值**：曾固定 16，对推理模型（如
  DeepSeek-V4.1-Flash）等于把配额全给 `reasoning_content`，正文一个字都出不来。现为 512。
- **模型→接口自动映射统一走 `syncRAPILAPIMapping`**：两个时间点调用——模型新增
  （单条 `POST /api/rapis` 与 `POST /api/rapis/batch`）后、模型属性编辑（`PUT /api/rapis`）后。
  不要只改 DB 身份字段，否则同一个模型会同时残留在旧接口路由链里。
- **身份只在四段全空时才从模型名解析**：`models.SplitModelName` 用 `/` 切 vendor，
  余下按 `-` 切；第一段恒为 series，后面第一个像版本号（`4.1`/`v4.1`/`5`/`20240601`）
  的段作 version，其余并成 suffix；找不到版本段就整段留 series（保守，别把
  `qwen3.5-max` 拆出假版本）。用户手工填过的身份优先，模型名绝不覆盖。
- **自动挂载按四段属性找已有 LAPI，找到就追加到该接口调用链的末尾形成故障转移；找不到才新建**。
  身份 = vendor+series+version+suffix 全部四个属性参与匹配（不区分大小写，空串也算一个值），
  属性不同就是不同接口（如 `OpenAI/gpt-6.3-astra` 与 `gpt-6.3-astra`）。
  新建 alias 走 `ComputeModelName`；若同 alias 接口已存在但没身份，复用并回填身份。
  模型属性改后不重命名已有接口，只是重新找对应接口：找到就追加链尾、旧接口摘除。
- **旧接口只在变空时才删**：`detachRAPIFromOtherLAPIs` 把模型从其他接口摘掉，
  仅当该接口路由链已空才 `DeleteLAPI`，仍有别的模型的接口必须保留。
- **模型回传的 alias 是编辑前派生名时跟随新属性重算**：`isDerivedRAPIAlias` 判定
  （等于旧属性名、旧上游模型名、旧备注），只有用户手工起的自定义名保留。
- **`FindLAPIByModelIdentity` 查不到要返回 `(nil, nil)`**：`sql.ErrNoRows` 是正常结果，
  不是错误。曾把它当错误，自动映射全部提前 return，批量导入 6 个模型一个接口都没建。


