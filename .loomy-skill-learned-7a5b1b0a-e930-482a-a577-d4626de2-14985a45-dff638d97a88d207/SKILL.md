---
name: apigateway-change-verify
description: 审查或验收 apiGateway 仓库的代码改动时使用——用户问"改动是否完成、是否有误"、要求改完跑验证、或要判断工作区改动是否已进容器时，给出该仓库特有、且 build/vet/全量测试绿了也验证不到的检查点（双端 Store 实现、supabase 测试桩只认 id 过滤、往返次数断言、CRLF 下的 gofmt、容器版本）。
---

# apiGateway 改动审查与验收

## 先量出真实改动范围
以 `git status --short` + `git diff --stat` 为准。用户给的截图或行数统计可能是更早的中间快照，结论里要写实际文件与行数。

保存、摘链这类改动通常同时落在四处：`internal/db`（本地 SQLite 实现）、`internal/supabase`（中心 PostgREST 实现）、`internal/store`（接口）、`internal/service`。新增 Store 方法必须接口 + 两个实现齐；`internal/store/store.go` 只有 `var _ Store = (*db.DB)(nil)` 兜底，supabase 侧漏实现不会在这里报错，要逐个确认。

## 测试绿不等于新查询正确
`internal/supabase` 的测试桩 `restRouter` 靠 `store_v2_test.go` 的 `filterMockRows` 过滤，而它只解析 `id=eq.` / `id=in.`。`rapi_id=eq.`、`lapi_id=in.(…)` 这类新过滤会被桩忽略、退回整表返回，字段名或运算符写错也测得过。
新增/改 PostgREST 过滤时，要么扩展 `filterMockRows`，要么断言实际 query 串；否则这条改动只能算"未验证"，不要写进"已覆盖"。

## 往返次数用计数器锁住
优化读写往返时，在 service 测试桩上断言调用次数：逐链查询 0 次、批量读恰好 1 次且入参只含受影响接口、no-op 路径 0 次读。只留计数器不断言，N+1 回归测不出来。

## 批量链读失败要整体放弃
一条 `lapi_id=in.(…)` 读回路由链失败时，记 Error（带 rapi_id / lapi_ids）后整体 return。逐链 `continue` 会留下"摘了一半、模型同时留在新旧接口里"的状态。

## 格式与构建口径
工作区文件是 CRLF（autocrlf），直接 `gofmt -l` 会把每个文件都列出来，不能当成格式问题。判断真实差异用 `tr -d '\r' < f > /tmp/g.go && gofmt -d /tmp/g.go`。

验收跑 `go build ./...`、`go vet ./...`、`go test ./...`。构建时把 `GOCACHE` 指到仓库外或临时目录，验证完删掉，否则 `git status` 里会多出未跟踪的缓存目录。

## 容器里跑的是已提交版本
工作区改动不会自动生效。容器自报版本与最新 tag 一致、但工作区仍有未提交改动时，结论只能写"代码层通过"，不能说行为已在容器里验证过。

- 要把工作区编译进容器：`bash local-update.sh`（版本取自 `git describe --tags --dirty`，因此自报版本会带 `-dirty`；替换前备份到 `bin/gateway.bak`，健康检查失败自动回滚，也可 `--rollback`）。
- 本机装了 docker-compose v5，但没有 `docker compose` 子命令插件，仓库 `update.sh` 里的 `docker compose ...` 在这台机器会报 `unknown command`，要改用 `docker-compose pull gateway && docker-compose up -d`。
- 核对运行态：`docker exec api-gateway wget -q -O - http://localhost:9998/api/status`（version、rapi_count、lapi_count、total_requests）与 `curl -s http://127.0.0.1:9999/health`。数据在 `apigateway_gateway-data` 卷，重建容器不会丢。