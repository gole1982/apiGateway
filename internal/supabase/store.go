// Package supabase 是 Store 接口的中心实现：dashboard 定义类 CRUD 经 PostgREST
// 直写 Supabase（写穿透、同步、失败即报错），本地 SQLite 仅作运行时镜像。
//
// 语义对齐（与 *db.DB 完全一致，handler 无感知）：
//   - token：中心一律存明文，读写均为透传；
//   - 凭据（v2）：中心表 credential，身份 = token_hash（由明文算），平台内轮换
//     序号 = sort_order。读出时映射回 models.PlatformKey（KeyIndex ← sort_order）；
//   - 端点↔凭据绑定（v2）：中心表 endpoint_credential，取代 v1 的 rapi.key_ids
//     CSV。store 接口对外仍是 RAPIWithPlatform.KeyIDs（credential id CSV），
//     空 = 该端点用平台全部凭据（与本地 key_ids 语义同义）；
//   - 未找到 → (nil, nil)，与本地 Scan ErrNoRows 语义一致。
//
// 已知取舍（单写者约定下可接受）：PostgREST 无跨表事务，SetPlatformKeys /
// SetLAPIRAPIOrder 为"先删后插"两步，非原子；SetPlatformSortOrder 逐行 PATCH。
// 设计：docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md §3.2
package supabase

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gateway/internal/db"
	"gateway/internal/logger"
	"gateway/internal/models"
)

// Config 管理端连接参数（对应 proxy.cfg [management]）。
// 中心 token 一律存明文（访问安全由 Supabase RLS/API key 负责）。
type Config struct {
	URL        string // https://xxx.supabase.co
	ServiceKey string // service_role / sb_secret_… （读写全表；勿放代理端）
}

// Store 实现 store.Store。
type Store struct {
	url       string
	key       string
	onChanged func() // 每次成功写之后触发（刷新本地镜像）
	http      *http.Client
	// auditMuted 为 true 时不做逐行中心写审计：ReplaceAll（本地→中心整体
	// 覆盖）会逐行 POST 几百条，逐行记只会把面板系统日志刷满。
	auditMuted atomic.Bool
}

// New 构造中心 Store。onChanged 在每次成功写后被调用（service 层用它触发
// syncOnce 立即刷新本地镜像；可为 nil）。
func New(cfg Config, onChanged func()) (*Store, error) {
	u := strings.TrimSuffix(strings.TrimSpace(cfg.URL), "/")
	if u == "" || strings.TrimSpace(cfg.ServiceKey) == "" {
		return nil, fmt.Errorf("supabase store: url/service_key required")
	}
	return &Store{
		url:       u,
		key:       strings.TrimSpace(cfg.ServiceKey),
		onChanged: onChanged,
		http:      &http.Client{Timeout: 20 * time.Second},
	}, nil
}

// ---------------------------------------------------------------------------
// PostgREST 原语
// ---------------------------------------------------------------------------

const (
	tblPlatform = "platform"
	// v2：凭据表以 token_hash 为自然键，平台内轮换序号降级为 sort_order。
	tblCred = "credential"
	tblRAPI = "rapi"
	// v2：端点↔凭据绑定表，取代 v1 的 rapi.key_ids CSV。
	tblBind  = "endpoint_credential"
	tblLAPI  = "lapi"
	tblOrder = "lapi_rapi_order"
)

// call 执行一次 PostgREST 调用。method 为 GET 时 out 解码为 JSON；
// 写方法带 Prefer: return=representation 以便读回服务端生成的 id/时间戳。
func (s *Store) call(method, table, query string, body any, out any) error {
	start := time.Now()
	u := s.url + "/rest/v1/" + table
	if query != "" {
		u += "?" + query
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, u, rd)
	if err != nil {
		return err
	}
	req.Header.Set("apikey", s.key)
	req.Header.Set("Authorization", "Bearer "+s.key)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Prefer", "return=representation")
	}
	resp, err := s.http.Do(req)
	if err != nil {
		s.auditCenter(method, table, query, 0, time.Since(start), err)
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		werr := wrapCredErr(fmt.Errorf("supabase %s %s: http %d: %s",
			method, table, resp.StatusCode, truncateBody(data)))
		s.auditCenter(method, table, query, resp.StatusCode, time.Since(start), werr)
		return werr
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("supabase %s %s: decode: %w", method, table, err)
		}
	}
	s.auditCenter(method, table, query, resp.StatusCode, time.Since(start), nil)
	return nil
}

func (s *Store) changed() {
	if s.onChanged != nil {
		s.onChanged()
	}
}

// auditCenter 把一次中心写（POST/PATCH/DELETE）记成数据库变更：
// 进程日志（component=center）+ 本地 system_logs（面板可见）。
// 失败也记（level=error）——"写没写成"本身就是要看见的信息。
func (s *Store) auditCenter(method, table, query string, status int, d time.Duration, err error) {
	if method == http.MethodGet || s.auditMuted.Load() {
		return
	}
	op := db.OpCreate
	switch method {
	case http.MethodPatch:
		op = db.OpUpdate
	case http.MethodDelete:
		op = db.OpDelete
	}
	if err != nil {
		logger.DefaultConsole().Error("center", "[DB] center write failed",
			"method", method, "table", table, "query", query, "error", err.Error())
		if d2 := db.Get(); d2 != nil {
			d2.AuditNote("error", db.ActorCenter,
				fmt.Sprintf("中心写失败 %s %s（filter=%s）：%v", method, table, query, err))
		}
		return
	}
	detail := fmt.Sprintf("http=%d %dms", status, d.Milliseconds())
	if q := strings.TrimSpace(query); q != "" {
		detail = "filter=" + q + " " + detail
	}
	if d2 := db.Get(); d2 != nil {
		d2.AuditChange(op, table, db.ActorCenter, idFromQuery(query), detail)
		return
	}
	// 没有本地库（测试/启动早期）：至少留进程日志。
	logger.DefaultConsole().Info("center", "[DB] "+method+" "+table, "query", query, "detail", detail)
}

// idFromQuery 从 PostgREST filter 里取主键（id=eq.N），取不到返回 0。
func idFromQuery(q string) int64 {
	for _, p := range strings.Split(q, "&") {
		if v, ok := strings.CutPrefix(p, "id=eq."); ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				return n
			}
		}
	}
	return 0
}

// Changed 供 service 层在一次复合保存结束后显式触发一次镜像刷新
// （见 service 的 saveScope）。Store 内部每次写仍会调 changed()，
// 但 saveScope 会在作用域内抑制它们，只留最后这一次。
func (s *Store) Changed() { s.changed() }

// wrapCredErr 把 token_hash 唯一冲突翻成可读中文，与本地 *db.DB 的
// wrapCredErr 同文案。v2 起凭据按 token 内容全局唯一（v1 允许同一 token
// 挂在多个平台），所以"换平台重复添加同一 token"从静默成功变成 409 ——
// 没有这层翻译，dashboard 上只会显示裸 PostgREST 错误。
func wrapCredErr(err error) error {
	if err != nil && strings.Contains(err.Error(), "idx_credential_token_hash") {
		return fmt.Errorf("该 token 已登记过：凭据按 token 内容全局唯一，无需重复添加")
	}
	return err
}

// ---------------------------------------------------------------------------
// token 边界 + 通用行转换
// ---------------------------------------------------------------------------

// 中心 token 一律明文：dec/enc 均为透传。
// 历史加密残留（enc: 前缀，center_key 已取消无法解密）：dec 记错并返回空，
// fail-closed —— 透传会把 "enc:..." 当 token 用，错得更隐蔽。
func (s *Store) dec(center string) string {
	if center == "" {
		return ""
	}
	if strings.HasPrefix(center, "enc:") {
		logger.DefaultConsole().Error("supabase", "center token is legacy ciphertext (center_key removed, undecryptable), treating as empty",
			"hint", "push local-over-center to rewrite center as plaintext")
		return ""
	}
	return center
}

func (s *Store) enc(plain string) string {
	return plain
}

func timePtr(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

func nowPtr() any { return time.Now().UTC() }

// f64ToID 取 PostgREST 返回首行的 id。PostgREST 把 bigint 序列化成 JSON
// 数字，解进 any 变成 float64，故需要这层转换。原实现带一个 key 参数，
// 但 8 个调用点全部传 "id"。
func f64ToID(rows []map[string]any) int64 {
	if len(rows) == 0 {
		return 0
	}
	id, _ := anyID(rows[0]["id"])
	return id
}

// anyID 把 PostgREST/JSON 里的 id 值统一成 int64。生产环境是 float64，
// 测试 mock 常写成 int/int64 —— 三种都认，避免两套解析口径。
func anyID(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	default:
		return 0, false
	}
}

func truncateBody(b []byte) string {
	const max = 300
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "…"
}

// defaultFormatsJSON 把中心里缺失（NULL / 空串 / "[]"）的 supported_formats
// 归一为默认的 ["openai"]：与本地 db 的 CreatePlatform/UpdatePlatform 兜底、
// 面板「不勾选则按默认 OpenAI 处理」的提示一致。
// 中心列可为空且有存量 NULL 行（书生端砚、魔豆曾中招）：不归一的话面板协议
// 列显示成「—」（平台“没有协议”），网关也拿不到平台级权威口径。
func defaultFormatsJSON(v string) string {
	s := strings.TrimSpace(v)
	if s == "" || s == "[]" {
		return `["openai"]`
	}
	return s
}

// ---------------------------------------------------------------------------
// platform
// ---------------------------------------------------------------------------

func (s *Store) GetPlatforms() ([]models.Platform, error) {
	var rows []models.Platform
	if err := s.call(http.MethodGet, tblPlatform, "select=*&order=sort_order.asc,id.asc", nil, &rows); err != nil {
		return nil, err
	}
	for i := range rows {
		rows[i].Token = s.dec(rows[i].Token)
		// 中心无健康态列（available 是代理本地 runtime 状态，schema 有意不建）：
		// 缺省置 true，否则零值 false 会让面板把所有启用平台误显为「失效」；
		// 真实健康态由面板展示层另读本地镜像（同 rapiToWithPlatform 的取舍）。
		rows[i].Available = true
		rows[i].SupportedFormats = defaultFormatsJSON(rows[i].SupportedFormats)
	}
	return rows, nil
}

func (s *Store) GetPlatformByID(id int64) (*models.Platform, error) {
	var rows []models.Platform
	q := "select=*&id=eq." + strconv.FormatInt(id, 10) + "&limit=1"
	if err := s.call(http.MethodGet, tblPlatform, q, nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	rows[0].Token = s.dec(rows[0].Token)
	// 同 GetPlatforms：中心无 available 列，缺省 true 防误判「失效」。
	rows[0].Available = true
	rows[0].SupportedFormats = defaultFormatsJSON(rows[0].SupportedFormats)
	return &rows[0], nil
}

func platRow(p *models.Platform) map[string]any {
	return map[string]any{
		"name": p.Name, "base_url": p.BaseURL,
		"token":            p.Token, // 调用方已 enc
		"last_token_fetch": timePtr(p.LastTokenFetch),
		"enabled":          p.Enabled, "notes": p.Notes,
		"supported_formats": defaultFormatsJSON(p.SupportedFormats), "format_endpoints": p.FormatEndpoints,
		"custom_headers": p.CustomHeaders,
		"login_account":  p.LoginAccount,
		"updated_at":     nowPtr(), // sort_order 只经 SetPlatformSortOrder 改，模型无此字段
	}
}

func (s *Store) CreatePlatform(p *models.Platform) error {
	row := platRow(p)
	row["token"] = s.enc(p.Token)
	var out []map[string]any
	if err := s.call(http.MethodPost, tblPlatform, "", row, &out); err != nil {
		return err
	}
	p.ID = f64ToID(out)
	s.changed()
	return nil
}

func (s *Store) UpdatePlatform(p *models.Platform) error {
	row := platRow(p)
	row["token"] = s.enc(p.Token)
	q := "id=eq." + strconv.FormatInt(p.ID, 10)
	if err := s.call(http.MethodPatch, tblPlatform, q, row, nil); err != nil {
		return err
	}
	s.changed()
	return nil
}

// DeletePlatform / DeletePlatformCascade：中心 FK 级联，两语义在此等价；
// 本地版的状态保护在 handler 层先行判断，不受影响。
func (s *Store) DeletePlatform(id int64) error { return s.deleteByID(tblPlatform, id) }
func (s *Store) DeletePlatformCascade(id int64) error {
	return s.deleteByID(tblPlatform, id)
}

func (s *Store) SetPlatformEnabled(id int64, enabled bool) error {
	return s.patchOne(tblPlatform, id, map[string]any{"enabled": enabled, "updated_at": nowPtr()})
}

// SetPlatformSortOrder(ids) 语义同本地：按切片顺序写 sort_order=index。
func (s *Store) SetPlatformSortOrder(ids []int64) error {
	return s.setSortOrder(tblPlatform, ids)
}

func (s *Store) UpdatePlatformFormats(platformID int64, formatsJSON string, propagateToRAPIs bool, formatEndpointsJSON string) error {
	formatsJSON = defaultFormatsJSON(formatsJSON)
	patch := map[string]any{"supported_formats": formatsJSON, "updated_at": nowPtr()}
	if formatEndpointsJSON != "" || true { // 本地列 NOT NULL DEFAULT ''，空串也显式写
		patch["format_endpoints"] = formatEndpointsJSON
	}
	if err := s.patchOne(tblPlatform, platformID, patch); err != nil {
		return err
	}
	if propagateToRAPIs {
		// 过滤器只写 query 串（platform_id=eq.X）；call() 自己拼 "/rest/v1/<table>?<query>"。
		// 旧写法把 table 也拼进了 query（"rapi?platform_id=..."），PostgREST
		// 解析成列 rapi.rapi 不存在 → 400：面板固定协议后的子模型传播从来没生效过。
		q := "platform_id=eq." + strconv.FormatInt(platformID, 10)
		if err := s.call(http.MethodPatch, tblRAPI, q,
			map[string]any{"supported_formats": formatsJSON, "updated_at": nowPtr()}, nil); err != nil {
			return err
		}
	}
	s.changed()
	return nil
}

// ---------------------------------------------------------------------------
// credential
//
// v2 契约：身份 = token_hash（sha256(明文)[:16]），平台内轮换序号 = sort_order。
// 读出时映射回 store 接口的 models.PlatformKey（KeyIndex ← sort_order），
// 使上层 dashboard / gateway 代码对中心与本地两种 store 无需区分。
// ---------------------------------------------------------------------------

// credRow 是中心 credential 表的解码目标。不能用 models.PlatformKey 直接
// select=*：v2 列名是 sort_order，与 PlatformKey 的 key_index 字段名不匹配。
type credRow struct {
	ID         int64      `json:"id"`
	PlatformID int64      `json:"platform_id"`
	TokenHash  string     `json:"token_hash"`
	SortOrder  int        `json:"sort_order"`
	Token      string     `json:"token"`
	Label      string     `json:"label"`
	Enabled    bool       `json:"enabled"`
	ExpiresAt  *time.Time `json:"expires_at"`
	IsFree     bool       `json:"is_free"`
}

// toPlatformKey 转成 store 接口形态。token 在中心是明文，
// 此处直接透传（与本地 store 行为对齐，热路径零改动）。
func (r credRow) toPlatformKey(dec func(string) string) models.PlatformKey {
	return models.PlatformKey{
		ID:         r.ID,
		PlatformID: r.PlatformID,
		KeyIndex:   r.SortOrder, // v2：轮换序号
		Token:      dec(r.Token),
		Label:      r.Label,
		Enabled:    r.Enabled,
		ExpiresAt:  r.ExpiresAt,
		IsFree:     r.IsFree,
	}
}

func (s *Store) GetPlatformKeys(platformID int64) ([]models.PlatformKey, error) {
	q := "select=*&platform_id=eq." + strconv.FormatInt(platformID, 10) + "&order=sort_order.asc,id.asc"
	return s.queryCreds(q)
}

func (s *Store) GetAllPlatformKeys() ([]models.PlatformKey, error) {
	return s.queryCreds("select=*&order=platform_id.asc,sort_order.asc,id.asc")
}

// queryCreds 读回凭据并把 KeyIndex 归为平台内的展示序号（0 起，按 sort_order,id
// 排序后的位置）—— 与本地 scanCredentialRows 完全同口径。
//
// 不直接用 sort_order 列：历史数据里重复的 sort_order（旧 AddPlatformKey 恒写 0）
// 会让多把 Key 同号，调度器按 KeyIndex 排序时轮换顺序退化成未定义。重排行号让
// 脏数据也能读出确定的顺序，无需先做数据迁移。
func (s *Store) queryCreds(q string) ([]models.PlatformKey, error) {
	var rows []credRow
	if err := s.call(http.MethodGet, tblCred, q, nil, &rows); err != nil {
		return nil, err
	}
	out := make([]models.PlatformKey, 0, len(rows))
	idxByPlatform := map[int64]int{}
	for _, r := range rows {
		k := r.toPlatformKey(s.dec)
		k.KeyIndex = idxByPlatform[k.PlatformID]
		idxByPlatform[k.PlatformID]++
		out = append(out, k)
	}
	return out, nil
}

// keyRow 生成 credential 写入行。
//
// 调用契约：k.Token 必须是**明文**（所有调用点都在 s.enc 之前调用本函数），
// 因为 token_hash 要由明文算。token 字段留给调用方覆盖为密文。
// 空 token → token_hash 落 NULL 而非空串：唯一索引是
// idx_credential_token_hash ... WHERE token_hash IS NOT NULL，多条空 token
// 凭据（动态令牌占位）写空串会互相撞唯一约束。
func keyRow(k *models.PlatformKey) map[string]any {
	var hash any // nil → SQL NULL
	if h := models.TokenHash(k.Token); h != "" {
		hash = h
	}
	return map[string]any{
		"platform_id": k.PlatformID,
		"token_hash":  hash,
		"sort_order":  k.KeyIndex, // v2：平台内轮换序号
		"token":       k.Token,    // 调用方覆盖为 enc 密文
		"label":       k.Label, "enabled": k.Enabled,
		"expires_at": k.ExpiresAt, // *time.Time, nil → null
		"is_free":    k.IsFree,
		"updated_at": nowPtr(),
	}
}

// nextCredSortOrder 返回该平台下一个轮换序号（现有最大 sort_order + 1，空平台为 0）。
// 与本地 AddPlatformKey 的 COALESCE(MAX(sort_order)+1, 0) 同口径：新增 Key 追加到
// 轮换序末尾。旧实现直接写调用方传入的 KeyIndex（面板不传 → 恒 0），每次添加都
// 写 sort_order=0，多把 Key 全是 0，调度器按 KeyIndex 排序时轮换顺序退化成未定义。
func (s *Store) nextCredSortOrder(platformID int64) (int, error) {
	rows, err := s.callList(tblCred,
		"select=sort_order&platform_id=eq."+strconv.FormatInt(platformID, 10))
	if err != nil {
		return 0, err
	}
	max := -1
	for _, r := range rows {
		switch v := r["sort_order"].(type) {
		case float64:
			if int(v) > max {
				max = int(v)
			}
		case int:
			if v > max {
				max = v
			}
		}
	}
	return max + 1, nil
}

func (s *Store) AddPlatformKey(k *models.PlatformKey) error {
	next, err := s.nextCredSortOrder(k.PlatformID)
	if err != nil {
		return err
	}
	row := keyRow(k)
	row["sort_order"] = next
	row["token"] = s.enc(k.Token)
	var out []map[string]any
	if err := s.call(http.MethodPost, tblCred, "", row, &out); err != nil {
		return err
	}
	k.ID = f64ToID(out)
	k.KeyIndex = next // 与本地 AddPlatformKey 一样回填位置
	s.changed()
	return nil
}

// UpdatePlatformKey 只更新可编辑属性，不动 sort_order：面板提交的单键编辑
// （标签/启用/免费/到期）不带 KeyIndex，写进去会把轮换序号清成 0（本地实现
// 的 UPDATE 同样不含 sort_order 列）。
func (s *Store) UpdatePlatformKey(k *models.PlatformKey) error {
	row := keyRow(k)
	delete(row, "sort_order")
	row["token"] = s.enc(k.Token)
	if err := s.patchOne(tblCred, k.ID, row); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) DeletePlatformKey(keyID int64) error {
	if err := s.deleteByID(tblCred, keyID); err != nil {
		return err
	}
	s.changed()
	return nil
}

// credSnapshot 是整平台凭据替换前的绑定快照。
//
// 中心 SetPlatformKeys 是「先 DELETE 该平台全部 credential，再逐条 POST」，
// 插入不带 id → 中心自增分配新 id；而 endpoint_credential.credential_id 是
// ON DELETE CASCADE，旧绑定随行一起消失。不重建就等于把所有端点退回
// 「绑定空 = 使用平台全部凭据」——每保存一次 Key 列表静默放大一次权限。
type credSnapshot struct {
	hashByID map[int64]string  // 旧 credential id → token_hash（空 token 为 ""）
	binds    map[int64][]int64 // 本平台 rapi id → 旧 credential id 列表
}

// snapshotCredentials 读删除前的凭据与绑定。定义表规模小，全表读可接受。
func (s *Store) snapshotCredentials(platformID int64) (*credSnapshot, error) {
	pid := strconv.FormatInt(platformID, 10)

	// 三次读互不依赖，并行发（旧实现串行等三次 HTTPS 往返）。
	var (
		credRows []map[string]any
		rapiRows []map[string]any
		credErr  error
		rapiErr  error
		wg       sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		credRows, credErr = s.callList(tblCred, "select=id,token_hash&platform_id=eq."+pid)
	}()
	go func() {
		defer wg.Done()
		rapiRows, rapiErr = s.callList(tblRAPI, "select=id&platform_id=eq."+pid)
	}()
	wg.Wait()
	if credErr != nil {
		return nil, credErr
	}
	if rapiErr != nil {
		return nil, rapiErr
	}
	snap := &credSnapshot{
		hashByID: make(map[int64]string, len(credRows)),
		binds:    map[int64][]int64{},
	}
	for _, r := range credRows {
		id, ok := anyID(r["id"])
		if !ok {
			continue
		}
		h, _ := r["token_hash"].(string)
		snap.hashByID[id] = h
	}
	if len(snap.hashByID) == 0 {
		return snap, nil // 没有旧凭据 → 不可能有绑定需要恢复
	}

	// 只关心本平台端点：别的端点的绑定不该被这次替换影响。
	own := make(map[int64]bool, len(rapiRows))
	var ownIDs []string
	for _, r := range rapiRows {
		if id, ok := anyID(r["id"]); ok {
			own[id] = true
			ownIDs = append(ownIDs, strconv.FormatInt(id, 10))
		}
	}
	if len(own) == 0 {
		return snap, nil
	}
	// 一次 in.(...) 只取本平台端点的绑定（旧实现读全表绑定表）。
	bindRows, err := s.callList(tblBind,
		"select=rapi_id,credential_id&rapi_id=in.("+strings.Join(ownIDs, ",")+")")
	if err != nil {
		return nil, err
	}
	for _, r := range bindRows {
		rid, ok1 := anyID(r["rapi_id"])
		cid, ok2 := anyID(r["credential_id"])
		if !ok1 || !ok2 || !own[rid] {
			continue
		}
		snap.binds[rid] = append(snap.binds[rid], cid)
	}
	return snap, nil
}

// restoreBindings 把旧绑定映射到重建后的 credential 上。
//
// 只还原「原本就明确绑定」的端点，且只还原能映射到的成员：
//   - 旧绑定为空 → 保持空。中心 replaceBindings("") 会留下零行，零行在
//     store/gateway 两侧都解释为「该平台全部凭据」，所以「全池」端点无需
//     任何行也会自动包含新凭据。绝不能在这里补成显式全绑定 —— 那会把
//     「全部」固化成当时的快照，之后再加的凭据反而进不来。
//   - 旧绑定非空 → 是白名单，只还原本人；映射不到的丢弃（宁窄不宽）。
//
// 映射双路：先按旧 id（同一中心内精确，token 被改写也不丢），再按
// token_hash（跨库一致的自然键，id 缺失时的兜底）。
func (s *Store) restoreBindings(snap *credSnapshot, newIDByOld map[int64]int64, newIDByHash map[string]int64) error {
	// 整批绑定一次数组体 POST：旧实现每条绑定一个 HTTPS 往返。
	var rows []map[string]any
	for rapiID, oldIDs := range snap.binds {
		if len(oldIDs) == 0 {
			continue
		}
		seen := make(map[int64]bool, len(oldIDs))
		var want []int64
		for _, old := range oldIDs {
			nid, ok := newIDByOld[old]
			if !ok {
				if h := snap.hashByID[old]; h != "" {
					nid, ok = newIDByHash[h]
				}
			}
			if !ok || seen[nid] {
				continue
			}
			seen[nid] = true
			want = append(want, nid)
		}
		// map 遍历与旧绑定顺序都不保证稳定；排序让 PostgREST 调用可复现。
		sort.Slice(want, func(a, b int) bool { return want[a] < want[b] })

		// 白名单的成员被全部删掉时，这里没有行可写。schema 无法表达
		// 「绑定 = 空集」（零行读作「全部凭据」），所以该端点会静默退回
		// 全池 —— 这是一次真实的权限放宽，必须让它可见。
		if len(want) == 0 {
			logger.DefaultConsole().Warn("supabase",
				"[BIND] whitelist drained by key replacement: endpoint falls back to 'all credentials'",
				"rapi_id", rapiID, "old_bindings", len(oldIDs))
			continue
		}

		for _, cid := range want {
			rows = append(rows, map[string]any{"rapi_id": rapiID, "credential_id": cid})
		}
	}
	if len(rows) == 0 {
		return nil
	}
	return s.call(http.MethodPost, tblBind, "", rows, nil)
}

// SetPlatformKeys：整平台密钥列表替换。PostgREST 无跨表事务 → 先快照、
// 再删、再插、最后重建绑定四步（单写者约定下可接受；中途失败重试幂等）。
func (s *Store) SetPlatformKeys(platformID int64, keys []models.PlatformKey) error {
	// 必须先快照：DELETE 一旦执行，CASCADE 就把绑定一起带走了。
	snap, err := s.snapshotCredentials(platformID)
	if err != nil {
		return err
	}

	q := "platform_id=eq." + strconv.FormatInt(platformID, 10)
	if err := s.call(http.MethodDelete, tblCred, q, nil, nil); err != nil {
		return err
	}

	// 一次数组体 POST 批量插入全部凭据（PostgREST 支持），而不是逐条一个请求：
	// 旧实现是「每条凭据一个 HTTPS 往返」+「每条绑定一个往返」，一把存 8 把 Key
	// 就是 8 个 POST 凭据 + 若干 POST 绑定，加上快照 3 次读 = 十几次串行往返。
	newIDByOld := make(map[int64]int64, len(keys))
	newIDByHash := make(map[string]int64, len(keys))
	if len(keys) > 0 {
		rows := make([]map[string]any, 0, len(keys))
		for i := range keys {
			row := keyRow(&keys[i])
			row["platform_id"] = platformID
			// 轮换序号取切片位置（0..N-1），与本地 SetPlatformKeys 的 sort_order=i 同口径。
			// 旧实现写调用方传入的 KeyIndex（面板整表保存不回传它 → 恒 0），保存一次
			// 就把所有 Key 的轮换序号压成同一个值。
			row["sort_order"] = i
			row["token"] = s.enc(keys[i].Token)
			rows = append(rows, row)
		}
		var out []map[string]any
		if err := s.call(http.MethodPost, tblCred, "", rows, &out); err != nil {
			return err
		}
		// PostgREST 批量插入按请求顺序回读每一行（均带 id），与提交顺序一一对应。
		for i := range keys {
			var nid int64
			if i < len(out) {
				nid = f64ToID(out[i : i+1])
			}
			if nid == 0 {
				// 没有回读 id 就无法重建绑定（也无法回填给调用方）。
				return fmt.Errorf("supabase: credential insert for platform %d returned no id", platformID)
			}
			k := &keys[i]
			if k.ID > 0 {
				newIDByOld[k.ID] = nid
			}
			if h := models.TokenHash(k.Token); h != "" {
				newIDByHash[h] = nid
			}
			k.ID = nid // 回填新 id，调用方不必再查一次
		}
	}

	if err := s.restoreBindings(snap, newIDByOld, newIDByHash); err != nil {
		return err
	}
	s.changed()
	return nil
}

// DetachKeyFromRAPIs：摘掉该 credential 与所有端点的绑定，返回受影响 rapi 的
// alias（与本地语义一致）。v2 里绑定是独立表的一行，删除即摘除，无需重写 CSV。
func (s *Store) DetachKeyFromRAPIs(keyID int64) ([]string, error) {
	// 先取受影响的 rapi_id（删完就查不到了），再取 alias 用于回报。
	rows, err := s.callList(tblBind,
		"select=rapi_id&credential_id=eq."+strconv.FormatInt(keyID, 10))
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	seen := map[int64]bool{}
	var rapiIDs []int64
	for _, r := range rows {
		if f, ok := r["rapi_id"].(float64); ok {
			if id := int64(f); !seen[id] {
				seen[id] = true
				rapiIDs = append(rapiIDs, id)
			}
		}
	}
	if err := s.call(http.MethodDelete, tblBind,
		"credential_id=eq."+strconv.FormatInt(keyID, 10), nil, nil); err != nil {
		return nil, err
	}

	// 一次 in.(...) 取回所有 alias，避免逐个 RTT。
	parts := make([]string, 0, len(rapiIDs))
	for _, rid := range rapiIDs {
		parts = append(parts, strconv.FormatInt(rid, 10))
	}
	aliasRows, err := s.callList(tblRAPI, "select=id,alias&id=in.("+strings.Join(parts, ",")+")")
	if err != nil {
		return nil, err
	}
	aliasByID := map[int64]string{}
	for _, r := range aliasRows {
		id, _ := r["id"].(float64)
		a, _ := r["alias"].(string)
		aliasByID[int64(id)] = a
	}
	var affected []string
	for _, rid := range rapiIDs {
		if a := aliasByID[rid]; a != "" {
			affected = append(affected, a)
		}
	}
	if len(affected) > 0 {
		s.changed()
	}
	return affected, nil
}

// ---------------------------------------------------------------------------
// rapi
// ---------------------------------------------------------------------------

// v2：端点↔凭据绑定。中心用 endpoint_credential 表，store 接口沿用
// RAPIWithPlatform.KeyIDs（credential id CSV）对外表达，两者互不外泄。
// 空 KeyIDs = 该端点不绑定任何凭据 = 用该平台全部凭据，与本地 key_ids 语义同义。

// bindingsByRAPI 一次读回全表绑定，归拢成 rapi_id → credential_id CSV。
// bindingsForRAPI 只取单个端点的绑定（按 rapi_id 过滤）。
// 旧实现 bindingsByRAPI() 拉全表再挑一行——中心模式下是白拉 96 行。
// 保存路径上每多一次全表读就多约 1 秒。
func (s *Store) bindingsForRAPI(rapiID int64) (string, error) {
	rows, err := s.callList(tblBind,
		"select=credential_id&rapi_id=eq."+strconv.FormatInt(rapiID, 10)+"&order=credential_id.asc")
	if err != nil {
		return "", err
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		if cf, ok := r["credential_id"].(float64); ok {
			ids = append(ids, strconv.FormatInt(int64(cf), 10))
		}
	}
	return strings.Join(ids, ","), nil
}

func (s *Store) bindingsByRAPI() (map[int64]string, error) {
	rows, err := s.callList(tblBind, "select=rapi_id,credential_id")
	if err != nil {
		return nil, err
	}
	parts := map[int64][]string{}
	for _, r := range rows {
		rf, ok1 := r["rapi_id"].(float64)
		cf, ok2 := r["credential_id"].(float64)
		if !ok1 || !ok2 {
			continue
		}
		rid := int64(rf)
		parts[rid] = append(parts[rid], strconv.FormatInt(int64(cf), 10))
	}
	out := make(map[int64]string, len(parts))
	for rid, cs := range parts {
		out[rid] = strings.Join(cs, ",")
	}
	return out, nil
}

// replaceBindings 把某端点的绑定整组替换为 keyIDs（credential id CSV）。
// PostgREST 无跨表事务 → 先删后插（单写者约定下可接受，重跑幂等）。
func (s *Store) replaceBindings(rapiID int64, keyIDs string) error {
	if err := s.call(http.MethodDelete, tblBind,
		"rapi_id=eq."+strconv.FormatInt(rapiID, 10), nil, nil); err != nil {
		return err
	}
	// 一次数组体 POST 批量插入（旧实现每条绑定一个 HTTPS 往返）。
	var rows []map[string]any
	for _, p := range strings.Split(keyIDs, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		cid, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			continue // 与 v1 mapCSV 同策略：跳过无法解析的项，不整批失败
		}
		rows = append(rows, map[string]any{"rapi_id": rapiID, "credential_id": cid})
	}
	if len(rows) == 0 {
		return nil
	}
	return s.call(http.MethodPost, tblBind, "", rows, nil)
}

func (s *Store) GetRAPIs() ([]models.RAPIWithPlatform, error) {
	return s.listRAPIs("")
}

func (s *Store) GetRAPIsByPlatform(platformID int64) ([]models.RAPIWithPlatform, error) {
	return s.listRAPIs("platform_id=eq." + strconv.FormatInt(platformID, 10))
}

// listRAPIs 拉取 rapi 行 + 平台/密钥做本地语义的 JOIN 组装。
func (s *Store) listRAPIs(extraFilter string) ([]models.RAPIWithPlatform, error) {
	q := "select=*" + orderSuffix(extraFilter, "sort_order.asc,id.asc")

	// Four independent PostgREST reads. Each is a full HTTPS round trip to the
	// center, so running them concurrently takes this call from ~4 RTT to ~1 RTT.
	// Safe to fan out: all four are read-only and call/dec hold no shared
	// mutable state (only *http.Client, which is concurrency-safe).
	var (
		raws    []models.RAPI
		plats   []models.Platform
		allKeys []models.PlatformKey
		binds   map[int64]string
		rawsErr error
		platErr error
		keysErr error
		bindErr error
		wg      sync.WaitGroup
	)
	wg.Add(4)
	go func() { defer wg.Done(); rawsErr = s.call(http.MethodGet, tblRAPI, q, nil, &raws) }()
	go func() { defer wg.Done(); plats, platErr = s.GetPlatforms() }()
	go func() { defer wg.Done(); allKeys, keysErr = s.GetAllPlatformKeys() }()
	go func() { defer wg.Done(); binds, bindErr = s.bindingsByRAPI() }()
	wg.Wait()
	// Preserve the original error precedence: rapi, platforms, keys, bindings.
	if rawsErr != nil {
		return nil, rawsErr
	}
	if platErr != nil {
		return nil, platErr
	}
	if keysErr != nil {
		return nil, keysErr
	}
	if bindErr != nil {
		return nil, bindErr
	}
	platByID := map[int64]*models.Platform{}
	for i := range plats {
		platByID[plats[i].ID] = &plats[i]
	}
	keysByPlat := map[int64][]models.PlatformKey{}
	for _, k := range allKeys {
		keysByPlat[k.PlatformID] = append(keysByPlat[k.PlatformID], k)
	}

	out := make([]models.RAPIWithPlatform, 0, len(raws))
	for _, r := range raws {
		wp := rapiToWithPlatform(r)
		if p := platByID[r.PlatformID]; p != nil {
			fillPlatform(&wp, p)
			wp.Keys = keysByPlat[p.ID]
		}
		// v2：绑定来自 endpoint_credential 表（v1 是 rapi.key_ids CSV）。
		// 空 = 未绑定 = 该平台全部凭据。
		wp.KeyIDs = binds[r.ID]
		out = append(out, wp)
	}
	return out, nil
}

func orderSuffix(filter, order string) string {
	if filter != "" {
		return "&" + filter + "&order=" + order
	}
	return "&order=" + order
}

func rapiToWithPlatform(r models.RAPI) models.RAPIWithPlatform {
	return models.RAPIWithPlatform{
		ID: r.ID, Alias: r.Alias, Model: r.Model, Notes: r.Notes,
		Vendor: r.Vendor, Series: r.Series, ModelName: r.ModelName,
		Version: r.Version, Suffix: r.Suffix, PlatformID: r.PlatformID,
		Enabled: r.Enabled, Available: true, // 中心无健康态；面板展示层另读本地
		BaseCost: r.BaseCost, HighCost: r.HighCost,
		RPMLimit: r.RPMLimit, RPHLimit: r.RPHLimit, RPDLimit: r.RPDLimit,
		TPMLimit: r.TPMLimit, TPHLimit: r.TPHLimit, TPDLimit: r.TPDLimit,
		SupportedFormats: defaultFormatsJSON(r.SupportedFormats), TimePeriodRules: r.TimePeriodRules,
		CustomHeaders: r.CustomHeaders, KeyIDs: r.KeyIDs, Source: r.Source,
		MUID:      r.MUID,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

func fillPlatform(wp *models.RAPIWithPlatform, p *models.Platform) {
	wp.PlatformName = p.Name
	wp.PlatformCustomHeaders = p.CustomHeaders
	wp.PlatformSupportedFormats = p.SupportedFormats
	wp.PlatformFormatEndpoints = p.FormatEndpoints
	wp.BaseURL = p.BaseURL
	wp.Token = p.Token
	wp.LastTokenFetch = p.LastTokenFetch
}

func (s *Store) GetRAPIByID(id int64) (*models.RAPIWithPlatform, error) {
	wp, err := s.getRAPIByIDNoBindings(id)
	if err != nil || wp == nil {
		return wp, err
	}
	// 只取这一个端点的绑定。旧实现调 bindingsByRAPI() 拉全表再挑一行，
	// 中心模式下每多一次全表读就多约 1 秒。
	if ids, err := s.bindingsForRAPI(wp.ID); err == nil {
		wp.KeyIDs = ids
	}
	return wp, nil
}

// GetRAPIAvailability 是保存路径专用的轻量读：只要 enabled/available，
// 不拉平台 Key 列表、不拉绑定表。
//
// 保存 handler 用它判断"改之前是否失效"（决定要不要后台重探测），
// 而通用 GetRAPIByID 会额外读平台全部 Key（中心模式下约 1 秒）。
// 语义上等价于 GetRAPIByID 的 (Enabled, Available) 两个字段。
func (s *Store) GetRAPIAvailability(id int64) (enabled, available bool, found bool, err error) {
	var raws []models.RAPI
	if err = s.call(http.MethodGet, tblRAPI,
		"select=id,enabled&id=eq."+strconv.FormatInt(id, 10)+"&limit=1", nil, &raws); err != nil {
		return false, false, false, err
	}
	if len(raws) == 0 {
		return false, false, false, nil
	}
	// 中心无健康态列：与 rapiToWithPlatform 一致，Available 恒 true。
	return raws[0].Enabled, true, true, nil
}

// getRAPIByIDNoBindings 组装单个端点（平台 + 平台凭据），**不含**绑定。
//
// 绑定由调用方按需单独取：GetRAPIByID 一次 bindingsForRAPI；SetLAPIRAPIOrder
// 只要 MUID（拿整条链去写 rapi_muid 列）。
//
// 历史上这里还有一个 withKeys 开关（“保存路径跳过平台 Key 列表”），但保存路径
// 最后改成走 GetRAPIAvailability，那个参数实测永远为 true，已删——留着只会
// 让人以为存在一条“不读 Key”的分支。
func (s *Store) getRAPIByIDNoBindings(id int64) (*models.RAPIWithPlatform, error) {
	var raws []models.RAPI
	if err := s.call(http.MethodGet, tblRAPI,
		"select=*&id=eq."+strconv.FormatInt(id, 10)+"&limit=1", nil, &raws); err != nil {
		return nil, err
	}
	if len(raws) == 0 {
		return nil, nil
	}
	wp := rapiToWithPlatform(raws[0])
	if p, err := s.GetPlatformByID(raws[0].PlatformID); err != nil {
		return nil, err
	} else if p != nil {
		fillPlatform(&wp, p)
		wp.Keys, _ = s.GetPlatformKeys(p.ID)
	}
	return &wp, nil
}

// rapiRow 生成 rapi 写入行。v2 的 rapi 表**没有** key_ids 列（绑定在
// endpoint_credential），带上会让 PostgREST 报未知列，故此处不出现。
// 调用方需另行写绑定，见 replaceBindings。
func rapiRow(r *models.RAPI) map[string]any {
	row := map[string]any{
		"platform_id": r.PlatformID, "alias": r.Alias, "model": r.Model,
		"enabled": r.Enabled, "base_cost": r.BaseCost, "high_cost": r.HighCost,
		"rpm_limit": r.RPMLimit, "rph_limit": r.RPHLimit, "rpd_limit": r.RPDLimit,
		"tpm_limit": r.TPMLimit, "tph_limit": r.TPHLimit, "tpd_limit": r.TPDLimit,
		"time_period_rules": r.TimePeriodRules, "supported_formats": defaultFormatsJSON(r.SupportedFormats),
		"custom_headers": r.CustomHeaders, "source": r.Source,
		"vendor": r.Vendor, "series": r.Series, "model_name": r.ModelName,
		"version": r.Version, "suffix": r.Suffix, "notes": r.Notes,
		"updated_at": nowPtr(), // sort_order 只经 SetRAPISortOrder 改，模型无此字段
	}
	// v3：muid 是中心新增列；中心未升级（无此列）时 PostgREST 会拒整行，
	// 所以只在有值时才带上——空值不带，旧中心不受影响。
	if m := strings.TrimSpace(r.MUID); m != "" {
		row["muid"] = m
	}
	return row
}

func (s *Store) CreateRAPI(r *models.RAPI) error {
	var out []map[string]any
	if err := s.call(http.MethodPost, tblRAPI, "", rapiRow(r), &out); err != nil {
		return err
	}
	r.ID = f64ToID(out)
	// v2：绑定独立成表。KeyIDs 已是中心 credential id（中心模式下
	// 上层拿到的就是中心 id），无需换算。
	if err := s.replaceBindings(r.ID, r.KeyIDs); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) UpdateRAPI(r *models.RAPI) error {
	if err := s.patchOne(tblRAPI, r.ID, rapiRow(r)); err != nil {
		return err
	}
	// v2：绑定独立成表，端点更新时整组替换。
	if err := s.replaceBindings(r.ID, r.KeyIDs); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) DeleteRAPI(id int64) error {
	if err := s.deleteByID(tblRAPI, id); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) DeleteRAPICascade(id int64) error { return s.DeleteRAPI(id) }

func (s *Store) SetRAPIEnabled(id int64, enabled bool) error {
	if err := s.patchOne(tblRAPI, id, map[string]any{"enabled": enabled, "updated_at": nowPtr()}); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) SetRAPISortOrder(ids []int64) error {
	if err := s.setSortOrder(tblRAPI, ids); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) UpdateRAPIFormats(id int64, formatsJSON string) error {
	if err := s.patchOne(tblRAPI, id, map[string]any{"supported_formats": formatsJSON, "updated_at": nowPtr()}); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) UpdateRAPIHeaders(id int64, headersJSON string) error {
	if err := s.patchOne(tblRAPI, id, map[string]any{"custom_headers": headersJSON, "updated_at": nowPtr()}); err != nil {
		return err
	}
	s.changed()
	return nil
}

// RAPIModelExists 报告同平台（=同 base_url）下 model 是否已存在 —— 端点身份
// 即 (base_url, model)，重复即冲突。model 为空不查（空 model 行不参与身份）。
func (s *Store) RAPIModelExists(platformID int64, model string, excludeID int64) (bool, error) {
	if strings.TrimSpace(model) == "" {
		return false, nil
	}
	q := "select=id&platform_id=eq." + strconv.FormatInt(platformID, 10) +
		"&model=eq." + url.QueryEscape(model)
	if excludeID > 0 {
		q += "&id=neq." + strconv.FormatInt(excludeID, 10)
	}
	rows, err := s.callList(tblRAPI, q)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}

// ---------------------------------------------------------------------------
// lapi / 路由链
// ---------------------------------------------------------------------------

func (s *Store) GetLAPIs() ([]models.LAPI, error) {
	var rows []models.LAPI
	if err := s.call(http.MethodGet, tblLAPI, "select=*&order=id.asc", nil, &rows); err != nil {
		return nil, err
	}
	// v3：手工接口（custom）仅本地生效，中心不该有；防御性过滤——万一带了
	// custom 的旧数据混进中心，面板也不展示、不参与任何中心侧编排。
	out := make([]models.LAPI, 0, len(rows))
	for _, l := range rows {
		if l.Source == "custom" {
			continue
		}
		if l.Source == "" {
			l.Source = "auto" // 中心 lapi 只可能是自动接口
		}
		out = append(out, l)
	}
	return out, nil
}

func (s *Store) GetLAPIByID(id int64) (*models.LAPI, error) {
	var rows []models.LAPI
	if err := s.call(http.MethodGet, tblLAPI, "select=*&id=eq."+strconv.FormatInt(id, 10)+"&limit=1", nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return &rows[0], nil
}

func (s *Store) GetLAPIByAlias(alias string) (*models.LAPI, error) {
	var rows []models.LAPI
	if err := s.call(http.MethodGet, tblLAPI, "select=*&alias=eq."+url.QueryEscape(alias)+"&limit=1", nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return &rows[0], nil
}

// FindLAPIByModelIdentity 按身份 (vendor, series, version, suffix) 找接口：
// 四个属性全参与匹配（空串也是一个值，与同为空串的接口匹配），不区分大小写
// （ilike，与本地 db 的 COLLATE NOCASE 同语义）；同属性模型归到同一自动
// 接口的调用链；命中多条时取 id 最小的。
func (s *Store) FindLAPIByModelIdentity(vendor, series, version, suffix string) (*models.LAPI, error) {
	if strings.TrimSpace(series) == "" && strings.TrimSpace(version) == "" {
		return nil, nil
	}
	q := "select=*&vendor=ilike." + url.QueryEscape(vendor) +
		"&series=ilike." + url.QueryEscape(series) +
		"&version=ilike." + url.QueryEscape(version) +
		"&suffix=ilike." + url.QueryEscape(suffix) + "&order=id.asc&limit=1"
	var rows []models.LAPI
	if err := s.call(http.MethodGet, tblLAPI, q, nil, &rows); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return &rows[0], nil
}

func lapiRow(l *models.LAPI) map[string]any {
	row := map[string]any{
		"alias": l.Alias, "notes": l.Notes, "enabled": l.Enabled,
		"vendor": l.Vendor, "series": l.Series, "model_name": l.ModelName,
		"version": l.Version, "suffix": l.Suffix, "updated_at": nowPtr(),
	}
	// source 是本地新增列；中心 v2 schema 尚无此列时 PostgREST 会拒整行，
	// 所以只在调用方显式带上时才发送（auto/custom 才写）。
	if l.Source == "auto" || l.Source == "custom" {
		row["source"] = l.Source
	}
	return row
}

func (s *Store) CreateLAPI(u *models.LAPI) error {
	var out []map[string]any
	if err := s.call(http.MethodPost, tblLAPI, "", lapiRow(u), &out); err != nil {
		return err
	}
	u.ID = f64ToID(out)
	s.changed()
	return nil
}

func (s *Store) UpdateLAPI(l *models.LAPI) error {
	if err := s.patchOne(tblLAPI, l.ID, lapiRow(l)); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) DeleteLAPI(id int64) error {
	if err := s.deleteByID(tblLAPI, id); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) SetLAPIEnabled(id int64, enabled bool) error {
	if err := s.patchOne(tblLAPI, id, map[string]any{"enabled": enabled, "updated_at": nowPtr()}); err != nil {
		return err
	}
	s.changed()
	return nil
}

func (s *Store) GetLAPIRAPIMapping(lapiID int64) ([]int64, error) {
	rows, err := s.callList(tblOrder,
		"select=rapi_id&lapi_id=eq."+strconv.FormatInt(lapiID, 10)+"&order=order_index.asc")
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(rows))
	for _, r := range rows {
		if f, ok := r["rapi_id"].(float64); ok {
			out = append(out, int64(f))
		}
	}
	return out, nil
}

// GetLAPIIDsForRAPI 反查某模型挂在哪些接口上。保存路径专用：
// 只需要"这个模型在哪几条链里"，不必拉全表接口 + 全表路由链。
func (s *Store) GetLAPIIDsForRAPI(rapiID int64) ([]int64, error) {
	rows, err := s.callList(tblOrder,
		"select=lapi_id&rapi_id=eq."+strconv.FormatInt(rapiID, 10)+"&order=lapi_id.asc")
	if err != nil {
		return nil, err
	}
	out := make([]int64, 0, len(rows))
	for _, r := range rows {
		if f, ok := r["lapi_id"].(float64); ok {
			out = append(out, int64(f))
		}
	}
	return out, nil
}

// GetLAPIRAPIOrdersForLAPIs 一次取回指定接口的完整路由链（按 lapi_id, order_index 排序）。
// 与 GetLAPIIDsForRAPI 配套：面板保存摘链时先反查受影响接口，再用一条
// in.(...) 查询把整段链读回；逐接口 GetLAPIRAPIMapping 是每条链一次
// HTTPS 往返（实测约 1 秒）。
func (s *Store) GetLAPIRAPIOrdersForLAPIs(lapiIDs []int64) ([]db.LAPIRAPIOrder, error) {
	if len(lapiIDs) == 0 {
		return nil, nil
	}
	ids := make([]string, len(lapiIDs))
	for i, id := range lapiIDs {
		ids[i] = strconv.FormatInt(id, 10)
	}
	filter := "&lapi_id=in.(" + strings.Join(ids, ",") + ")&order=lapi_id.asc,order_index.asc"
	rows, err := s.callList(tblOrder, "select=lapi_id,rapi_id,rapi_muid,order_index"+filter)
	if err != nil {
		// 中心尚未升级到 v3（无 rapi_muid 列）时退回不带该列的查询，
		// 否则整次读取失败会让保存直接报错。
		rows, err = s.callList(tblOrder, "select=lapi_id,rapi_id,order_index"+filter)
		if err != nil {
			return nil, err
		}
	}
	return parseOrderRows(rows), nil
}

// parseOrderRows 把 PostgREST 行映射成 LAPIRAPIOrder（缺列留零值）。
func parseOrderRows(rows []map[string]any) []db.LAPIRAPIOrder {
	out := make([]db.LAPIRAPIOrder, 0, len(rows))
	for _, r := range rows {
		var o db.LAPIRAPIOrder
		if f, ok := r["lapi_id"].(float64); ok {
			o.LapiID = int64(f)
		}
		if f, ok := r["rapi_id"].(float64); ok {
			o.RAPIID = int64(f)
		}
		if f, ok := r["order_index"].(float64); ok {
			o.Order = int(f)
		}
		if v, ok := r["rapi_muid"].(string); ok {
			o.RAPIMUID = v
		}
		out = append(out, o)
	}
	return out
}

func (s *Store) GetRAPIsForLAPI(lapiID int64) ([]models.RAPIWithPlatform, error) {
	ids, err := s.GetLAPIRAPIMapping(lapiID)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	// 一次拉全量端点（listRAPIs 内部已并发 4 路），再按链顺序挑。
	// 旧实现是逐条 getRAPIByIDNoBindings —— 每个节点一次 HTTPS 往返，
	// 实测 2 个节点就要 3.4s；面板 loadLapis 对每个接口都调一次本方法，
	// 33 个接口叠加起来就是接口页长时间空白的主因。
	all, err := s.listRAPIs("")
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]models.RAPIWithPlatform, len(all))
	for _, wp := range all {
		byID[wp.ID] = wp
	}
	out := make([]models.RAPIWithPlatform, 0, len(ids))
	for _, id := range ids { // 保持路由链顺序
		if wp, ok := byID[id]; ok {
			out = append(out, wp)
		}
	}
	return out, nil
}

// GetRAPIsForLAPIWithStats：中心给链路定义；统计是代理本地数据，管理端 v1
// 置零展示（链路本身完整）。如需看真实统计，看各代理自己的面板。
func (s *Store) GetRAPIsForLAPIWithStats(lapiID int64) ([]db.RAPIStat, error) {
	chain, err := s.GetRAPIsForLAPI(lapiID)
	if err != nil {
		return nil, err
	}
	out := make([]db.RAPIStat, 0, len(chain))
	for _, wp := range chain {
		out = append(out, db.RAPIStat{RapiID: wp.ID, Alias: wp.Alias})
	}
	return out, nil
}

// SetLAPIRAPIOrder：路由链整链替换（先删后插两步，单写者下可接受）。
// v3：行里带 rapi_muid（中心 v3 列；中心未升级时无此列，PostgREST 会拒，
// 所以先试带 muid，失败回退不带——保持与旧中心兼容）。
func (s *Store) SetLAPIRAPIOrder(lapiID int64, rapiIDs []int64) error {
	q := "lapi_id=eq." + strconv.FormatInt(lapiID, 10)
	if err := s.call(http.MethodDelete, tblOrder, q, nil, nil); err != nil {
		return err
	}
	// MUID 解析：中心 rapi 有 muid 列时一并写入；查不到（旧中心）就留空。
	//
	// 一次 in.(...) 读回整条链的 muid，而不是逐个模型 getRAPIByIDNoBindings。
	// 旧实现是每模型 3 个串行 HTTPS 往返（rapi + platform + keys），链上 N 个
	// 模型就是 3N 次读 + N 次写；中心模式下一次保存能到几十次往返（实测链长 5
	// = 20 次往返）。链越长、保存越慢。这里压成固定 3 次：1 读 + 1 删 + 1 批插。
	muids := s.rapiMUIDsForOrder(rapiIDs)

	// PostgREST 批量插入要求数组里每个对象的键完全一致（否则报 "All object keys
	// must match"），所以 rapi_muid 要么整批都带、要么整批都不带 —— 只有链上每个
	// 模型都解析到 muid 时才带。旧中心（无此列）本来也走不到这里。
	allMUID := len(rapiIDs) > 0
	for _, rid := range rapiIDs {
		if muids[rid] == "" {
			allMUID = false
			break
		}
	}
	rows := make([]map[string]any, len(rapiIDs))
	for i, rid := range rapiIDs {
		row := map[string]any{"lapi_id": lapiID, "rapi_id": rid, "order_index": i}
		if allMUID {
			row["rapi_muid"] = muids[rid]
		}
		rows[i] = row
	}

	// 一条 POST 带数组体批量插入（PostgREST 支持），不是每行一个请求。
	if err := s.call(http.MethodPost, tblOrder, "", rows, nil); err != nil {
		if strings.Contains(err.Error(), "rapi_muid") {
			// 旧中心无此列：整批去掉 rapi_muid 再试一次。
			for _, row := range rows {
				delete(row, "rapi_muid")
			}
			if err2 := s.call(http.MethodPost, tblOrder, "", rows, nil); err2 != nil {
				return err2
			}
			s.changed()
			return nil
		}
		return err
	}
	s.changed()
	return nil
}

// rapiMUIDsForOrder 一次读回传这组模型 id 的 muid（id → muid）。读不到返回空
// map：调用方按"没有 muid"处理，不因读失败挡住保存。
func (s *Store) rapiMUIDsForOrder(rapiIDs []int64) map[int64]string {
	out := make(map[int64]string, len(rapiIDs))
	if len(rapiIDs) == 0 {
		return out
	}
	ids := make([]string, len(rapiIDs))
	for i, id := range rapiIDs {
		ids[i] = strconv.FormatInt(id, 10)
	}
	q := "select=id,muid&id=in.(" + strings.Join(ids, ",") + ")"
	rows, err := s.callList(tblRAPI, q)
	if err != nil {
		// 旧中心无 muid 列：退回只查 id 也是白查，直接按"无 muid"处理。
		return out
	}
	for _, r := range rows {
		id, ok := r["id"].(float64)
		if !ok {
			continue
		}
		if m, ok := r["muid"].(string); ok && strings.TrimSpace(m) != "" {
			out[int64(id)] = m
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// 本地 → 中心 整体覆盖推送（破坏性，管理模式专用）
// ---------------------------------------------------------------------------

// LocalSnapshot 是待推送的本地 SQLite 定义快照（由 service 层从 db.Get() 读取，
// token 已被本地解出为明文）。ReplaceAll 用它整体覆盖中心 6 张定义表。
type LocalSnapshot struct {
	Platforms []models.Platform
	Keys      []models.PlatformKey
	RAPIs     []models.RAPIWithPlatform
	LAPIs     []models.LAPI
	Orders    []db.LAPIRAPIOrder
}

// ReplaceAll 用本地定义整体覆盖中心 6 张定义表。流程：
//  1. DELETE 全表（子→父：order→binding→rapi→credential→lapi→platform，id=gte.0 全删）；
//  2. INSERT platform（父，不传 id），读回服务端 id 建 old→new 映射；
//  3. INSERT credential（remap platform_id；token_hash 由明文算），建 old key id→new；
//  4. INSERT rapi（remap platform_id；v2 无 key_ids 列）；
//  5. INSERT endpoint_credential（remap rapi_id / credential_id）；
//  6. INSERT lapi，建 old→new 映射；
//  7. INSERT lapi_rapi_order（remap lapi_id / rapi_id）。
//
// 不传 id（中心自增）避免序列错位（PostgREST 无法 setval）；token 走 s.enc 边界。
// 非原子：中途失败留部分状态，重跑幂等（全删全插）。返回新中心各表行数。
func (s *Store) ReplaceAll(local LocalSnapshot) (map[string]int, error) {
	// 逐行中心写审计静默：整体覆盖是"一次动作、几百行"，由调用方（推送接口）
	// 记一条汇总；逐行记只会把系统日志刷满、把真正的单行变更淹没。
	s.auditMuted.Store(true)
	defer s.auditMuted.Store(false)
	// 1) DELETE 全表，子→父。
	for _, t := range []string{tblOrder, tblBind, tblRAPI, tblCred, tblLAPI, tblPlatform} {
		if err := s.call(http.MethodDelete, t, "id=gte.0", nil, nil); err != nil {
			return nil, fmt.Errorf("delete %s: %w", t, err)
		}
	}

	// 2) platform（父）。
	platMap := map[int64]int64{} // old id → new id
	for i := range local.Platforms {
		p := local.Platforms[i]
		row := platRow(&p)
		row["token"] = s.enc(p.Token)
		var out []map[string]any
		if err := s.call(http.MethodPost, tblPlatform, "", row, &out); err != nil {
			return nil, fmt.Errorf("insert platform %q: %w", p.Name, err)
		}
		platMap[p.ID] = f64ToID(out)
	}

	// 3) credential：remap platform_id。token_hash 由**明文**算（keyRow 内
	//    完成），v2 凭据身份即 token_hash。空 token → NULL，不参与唯一约束。
	//    同一 token 在本地跨平台重复时中心唯一索引会拒；本地迁移
	//    （MigrateNaturalKeys）已按 token_hash 合并过，仍撞说明数据不一致，
	//    显式报错让操作者处理，而不是让 PostgREST 抛裸 409。
	keyMap := map[int64]int64{} // old key id → new credential id
	seenHash := map[string]int64{}
	for i := range local.Keys {
		k := local.Keys[i]
		row := keyRow(&k) // 用明文 k.Token 算 token_hash
		if np, ok := platMap[k.PlatformID]; ok {
			row["platform_id"] = np
		}
		if h := models.TokenHash(k.Token); h != "" {
			if prev, dup := seenHash[h]; dup {
				return nil, fmt.Errorf("insert credential: token_hash %s 重复（本地 key id %d 与 %d 同 token；"+
					"v2 凭据按 token 全局唯一，请先跑本地自然键迁移合并）", h, prev, k.ID)
			}
			seenHash[h] = k.ID
		}
		row["token"] = s.enc(k.Token)
		var out []map[string]any
		if err := s.call(http.MethodPost, tblCred, "", row, &out); err != nil {
			return nil, fmt.Errorf("insert credential platform=%d idx=%d: %w", k.PlatformID, k.KeyIndex, err)
		}
		keyMap[k.ID] = f64ToID(out)
	}

	// 4) rapi：remap platform_id。v2 的 rapi 表无 key_ids 列，绑定见第 5 步。
	rapiMap := map[int64]int64{} // old id → new id
	for i := range local.RAPIs {
		wp := local.RAPIs[i]
		r := rapiCore(wp)
		row := rapiRow(&r)
		if np, ok := platMap[wp.PlatformID]; ok {
			row["platform_id"] = np
		}
		var out []map[string]any
		if err := s.call(http.MethodPost, tblRAPI, "", row, &out); err != nil {
			return nil, fmt.Errorf("insert rapi %q: %w", wp.Alias, err)
		}
		rapiMap[wp.ID] = f64ToID(out)
	}

	// 5) endpoint_credential：本地 key id CSV → 中心 credential_id。
	//    原本非空、remap 后全空 = 该平台的 credential 未成功插入 → 端点会静默
	//    变成"用平台全部凭据"。这是数据错误而非悬空清理，显式报错。
	for i := range local.RAPIs {
		wp := local.RAPIs[i]
		ids := splitCSV(wp.KeyIDs)
		if len(ids) == 0 {
			continue // 空 = 不绑定 = 用平台全部凭据，与本地语义一致
		}
		credIDs := make([]int64, 0, len(ids))
		for _, old := range ids {
			if nc, ok := keyMap[old]; ok {
				credIDs = append(credIDs, nc)
			}
		}
		if len(credIDs) == 0 {
			return nil, fmt.Errorf("insert binding for rapi %q: key_ids %q 无一能映射到中心 credential",
				wp.Alias, wp.KeyIDs)
		}
		for _, cid := range credIDs {
			row := map[string]any{"rapi_id": rapiMap[wp.ID], "credential_id": cid}
			if err := s.call(http.MethodPost, tblBind, "", row, nil); err != nil {
				return nil, fmt.Errorf("insert binding rapi=%q cred=%d: %w", wp.Alias, cid, err)
			}
		}
	}

	// 6) lapi。v3：手工接口（custom）仅本地生效，不推中心。
	lapiMap := map[int64]int64{} // old id → new id
	for i := range local.LAPIs {
		l := local.LAPIs[i]
		if l.Source == "custom" {
			continue // 手工接口不进中心
		}
		if l.Source == "" {
			l.Source = "auto"
		}
		var out []map[string]any
		if err := s.call(http.MethodPost, tblLAPI, "", lapiRow(&l), &out); err != nil {
			return nil, fmt.Errorf("insert lapi %q: %w", l.Alias, err)
		}
		lapiMap[l.ID] = f64ToID(out)
	}

	// 7) lapi_rapi_order：remap lapi_id / rapi_id；悬空引用丢弃。
	//    custom 接口的 lapiMap 里没有映射，天然被丢弃（手工链不上中心）。
	for _, o := range local.Orders {
		nl, okL := lapiMap[o.LapiID]
		nr, okR := rapiMap[o.RAPIID]
		if !okL || !okR {
			continue
		}
		row := map[string]any{"lapi_id": nl, "rapi_id": nr, "order_index": o.Order}
		if o.RAPIMUID != "" {
			row["rapi_muid"] = o.RAPIMUID
		}
		if err := s.call(http.MethodPost, tblOrder, "", row, nil); err != nil {
			if o.RAPIMUID != "" && strings.Contains(err.Error(), "rapi_muid") {
				delete(row, "rapi_muid")
				if err2 := s.call(http.MethodPost, tblOrder, "", row, nil); err2 != nil {
					return nil, fmt.Errorf("insert order lapi=%d rapi=%d: %w", o.LapiID, o.RAPIID, err2)
				}
				continue
			}
			return nil, fmt.Errorf("insert order lapi=%d rapi=%d: %w", o.LapiID, o.RAPIID, err)
		}
	}

	// 刻意不调 s.changed()：onChanged 是"写后 syncOnce(true) 拉回"，而
	// ReplaceAll 的两个调用方（handleSyncPush / applyMerge→pushBackMerged）
	// 都持有 syncOpMu，syncOnce 再取同一把锁即永久死锁 —— 卡死之后所有轮询、
	// 手动刷新与管理模式下的面板写都会排在这把锁后面。两个调用方推送完都会
	// 自行拉回对齐，这里无需（也不能）触发。

	// 8) 读回中心各表行数（定义表小，select=id 全取后计数即可）。
	counts := map[string]int{}
	for _, pair := range []struct{ tbl, key string }{
		{tblPlatform, "platform"}, {tblCred, "credential"},
		{tblRAPI, "rapi"}, {tblBind, "endpoint_credential"},
		{tblLAPI, "lapi"}, {tblOrder, "lapi_rapi_order"},
	} {
		if rows, err := s.callList(pair.tbl, "select=id"); err == nil {
			counts[pair.key] = len(rows)
		}
	}
	return counts, nil
}

// DumpAll 读出中心 6 张定义表的全部行（select=*，含明文 token）。
// 用于 push 覆盖前自动备份中心快照（service 层存 settings.center_backup_latest）。
func (s *Store) DumpAll() (map[string][]map[string]any, error) {
	out := map[string][]map[string]any{}
	for _, t := range []string{tblPlatform, tblCred, tblRAPI, tblBind, tblLAPI, tblOrder} {
		rows, err := s.callList(t, "select=*")
		if err != nil {
			return nil, fmt.Errorf("dump %s: %w", t, err)
		}
		out[t] = rows
	}
	return out, nil
}

// rapiCore 从 RAPIWithPlatform 取出 rapiRow 需要的字段构造 models.RAPI。
func rapiCore(wp models.RAPIWithPlatform) models.RAPI {
	return models.RAPI{
		ID: wp.ID, Alias: wp.Alias, Model: wp.Model, Notes: wp.Notes,
		Vendor: wp.Vendor, Series: wp.Series, ModelName: wp.ModelName,
		Version: wp.Version, Suffix: wp.Suffix, PlatformID: wp.PlatformID,
		Enabled: wp.Enabled, BaseCost: wp.BaseCost, HighCost: wp.HighCost,
		RPMLimit: wp.RPMLimit, RPHLimit: wp.RPHLimit, RPDLimit: wp.RPDLimit,
		TPMLimit: wp.TPMLimit, TPHLimit: wp.TPHLimit, TPDLimit: wp.TPDLimit,
		SupportedFormats: wp.SupportedFormats, TimePeriodRules: wp.TimePeriodRules,
		CustomHeaders: wp.CustomHeaders, KeyIDs: wp.KeyIDs, Source: wp.Source,
		MUID: wp.MUID,
	}
}

// splitCSV 解析逗号分隔的 id 串（models 里 key_ids / KeyIDs 的存储形态）。
// 空项与非数字项一律丢弃 —— 与 v1 mapCSV 的"跳过无法解析项"策略一致，
// 避免单个坏值让整批绑定写失败。
func splitCSV(csv string) []int64 {
	csv = strings.TrimSpace(csv)
	if csv == "" {
		return nil
	}
	var out []int64
	for _, p := range strings.Split(csv, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if id, err := strconv.ParseInt(p, 10, 64); err == nil {
			out = append(out, id)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// 小工具
// ---------------------------------------------------------------------------

func (s *Store) callList(table, query string) ([]map[string]any, error) {
	var rows []map[string]any
	if err := s.call(http.MethodGet, table, query, nil, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (s *Store) patchOne(table string, id int64, row map[string]any) error {
	q := "id=eq." + strconv.FormatInt(id, 10)
	return s.call(http.MethodPatch, table, q, row, nil)
}

func (s *Store) deleteByID(table string, id int64) error {
	q := "id=eq." + strconv.FormatInt(id, 10)
	return s.call(http.MethodDelete, table, q, nil, nil)
}

func (s *Store) setSortOrder(table string, ids []int64) error {
	// 并行 PATCH 取代逐行串行 PATCH：旧实现每次排序要发 N 个串行 HTTPS 往返
	// （20 个平台排一次序 = 20 个往返）。sort_order 是绝对值，各行列间无先后
	// 依赖，并行发一轮即可，语义与逐行 PATCH 完全一致（不存在的 id 仍是无操作）。
	// 不用 upsert：数组体 upsert 遇到不存在的 id 会插入一行几乎空白的记录，
	// 与旧语义不符。
	if len(ids) == 0 {
		return nil
	}
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	wg.Add(len(ids))
	for i, id := range ids {
		go func(i int, id int64) {
			defer wg.Done()
			errs[i] = s.patchOne(table, id,
				map[string]any{"sort_order": i, "updated_at": nowPtr()})
		}(i, id)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
