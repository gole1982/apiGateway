package db

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gateway/internal/bundle"
	"gateway/internal/crypto"
	"gateway/internal/models"
)

// sync_state：代理的同步状态（单行 id=1）。设计 §5.4：
// 校验通过才单事务切换并写 last_good_version；失败沿用 last_good 继续服务。
const syncStateDDL = `
CREATE TABLE IF NOT EXISTS sync_state (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	current_version INTEGER NOT NULL DEFAULT 0,
	last_good_version INTEGER NOT NULL DEFAULT 0,
	last_synced_at DATETIME,
	source_url TEXT NOT NULL DEFAULT ''
);`

// SyncState 是 sync_state 表的 Go 映射。
type SyncState struct {
	CurrentVersion  int64
	LastGoodVersion int64
	LastSyncedAt    time.Time
	SourceURL       string
}

// GetSyncState 返回代理当前的同步状态；从未同步过时返回零值。
func (db *DB) GetSyncState() (SyncState, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if _, err := db.conn.Exec(syncStateDDL); err != nil {
		return SyncState{}, fmt.Errorf("sync_state ddl: %w", err)
	}
	var (
		st         SyncState
		lastSynced sql.NullTime
		currentV   sql.NullInt64
		lastGoodV  sql.NullInt64
		source     sql.NullString
	)
	err := db.conn.QueryRow(`SELECT current_version, last_good_version, last_synced_at, source_url FROM sync_state WHERE id = 1`).
		Scan(&currentV, &lastGoodV, &lastSynced, &source)
	if errors.Is(err, sql.ErrNoRows) {
		return SyncState{}, nil
	}
	if err != nil {
		return SyncState{}, err
	}
	st.CurrentVersion = currentV.Int64
	st.LastGoodVersion = lastGoodV.Int64
	st.LastSyncedAt = lastSynced.Time
	st.SourceURL = source.String
	return st, nil
}

// RewindLastGoodVersion 把 last_good_version 回退到合并前的值。
//
// 并集合并回推中心失败时，ApplyBundle 已把 last_good_version 推进到中心版本，
// 而中心版本并未变化（回推没成功）。若不回退，下一轮 syncOnce 会被 syncAction
// 的 remote == lastGood 短路成 skip，force 也绕不过，本地并集与脏标记就永远
// 失去重试机会。回退后版本重新"不一致"，下一轮自然重走 merge 并再次回推；
// 重复合并是幂等的（本地快照 ∪ 中心包，同键本地胜）。
//
// 只改版本元数据，不动 current_version / last_synced_at / 任何业务行：
// current 继续表示"最近尝试应用的中心包版本"，状态接口的 in_sync 由
// last_good 判定，回退后正确显示未同步。
func (db *DB) RewindLastGoodVersion(v int64) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if _, err := db.conn.Exec(syncStateDDL); err != nil {
		return fmt.Errorf("sync_state ddl: %w", err)
	}
	if _, err := db.conn.Exec(`UPDATE sync_state SET last_good_version = ? WHERE id = 1`, v); err != nil {
		return fmt.Errorf("rewind last_good_version: %w", err)
	}
	return nil
}

// ApplyBundle 把中心拉到的定义快照单事务应用进本地 SQLite。
//
// 语义（设计 §5.2/§5.3/§5.4 + 自然键迁移 §5.1）：
//   - 业务键 diff-upsert：每个同步字段覆盖成中心值；中心没有的行本地删除。
//     禁止整表 DELETE 再插——rapi_metrics / lapi_rapi_order / token_cache 对
//     rapi/lapi 是 ON DELETE CASCADE，按业务键原地 UPDATE 才能保住统计。
//   - v2 业务键：platform=base_url、credential=token_hash、rapi=(platform_id, model)、
//     lapi=alias。全部镜像本地唯一索引（idx_platform_base_url /
//     idx_credential_token_hash / idx_rapi_platform_model），故同名平台、
//     同显示名模型不再被并成一行。
//   - credential.sort_order 取契约里的 **sort_order 字段**（不是 bundle 数组
//     下标 —— 数组下标是跨平台累加的全局值，写进去会毁掉"平台内轮换序号"的
//     含义）。get_bundle 按 (base_url, sort_order) 排序发出，字段值与数组
//     顺序在平台内一致，故轮询顺序等价；用字段值还能免疫"删掉某个平台的
//     一个 key 导致后续平台下标整体左移"。sort_order 是自然键契约里唯一能
//     承载平台内轮换序号的位置。
//   - b.Bindings 按 (端点自然键, token_hash) 解析成本地 id CSV 后交
//     syncBindingsTx 物化 endpoint_credential，再由它刷新 key_ids 派生列；
//     某端点无绑定 = 绑定该平台全部凭据（与旧 key_ids 为空同义）。
//   - 事务内显式归零健康态：platform/rapi.available、key 失败列、key_model_blocks。
//     rapi_metrics / request_trends / request_logs 保留不清零。
//   - bundle 的 token 是中心明文：用本地主密钥重新加密入库
//     （与本地录入同路，热路径零改动）。中心历史加密残留（enc: 前缀）
//     直接报错，操作员用「本地到中心」整体覆盖推送把中心改写为明文。
//   - 全部成功才 COMMIT 并写 sync_state（current=last_good=env.Version）；
//     任何一步失败整体 rollback、保留 last_good（fail-open 由调用方保证）。
//
// 调用方在 Apply 成功后需重建 scheduler 快照（service 层持有 scheduler，
// db 层不感知）。设计 §5.3。
func (db *DB) ApplyBundle(env *bundle.Envelope, sourceURL string) error {
	_, err := db.ApplyBundleWithStats(env, sourceURL)
	return err
}

// ApplyBundleWithStats 同 ApplyBundle，额外返回本次应用的分表增/改/删行数。
// 同步日志靠它说清"这一轮到底改了什么"——只有"已应用 vN"看不出数据变化。
func (db *DB) ApplyBundleWithStats(env *bundle.Envelope, sourceURL string) (ApplyStats, error) {
	var st ApplyStats
	if err := db.applyBundleInto(env, sourceURL, &st); err != nil {
		return ApplyStats{}, err
	}
	return st, nil
}

// applyBundleInto 是 ApplyBundle 的实现，统计累加到 st（调用方持有 db.mu）。
func (db *DB) applyBundleInto(env *bundle.Envelope, sourceURL string, st *ApplyStats) error {
	if env == nil {
		return errors.New("apply bundle: nil envelope")
	}
	deviceCode, err := db.EnsureDeviceCode()
	if err != nil {
		return fmt.Errorf("apply bundle: device code: %w", err)
	}
	// v4 之前的测试/备份没有 origin_device；空归属仅按历史本设备数据解释。
	for i := range env.Bundle.Platforms {
		if env.Bundle.Platforms[i].OriginDevice == "" {
			env.Bundle.Platforms[i].OriginDevice = deviceCode
		}
	}
	for i := range env.Bundle.Credentials {
		if env.Bundle.Credentials[i].OriginDevice == "" {
			env.Bundle.Credentials[i].OriginDevice = deviceCode
		}
	}
	for i := range env.Bundle.RAPIs {
		if env.Bundle.RAPIs[i].OriginDevice == "" {
			env.Bundle.RAPIs[i].OriginDevice = deviceCode
		}
	}
	for i := range env.Bundle.LAPIs {
		if env.Bundle.LAPIs[i].OriginDevice == "" {
			env.Bundle.LAPIs[i].OriginDevice = deviceCode
		}
	}
	for i := range env.Bundle.Bindings {
		if env.Bundle.Bindings[i].OriginDevice == "" {
			env.Bundle.Bindings[i].OriginDevice = deviceCode
		}
	}
	for i := range env.Bundle.LAPIRapiOrder {
		if env.Bundle.LAPIRapiOrder[i].OriginDevice == "" {
			env.Bundle.LAPIRapiOrder[i].OriginDevice = deviceCode
		}
	}
	if err := bundle.Validate(env); err != nil {
		return fmt.Errorf("apply bundle: pre-apply validate: %w", err)
	}

	// 防误删一切（设计 §5.4）：空定义集直接拒，绝不落库后清空。
	// 中心被误删 / 拉取异常返回空 bundle 时，代理必须沿用 last_good 继续服务。
	if len(env.Bundle.Platforms) == 0 {
		return errors.New("apply bundle: empty definition set rejected (anti-mass-delete guard)")
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if _, err := db.conn.Exec(syncStateDDL); err != nil {
		return fmt.Errorf("apply bundle: sync_state ddl: %w", err)
	}

	tx, err := db.conn.Begin()
	if err != nil {
		return fmt.Errorf("apply bundle: begin: %w", err)
	}
	defer tx.Rollback() // commit 后为 no-op

	now := time.Now()
	b := &env.Bundle
	st.Version = env.Version

	// dk 把 (origin, 自然键) 压成设备隔离键。
	dk := func(o, k string) string { return o + "\x1f" + k }

	// ---- 1. platform：按 (origin, base_url) upsert（v4 设备隔离自然键）----
	// 先读回现有行算签名：apply 会把每行原样重写一遍，按 SQL 行数记 delta 会把
	// 每轮同步都报成“平台全变了”（见 bundle_apply_diff.go）。
	prevPlatSig := make(map[string]string, len(b.Platforms))
	if prev, perr := loadPrevRows(tx, `
		SELECT base_url, name, token, enabled, notes, supported_formats,
		       format_endpoints, custom_headers, login_account, sort_order, origin_device
		FROM platform`); perr != nil {
		return fmt.Errorf("scan platforms for delta: %w", perr)
	} else {
		for _, row := range prev {
			prevPlatSig[dk(anyText(row[10]), anyText(row[0]))] = rowSig(row[1], plainTokenOf(row[2]), row[3], row[4],
				row[5], row[6], row[7], row[8], row[9])
		}
	}
	platID := make(map[string]int64, len(b.Platforms))
	// id2BaseURL 存设备隔离平台键 dk(origin,base_url)，供子表过期扫描反查。
	id2BaseURL := make(map[int64]string, len(b.Platforms))
	for _, p := range b.Platforms {
		encToken, err := centerToLocal(p.Token)
		if err != nil {
			return fmt.Errorf("platform %q token: %w", p.Name, err)
		}
		// token 为空 → available=0（与 seedDefaultPlatforms 一致：填 key 前不可用）
		avail := 1
		if encToken == "" {
			avail = 0
		}

		var id int64
		err = tx.QueryRow(`SELECT id FROM platform WHERE origin_device = ? AND base_url = ?`, p.OriginDevice, p.BaseURL).Scan(&id)
		switch {
		case err == nil:
			if _, err = tx.Exec(`UPDATE platform SET
					name=?, token=?, last_token_fetch=?, enabled=?, available=?,
					notes=?, supported_formats=?, format_endpoints=?, custom_headers=?,
					login_account=?,
					sort_order=?, origin_device=?, updated_at=?
				WHERE id=?`,
				p.Name, encToken, p.LastTokenFetch, b2i(p.Enabled), avail,
				p.Notes, p.SupportedFormats, p.FormatEndpoints, p.CustomHeaders,
				p.LoginAccount,
				p.SortOrder, p.OriginDevice, now, id); err != nil {
				return fmt.Errorf("update platform %q: %w", p.Name, err)
			}
			if prevPlatSig[dk(p.OriginDevice, p.BaseURL)] != platSig(p.Name, p.Token, b2i(p.Enabled), p.Notes,
				p.SupportedFormats, p.FormatEndpoints, p.CustomHeaders, p.LoginAccount, p.SortOrder) {
				st.Platform.Updated++
			}
		case errors.Is(err, sql.ErrNoRows):
			res, err := tx.Exec(`INSERT INTO platform
					(name, base_url, token, last_token_fetch, enabled, available, notes,
					 supported_formats, format_endpoints, custom_headers,
					 login_account, sort_order, origin_device, created_at, updated_at)
				VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
				p.Name, p.BaseURL, encToken, p.LastTokenFetch, b2i(p.Enabled), avail, p.Notes,
				p.SupportedFormats, p.FormatEndpoints, p.CustomHeaders,
				p.LoginAccount, p.SortOrder, p.OriginDevice, now, now)
			if err != nil {
				return fmt.Errorf("insert platform %q: %w", p.Name, err)
			}
			if id, err = res.LastInsertId(); err != nil {
				return fmt.Errorf("insert platform %q: last id: %w", p.Name, err)
			}
			st.Platform.Inserted++
		default:
			return fmt.Errorf("lookup platform %q: %w", p.Name, err)
		}
		platID[dk(p.OriginDevice, p.BaseURL)] = id
		id2BaseURL[id] = dk(p.OriginDevice, p.BaseURL)
	}

	// 删除中心已不存在的平台（FK CASCADE 带走其 keys/rapis/metrics）
	rows, err := tx.Query(`SELECT id FROM platform`)
	if err != nil {
		return fmt.Errorf("scan platforms: %w", err)
	}
	var stalePlats []int64
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("scan platforms: %w", err)
		}
		if _, keep := platID[id2BaseURL[id]]; !keep {
			stalePlats = append(stalePlats, id)
		}
	}
	rows.Close()
	for _, id := range stalePlats {
		// 平台删除会 FK CASCADE 带走其凭据/模型（连同它们的绑定/统计），
		// 后面的“过期凭据/模型”扫描再看不到这些行。先数出来计入 delta，
		// 否则日志只会说“平台 -1”，去了一堆子表却看不出来。
		var nCred, nRAPI int
		if qerr := tx.QueryRow(`SELECT COUNT(*) FROM credential WHERE platform_id=?`, id).Scan(&nCred); qerr == nil {
			st.Credential.Deleted += nCred
		}
		if qerr := tx.QueryRow(`SELECT COUNT(*) FROM rapi WHERE platform_id=?`, id).Scan(&nRAPI); qerr == nil {
			st.RAPI.Deleted += nRAPI
		}
		if _, err = tx.Exec(`DELETE FROM platform WHERE id=?`, id); err != nil {
			return fmt.Errorf("delete stale platform %d: %w", id, err)
		}
		st.Platform.Deleted++
	}

	// ---- 2. credential：按 token_hash upsert（v2 业务键，镜像 idx_credential_token_hash）----
	// 归属平台取契约里的 platform_base_url（本地 credential.platform_id 是权威）；
	// 平台内轮换序号取契约里的 sort_order。两者都是普通属性，身份只由 token_hash 决定。
	prevCredSig := make(map[string]string, len(b.Credentials))
	if prev, perr := loadPrevRows(tx, `
		SELECT token_hash, platform_id, token, label, enabled, sort_order, is_free, origin_device
		FROM credential WHERE token_hash IS NOT NULL`); perr != nil {
		return fmt.Errorf("scan credentials for delta: %w", perr)
	} else {
		for _, row := range prev {
			hash := strings.TrimSpace(anyText(row[0]))
			if hash == "" {
				continue
			}
			prevCredSig[dk(anyText(row[7]), hash)] = rowSig(row[1], plainTokenOf(row[2]), row[3], row[4], row[5], row[6])
		}
	}
	credLocalID := make(map[string]int64, len(b.Credentials))
	credSeen := make(map[string]struct{}, len(b.Credentials))
	for _, k := range b.Credentials {
		hash := strings.TrimSpace(k.TokenHash)
		pid, ok := platID[dk(k.OriginDevice, k.PlatformBaseURL)]
		if !ok {
			return fmt.Errorf("credential %s: platform base_url %q missing (validate should have caught)", hash, k.PlatformBaseURL)
		}
		encToken, plainToken, err := centerToLocalPlain(k.Token)
		if err != nil {
			return fmt.Errorf("credential %s token: %w", hash, err)
		}
		// 中心给的 token_hash 是判据；用本地明文重算并校验一致性，防止错配导致串号
		localHash := tokenHashArg(plainToken)
		if lh, ok := localHash.(string); ok && hash != "" && lh != hash {
			return fmt.Errorf("credential token_hash mismatch: bundle=%s local=%s（中心与本地 token 不一致）", hash, lh)
		}
		hashArg := localHash

		var id int64
		err = tx.QueryRow(`SELECT id FROM credential WHERE origin_device = ? AND token_hash = ?`, k.OriginDevice, hash).Scan(&id)
		switch {
		case err == nil:
			if _, err = tx.Exec(`UPDATE credential SET
					platform_id=?, token=?, label=?, enabled=?, sort_order=?,
					failure_type=0, failure_reason='', failed_at=NULL,
					expires_at=?, is_free=?, origin_device=?, updated_at=?
				WHERE id=?`,
				pid, encToken, k.Label, b2i(k.Enabled), k.SortOrder,
				k.ExpiresAt, b2i(k.IsFree), k.OriginDevice, now, id); err != nil {
				return wrapCredErr(fmt.Errorf("update credential %s: %w", hash, err))
			}
			if prevCredSig[dk(k.OriginDevice, hash)] != credSig(pid, plainToken, k.Label, b2i(k.Enabled), k.SortOrder, b2i(k.IsFree)) {
				st.Credential.Updated++
			}
		case errors.Is(err, sql.ErrNoRows):
			res, err := tx.Exec(`INSERT INTO credential
					(platform_id, sort_order, token_hash, token, label, enabled,
					 expires_at, is_free, origin_device, created_at, updated_at)
				VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
				pid, k.SortOrder, hashArg, encToken, k.Label, b2i(k.Enabled),
				k.ExpiresAt, b2i(k.IsFree), k.OriginDevice, now, now)
			if err != nil {
				return wrapCredErr(fmt.Errorf("insert credential %s: %w", hash, err))
			}
			if id, err = res.LastInsertId(); err != nil {
				return fmt.Errorf("insert credential %s: last id: %w", hash, err)
			}
			st.Credential.Inserted++
		default:
			return fmt.Errorf("lookup credential %s: %w", hash, err)
		}
		credLocalID[dk(k.OriginDevice, hash)] = id
		credSeen[dk(k.OriginDevice, hash)] = struct{}{}
	}

	// 删除中心已不存在的凭据（FK 级联清绑定/缓存）
	var staleCreds []int64
	idRows, err := tx.Query(`SELECT id, token_hash, origin_device FROM credential WHERE token_hash IS NOT NULL`)
	if err != nil {
		return fmt.Errorf("scan credentials: %w", err)
	}
	for idRows.Next() {
		var (
			id     int64
			hash   sql.NullString
			origin string
		)
		if err = idRows.Scan(&id, &hash, &origin); err != nil {
			idRows.Close()
			return fmt.Errorf("scan credentials: %w", err)
		}
		if _, keep := credSeen[dk(origin, strings.TrimSpace(hash.String))]; !keep {
			staleCreds = append(staleCreds, id)
		}
	}
	idRows.Close()
	for _, id := range staleCreds {
		if _, err = tx.Exec(`DELETE FROM credential WHERE id=?`, id); err != nil {
			return fmt.Errorf("delete stale credential %d: %w", id, err)
		}
		st.Credential.Deleted++
	}

	// ---- 3. rapi：按 (platform_id, model) upsert（v2 业务键，镜像 idx_rapi_platform_model）----
	// alias 降级为显示名，随中心覆盖但**不参与查找**。
	// key_ids 是 endpoint_credential 的派生投影：不直写，upsert 后用 syncBindingsTx
	// 重建绑定集合并由它刷新派生列。
	//
	// 绑定先按端点归拢：bundle.Bindings 里的 (端点自然键, token_hash) 解析成本地
	// credential id；某端点没有任何绑定条目 = 绑定该平台全部凭据（空 CSV 语义）。
	// v4：epKey 首字段是**设备隔离平台键** dk(origin,base_url)，不是裸 base_url。
	// 这样同 base_url 不同设备的端点/绑定天然分开。
	type epKey struct{ baseURL, model string }
	bindingsByEP := make(map[epKey][]string, len(b.Bindings))
	credIDsByEP := make(map[epKey][]int64, len(b.Bindings))
	for _, bd := range b.Bindings {
		ek := epKey{dk(bd.OriginDevice, bd.PlatformBaseURL), bd.Model}
		bindingsByEP[ek] = append(bindingsByEP[ek], strings.TrimSpace(bd.TokenHash))
		cid, ok := credLocalID[dk(bd.OriginDevice, strings.TrimSpace(bd.TokenHash))]
		if !ok {
			return fmt.Errorf("binding (%s,%s): credential %s missing (validate should have caught)",
				bd.PlatformBaseURL, bd.Model, bd.TokenHash)
		}
		credIDsByEP[ek] = append(credIDsByEP[ek], cid)
	}

	// 端点差量：按 muid 与自然键 (platform_id, model) 两套索引取现有签名。
	prevRapiByMUID := make(map[string]string, len(b.RAPIs))
	prevRapiByNatural := make(map[string]string, len(b.RAPIs))
	if prev, perr := loadPrevRows(tx, `
		SELECT muid, platform_id, model, alias, enabled, base_cost, high_cost,
		       rpm_limit, rph_limit, rpd_limit, tpm_limit, tph_limit, tpd_limit,
		       time_period_rules, supported_formats, custom_headers, source,
		       series, model_name, version, vendor, suffix, notes, sort_order
		FROM rapi`); perr != nil {
		return fmt.Errorf("scan rapis for delta: %w", perr)
	} else {
		for _, row := range prev {
			// 列序与 rapiSig 一致：muid 排最后（SELECT 里它排第一）。
			sig := rowSig(row[1], row[2], row[3], row[4], row[5], row[6], row[7],
				row[8], row[9], row[10], row[11], row[12], row[13], row[14], row[15],
				row[16], row[17], row[18], row[19], row[20], row[21], row[22], row[23], row[0])
			if m := anyText(row[0]); m != "" {
				prevRapiByMUID[m] = sig
			}
			prevRapiByNatural[anyText(row[1])+"\x1f"+anyText(row[2])] = sig
		}
	}

	rapiSeen := make(map[epKey]struct{}, len(b.RAPIs))
	rapiIDByEP := make(map[epKey]int64, len(b.RAPIs))
	rapiIDByMUID := make(map[string]int64, len(b.RAPIs))
	for _, r := range b.RAPIs {
		pid, ok := platID[dk(r.OriginDevice, r.PlatformBaseURL)]
		if !ok {
			return fmt.Errorf("rapi %q: platform base_url %q missing (validate should have caught)", r.Alias, r.PlatformBaseURL)
		}
		// 端点的本地 credential id CSV：无绑定条目 = 空 = 平台全部凭据
		ids := credIDsByEP[epKey{dk(r.OriginDevice, r.PlatformBaseURL), r.Model}]
		var localKeyIDs string
		if len(ids) > 0 {
			parts := make([]string, len(ids))
			for i, v := range ids {
				parts[i] = strconv.FormatInt(v, 10)
			}
			localKeyIDs = strings.Join(parts, ",")
		}

		// v3：MUID 优先按 muid 找回本地行（中心→端侧的稳定身份）。
		// 撞号（同 MUID 不同自然键已占本地另一行）→ 重新生成来者：
		// MUID 是端侧生成的全局唯一 ID，冲突说明两端各自生成过，保身份、换号。
		muid := strings.TrimSpace(r.MUID)
		// 中心值对应的完整签名：与上面 SELECT 的列序一致（末位 muid 会被
		// MUID 撞号重新生成的情况覆盖）。
		wantSig := func(m string) string {
			return rapiSig(pid, r.Model, r.Alias, b2i(r.Enabled), r.BaseCost, r.HighCost,
				r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
				r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders, r.Source,
				r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix, r.Notes, r.SortOrder, m)
		}
		var id int64
		var err error
		if muid != "" {
			err = tx.QueryRow(`SELECT id FROM rapi WHERE muid = ?`, muid).Scan(&id)
			if err == nil {
				// 命中的行自然键与中心不一致（平台换址/模型改名）：按中心覆盖
				// 自然键字段，MUID 保持不变——这正是 MUID 存在的意义。
				if _, err = tx.Exec(`UPDATE rapi SET
						alias=?, model=?, platform_id=?, enabled=?, available=1, unavailable_reason='',
						base_cost=?, high_cost=?,
						rpm_limit=?, rph_limit=?, rpd_limit=?, tpm_limit=?, tph_limit=?, tpd_limit=?,
						time_period_rules=?, supported_formats=?, custom_headers=?,
						source=?, series=?, model_name=?, version=?, vendor=?, suffix=?,
						notes=?, sort_order=?, origin_device=?, updated_at=?
					WHERE id=?`,
					r.Alias, r.Model, pid, b2i(r.Enabled),
					r.BaseCost, r.HighCost,
					r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
					r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders,
					r.Source, r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix,
					r.Notes, r.SortOrder, r.OriginDevice, now, id); err != nil {
					return fmt.Errorf("update rapi muid %s: %w", muid, err)
				}
				if _, err = tx.Exec(`UPDATE lapi_rapi_order SET rapi_muid = ? WHERE rapi_id = ?`, muid, id); err != nil {
					return fmt.Errorf("touch lapi_rapi_order muid %s: %w", muid, err)
				}
				if prevRapiByMUID[muid] != wantSig(muid) {
					st.RAPI.Updated++
				}
				goto rapiBound
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("lookup rapi muid %s: %w", muid, err)
			}
			// MUID 未命中：先试自然键 (platform_id, model)。
			// 自然键命中但 MUID 不同/为空 → 把中心 MUID 写进去（端侧生成，中心透传）；
			// 自然键命中且本地已有别的 MUID → 中心 MUID 被本地占用？不会：muid 唯一索引
			// 已保证不重。真正撞号 = 本地某行已用该 MUID 但自然键不同——上面第一段
			// 已处理。走到这里说明本地无此 MUID，可安全写入。
			err = tx.QueryRow(`SELECT id FROM rapi WHERE platform_id=? AND model=?`, pid, r.Model).Scan(&id)
			if err == nil {
				if _, err = tx.Exec(`UPDATE rapi SET
						alias=?, enabled=?, available=1, unavailable_reason='',
						base_cost=?, high_cost=?,
						rpm_limit=?, rph_limit=?, rpd_limit=?, tpm_limit=?, tph_limit=?, tpd_limit=?,
						time_period_rules=?, supported_formats=?, custom_headers=?,
						source=?, series=?, model_name=?, version=?, vendor=?, suffix=?,
						notes=?, sort_order=?, muid=?, origin_device=?, updated_at=?
					WHERE id=?`,
					r.Alias, b2i(r.Enabled),
					r.BaseCost, r.HighCost,
					r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
					r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders,
					r.Source, r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix,
					r.Notes, r.SortOrder, muid, r.OriginDevice, now, id); err != nil {
					return fmt.Errorf("update rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, err)
				}
				if prevRapiByNatural[anyText(pid)+"\x1f"+r.Model] != wantSig(muid) {
					st.RAPI.Updated++
				}
				goto rapiBound
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("lookup rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, err)
			}
			// 全新行：带中心 MUID 插入；唯一索引撞号（极小概率，本地已生成同号）
			// → 重新生成来者（保行、换号）。
			for attempt := 0; attempt < 5; attempt++ {
				// 列数 30、参数 28（enabled=1 / unavailable_reason='' 由字面量提供）：
				// v4 加了 origin_device 列，必须与 UPDATE 分支同样写入设备归属，
				// 否则新行归属为空串，每轮 apply 的 keep 判断都把它当过期行删掉。
				res, ierr := tx.Exec(`INSERT INTO rapi (alias, model, platform_id, enabled, available, unavailable_reason, base_cost, high_cost, rpm_limit, rph_limit, rpd_limit, tpm_limit, tph_limit, tpd_limit, time_period_rules, supported_formats, custom_headers, key_ids, source, series, model_name, version, vendor, suffix, notes, sort_order, muid, origin_device, created_at, updated_at) VALUES (?,?,?,?,1,'',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
					r.Alias, r.Model, pid, b2i(r.Enabled),
					r.BaseCost, r.HighCost,
					r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
					r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders, localKeyIDs, r.Source,
					r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix, r.Notes, r.SortOrder, muid,
					r.OriginDevice,
					now, now)
				if ierr == nil {
					if id, ierr = res.LastInsertId(); ierr != nil {
						return fmt.Errorf("insert rapi (%s,%s): last id: %w", r.PlatformBaseURL, r.Model, ierr)
					}
					break
				}
				if strings.Contains(ierr.Error(), "rapi.muid") && strings.Contains(ierr.Error(), "UNIQUE") {
					muid = models.NewMUID() // 撞号：重新生成来者
					continue
				}
				return fmt.Errorf("insert rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, ierr)
			}
			if id == 0 {
				return fmt.Errorf("insert rapi (%s,%s): muid collision retries exhausted", r.PlatformBaseURL, r.Model)
			}
			st.RAPI.Inserted++
		} else {
			// v2 回退：无 MUID 的行按自然键 upsert（中心未回填 MUID 的旧数据）。
			// 这行自己的 muid 要保持原样，签名比对得用它（不是中心的空值）。
			var rowMUID string
			err = tx.QueryRow(`SELECT id, COALESCE(muid, '') FROM rapi WHERE platform_id=? AND model=?`, pid, r.Model).
				Scan(&id, &rowMUID)
			switch {
			case err == nil:
				// model 是键，不更新它；alias 随中心覆盖为最新显示名
				if _, err = tx.Exec(`UPDATE rapi SET
						alias=?, enabled=?, available=1, unavailable_reason='',
						base_cost=?, high_cost=?,
						rpm_limit=?, rph_limit=?, rpd_limit=?, tpm_limit=?, tph_limit=?, tpd_limit=?,
						time_period_rules=?, supported_formats=?, custom_headers=?,
						source=?, series=?, model_name=?, version=?, vendor=?, suffix=?,
						notes=?, sort_order=?, origin_device=?, updated_at=?
					WHERE id=?`,
					r.Alias, b2i(r.Enabled),
					r.BaseCost, r.HighCost,
					r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
					r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders,
					r.Source, r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix,
					r.Notes, r.SortOrder, r.OriginDevice, now, id); err != nil {
					return fmt.Errorf("update rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, err)
				}
				// 这条路径不改 muid（保持行现有值），所以签名里用行里那个值。
				if prevRapiByNatural[anyText(pid)+"\x1f"+r.Model] != wantSig(rowMUID) {
					st.RAPI.Updated++
				}
			case errors.Is(err, sql.ErrNoRows):
				res, ierr := tx.Exec(`INSERT INTO rapi
						(alias, model, platform_id, enabled, available, unavailable_reason,
						 base_cost, high_cost,
						 rpm_limit, rph_limit, rpd_limit, tpm_limit, tph_limit, tpd_limit,
						 time_period_rules, supported_formats, custom_headers, key_ids, source,
						 series, model_name, version, vendor, suffix, notes, sort_order,
						 origin_device, created_at, updated_at)
					VALUES (?,?,?, ?,1,'',
					        ?,?,
					        ?,?,?,?,?,?,
					        ?,?,?,
					        ?,?,
					        ?,?,?,?,?,
					        ?,?,
					        ?,
					        ?,?)`,
					r.Alias, r.Model, pid, b2i(r.Enabled),
					r.BaseCost, r.HighCost,
					r.RPMLimit, r.RPHLimit, r.RPDLimit, r.TPMLimit, r.TPHLimit, r.TPDLimit,
					r.TimePeriodRules, r.SupportedFormats, r.CustomHeaders, localKeyIDs, r.Source,
					r.Series, r.ModelName, r.Version, r.Vendor, r.Suffix, r.Notes, r.SortOrder,
					r.OriginDevice,
					now, now)
				if ierr != nil {
					return fmt.Errorf("insert rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, ierr)
				}
				if id, ierr = res.LastInsertId(); ierr != nil {
					return fmt.Errorf("insert rapi (%s,%s): last id: %w", r.PlatformBaseURL, r.Model, ierr)
				}
				st.RAPI.Inserted++
			default:
				return fmt.Errorf("lookup rapi (%s,%s): %w", r.PlatformBaseURL, r.Model, err)
			}
		}
	rapiBound:
		// key_ids 派生列：按解析后的本地 credential id CSV 重建绑定并刷新投影。
		if err := syncBindingsTx(tx, id, pid, localKeyIDs); err != nil {
			return fmt.Errorf("rapi (%s,%s) sync bindings: %w", r.PlatformBaseURL, r.Model, err)
		}
		// v4：键必须与上面绑定表 / 过期扫描用的是同一个设备隔离键
		// dk(origin, base_url)。裸 base_url 会让 rapiSeen 永远匹配不到
		// 第 667 行用 id2BaseURL（dk 键）做的 keep 判断，于是每轮 apply
		// 都把全部 rapi 当「中心已不存在」删掉——手工新增的模型首轮同步
		// 后即消失。
		ek := epKey{dk(r.OriginDevice, r.PlatformBaseURL), r.Model}
		rapiSeen[ek] = struct{}{}
		rapiIDByEP[ek] = id
		if m := strings.TrimSpace(r.MUID); m != "" {
			rapiIDByMUID[m] = id
		}
	}

	// 删除中心已不存在的 rapi（FK CASCADE 带走 metrics —— rapi 本身已不在中心，可接受）
	// 反查键：(platform_id, model) → (platform.base_url, model)
	rows, err = tx.Query(`SELECT r.id, r.platform_id, r.model FROM rapi r`)
	if err != nil {
		return fmt.Errorf("scan rapis: %w", err)
	}
	var staleRapis []int64
	for rows.Next() {
		var (
			id, pid int64
			model   string
		)
		if err = rows.Scan(&id, &pid, &model); err != nil {
			rows.Close()
			return fmt.Errorf("scan rapis: %w", err)
		}
		if _, keep := rapiSeen[epKey{id2BaseURL[pid], model}]; !keep {
			staleRapis = append(staleRapis, id)
		}
	}
	rows.Close()
	for _, id := range staleRapis {
		if _, err = tx.Exec(`DELETE FROM rapi WHERE id=?`, id); err != nil {
			return fmt.Errorf("delete stale rapi %d: %w", id, err)
		}
		st.RAPI.Deleted++
	}

	// ---- 4. lapi：按 alias upsert ----
	// v3：中心 bundle 只含 auto 接口（custom 已在导出/合并侧过滤）；本地已有的
	// custom 同名接口不在中心包里，下面的“删除中心已不存在的 lapi”必须跳过它们，
	// 否则手工接口会被每轮同步删掉。
	prevLapiSig := make(map[string]string, len(b.LAPIs))
	if prev, perr := loadPrevRows(tx, `
		SELECT alias, notes, enabled, vendor, series, model_name, version, suffix, source
		FROM lapi`); perr != nil {
		return fmt.Errorf("scan lapis for delta: %w", perr)
	} else {
		for _, row := range prev {
			prevLapiSig[anyText(row[0])] = rowSig(row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8])
		}
	}
	lapiID := make(map[string]int64, len(b.LAPIs))
	for _, l := range b.LAPIs {
		var id int64
		err = tx.QueryRow(`SELECT id FROM lapi WHERE alias=?`, l.Alias).Scan(&id)
		switch {
		case err == nil:
			if _, err = tx.Exec(`UPDATE lapi SET notes=?, enabled=?, vendor=?, series=?,
					model_name=?, version=?, suffix=?, source='auto' WHERE id=?`,
				l.Notes, b2i(l.Enabled), l.Vendor, l.Series,
				l.ModelName, l.Version, l.Suffix, id); err != nil {
				return fmt.Errorf("update lapi %q: %w", l.Alias, err)
			}
			if prevLapiSig[l.Alias] != lapiSig(l.Notes, b2i(l.Enabled), l.Vendor, l.Series, l.ModelName, l.Version, l.Suffix, "auto") {
				st.LAPI.Updated++
			}
		case errors.Is(err, sql.ErrNoRows):
			res, err := tx.Exec(`INSERT INTO lapi (alias, notes, enabled, vendor, series, model_name, version, suffix, source, created_at)
				VALUES (?,?,?,?,?,?,?,?,?,?)`,
				l.Alias, l.Notes, b2i(l.Enabled), l.Vendor, l.Series, l.ModelName, l.Version, l.Suffix, "auto", now)
			if err != nil {
				return fmt.Errorf("insert lapi %q: %w", l.Alias, err)
			}
			if id, err = res.LastInsertId(); err != nil {
				return fmt.Errorf("insert lapi %q: last id: %w", l.Alias, err)
			}
			st.LAPI.Inserted++
		default:
			return fmt.Errorf("lookup lapi %q: %w", l.Alias, err)
		}
		lapiID[l.Alias] = id
	}

	// 删除中心已不存在的 lapi（FK CASCADE 带走其 metrics —— lapi 已不在中心，可接受）。
	// 手工接口（source=custom）豁免：它们仅本地生效，中心从来没有也不该有。
	rows, err = tx.Query(`SELECT id, alias FROM lapi WHERE COALESCE(source, '') <> 'custom'`)
	if err != nil {
		return fmt.Errorf("scan lapis: %w", err)
	}
	var staleLapis []int64
	for rows.Next() {
		var id int64
		var alias string
		if err = rows.Scan(&id, &alias); err != nil {
			rows.Close()
			return fmt.Errorf("scan lapis: %w", err)
		}
		if _, keep := lapiID[alias]; !keep {
			staleLapis = append(staleLapis, id)
		}
	}
	rows.Close()
	for _, id := range staleLapis {
		if _, err = tx.Exec(`DELETE FROM lapi WHERE id=?`, id); err != nil {
			return fmt.Errorf("delete stale lapi %d: %w", id, err)
		}
		st.LAPI.Deleted++
	}

	// ---- 5. lapi_rapi_order：全量 swap（本表无 metrics 关联，重插安全）----
	// v3：只 swap auto 接口的链；手工接口（custom）的链本地保留，不参与中心同步。
	//
	// swap 天生是“删 N 插 N”：按 SQL 行数记 delta，每轮同步都会报“路由链变了
	// 35 条”。先读回现有链做差量，只记真正的增/删/换位。
	prevChain := make(map[chainPos]int, 64)
	if prev, perr := loadPrevRows(tx, `
		SELECT o.lapi_id, o.rapi_id, o.order_index
		FROM lapi_rapi_order o
		JOIN lapi l ON l.id = o.lapi_id
		WHERE COALESCE(l.source, '') <> 'custom'`); perr != nil {
		return fmt.Errorf("scan lapi_rapi_order for delta: %w", perr)
	} else {
		for _, row := range prev {
			prevChain[chainPos{lapiID: anyInt(row[0]), rapiID: anyInt(row[1])}] = int(anyInt(row[2]))
		}
	}
	seenChain := make(map[chainPos]bool, len(b.LAPIRapiOrder))
	if _, err := tx.Exec(`DELETE FROM lapi_rapi_order
		WHERE lapi_id IN (SELECT id FROM lapi WHERE COALESCE(source, '') <> 'custom')`); err != nil {
		return fmt.Errorf("clear lapi_rapi_order: %w", err)
	}
	for _, o := range b.LAPIRapiOrder {
		lid, ok := lapiID[o.LAPIAlias]
		if !ok {
			return fmt.Errorf("lapi_rapi_order: lapi %q missing (validate should have caught)", o.LAPIAlias)
		}
		// 反查 rapi 本地 id：v3 优先 MUID（映射已在本函数内建好），
		// MUID 空回退端点自然键 (base_url, model) → id。
		var rpid int64
		if m := strings.TrimSpace(o.RAPIMUID); m != "" {
			var found bool
			rpid, found = rapiIDByMUID[m]
			if !found {
				return fmt.Errorf("lapi_rapi_order: rapi muid %q missing (validate should have caught)", m)
			}
		} else {
			ek := epKey{dk(o.OriginDevice, o.RAPIPlatformBaseURL), o.RAPIModel}
			var found bool
			rpid, found = rapiIDByEP[ek]
			if !found {
				return fmt.Errorf("lapi_rapi_order: endpoint (%s,%s) missing (validate should have caught)",
					o.RAPIPlatformBaseURL, o.RAPIModel)
			}
		}
		if _, err = tx.Exec(`INSERT INTO lapi_rapi_order (lapi_id, rapi_id, rapi_muid, order_index) VALUES (?,?,?,?)`,
			lid, rpid, strings.TrimSpace(o.RAPIMUID), o.OrderIndex); err != nil {
			return fmt.Errorf("insert lapi_rapi_order (%s,%s,%d): %w", o.LAPIAlias, o.RAPIMUID, o.OrderIndex, err)
		}
		key := chainPos{lapiID: lid, rapiID: rpid}
		seenChain[key] = true
		if prevIdx, ok := prevChain[key]; ok {
			if prevIdx != o.OrderIndex {
				st.Order.Updated++
			}
		} else {
			st.Order.Inserted++
		}
	}
	for k := range prevChain {
		if !seenChain[k] {
			st.Order.Deleted++
		}
	}

	// ---- 6. 健康态归零（防 FSM 出错；metrics/logs 保留，设计 §5.3 定稿）----
	if _, err = tx.Exec(`UPDATE platform SET available=1`); err != nil {
		return fmt.Errorf("reset platform available: %w", err)
	}
	if _, err = tx.Exec(`UPDATE rapi SET available=1, unavailable_reason=''`); err != nil {
		return fmt.Errorf("reset rapi available: %w", err)
	}
	if _, err = tx.Exec(`UPDATE credential SET failure_type=0, failure_reason='', failed_at=NULL`); err != nil {
		return fmt.Errorf("reset credential failure: %w", err)
	}
	if _, err = tx.Exec(`DELETE FROM key_model_blocks`); err != nil {
		return fmt.Errorf("clear key_model_blocks: %w", err)
	}

	// ---- 7. sync_state + COMMIT ----
	if _, err = tx.Exec(`INSERT INTO sync_state (id, current_version, last_good_version, last_synced_at, source_url)
			VALUES (1, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				current_version=excluded.current_version,
				last_good_version=excluded.last_good_version,
				last_synced_at=excluded.last_synced_at,
				source_url=excluded.source_url`,
		env.Version, env.Version, now, sourceURL); err != nil {
		return fmt.Errorf("write sync_state: %w", err)
	}

	if err = tx.Commit(); err != nil {
		return fmt.Errorf("apply bundle: commit: %w", err)
	}
	// 绑定条目数：本次按端点自然键 + token_hash 重建的绑定行（含隐式"平台全凭据"）。
	st.Bindings = len(b.Bindings)
	return nil
}

// centerToLocalPlain 把中心明文 token 转存为本地密文，同时返回明文
// （调用方算 token_hash 用）。空串原样返回。
// 中心值带 enc: 前缀（历史加密残留，center_key 已取消无法解密）：直接报错，
// 给出明确指引而不是返回 "key not initialised" 这种误导性错误。
func centerToLocalPlain(centerValue string) (enc string, plain string, err error) {
	if centerValue == "" {
		return "", "", nil
	}
	if strings.HasPrefix(centerValue, "enc:") {
		return "", "", errors.New("中心 token 为历史加密残留（center_key 已取消，无法解密）；" +
			"用「本地到中心」整体覆盖推送把中心改写为明文")
	}
	plain = centerValue
	enc, err = crypto.Encrypt(plain)
	if err != nil {
		return "", "", err
	}
	return enc, plain, nil
}

// centerToLocal 把中心明文 token 转存为本地密文。空串原样返回。
func centerToLocal(centerValue string) (string, error) {
	enc, _, err := centerToLocalPlain(centerValue)
	return enc, err
}

func b2i(v bool) int {
	if v {
		return 1
	}
	return 0
}
