-- =============================================================================
-- apiGateway 中心 schema v4 升级脚本（在 v3 之上增量执行，幂等可重跑）
--
-- 变更（与 internal/bundle/bundle.go SchemaVersion=4 对齐）：
--   1. 六张定义表新增 origin_device TEXT NOT NULL DEFAULT ''（设备归属）。
--      '' = 升级前的历史行（视为旧设备数据，端侧 apply 时归到本设备代码）。
--   2. 自然键改为按设备隔离的唯一索引：
--        platform          (origin_device, base_url) WHERE base_url <> ''
--        credential        (origin_device, token_hash) WHERE token_hash IS NOT NULL
--        lapi              (origin_device, alias)          -- 去掉全局 alias UNIQUE
--      rapi 仍是 (platform_id, model) —— platform_id 自身已按设备分行，
--      (platform_id, model) 天然按设备隔离；muid 保持全局唯一（fork 会 mint 新值）。
--   3. get_bundle          schema_version=4；platforms/credentials/rapis/lapis/
--                          bindings/lapi_rapi_order 都带 origin_device。
--
-- 注意：本脚本只加列/改索引/重建函数，**不删任何行**。
--
-- 执行方式（Supabase SQL editor 或 psql）：
--   psql "$DATABASE_URL" -f scripts/supabase_schema_v4.sql
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. origin_device（六张定义表）
-- ---------------------------------------------------------------------------
ALTER TABLE platform            ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';
ALTER TABLE credential          ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';
ALTER TABLE rapi                ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';
ALTER TABLE lapi                ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';
ALTER TABLE endpoint_credential ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';
ALTER TABLE lapi_rapi_order     ADD COLUMN IF NOT EXISTS origin_device TEXT NOT NULL DEFAULT '';

-- ---------------------------------------------------------------------------
-- 2. 唯一索引改为按设备隔离
--    旧的全表唯一索引必须删掉，否则两台设备用同一 base_url / token_hash /
--    alias 时会被全局唯一拦住（v4 的核心就是各设备可各自持有一行）。
-- ---------------------------------------------------------------------------
DROP INDEX IF EXISTS idx_platform_base_url;
DROP INDEX IF EXISTS idx_credential_token_hash;

CREATE UNIQUE INDEX IF NOT EXISTS idx_platform_device_base_url
    ON platform(origin_device, base_url) WHERE base_url <> '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_credential_device_hash
    ON credential(origin_device, token_hash) WHERE token_hash IS NOT NULL;

-- lapi.alias 在 v2 建表时是内联 UNIQUE（约束名 lapi_alias_key），必须先去掉
-- 全局唯一，再按设备建索引。存量行 origin_device 都是 ''，不会撞索引。
ALTER TABLE lapi DROP CONSTRAINT IF EXISTS lapi_alias_key;
CREATE UNIQUE INDEX IF NOT EXISTS idx_lapi_device_alias
    ON lapi(origin_device, alias);

CREATE INDEX IF NOT EXISTS idx_rapi_origin              ON rapi(origin_device);
CREATE INDEX IF NOT EXISTS idx_endpoint_credential_origin ON endpoint_credential(origin_device);
CREATE INDEX IF NOT EXISTS idx_lapi_rapi_order_origin    ON lapi_rapi_order(origin_device);

-- ---------------------------------------------------------------------------
-- 3. get_bundle v4
--    字段名与 internal/bundle/bundle.go 的 json tag 逐字一致（Parse 开了
--    DisallowUnknownFields）。schema_version=4；六个实体都发出 origin_device。
--    其余沿用 v3：rapis 带 muid、lapis 带 source 且过滤 custom、
--    lapi_rapi_order 带 rapi_muid。
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION get_bundle(p_version BIGINT DEFAULT NULL) RETURNS JSONB
LANGUAGE sql STABLE AS $$
    WITH cur AS (SELECT version FROM config_meta WHERE id = 1)
    SELECT jsonb_build_object(
        'schema_version', 4,
        'version', cur.version,
        'bundle', jsonb_build_object(
            'platforms', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', p.origin_device,
                    'base_url', p.base_url, 'name', p.name, 'token', p.token,
                    'last_token_fetch', p.last_token_fetch, 'enabled', p.enabled,
                    'notes', p.notes, 'supported_formats', p.supported_formats,
                    'format_endpoints', p.format_endpoints, 'custom_headers', p.custom_headers,
                    'login_account', p.login_account, 'sort_order', p.sort_order
                ) ORDER BY p.origin_device, p.sort_order, p.name) FROM platform p
            ), '[]'::jsonb),
            'credentials', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', c.origin_device,
                    'token_hash', c.token_hash, 'platform_base_url', p.base_url,
                    'sort_order', c.sort_order, 'token', c.token, 'label', c.label,
                    'enabled', c.enabled, 'expires_at', c.expires_at, 'is_free', c.is_free
                ) ORDER BY c.origin_device, p.base_url, c.sort_order)
                FROM credential c JOIN platform p ON p.id = c.platform_id
            ), '[]'::jsonb),
            'rapis', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', r.origin_device,
                    'platform_base_url', p.base_url, 'model', r.model,
                    'muid', r.muid, 'alias', r.alias,
                    'enabled', r.enabled, 'base_cost', r.base_cost, 'high_cost', r.high_cost,
                    'rpm_limit', r.rpm_limit, 'rph_limit', r.rph_limit, 'rpd_limit', r.rpd_limit,
                    'tpm_limit', r.tpm_limit, 'tph_limit', r.tph_limit, 'tpd_limit', r.tpd_limit,
                    'time_period_rules', r.time_period_rules, 'supported_formats', r.supported_formats,
                    'custom_headers', r.custom_headers, 'source', r.source,
                    'vendor', r.vendor, 'series', r.series, 'model_name', r.model_name,
                    'version', r.version, 'suffix', r.suffix, 'notes', r.notes,
                    'sort_order', r.sort_order
                ) ORDER BY r.origin_device, p.base_url, r.sort_order, r.alias)
                FROM rapi r JOIN platform p ON p.id = r.platform_id
            ), '[]'::jsonb),
            'lapis', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', l.origin_device,
                    'alias', l.alias, 'notes', l.notes, 'enabled', l.enabled,
                    'vendor', l.vendor, 'series', l.series, 'model_name', l.model_name,
                    'version', l.version, 'suffix', l.suffix, 'source', l.source
                ) ORDER BY l.origin_device, l.alias) FROM lapi l
                WHERE l.source <> 'custom'
            ), '[]'::jsonb),
            'bindings', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', ec.origin_device,
                    'platform_base_url', p.base_url, 'model', r.model,
                    'rapi_muid', r.muid, 'token_hash', c.token_hash,
                    'rpm_limit', ec.rpm_limit, 'rph_limit', ec.rph_limit,
                    'rpd_limit', ec.rpd_limit, 'tpm_limit', ec.tpm_limit,
                    'tph_limit', ec.tph_limit, 'tpd_limit', ec.tpd_limit,
                    'enabled', ec.enabled
                ) ORDER BY ec.origin_device, p.base_url, r.model, c.token_hash)
                FROM endpoint_credential ec
                JOIN rapi r       ON r.id = ec.rapi_id
                JOIN platform p   ON p.id = r.platform_id
                JOIN credential c ON c.id = ec.credential_id
                WHERE c.token_hash IS NOT NULL
            ), '[]'::jsonb),
            'lapi_rapi_order', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'origin_device', o.origin_device,
                    'lapi_alias', l.alias, 'rapi_platform_base_url', p.base_url,
                    'rapi_model', r.model, 'rapi_muid', r.muid, 'order_index', o.order_index
                ) ORDER BY o.origin_device, l.alias, o.order_index)
                FROM lapi_rapi_order o
                JOIN lapi l     ON l.id = o.lapi_id
                JOIN rapi r     ON r.id = o.rapi_id
                JOIN platform p ON p.id = r.platform_id
                WHERE l.source <> 'custom'
            ), '[]'::jsonb)
        )
    ) FROM cur
    WHERE p_version IS NULL OR p_version <> cur.version;
$$;

-- get_version 不变（v2 已建），这里不重复。

-- ---------------------------------------------------------------------------
-- 4. 验证（只读，可单独跑）
-- ---------------------------------------------------------------------------
-- SELECT table_name, column_name FROM information_schema.columns
--  WHERE column_name = 'origin_device'
--    AND table_name IN ('platform','credential','rapi','lapi','endpoint_credential','lapi_rapi_order');
-- SELECT indexname FROM pg_indexes WHERE indexname LIKE '%device%';
-- SELECT conname FROM pg_constraint WHERE conname = 'lapi_alias_key';  -- 应为 0 行
-- SELECT (get_bundle(NULL)->>'schema_version')::int AS schema_version;
