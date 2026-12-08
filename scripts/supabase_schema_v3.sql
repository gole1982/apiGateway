-- =============================================================================
-- apiGateway 中心 schema v3 升级脚本（在 v2 之上增量执行，幂等可重跑）
--
-- 变更（与 internal/bundle/bundle.go SchemaVersion=3 对齐）：
--   1. rapi.muid            模型全局唯一 ID（m- + 12 hex），部分唯一索引。
--                           由端侧生成、中心只透传；空串 = 未回填（v2 数据）。
--   2. lapi.source          auto | custom。中心只应有 auto——手工接口仅各端侧
--                           本地生效，不进 bundle、不推中心、不参与合并。
--   3. lapi_rapi_order.rapi_muid  路由链的模型引用键（bundle 传输用）。
--   4. get_bundle           schema_version=3；rapis 带 muid；lapis 带 source
--                           且过滤 custom；lapi_rapi_order 带 rapi_muid。
--
-- 执行方式（Supabase SQL editor 或 psql）：
--   psql "$DATABASE_URL" -f scripts/supabase_schema_v3.sql
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. rapi.muid
-- ---------------------------------------------------------------------------
ALTER TABLE rapi ADD COLUMN IF NOT EXISTS muid TEXT NOT NULL DEFAULT '';

-- 部分唯一索引：空串不参与（未回填的 v2 行可以共存），非空必须全局唯一。
CREATE UNIQUE INDEX IF NOT EXISTS idx_rapi_muid ON rapi(muid) WHERE muid <> '';

-- ---------------------------------------------------------------------------
-- 2. lapi.source
--    中心 lapi 只会是 auto（custom 在导出/推送侧已过滤）。存量行按四段身份
--    推断回填：任一段非空 = auto，全空 = custom（理论上中心不该有，防御）。
-- ---------------------------------------------------------------------------
ALTER TABLE lapi ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT '';

UPDATE lapi SET source = 'auto'
 WHERE source = ''
   AND (COALESCE(vendor,'') <> '' OR COALESCE(series,'') <> ''
        OR COALESCE(model_name,'') <> '' OR COALESCE(version,'') <> ''
        OR COALESCE(suffix,'') <> '');

UPDATE lapi SET source = 'custom' WHERE source = '';

-- 中心不该有手工接口：存在即清掉（它们的链也一并删，FK CASCADE）。
-- 若你确认中心从未混入 custom，这段是无害空转。
DELETE FROM lapi WHERE source = 'custom';

-- ---------------------------------------------------------------------------
-- 3. lapi_rapi_order.rapi_muid
-- ---------------------------------------------------------------------------
ALTER TABLE lapi_rapi_order ADD COLUMN IF NOT EXISTS rapi_muid TEXT NOT NULL DEFAULT '';

-- 回填：按 rapi_id 关联取 muid。
UPDATE lapi_rapi_order o
   SET rapi_muid = r.muid
  FROM rapi r
 WHERE r.id = o.rapi_id
   AND o.rapi_muid = ''
   AND r.muid <> '';

CREATE INDEX IF NOT EXISTS idx_lapi_rapi_muid ON lapi_rapi_order(rapi_muid);

-- ---------------------------------------------------------------------------
-- 4. get_bundle v3
--    字段名与 internal/bundle/bundle.go 的 json tag 逐字一致（Parse 开了
--    DisallowUnknownFields）。schema_version=3；rapis 带 muid；lapis 带
--    source 且只发 auto；lapi_rapi_order 带 rapi_muid。
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION get_bundle(p_version BIGINT DEFAULT NULL) RETURNS JSONB
LANGUAGE sql STABLE AS $$
    WITH cur AS (SELECT version FROM config_meta WHERE id = 1)
    SELECT jsonb_build_object(
        'schema_version', 3,
        'version', cur.version,
        'bundle', jsonb_build_object(
            'platforms', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'base_url', p.base_url, 'name', p.name, 'token', p.token,
                    'last_token_fetch', p.last_token_fetch, 'enabled', p.enabled,
                    'notes', p.notes, 'supported_formats', p.supported_formats,
                    'format_endpoints', p.format_endpoints, 'custom_headers', p.custom_headers,
                    'login_account', p.login_account, 'sort_order', p.sort_order
                ) ORDER BY p.sort_order, p.name) FROM platform p
            ), '[]'::jsonb),
            'credentials', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'token_hash', c.token_hash, 'platform_base_url', p.base_url,
                    'sort_order', c.sort_order, 'token', c.token, 'label', c.label,
                    'enabled', c.enabled, 'expires_at', c.expires_at, 'is_free', c.is_free
                ) ORDER BY p.base_url, c.sort_order)
                FROM credential c JOIN platform p ON p.id = c.platform_id
            ), '[]'::jsonb),
            'rapis', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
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
                ) ORDER BY p.base_url, r.sort_order, r.alias)
                FROM rapi r JOIN platform p ON p.id = r.platform_id
            ), '[]'::jsonb),
            'lapis', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'alias', l.alias, 'notes', l.notes, 'enabled', l.enabled,
                    'vendor', l.vendor, 'series', l.series, 'model_name', l.model_name,
                    'version', l.version, 'suffix', l.suffix, 'source', l.source
                ) ORDER BY l.alias) FROM lapi l
                WHERE l.source <> 'custom'
            ), '[]'::jsonb),
            'bindings', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'platform_base_url', p.base_url, 'model', r.model,
                    'rapi_muid', r.muid, 'token_hash', c.token_hash,
                    'rpm_limit', ec.rpm_limit, 'rph_limit', ec.rph_limit,
                    'rpd_limit', ec.rpd_limit, 'tpm_limit', ec.tpm_limit,
                    'tph_limit', ec.tph_limit, 'tpd_limit', ec.tpd_limit,
                    'enabled', ec.enabled
                ) ORDER BY p.base_url, r.model, c.token_hash)
                FROM endpoint_credential ec
                JOIN rapi r       ON r.id = ec.rapi_id
                JOIN platform p   ON p.id = r.platform_id
                JOIN credential c ON c.id = ec.credential_id
                WHERE c.token_hash IS NOT NULL
            ), '[]'::jsonb),
            'lapi_rapi_order', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'lapi_alias', l.alias, 'rapi_platform_base_url', p.base_url,
                    'rapi_model', r.model, 'rapi_muid', r.muid, 'order_index', o.order_index
                ) ORDER BY l.alias, o.order_index)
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
-- 5. 触发器：lapi.source / rapi.muid 变更同样要 bump 中心版本号
--    （v2 已有 platform/credential/rapi/lapi/lapi_rapi_order/endpoint_credential
--     的 bump 触发器；muid 是 rapi 表内列变更，rapi 触发器已覆盖，无需新增）。
-- ---------------------------------------------------------------------------

-- ---------------------------------------------------------------------------
-- 6. 验证（只读，可单独跑）
-- ---------------------------------------------------------------------------
-- SELECT column_name FROM information_schema.columns
--  WHERE table_name = 'rapi' AND column_name = 'muid';
-- SELECT column_name FROM information_schema.columns
--  WHERE table_name = 'lapi' AND column_name = 'source';
-- SELECT column_name FROM information_schema.columns
--  WHERE table_name = 'lapi_rapi_order' AND column_name = 'rapi_muid';
-- SELECT indexname FROM pg_indexes WHERE indexname = 'idx_rapi_muid';
-- SELECT (get_bundle(NULL)->>'schema_version')::int AS schema_version;
-- SELECT count(*) AS custom_leak FROM lapi WHERE source = 'custom';  -- 应为 0