// Package bundle 定义"中心 ↔ 代理"之间的定义快照契约。
//
// 一个 Bundle 是某次中心版本对应的全部定义类配置（platforms / platform_keys /
// rapis / lapis / lapi_rapi_order），用业务键引用（platform.name、(platform_name,
// key_index)、(platform_name, alias)、lapi.alias），不携带任何自增 id —— 这样
// 代理把它 upsert 进本地 SQLite 时无需关心本地 id 与中心是否一致。
//
// 权威：定义类=中心权威；健康态/遥测=代理本地，**不进 Bundle**。
// 设计：docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md
package bundle

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SchemaVersion 是 Bundle 契约的版本号；中心 get_bundle 与代理 Parse 双向对齐。
// 契约演进时 +1，代理 Parse 校验认识此版本才继续。
//
// v2（2026-09-26，自然键身份模型，见
// docs/superpowers/specs/2026-09-23-natural-key-identity-design.md §5.1）：
// 业务键全换自然键，并让绑定进契约：
//   - platform      键 = base_url（name 降级为显示名，DB 已无 UNIQUE）
//   - credential    键 = token_hash（不再是 (platform, key_index)）
//   - rapi          键 = (platform.base_url, model)（alias 降级为显示名）
//   - lapi          键 = alias（公开模型名，客户端契约，UNIQUE 保留）
//   - 绑定          取代 rapi.key_ids CSV：(endpoint 自然键, token_hash, 限额, enabled)
//
// v3（2026-12-07，MUID 模型身份）：
//   - rapi        新增 MUID 字段（m- 前缀 + 12 hex，全局唯一）；绑定与路由链
//     引用模型改用 rapi_muid（替代 base_url+model 复合引用）。
//     MUID 由端侧生成（撞号重新生成），中心只透传不生成。
//   - lapi        新增 Source 字段（auto/custom）；custom（手工接口）**不进契约**
//     ——导出/中心合并/落地全部过滤，手工接口仅各端侧本地生效。
//   - 绑定/路由链 endpoint 引用改 rapi_muid；落地撞号（同 MUID 不同自然键）
//     时端侧重新生成来者。
//
// v4（2026-12-15，设备归属隔离 / 全员公钥）：
//   - 每张定义表行新增 OriginDevice（设备代码）。中心不再靠 RLS 写隔离区分
//     管理端/代理端：所有设备都用 publishable key，中心对公钥可写；隔离改由
//     "上传只覆盖 origin_device=本设备 的行" 在应用层保证。
//   - 自然键全部按设备隔离：platform=(origin,base_url)、credential=(origin,
//     token_hash)、rapi=(origin,base_url,model)、lapi=(origin,alias)、
//     绑定=(origin,endpoint,token_hash)、路由链=(origin,lapi,模型引用)。
//     同一 base_url/token/alias 允许不同设备各持一行（多设备各自带钥）。
//   - MUID 仍全局唯一（fork 会 mint 新 MUID，故不冲突）。
//   - 下载=全量（所有设备行）；它设备行只读，本地仅可"禁用"(local_disabled，
//     不进契约)或"复制为本地"(fork 成本设备行)。
//
// 刻意不升版本号的旧契约（v1）已随本地自然键迁移失效：v1 用 name/alias 当业务键，
// 而本地表早已去掉这两个 UNIQUE 约束，v1 的 upsert 会在同名/同别名时静默并行。
const SchemaVersion = 4

// Envelope 是中心 get_bundle RPC 的顶层返回。
// version 与中心 config_meta.version 对应；p_version 相同时中心返回空体/null
// （304 等价短路），Pull 据此跳过 Apply。
type Envelope struct {
	SchemaVersion int    `json:"schema_version"`
	Version       int64  `json:"version"`
	Bundle        Bundle `json:"bundle"`
}

// Bundle 是定义快照本体（envelope.bundle）。
type Bundle struct {
	Platforms     []Platform      `json:"platforms"`
	Credentials   []Credential    `json:"credentials"`
	RAPIs         []RAPI          `json:"rapis"`
	LAPIs         []LAPI          `json:"lapis"`
	LAPIRapiOrder []LAPIRapiOrder `json:"lapi_rapi_order"`
	// Bindings 取代 v1 的 rapi.key_ids CSV（自然键迁移 §3/§6.3）。
	// 空 Bindings = 该端点绑定该平台全部凭据（与旧 key_ids 为空的语义一致）。
	Bindings []CredentialBinding `json:"bindings,omitempty"`
}

// Credential —— 平台密钥定义。**业务键 = TokenHash**（全局唯一，token 内容判据）。
// token 为中心明文；token_hash 是相等性判据（高熵，离线爆破不可行）。
//
// PlatformBaseURL / SortOrder 是**普通属性，不是键的一部分**：token_hash 全局唯一，
// 但凭据仍需声明归属平台（本地 credential.platform_id 是 NOT NULL 外键，且调度器按
// 平台分组轮换），以及平台内的轮换序号。v1 的 key_index 曾兼作 (平台, key_index)
// 复合键的一部分，v2 把它降级为纯属性，复合身份改由 idx_credential_token_hash 承担。
type Credential struct {
	OriginDevice    string     `json:"origin_device"` // v4：归属设备代码（自然键的一部分）
	TokenHash       string     `json:"token_hash"`
	PlatformBaseURL string     `json:"platform_base_url"` // 归属平台（引用 platform.base_url）
	SortOrder       int        `json:"sort_order"`        // 平台内轮换序号
	Token           string     `json:"token"`             // 中心明文
	Label           string     `json:"label"`
	Enabled         bool       `json:"enabled"`
	ExpiresAt       *time.Time `json:"expires_at"` // null = 永不失效
	IsFree          bool       `json:"is_free"`
}

// CredentialBinding —— 端点↔凭据绑定。
// v2：自然键 (endpoint 自然键, token_hash)；取代 v1 的 rapi.key_ids CSV。
// v3：端点引用优先 rapi_muid（非空时），base_url+model 保留作 v2 数据回退。
// 限额语义"跟凭据"（自然键迁移 §6.3）。
type CredentialBinding struct {
	OriginDevice    string `json:"origin_device"` // v4：创建该绑定的设备代码
	PlatformBaseURL string `json:"platform_base_url"`
	Model           string `json:"model"`
	RAPIMUID        string `json:"rapi_muid"`
	TokenHash       string `json:"token_hash"`
	RPMLimit        int    `json:"rpm_limit,omitempty"`
	RPHLimit        int    `json:"rph_limit,omitempty"`
	RPDLimit        int    `json:"rpd_limit,omitempty"`
	TPMLimit        int    `json:"tpm_limit,omitempty"`
	TPHLimit        int    `json:"tph_limit,omitempty"`
	TPDLimit        int    `json:"tpd_limit,omitempty"`
	Enabled         bool   `json:"enabled"`
}

// Platform —— 平台定义。**业务键 = BaseURL**（name 已降级为显示名，本地表无 UNIQUE）。
// token 为中心明文。
type Platform struct {
	OriginDevice     string     `json:"origin_device"` // v4：归属设备代码（自然键的一部分）
	BaseURL          string     `json:"base_url"`      // 业务键（归一化后）
	Name             string     `json:"name"`          // 显示名
	Token            string     `json:"token"`         // 中心明文
	LastTokenFetch   *time.Time `json:"last_token_fetch"`
	Enabled          bool       `json:"enabled"`
	Notes            string     `json:"notes"`
	SupportedFormats string     `json:"supported_formats"` // JSON array as TEXT，继承给子 rapi
	FormatEndpoints  string     `json:"format_endpoints"`  // JSON {format:url} as TEXT
	CustomHeaders    string     `json:"custom_headers"`    // JSON array as TEXT
	LoginAccount     string     `json:"login_account"`
	SortOrder        int        `json:"sort_order"`
}

// RAPI —— 上游模型端点定义。
// **业务键 = (PlatformBaseURL, Model)**；Alias 仅为显示名（本地表已无 UNIQUE 约束）。
// 端点→凭据的绑定不再塞在本结构里（v1 的 key_ids CSV 已废除），
// 改由 Bundle.Bindings 按自然键 (platform_base_url, model, token_hash) 承载。
//
// v3：MUID 是模型全局唯一 ID（端侧生成、中心透传），绑定与路由链对模型的
// 引用改走 rapi_muid——平台换地址/模型改名不再切断引用。MUID 空 = v2 时代
// 数据（中心未回填），消费端按 v2 口径回退到 (base_url, model)。
type RAPI struct {
	OriginDevice     string `json:"origin_device"`     // v4：归属设备代码（自然键的一部分）
	PlatformBaseURL  string `json:"platform_base_url"` // 业务键
	Model            string `json:"model"`             // 业务键
	MUID             string `json:"muid"`              // v3：模型全局唯一 ID
	Alias            string `json:"alias"`             // 显示名
	Enabled          bool   `json:"enabled"`
	BaseCost         int    `json:"base_cost"`
	HighCost         int    `json:"high_cost"`
	RPMLimit         int    `json:"rpm_limit"`
	RPHLimit         int    `json:"rph_limit"`
	RPDLimit         int    `json:"rpd_limit"`
	TPMLimit         int    `json:"tpm_limit"`
	TPHLimit         int    `json:"tph_limit"`
	TPDLimit         int    `json:"tpd_limit"`
	TimePeriodRules  string `json:"time_period_rules"` // JSON array as TEXT
	SupportedFormats string `json:"supported_formats"` // JSON array as TEXT（继承平台）
	CustomHeaders    string `json:"custom_headers"`    // JSON array as TEXT
	Source           string `json:"source"`            // auto_discover | manual
	Vendor           string `json:"vendor"`
	Series           string `json:"series"`
	ModelName        string `json:"model_name"`
	Version          string `json:"version"`
	Suffix           string `json:"suffix"`
	Notes            string `json:"notes"`
	SortOrder        int    `json:"sort_order"`
}

// LAPI —— 客户端模型接口定义（业务键 Alias = 公开模型名，客户端契约，UNIQUE 保留）。
// v3：Source 恒为 "auto"——手工接口（custom）不进契约，导出/合并/落地全过滤，
// 仅各端侧本地生效（需求：自动 LAPI 存中心，手工 LAPI 仅本地）。
type LAPI struct {
	OriginDevice string `json:"origin_device"` // v4：归属设备代码（自然键的一部分）
	Alias        string `json:"alias"`
	Notes        string `json:"notes"`
	Enabled      bool   `json:"enabled"`
	Vendor       string `json:"vendor"`
	Series       string `json:"series"`
	ModelName    string `json:"model_name"`
	Version      string `json:"version"`
	Suffix       string `json:"suffix"`
	Source       string `json:"source"`
}

// LAPIRapiOrder —— 路由链顺序。
// v2 业务键 = (lapi 公开名, 端点自然键 base_url+model)；
// v3 引用模型改用 RAPI.MUID（RAPI.MUID 非空时），端点自然键字段保留作回退
// （中心未回填 MUID 的 v2 时代数据）。
type LAPIRapiOrder struct {
	OriginDevice        string `json:"origin_device"` // v4：创建该链节点的设备代码
	LAPIAlias           string `json:"lapi_alias"`
	RAPIPlatformBaseURL string `json:"rapi_platform_base_url"`
	RAPIModel           string `json:"rapi_model"`
	RAPIMUID            string `json:"rapi_muid"`
	OrderIndex          int    `json:"order_index"`
}

// Parse 把中心返回的 JSON 解析成 Envelope。
// 用 DisallowUnknownFields：契约外字段当场报错，避免类型漂移被静默吞掉。
// SchemaVersion 不认识则拒。
func Parse(data []byte) (*Envelope, error) {
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	var env Envelope
	if err := dec.Decode(&env); err != nil {
		return nil, fmt.Errorf("bundle: parse: %w", err)
	}
	if env.SchemaVersion != SchemaVersion {
		return nil, fmt.Errorf("bundle: schema version mismatch: got %d want %d", env.SchemaVersion, SchemaVersion)
	}
	if err := Validate(&env); err != nil {
		return nil, err
	}
	return &env, nil
}

// Validate 校验 Bundle 的引用完整性（替代中心的静态 FK 在导入侧再兜一遍）。
// 任一失败即整体 abort、保留 last_good（见 design §5.4）。
//
// v2：全部按自然键校验——platform(base_url)、credential(token_hash)、
// rapi(base_url, model)、lapi(alias)，绑定(endpoint 自然键, token_hash)。
// v3：rapi 增加 MUID 唯一性校验（非空 MUID 不重）；绑定与路由链引用模型
// 优先 rapi_muid，MUID 空回退端点自然键；lapi 拒绝 custom（手工接口不进契约）。
func Validate(env *Envelope) error {
	if env == nil {
		return errors.New("bundle: nil envelope")
	}
	b := &env.Bundle

	// v4：自然键按设备隔离。dk 把 (origin, 旧自然键) 压成去重键。
	dk := func(origin, key string) string { return origin + "|" + key }

	// 平台：(origin, base_url) 去重
	platSet := make(map[string]struct{}, len(b.Platforms))
	for _, p := range b.Platforms {
		bu := platformKey(p.BaseURL)
		if bu == "" {
			return fmt.Errorf("bundle: platform %q has empty base_url", p.Name)
		}
		k := dk(p.OriginDevice, bu)
		if _, dup := platSet[k]; dup {
			return fmt.Errorf("bundle: duplicate platform (%s,%s)", p.OriginDevice, bu)
		}
		platSet[k] = struct{}{}
	}

	// 凭据：(origin, token_hash) 去重；归属平台必须同设备存在。
	// credHashSet 跨设备存在性（绑定可引用它设备凭据）。
	credSet := make(map[string]struct{}, len(b.Credentials))
	credHashSet := make(map[string]struct{}, len(b.Credentials))
	for _, c := range b.Credentials {
		h := strings.TrimSpace(c.TokenHash)
		if h == "" {
			return fmt.Errorf("bundle: credential with empty token_hash (label=%q)", c.Label)
		}
		k := dk(c.OriginDevice, h)
		if _, dup := credSet[k]; dup {
			return fmt.Errorf("bundle: duplicate credential (%s,%s)", c.OriginDevice, h)
		}
		credSet[k] = struct{}{}
		credHashSet[h] = struct{}{}
		cp := platformKey(c.PlatformBaseURL)
		if _, ok := platSet[dk(c.OriginDevice, cp)]; !ok {
			return fmt.Errorf("bundle: credential %s references unknown platform base_url %q (device %s)", h, c.PlatformBaseURL, c.OriginDevice)
		}
	}

	// 端点：(origin, base_url, model) 去重；MUID 全局唯一。
	type epKey struct{ origin, baseURL, model string }
	epSet := make(map[epKey]struct{}, len(b.RAPIs))
	muidSet := make(map[string]struct{}, len(b.RAPIs))
	for _, r := range b.RAPIs {
		bu := platformKey(r.PlatformBaseURL)
		if _, ok := platSet[dk(r.OriginDevice, bu)]; !ok {
			return fmt.Errorf("bundle: rapi %q references unknown platform base_url %q (device %s)", r.Alias, r.PlatformBaseURL, r.OriginDevice)
		}
		if strings.TrimSpace(r.Model) == "" {
			return fmt.Errorf("bundle: rapi with empty model under platform %q", bu)
		}
		ek := epKey{r.OriginDevice, bu, r.Model}
		if _, dup := epSet[ek]; dup {
			return fmt.Errorf("bundle: duplicate rapi (%s,%s,%s)", r.OriginDevice, bu, r.Model)
		}
		epSet[ek] = struct{}{}
		if m := strings.TrimSpace(r.MUID); m != "" {
			if _, dup := muidSet[m]; dup {
				return fmt.Errorf("bundle: duplicate rapi muid %q", m)
			}
			muidSet[m] = struct{}{}
		}
	}
	// 跨设备端点存在性（绑定/路由链可引用它设备模型）。
	epGlobal := make(map[string]struct{}, len(epSet))
	for ek := range epSet {
		epGlobal[ek.baseURL+"#"+ek.model] = struct{}{}
	}

	// 绑定：(origin, endpoint, token_hash) 去重；端点/凭据跨设备存在即可。
	type bindKey struct {
		origin string
		ep     string
		hash   string
	}
	bindSeen := make(map[bindKey]struct{}, len(b.Bindings))
	for _, bd := range b.Bindings {
		if m := strings.TrimSpace(bd.RAPIMUID); m != "" {
			if _, ok := muidSet[m]; !ok {
				return fmt.Errorf("bundle: binding references unknown rapi muid %q", m)
			}
		} else {
			if _, ok := epGlobal[platformKey(bd.PlatformBaseURL)+"#"+bd.Model]; !ok {
				return fmt.Errorf("bundle: binding references unknown endpoint (%s,%s)", bd.PlatformBaseURL, bd.Model)
			}
		}
		h := strings.TrimSpace(bd.TokenHash)
		if _, ok := credHashSet[h]; !ok {
			return fmt.Errorf("bundle: binding references unknown token_hash %q", h)
		}
		bk := bindKey{bd.OriginDevice, platformKey(bd.PlatformBaseURL) + "#" + bd.Model, h}
		if _, dup := bindSeen[bk]; dup {
			return fmt.Errorf("bundle: duplicate binding (%s,%s,%s,%s)", bd.OriginDevice, bd.PlatformBaseURL, bd.Model, h)
		}
		bindSeen[bk] = struct{}{}
	}

	// lapi：(origin, alias) 去重；v3 拒绝 custom（手工接口不进契约）
	lSet := make(map[string]struct{}, len(b.LAPIs))
	for _, l := range b.LAPIs {
		if strings.TrimSpace(l.Alias) == "" {
			return errors.New("bundle: lapi with empty alias")
		}
		if l.Source == "custom" {
			return fmt.Errorf("bundle: custom lapi %q must not appear in the bundle (手工接口仅本地)", l.Alias)
		}
		k := dk(l.OriginDevice, l.Alias)
		if _, dup := lSet[k]; dup {
			return fmt.Errorf("bundle: duplicate lapi (%s,%s)", l.OriginDevice, l.Alias)
		}
		lSet[k] = struct{}{}
	}

	// 路由链：(origin, lapi, 模型引用) 去重；lapi 须同设备存在，模型跨设备存在即可。
	type oKey struct {
		origin  string
		lapi    string
		muid    string
		baseURL string
		model   string
	}
	oSeen := make(map[oKey]struct{}, len(b.LAPIRapiOrder))
	for _, o := range b.LAPIRapiOrder {
		if _, ok := lSet[dk(o.OriginDevice, o.LAPIAlias)]; !ok {
			return fmt.Errorf("bundle: lapi_rapi_order references unknown lapi %q (device %s)", o.LAPIAlias, o.OriginDevice)
		}
		if m := strings.TrimSpace(o.RAPIMUID); m != "" {
			if _, ok := muidSet[m]; !ok {
				return fmt.Errorf("bundle: lapi_rapi_order references unknown rapi muid %q", m)
			}
		} else {
			if _, ok := epGlobal[platformKey(o.RAPIPlatformBaseURL)+"#"+o.RAPIModel]; !ok {
				return fmt.Errorf("bundle: lapi_rapi_order references unknown endpoint (%s,%s)", o.RAPIPlatformBaseURL, o.RAPIModel)
			}
		}
		ok := oKey{o.OriginDevice, o.LAPIAlias, strings.TrimSpace(o.RAPIMUID), platformKey(o.RAPIPlatformBaseURL), o.RAPIModel}
		if _, dup := oSeen[ok]; dup {
			return fmt.Errorf("bundle: duplicate lapi_rapi_order (%s,%s,%s,%s)", o.OriginDevice, o.LAPIAlias, o.RAPIPlatformBaseURL, o.RAPIModel)
		}
		oSeen[ok] = struct{}{}
	}

	return nil
}

// platformKey 是平台的业务键。
//
// 刻意**不做归一化**：本地唯一索引建在 platform(base_url) 的**原始列**上
// （migrate_natural_keys.go：CREATE UNIQUE INDEX idx_platform_base_url
// ON platform(base_url) WHERE base_url <> ”），即库把 "https://a" 与
// "https://a/" 视为两个不同的平台。自然键设计 §6.4 原本要求"base_url 归一化后
// 建 UNIQUE"，但归一化从未在写入路径落地。
//
// 契约必须镜像库的实际唯一性语义：若这里做归一化，合并/校验会把库里本就是
// 两行的平台并成一行或判成重复——正是自然键迁移要消除的那类静默丢数据。
// 归一化若要启用，须先在 db 写入路径统一落库，再谈契约。
func platformKey(baseURL string) string { return baseURL }

// canonicalNodeKey 把端点压成 "normalize(base_url)#model"，**仅用于链签名比较**
// （设计 §4：改名不产生假差异，跨实例可直接比较）。
//
// 它不是业务键，不可用于任何合并/落库判定——落库一律用原始 base_url +
// platformKey 语义，否则会与 idx_platform_base_url 打架。
func canonicalNodeKey(baseURL, model string) string {
	s := strings.TrimSpace(baseURL)
	s = strings.TrimRight(s, "/")
	if i := strings.Index(s, "://"); i >= 0 {
		scheme, rest := s[:i], s[i+3:]
		if j := strings.IndexAny(rest, "/?#"); j >= 0 {
			s = strings.ToLower(scheme) + "://" + strings.ToLower(rest[:j]) + rest[j:]
		} else {
			s = strings.ToLower(scheme) + "://" + strings.ToLower(rest)
		}
	}
	return s + "#" + model
}
