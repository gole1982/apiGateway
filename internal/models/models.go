package models

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strings"
	"time"

	"gateway/internal/apiformat"
)

// NormalizeBaseURL 归一化 base_url（平台/端点的自然键组成部分）：
// scheme+host 小写、去默认端口（https:443 / http:80）、去路径尾部斜杠、丢弃
// query/fragment。路径大小写保留。解析失败时退化为 trim + 去尾斜杠（不丢信息）。
func NormalizeBaseURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return strings.TrimRight(s, "/")
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	if port := u.Port(); port != "" &&
		!((scheme == "https" && port == "443") || (scheme == "http" && port == "80")) {
		host += ":" + port
	}
	return scheme + "://" + host + strings.TrimRight(u.Path, "/")
}

// TokenHash 是凭据的自然键：sha256(明文 token) 取前 16 个 hex 字符。
// 空 token（动态令牌占位凭据）无自然键，返回空串 —— 落库为 NULL，
// 不参与唯一性约束（SQLite/Postgres 的唯一索引都允许多个 NULL）。
func TokenHash(token string) string {
	if token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])[:16]
}

// NewMUID 生成模型全局唯一 ID：m- 前缀 + 12 位 hex（48 bit 熵）。
// v3 契约里它是 rapi 的业务键：本地唯一索引 idx_rapi_muid 保证唯一，
// bundle 落地撞号（同 MUID 不同自然键）时调用方重新生成来者；
// 生成后永不随改名/换平台变化。
func NewMUID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand 失败极罕见（系统熵源故障）；退化到时间混合，
		// 避免确定性 ID 在无熵环境里成规律。
		var ts [6]byte
		binary.LittleEndian.PutUint64(ts[:], uint64(time.Now().UnixNano()))
		copy(b[:], ts[:6])
	}
	return "m-" + hex.EncodeToString(b[:])
}

// IsAutoDiscovered 报告该端点是否由发现向导自动录入（source=auto_discover）。
//
// **只有它允许被自动失效/恢复**。其余来源（manual、空串、将来新增的其它来源）
// 一律按"用户手工维护"对待：既不进上游目录判定，也不会被运行时判成不可用。
//
// 为什么用白名单而不是 `== "manual"`：source 的既有契约是"默认 manual"
// （见 /api/platforms/discover 的 Source 说明与 db.CreateRAPI 的归一化），
// 历史数据里确实存在 source 为空串的行（中心同步写入时未归一化）。按黑名单写，
// 这些行会被当成自动发现，进而被目录判定摘掉 —— 违背"手工模型永不自动摘除"。
func IsAutoDiscovered(source string) bool {
	return strings.TrimSpace(source) == "auto_discover"
}

// Credential 是全局唯一的 API 凭据（自然键 TokenHash）。
// PlatformID 是"归属平台"（管理分组/默认绑定范围，非身份）；label 为显示标签。
// 跨平台同 token 只存一行；运行时的 key 池即本表行的投影（id 语义不变）。
type Credential struct {
	ID         int64  `json:"id"`
	PlatformID int64  `json:"platform_id"` // 归属平台（home），非身份
	TokenHash  string `json:"token_hash"`  // 自然键；空 token → ""
	Token      string `json:"token"`
	Label      string `json:"label,omitempty"`
	Enabled    bool   `json:"enabled"`
	// FailureType/FailureReason/FailedAt：代理本地健康态，不进中心、不进 bundle。
	FailureType   int        `json:"failure_type"`
	FailureReason string     `json:"failure_reason,omitempty"`
	FailedAt      *time.Time `json:"failed_at,omitempty"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
	IsFree        bool       `json:"is_free"`
	SortOrder     int        `json:"sort_order"` // 归属平台内展示序
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

// EndpointCredential 是端点↔凭据绑定（调度单元 (凭据, 端点, 模型) 的物化）。
// 自然键 (RAPIID, CredentialID)。Enabled=false 表示该凭据不服务此端点
// （旧 key_ids 白名单语义的显式化）。限额字段为绑定层限额（Phase 2 启用，
// 0=不限；Phase 1 调度只看 rapi 端点层限额）。
type EndpointCredential struct {
	ID           int64 `json:"id"`
	RAPIID       int64 `json:"rapi_id"`
	CredentialID int64 `json:"credential_id"`
	RPMLimit     int   `json:"rpm_limit"`
	RPHLimit     int   `json:"rph_limit"`
	RPDLimit     int   `json:"rpd_limit"`
	TPMLimit     int   `json:"tpm_limit"`
	TPHLimit     int   `json:"tph_limit"`
	TPDLimit     int   `json:"tpd_limit"`
	Enabled      bool  `json:"enabled"`
}

// PlatformKey represents one API key (token) belonging to a Platform.
// A platform may have multiple keys for load-spreading / failover.
type PlatformKey struct {
	ID         int64 `json:"id"`
	PlatformID int64 `json:"platform_id"`
	// OriginDevice 是 v4 设备归属：''=本设备（含历史行），其它=它设备镜像行。
	OriginDevice string `json:"origin_device,omitempty"`
	// LocalDisabled 是本地屏蔽标记（仅对它设备行有意义）：不上传、不进契约，
	// 运行时按 enabled && !local_disabled 判定可用。
	LocalDisabled bool      `json:"local_disabled,omitempty"`
	KeyIndex      int       `json:"key_index"` // 0-based ordering within the platform
	Token         string    `json:"token"`
	Label         string    `json:"label,omitempty"`
	Enabled       bool      `json:"enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
	// FailureType classifies the last observed failure: 0=none, 1=temporary(429/5xx), 2=permanent(401/402/403).
	// Set by the gateway on upstream errors; cleared on success or manual probe reset.
	FailureType   int        `json:"failure_type"`
	FailureReason string     `json:"failure_reason,omitempty"`
	FailedAt      *time.Time `json:"failed_at,omitempty"`
	// ExpiresAt is the key's validity deadline. nil/zero means never expires.
	// When now > ExpiresAt the key is treated as disabled: the startup sweep
	// sets enabled=0, and PickAvailableKey also skips it at runtime as a guard.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// IsFree marks a key as free-tier. Within one platform, PickAvailableKey
	// prefers free keys first; among keys of the same free/paid tier it prefers
	// the one whose ExpiresAt is nearest (so quota is consumed before it lapses).
	IsFree bool `json:"is_free"`
}

// Platform represents an upstream API provider (e.g., OpenAI, Azure, DeepSeek).
// It holds connection-level info: base URL and auth token(s).
type Platform struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	BaseURL string `json:"base_url"`
	// OriginDevice / LocalDisabled 见 PlatformKey 同名字段（v4 设备归属）。
	OriginDevice  string `json:"origin_device,omitempty"`
	LocalDisabled bool   `json:"local_disabled,omitempty"`
	Token         string `json:"token"`
	Notes         string `json:"notes"`
	// CustomHeaders stores platform-level HTTP headers sent with every upstream request
	// for all RAPIs under this platform. Same JSON format as RAPI.CustomHeaders.
	CustomHeaders string `json:"custom_headers,omitempty"`
	// SupportedFormats is the platform-level authoritative list of API formats
	// supported by this platform's endpoint (e.g. ["openai","anthropic"]).
	// RAPIs under this platform inherit this value as a cache; the model UI no
	// longer shows per-model formats.
	SupportedFormats string `json:"supported_formats,omitempty"`
	// FormatEndpoints is a JSON object {"format":"url",...} mapping each
	// supported format to the exact upstream URL that detection proved works
	// (e.g. {"openai":"https://api.example.com/v1/chat/completions",
	//        "anthropic":"https://api.example.com/v1/messages"}).
	// The gateway prefers these URLs over BuildURL() so that aggregators with
	// non-standard paths still get correct forwarding. Empty when no detection
	// has been run; the gateway falls back to BuildURL() in that case.
	FormatEndpoints string `json:"format_endpoints,omitempty"`
	// LoginAccount is the account used to log into the provider console.
	// Returned to the UI on read (non-secret).
	LoginAccount   string    `json:"login_account,omitempty"`
	LastTokenFetch time.Time `json:"last_token_fetch"`
	Enabled        bool      `json:"enabled"`
	Available      bool      `json:"available"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// RAPI is a specific model endpoint under a Platform.
// Cost is a property of RAPI (independent of which LAPI references it).
type RAPI struct {
	ID                int64  `json:"id"`
	Alias             string `json:"alias"`
	Model             string `json:"model"`
	OriginDevice      string `json:"origin_device,omitempty"`
	LocalDisabled     bool   `json:"local_disabled,omitempty"`
	Notes             string `json:"notes"`
	Vendor            string `json:"vendor"`     // 厂商 (e.g. "openai", "z.ai")
	Series            string `json:"series"`     // 系列 (e.g. "glm", "claude")
	ModelName         string `json:"model_name"` // 名 (legacy, values migrated into Suffix)
	Version           string `json:"version"`    // 版本 (e.g. "5.2", "4.7")
	Suffix            string `json:"suffix"`     // 后缀 (e.g. "luna xhigh", "sonnet")
	PlatformID        int64  `json:"platform_id"`
	Enabled           bool   `json:"enabled"`
	Available         bool   `json:"available"`
	UnavailableReason string `json:"unavailable_reason,omitempty"`
	BaseCost          int    `json:"base_cost"`
	HighCost          int    `json:"high_cost"`
	RPMLimit          int    `json:"rpm_limit"`
	RPHLimit          int    `json:"rph_limit"`
	RPDLimit          int    `json:"rpd_limit"`
	TPMLimit          int    `json:"tpm_limit"`
	TPHLimit          int    `json:"tph_limit"`
	TPDLimit          int    `json:"tpd_limit"`
	SupportedFormats  string `json:"supported_formats"`           // JSON: ["openai","anthropic","gemini"]
	TimePeriodRules   string `json:"time_period_rules,omitempty"` // JSON: [{"start":"HH:MM","end":"HH:MM","cost":N}]
	// Source records how this RAPI was created: "auto_discover" (added via the
	// platform's fetch-models sync) or "manual" (hand-added). Auto-discovered
	// models may be removed by re-sync when the platform no longer lists them;
	// manual models are never auto-removed.
	Source string `json:"source"`
	// CustomHeaders stores user-defined HTTP headers sent with every upstream request.
	// Stored as JSON: [{"key":"X-My-Header","value":"fixed"},{"key":"X-Ts","value":"{{timestamp}}"}]
	// Supported variable placeholders in value: {{timestamp}} (Unix seconds), {{uuid}} (random UUID).
	CustomHeaders string `json:"custom_headers,omitempty"`
	// KeyIDs is a comma-separated whitelist of platform_keys IDs this RAPI is
	// allowed to use. Empty means "all platform keys" (the default). This is the
	// model→key capability mapping: only these keys are eligible to serve the
	// model, so key-pool health (KeysHardDead / PickAvailableKey) is judged per
	// RAPI instead of per platform.
	KeyIDs string `json:"key_ids,omitempty"`
	// MUID 是模型全局唯一 ID（m- 前缀 + 12 hex）：v3 契约的业务键，
	// 生成后永不随改名/换平台变化。本地唯一索引 idx_rapi_muid 保证唯一。
	MUID      string    `json:"muid"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`

	// Denormalized fields populated on read (not stored in rapi table)
	Platform *Platform `json:"platform,omitempty"`
}

// KeyModelBlock records that a specific key is not permitted to serve a
// specific model (platform-side key→model permission). The pair is skipped at
// pick time; a key blocked for one model keeps serving all others. Blocks
// expire after CapabilityBlockSec so a re-granted permission is picked up
// automatically on the next expiry window.
type KeyModelBlock struct {
	KeyID     int64     `json:"key_id"`
	RAPIID    int64     `json:"rapi_id"`
	Reason    string    `json:"reason"`
	ExpiresAt time.Time `json:"expires_at"`
	CreatedAt time.Time `json:"created_at"`
}

// RAPIWithPlatform is RAPI with platform fields embedded for convenience.
type RAPIWithPlatform struct {
	// RAPI fields
	ID                int64  `json:"id"`
	Alias             string `json:"alias"`
	Model             string `json:"model"`
	OriginDevice      string `json:"origin_device,omitempty"`
	LocalDisabled     bool   `json:"local_disabled,omitempty"`
	Notes             string `json:"notes"`
	Vendor            string `json:"vendor"`
	Series            string `json:"series"`
	ModelName         string `json:"model_name"`
	Version           string `json:"version"`
	Suffix            string `json:"suffix"`
	PlatformID        int64  `json:"platform_id"`
	Enabled           bool   `json:"enabled"`
	Available         bool   `json:"available"`
	UnavailableReason string `json:"unavailable_reason,omitempty"`
	BaseCost          int    `json:"base_cost"`
	HighCost          int    `json:"high_cost"`
	RPMLimit          int    `json:"rpm_limit"`
	RPHLimit          int    `json:"rph_limit"`
	RPDLimit          int    `json:"rpd_limit"`
	TPMLimit          int    `json:"tpm_limit"`
	TPHLimit          int    `json:"tph_limit"`
	TPDLimit          int    `json:"tpd_limit"`
	SupportedFormats  string `json:"supported_formats"`
	TimePeriodRules   string `json:"time_period_rules,omitempty"`
	CustomHeaders     string `json:"custom_headers,omitempty"`
	KeyIDs            string `json:"key_ids,omitempty"`
	MUID              string `json:"muid"` // 模型全局唯一 ID（v3 契约业务键）
	Source            string `json:"source"`
	OrderIndex        int    `json:"order_index"` // from lapi_rapi_order, for sort tie-breaking

	// Platform fields (denormalized)
	PlatformName             string    `json:"platform_name"`
	PlatformCustomHeaders    string    `json:"platform_custom_headers,omitempty"`
	PlatformSupportedFormats string    `json:"platform_supported_formats,omitempty"`
	PlatformFormatEndpoints  string    `json:"platform_format_endpoints,omitempty"`
	BaseURL                  string    `json:"base_url"`
	Token                    string    `json:"token"`
	LastTokenFetch           time.Time `json:"last_token_fetch"`
	CreatedAt                time.Time `json:"created_at"`
	UpdatedAt                time.Time `json:"updated_at"`

	// Keys holds the ordered PlatformKeys for this RAPI's platform (populated on demand).
	Keys []PlatformKey `json:"keys,omitempty"`
}

// SupportsAPIFormat checks if this RAPI supports the given API format.
// Prefers the platform-level authority (PlatformSupportedFormats) so that
// minimum-conversion routing stays correct even if the per-RAPI cache
// (SupportedFormats) is stale; falls back to the RAPI-level cache when the
// platform-level field is empty (e.g. legacy rows / not joined in).
// Uses apiformat.ParseFormats for correct JSON-array parsing (Bug 8.8 fix).
func (r *RAPIWithPlatform) SupportsAPIFormat(format string) bool {
	if r.PlatformSupportedFormats != "" && r.PlatformSupportedFormats != "[]" {
		formats := apiformat.ParseFormats(r.PlatformSupportedFormats)
		// Platform authority is non-empty and does NOT contain this format:
		// trust it as authoritative (do not fall back to a stale RAPI cache).
		return apiformat.SupportsFormat(formats, apiformat.APIFormat(format))
	}
	formats := apiformat.ParseFormats(r.SupportedFormats)
	return apiformat.SupportsFormat(formats, apiformat.APIFormat(format))
}

type LAPI struct {
	ID            int64  `json:"id"`
	Alias         string `json:"alias"`
	Notes         string `json:"notes"`
	OriginDevice  string `json:"origin_device,omitempty"`
	LocalDisabled bool   `json:"local_disabled,omitempty"`
	Vendor        string `json:"vendor"`     // 厂商
	Series        string `json:"series"`     // 系列
	ModelName     string `json:"model_name"` // 名 (legacy, values migrated into Suffix)
	Version       string `json:"version"`    // 版本
	Suffix        string `json:"suffix"`     // 后缀
	Enabled       bool   `json:"enabled"`
	// Source 区分接口的来历："auto" = 模型补全身份后自动生成/加入的接口
	//（面板只允许调整调用节点顺序）；"custom" = 用户手工创建的自定义接口
	//（可增删改调用链）。空串 = 历史行，读取时按四段身份回填
	//（四段至少一段非空 → auto，否则 custom）。
	Source    string    `json:"source"`
	CreatedAt time.Time `json:"created_at"`
}

// IdentityComplete 报告模型命名身份是否足以定义它：系列（series）与版本
// （version）两段齐全即可，厂商（vendor）与后缀（suffix）可空。两段齐全的
// 模型在面板上不再是「未定义」，并会挂入（或新建）按身份生成的接口。
func IdentityComplete(vendor, series, version, suffix string) bool {
	return strings.TrimSpace(series) != "" && strings.TrimSpace(version) != ""
}

// LAPIChainNode 是自定义接口（source=custom）的一个调用节点：平台、Key 或
// 自生成接口（引用另一个 LAPI 的 alias）。模型节点仍以 rapi 行承载
// （lapi_rapi_order），这里只存非模型节点。NodeKind: platform | key | lapi。
type LAPIChainNode struct {
	ID           int64  `json:"id"`
	LAPIID       int64  `json:"lapi_id"`
	NodeKind     string `json:"node_kind"` // platform | key | lapi
	PlatformID   int64  `json:"platform_id"`
	CredentialID int64  `json:"credential_id"`
	LAPIAlias    string `json:"lapi_alias"`
	OrderIndex   int    `json:"order_index"`
}

// ComputeModelName builds the unified display name from the four naming
// components: "{vendor}/" + non-empty [series, version, suffix] joined with "-".
// Empty components are skipped entirely (no stray separators). When all four
// components are empty the remark (notes) is used as the name; when the remark
// is empty too, fallback (usually the upstream model string) is returned.
func ComputeModelName(vendor, series, version, suffix, notes, fallback string) string {
	parts := make([]string, 0, 3)
	for _, p := range []string{series, version, suffix} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	name := ""
	if vendor != "" {
		name = vendor + "/"
	}
	name += joinDash(parts)
	if name != "" {
		return name
	}
	if notes != "" {
		return notes
	}
	return fallback
}

// SplitModelName is the inverse of ComputeModelName: it derives the four
// naming components from an upstream model string using "/" and "-" as the
// separators.
//
// Rules:
//   - vendor is the part before the first "/" (aggregators sometimes nest a
//     second path segment; only the first one is the vendor).
//   - the remaining body is split on "-"; the first segment is always series,
//     and the first later segment that looks like a version (starts with a
//     digit, optionally behind a "v") becomes version, everything after it is
//     suffix.
//   - when no segment looks like a version the whole body stays series. Being
//     conservative beats splitting "qwen3.5-max" into a bogus version.
//
// Examples:
//
//	deepseek-ai/DeepSeek-V4.1-Flash-1017 -> deepseek-ai | DeepSeek | V4.1 | Flash-1017
//	claude-sonnet-4.6                    -> ""          | claude-sonnet | 4.6 | ""
//	gpt-5.2-mini                         -> ""          | gpt    | 5.2  | mini
//	o4-high                              -> ""          | o4-high | ""  | ""
func SplitModelName(name string) (vendor, series, version, suffix string) {
	raw := strings.TrimSpace(name)
	if raw == "" {
		return "", "", "", ""
	}
	body := raw
	if i := strings.Index(raw, "/"); i > 0 && i < len(raw)-1 {
		vendor = strings.TrimSpace(raw[:i])
		body = strings.TrimSpace(raw[i+1:])
	} else if i == 0 {
		// 形如 "/gpt-5"：没有厂商段，整串当 body。
		body = strings.TrimSpace(raw[1:])
	}
	if body == "" {
		return vendor, "", "", ""
	}

	parts := strings.Split(body, "-")
	vi := -1
	for i := 1; i < len(parts); i++ {
		if looksLikeVersion(parts[i]) {
			vi = i
			break
		}
	}
	if vi < 0 {
		return vendor, body, "", ""
	}
	series = strings.Join(parts[:vi], "-")
	version = parts[vi]
	if vi+1 < len(parts) {
		suffix = strings.Join(parts[vi+1:], "-")
	}
	return vendor, series, version, suffix
}

// looksLikeVersion reports whether s reads as a version token: an optional
// "v"/"V" prefix followed by a digit ("4.1", "v4.1", "5", "20240601").
func looksLikeVersion(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	if s[0] == 'v' || s[0] == 'V' {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	return s[0] >= '0' && s[0] <= '9'
}

func joinDash(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += "-"
		}
		out += p
	}
	return out
}

type ProxyRequest struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
	Stream   bool      `json:"stream"`
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// contentPart is a single element of an OpenAI multi-modal content array.
type contentPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// UnmarshalJSON allows Message.content to be either a plain string or a
// multi-modal content array (e.g. vision messages).  Array parts are
// collapsed: only "text" parts contribute their text, joined with "\n".
func (m *Message) UnmarshalJSON(data []byte) error {
	// Use an alias to avoid infinite recursion.
	type messageAlias Message
	aux := struct {
		messageAlias
		Content json.RawMessage `json:"content"`
	}{}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	m.Role = aux.messageAlias.Role

	if len(aux.Content) == 0 {
		return nil
	}

	// Try plain string first.
	var s string
	if err := json.Unmarshal(aux.Content, &s); err == nil {
		m.Content = s
		return nil
	}

	// Try array of content parts.
	var parts []contentPart
	if err := json.Unmarshal(aux.Content, &parts); err != nil {
		return err
	}
	text := ""
	for _, p := range parts {
		if p.Type == "text" {
			if text != "" {
				text += "\n"
			}
			text += p.Text
		}
	}
	m.Content = text
	return nil
}
