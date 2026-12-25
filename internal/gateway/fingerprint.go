package gateway

import (
	"crypto/sha256"
	"strings"
	"sync"
	"time"

	"gateway/internal/db"
)

// ============ 多 Key 轮转指纹混淆 ============
//
// 同一个平台下有多把 Key 轮转时，上游很容易把「同一来源、同一客户端」的
// 多把 Key 关联起来（UA / 客户端提示 / 语言偏好完全一致）。开启混淆后，
// 每把 Key 按自身身份稳定派生一套浏览器指纹头：
//
//   - 同一把 Key 每次请求指纹完全一致（不会因为随机化导致上游看到
//     「一把 Key 一会儿 Chrome 一会儿 Firefox」这种更可疑的行为）；
//   - 不同 Key 的指纹互不相同（UA、sec-ch-ua、语言、平台至少有一项不同）。
//
// 指纹只覆盖浏览器特征头，绝不触碰鉴权头（Authorization / x-api-key /
// x-goog-api-key）与 Content-Type；运营者显式配置的自定义头在指纹之后
// 应用，因此自定义头始终优先。

// obfuscateSettingPrefix 是 settings 表中按平台记录开关的键前缀。
// 键里用归一化后的 base_url（平台身份），不用 id —— 管理模式下面板 id
// 与本地镜像 id 是两套空间，base_url 才是跨模式一致的业务键。
const obfuscateSettingPrefix = "platform_obfuscate:"

// ObfuscateSettingKey 返回某平台混淆开关在 settings 表中的键。
func ObfuscateSettingKey(baseURL string) string {
	return obfuscateSettingPrefix + strings.TrimSpace(baseURL)
}

// ObfuscateEnabled 读该平台是否开启指纹混淆（面板与网关共用同一判定）。
// 读失败按关闭处理：混淆是可选增强，不能因为它让正常转发失败。
func ObfuscateEnabled(d *db.DB, baseURL string) bool { return obfuscationEnabled(d, baseURL) }

// obfuscationEnabled 读该平台是否开启指纹混淆。读失败按关闭处理：
// 混淆是可选增强，不能因为它让正常转发失败。
//
// 每个上游请求都要问一次这个问题，直接打 SQLite 会给热路径加一次查询，
// 所以按 base_url 缓存 10 秒：开关切换最多 10 秒生效，换来转发路径零 DB 开销。
func obfuscationEnabled(d *db.DB, baseURL string) bool {
	if d == nil || strings.TrimSpace(baseURL) == "" {
		return false
	}
	key := strings.TrimSpace(baseURL)
	now := time.Now()
	obfCacheMu.RLock()
	if e, ok := obfCache[key]; ok && now.Before(e.expires) {
		obfCacheMu.RUnlock()
		return e.enabled
	}
	obfCacheMu.RUnlock()

	enabled := false
	if v, err := d.GetSetting(ObfuscateSettingKey(key)); err == nil {
		enabled = v == "1" || strings.EqualFold(v, "true")
	}
	obfCacheMu.Lock()
	obfCache[key] = obfCacheEntry{enabled: enabled, expires: now.Add(obfCacheTTL)}
	obfCacheMu.Unlock()
	return enabled
}

// InvalidateObfuscateCache 清掉某平台的开关缓存：面板刚改完开关时调用，
// 让下一次转发立刻用上新值，而不是等缓存自然过期。
func InvalidateObfuscateCache(baseURL string) {
	obfCacheMu.Lock()
	delete(obfCache, strings.TrimSpace(baseURL))
	obfCacheMu.Unlock()
}

const obfCacheTTL = 10 * time.Second

type obfCacheEntry struct {
	enabled bool
	expires time.Time
}

var (
	obfCacheMu sync.RWMutex
	obfCache   = map[string]obfCacheEntry{}
)

// browserProfile 是一套完整的浏览器指纹素材。
type browserProfile struct {
	userAgent    string
	secChUA      string // Chromium 客户端提示；Firefox 无此项，留空
	platform     string // sec-ch-ua-platform，如 "Windows" / "macOS"
	acceptLang   string
	accept       string
	secFetchSite string
}

// 指纹素材按维度拆开、由种子独立取：浏览器家族 × 版本 × 平台 × 语言偏好
// × sec-fetch-site，组合空间远大于固定的几套池子，不同 Key 撞同一套的概率
// 极低，同时同一 Key 的取值完全确定（同一份种子 → 同一套指纹）。

type osTarget struct {
	label     string // sec-ch-ua-platform 的值；Firefox 不用
	uaToken   string // UA 里的平台片段
	secChUAOS string
}

var osTargets = []osTarget{
	{label: "Windows", uaToken: "Windows NT 10.0; Win64; x64", secChUAOS: "Windows"},
	{label: "macOS", uaToken: "Macintosh; Intel Mac OS X 10_15_7", secChUAOS: "macOS"},
	{label: "Linux", uaToken: "X11; Linux x86_64", secChUAOS: "Linux"},
}

var chromeVersions = []string{"128", "129", "130", "131", "132"}
var firefoxVersions = []string{"131", "132", "133", "134"}
var edgeVersions = []string{"129", "130", "131"}
var operaVersions = []string{"113", "114", "115"}

var acceptLangs = []string{
	"zh-CN,zh;q=0.9,en;q=0.8",
	"zh-CN,zh;q=0.9",
	"en-US,en;q=0.9",
	"en-US,en;q=0.9,zh-CN;q=0.8",
	"zh-CN,zh;q=0.8,zh-TW;q=0.7,en-US;q=0.5,en;q=0.3",
	"en-US,en;q=0.5",
}

var secFetchSites = []string{"cross-site", "cross-site", "same-origin"}

// pickProfile 由种子确定性地选一套浏览器指纹。
func pickProfile(seed [32]byte) browserProfile {
	os := osTargets[int(seed[0])%len(osTargets)]
	family := int(seed[1]) % 4 // 0 chrome, 1 edge, 2 firefox, 3 opera
	lang := acceptLangs[int(seed[2])%len(acceptLangs)]
	site := secFetchSites[int(seed[3])%len(secFetchSites)]

	p := browserProfile{
		acceptLang:   lang,
		accept:       "application/json, text/plain, */*",
		secFetchSite: site,
	}

	switch family {
	case 0: // Chrome
		v := chromeVersions[int(seed[4])%len(chromeVersions)]
		p.userAgent = "Mozilla/5.0 (" + os.uaToken + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + v + ".0.0.0 Safari/537.36"
		p.secChUA = `"Google Chrome";v="` + v + `", "Chromium";v="` + v + `", "Not_A Brand";v="24"`
		p.platform = os.secChUAOS
	case 1: // Edge
		v := edgeVersions[int(seed[4])%len(edgeVersions)]
		p.userAgent = "Mozilla/5.0 (" + os.uaToken + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + v + ".0.0.0 Safari/537.36 Edg/" + v + ".0.0.0"
		p.secChUA = `"Microsoft Edge";v="` + v + `", "Chromium";v="` + v + `", "Not?A_Brand";v="99"`
		p.platform = os.secChUAOS
	case 2: // Firefox（不发 sec-ch-ua）
		v := firefoxVersions[int(seed[4])%len(firefoxVersions)]
		p.userAgent = "Mozilla/5.0 (" + os.uaToken + "; rv:" + v + ".0) Gecko/20100101 Firefox/" + v + ".0"
		p.secChUA = ""
		p.platform = ""
	case 3: // Opera
		v := operaVersions[int(seed[4])%len(operaVersions)]
		p.userAgent = "Mozilla/5.0 (" + os.uaToken + ") AppleWebKit/537.36 (KHTML, like Gecko) Chrome/" + v + ".0.0.0 Safari/537.36 OPR/" + v + ".0.0.0"
		p.secChUA = `"Opera";v="` + v + `", "Chromium";v="` + v + `", "Not_A Brand";v="24"`
		p.platform = os.secChUAOS
	}
	return p
}

// fingerprintSeed 把「平台 + 该把 Key 的 token」压成 32 字节种子。
// 用 token 而不是 key id：key id 在管理模式与本地镜像里是两套空间，
// 而 token 是跨模式一致的自然键（与 models.TokenHash 同源思路）。
func fingerprintSeed(baseURL, token string) [32]byte {
	h := sha256.New()
	h.Write([]byte("agw-fp-v1\x00"))
	h.Write([]byte(strings.TrimSpace(baseURL)))
	h.Write([]byte("\x00"))
	h.Write([]byte(token))
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// fingerprintHeaders 返回该 Key 的浏览器指纹头（不含鉴权头）。
// 同一 (baseURL, token) 永远返回同一组值；不同 token 至少有一项不同。
func fingerprintHeaders(baseURL, token string) map[string]string {
	p := pickProfile(fingerprintSeed(baseURL, token))

	h := map[string]string{
		"User-Agent":      p.userAgent,
		"Accept":          p.accept,
		"Accept-Language": p.acceptLang,
		"sec-fetch-site":  p.secFetchSite,
		"sec-fetch-mode":  "cors",
		"sec-fetch-dest":  "empty",
		"priority":        "u=1, i",
	}
	if p.secChUA != "" {
		h["sec-ch-ua"] = p.secChUA
		h["sec-ch-ua-mobile"] = "?0"
		h["sec-ch-ua-platform"] = `"` + p.platform + `"`
	}
	return h
}

// applyFingerprintHeaders 把指纹头写到请求上。鉴权头与 Content-Type 不在
// 指纹集合里，因此不会被覆盖；运营者自定义头在调用方随后应用，优先级更高。
func applyFingerprintHeaders(set func(key, value string), baseURL, token string) {
	for k, v := range fingerprintHeaders(baseURL, token) {
		set(k, v)
	}
}
