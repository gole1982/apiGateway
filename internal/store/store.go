// Package store 是定义类配置的持久层接缝：dashboard 的定义类 CRUD 一律经
// Store 访问，具体落库由当前激活的实现决定：
//
//   - 独立/代理模式：*db.DB（本地 SQLite，行为与历史版本完全一致）
//   - 管理模式：supabase.Store（PostgREST 直写中心，见 [management] 配置）
//
// 运行时读（请求热路径、指标、日志、健康态）**不经本包**，始终读本地 SQLite。
// 设计：docs/superpowers/specs/2026-09-03-center-edge-config-sync-design.md §3.2/§7
package store

import (
	"sync"

	"gateway/internal/db"
	"gateway/internal/models"
)

// Store 覆盖 dashboard 定义类 handler 用到的全部持久化操作。
// 方法签名与 *db.DB 完全一致，因此 *db.DB 天然满足本接口。
type Store interface {
	// ---- platform ----
	GetPlatforms() ([]models.Platform, error)
	GetPlatformByID(id int64) (*models.Platform, error)
	CreatePlatform(p *models.Platform) error
	UpdatePlatform(p *models.Platform) error
	DeletePlatform(id int64) error
	DeletePlatformCascade(id int64) error
	SetPlatformEnabled(id int64, enabled bool) error
	SetPlatformSortOrder(ids []int64) error
	UpdatePlatformFormats(platformID int64, formatsJSON string, propagateToRAPIs bool, formatEndpointsJSON string) error

	// ---- credential (exposed as platform keys) ----
	GetPlatformKeys(platformID int64) ([]models.PlatformKey, error)
	GetAllPlatformKeys() ([]models.PlatformKey, error)
	SetPlatformKeys(platformID int64, keys []models.PlatformKey) error
	AddPlatformKey(k *models.PlatformKey) error
	UpdatePlatformKey(k *models.PlatformKey) error
	DeletePlatformKey(keyID int64) error
	DetachKeyFromRAPIs(keyID int64) ([]string, error)

	// ---- rapi ----
	GetRAPIs() ([]models.RAPIWithPlatform, error)
	GetRAPIByID(id int64) (*models.RAPIWithPlatform, error)
	GetRAPIsByPlatform(platformID int64) ([]models.RAPIWithPlatform, error)
	CreateRAPI(r *models.RAPI) error
	UpdateRAPI(r *models.RAPI) error
	DeleteRAPI(id int64) error
	DeleteRAPICascade(id int64) error
	SetRAPIEnabled(id int64, enabled bool) error
	SetRAPISortOrder(ids []int64) error
	UpdateRAPIFormats(id int64, formatsJSON string) error
	UpdateRAPIHeaders(id int64, headersJSON string) error
	RAPIModelExists(platformID int64, model string, excludeID int64) (bool, error)

	// ---- lapi / 路由链 ----
	GetLAPIs() ([]models.LAPI, error)
	GetLAPIByID(id int64) (*models.LAPI, error)
	GetLAPIByAlias(alias string) (*models.LAPI, error)
	FindLAPIByModelIdentity(vendor, series, version, suffix string) (*models.LAPI, error)
	CreateLAPI(u *models.LAPI) error
	UpdateLAPI(l *models.LAPI) error
	DeleteLAPI(id int64) error
	SetLAPIEnabled(id int64, enabled bool) error
	GetRAPIsForLAPI(lapiID int64) ([]models.RAPIWithPlatform, error)
	GetLAPIRAPIMapping(lapiID int64) ([]int64, error)
	// GetLAPIIDsForRAPI 反查某模型挂在哪些接口上（按 lapi_id 升序）。
	// 保存路径只需要“这个模型在哪几条链里”；旧实现拉全表接口 + 全表路由链
	// 再遍历，中心模式下是两次全表读（各约 1 秒），而实际只需一行过滤。
	GetLAPIIDsForRAPI(rapiID int64) ([]int64, error)
	// GetLAPIRAPIOrdersForLAPIs 一次取回指定接口的完整路由链（按 lapi_id,
	// order_index 排序）。与 GetLAPIIDsForRAPI 配套：先反查受影响接口，
	// 再一条 in.(...) 查询把链读回，避免逐接口 GetLAPIRAPIMapping 的 N+1。
	//
	// 全表读 GetAllLAPIRAPIOrders 已从主接口移除（2026-12-12）：保存路径不再
	// 需要它，留在接口里只会诱导新代码重走两次全表读。本地全表读取仍有
	// *db.DB.GetAllLAPIRAPIOrders，由推送/指标直接调 db.Get()。
	GetLAPIRAPIOrdersForLAPIs(lapiIDs []int64) ([]db.LAPIRAPIOrder, error)
	SetLAPIRAPIOrder(lapiID int64, rapiIDs []int64) error
	GetRAPIsForLAPIWithStats(lapiID int64) ([]db.RAPIStat, error)
}

// ChainNodeStore 是自定义接口调用节点（lapi_chain_node）的本地持久化接缝。
// 刻意**不进 Store 主接口**：中心 v2 schema 没有这张表，节点表是纯本地定义
// 数据（与 key_model_blocks 诊断表同一取向）。handler 用类型断言取本地实现；
// 中心侧 Store 不需要也不应该实现它。
type ChainNodeStore interface {
	SetLAPIChainNodes(lapiID int64, nodes []models.LAPIChainNode) error
	GetLAPIChainNodes(lapiID int64) ([]models.LAPIChainNode, error)
}

// ChainNodeStoreOf 从 Store 接缝解析本地节点表实现；中心 Store 返回 false。
func ChainNodeStoreOf(s Store) (ChainNodeStore, bool) {
	cns, ok := s.(ChainNodeStore)
	return cns, ok
}

// RAPIAvailabilityStore 是“只读端点可用态”的轻量读接缝。
//
// 保存模型后要把端点从其他接口摘掉前，handler 只需要“改之前是不是失效”
// 一个布尔；通用 GetRAPIByID 会顺带拉平台全部凭据 + 绑定表（中心模式下
// 每多一次读约 1 秒）。与 ChainNodeStore 同一取向：可选接口 + StoreOf，
// 不进主接口；未实现的 Store 由调用方退回 GetRAPIByID。
//
// 语义约束：与 GetRAPIByID 的 (Enabled, Available) 一致；found=false 表示行
// 不存在（不是错误）。中心无健康态列，实现返回 available=true。
type RAPIAvailabilityStore interface {
	GetRAPIAvailability(id int64) (enabled, available, found bool, err error)
}

// RAPIAvailabilityStoreOf 从 Store 接缝解析轻量读实现；未实现返回 false。
func RAPIAvailabilityStoreOf(s Store) (RAPIAvailabilityStore, bool) {
	av, ok := s.(RAPIAvailabilityStore)
	return av, ok
}

// RAPINamingStore 是“编辑前命名行”的轻量读接缝。
//
// 保存模型（PUT /api/rapis）时，handler 要判断两件事：回传的 alias 是不是
// 编辑前属性派生出来的名字（派生名要跟新属性重算，自定义名保留）；这次
// 编辑有没有改动命名属性（改了就把承载它的自动生成接口同步刷新）。这两件
// 事只需要 alias/model/notes/vendor/series/version/suffix 这几列 —— 通用
// GetRAPIByID 会顺带拉平台、Key 与绑定表（中心模式下每多一次读约 1 秒）。
// 与 ChainNodeStore 同一取向：可选接口 + StoreOf，不进主接口；未实现的
// Store 由调用方退回 GetRAPIByID。未找到返回 (nil, nil)。
type RAPINamingStore interface {
	GetRAPINaming(id int64) (*models.RAPI, error)
}

// RAPINamingStoreOf 从 Store 接缝解析命名行轻量读实现；未实现返回 false。
func RAPINamingStoreOf(s Store) (RAPINamingStore, bool) {
	ns, ok := s.(RAPINamingStore)
	return ns, ok
}

// *db.DB 满足接口（本地实现零包装、零行为变化）。
var _ Store = (*db.DB)(nil)

var (
	mu     sync.RWMutex
	active Store
)

// Init 在 service.Run 里 db.Init 之后调用，绑定本地实现。
func Init(local *db.DB) {
	mu.Lock()
	active = local
	mu.Unlock()
}

// Use 切换激活实现（管理模式换成 supabase Store；测试注入用）。
func Use(s Store) {
	mu.Lock()
	active = s
	mu.Unlock()
}

// A 返回当前激活的 Store。未 Init（如部分测试场景）时兜底直连本地 db.Get()。
func A() Store {
	mu.RLock()
	s := active
	mu.RUnlock()
	if s != nil {
		return s
	}
	return db.Get()
}
