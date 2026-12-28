package supabase

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"gateway/internal/models"
)

// ---------------------------------------------------------------------------
// v2 中心契约回归：credential（token_hash 身份）+ endpoint_credential（绑定表）
// 取代 v1 的 platform_keys(key_index) + rapi.key_ids CSV。
// 下面每条都对应一次真实的 v1→v2 迁移事故面。
// ---------------------------------------------------------------------------

// restRouter 按 PostgREST 路径末段（表名）分发，内置并发安全。
// rec 收集所有写请求的 body，供断言"中心收到了哪些行"。
type restRouter struct {
	mu      sync.Mutex
	tables  map[string][]map[string]any // GET 返回
	writes  []recordedWrite             // POST/PATCH 记录
	deleted map[string]string           // 表 → DELETE 的 query
	gets    []string                    // GET 过的表（按序，可重复）
	seq     map[string]int64            // 表 → 自增 id 分配游标
	hits    int                         // 收到过的 HTTP 请求总数（= 往返数）
	// rejectColumn 模拟旧中心缺列：写请求体里带了这个列就返回 400（PostgREST
	// 报 unknown column），用来测"中心未升级时整批去列重试"的兼容分支。
	rejectColumn string
}

type recordedWrite struct {
	Method string
	Table  string
	Query  string
	Body   map[string]any
}

func newRouter() *restRouter {
	return &restRouter{
		tables:  map[string][]map[string]any{},
		deleted: map[string]string{},
		seq:     map[string]int64{},
	}
}

func (rt *restRouter) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// /rest/v1/<table>
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		table := parts[len(parts)-1]
		rt.mu.Lock()
		rt.hits++
		rt.mu.Unlock()

		var body map[string]any
		// PostgREST 的批量插入用数组体（[{...},{...}]）。旧 mock 只解成
		// map[string]any，数组体会解析失败成 nil，导致"批插"在单测里看起来
		// 什么都没写——那是 mock 的盲区，不是真实行为。
		var bodyArr []map[string]any
		if raw, _ := io.ReadAll(r.Body); len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				_ = json.Unmarshal(raw, &bodyArr)
			}
		}
		// 模拟旧中心缺列：请求体带了这个列就 400。
		if rt.rejectColumn != "" {
			has := body != nil && body[rt.rejectColumn] != nil
			for _, b := range bodyArr {
				if b[rt.rejectColumn] != nil {
					has = true
				}
			}
			if has {
				http.Error(w, `{"message":"column `+rt.rejectColumn+` does not exist"}`, http.StatusBadRequest)
				return
			}
		}
		if len(bodyArr) > 0 {
			rt.mu.Lock()
			for _, b := range bodyArr {
				rt.writes = append(rt.writes, recordedWrite{
					Method: r.Method, Table: table, Query: r.URL.RawQuery, Body: b,
				})
			}
			outRows := make([]map[string]any, 0, len(bodyArr))
			for _, b := range bodyArr {
				out := map[string]any{}
				for k, v := range b {
					out[k] = v
				}
				out["id"] = rt.nextID(table)
				outRows = append(outRows, out)
			}
			rt.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(outRows)
			return
		}

		rt.mu.Lock()
		switch r.Method {
		case http.MethodGet:
			rows := rt.tables[table]
			rt.gets = append(rt.gets, table)
			rt.mu.Unlock()
			// 与真实 PostgREST 一致：按 id=eq./id=in. 过滤。
			// 不实现则 GetRAPIByID(不存在) 这类用例永远命中首行，
			// mock 会给出与生产相反的答案。
			rows = filterMockRows(rows, r.URL.RawQuery)
			w.Header().Set("Content-Type", "application/json")
			if rows == nil {
				_ = json.NewEncoder(w).Encode([]map[string]any{})
				return
			}
			_ = json.NewEncoder(w).Encode(rows)
			return
		case http.MethodDelete:
			rt.deleted[table] = r.URL.RawQuery
			rt.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		default:
			rt.writes = append(rt.writes, recordedWrite{
				Method: r.Method, Table: table, Query: r.URL.RawQuery, Body: body,
			})
			rt.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if body == nil {
				// DELETE 风格：空 body
				_ = json.NewEncoder(w).Encode([]map[string]any{})
				return
			}
			// 模拟服务端自增 + 回读：把请求体加上 id 后原样返回。
			out := map[string]any{}
			for k, v := range body {
				out[k] = v
			}
			rt.mu.Lock()
			out["id"] = rt.nextID(table)
			rt.mu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{out})
			return
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (rt *restRouter) nextID(table string) int64 {
	rt.seq[table]++
	return rt.seq[table]
}

// writesTo 返回发往某表的自增 id 分配序列（按出现顺序）。
func (rt *restRouter) writesTo(table string) []recordedWrite {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	var out []recordedWrite
	for _, w := range rt.writes {
		if w.Table == table {
			out = append(out, w)
		}
	}
	return out
}

func (rt *restRouter) deleteQuery(table string) string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.deleted[table]
}

// gotGets 返回记录到的 GET 表序列（断言 DumpAll / listRAPIs 是否读全）。
func (rt *restRouter) gotGets() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return append([]string(nil), rt.gets...)
}

// filterMockRows 实现 PostgREST 的列过滤子集：任意列的 col=eq.v / col=in.(a,b)。
//
// 早期只认 id 列，其他过滤一律返回全表 —— 于是 GetLAPIIDsForRAPI
// （rapi_id=eq.N）、bindingsForRAPI（rapi_id=eq.N）、GetPlatformKeys
// （platform_id=eq.N / token_hash=eq.h）在单测里都变成了“读全表再断言”，
// 过滤条件写错也测不出来。现按真实 PostgREST 语义过滤（2026-12-12）。
//
// 值是数字还是字符串按行里同名字段的实际类型比较：数字列认 Go int / float64
// （seed 手写值 vs JSON 解码值），字符串列（token_hash、alias 等）按原文比。
// order/limit/select 等非过滤参数忽略。
func filterMockRows(rows []map[string]any, rawQuery string) []map[string]any {
	eq := map[string]string{}
	inSet := map[string]map[string]bool{}
	for _, p := range strings.Split(rawQuery, "&") {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		op, val, ok := strings.Cut(v, ".")
		if !ok {
			continue
		}
		switch op {
		case "eq":
			eq[k] = val
		case "in":
			set := map[string]bool{}
			for _, s := range strings.Split(strings.Trim(val, "()"), ",") {
				set[strings.TrimSpace(s)] = true
			}
			inSet[k] = set
		}
	}
	if len(eq) == 0 && len(inSet) == 0 {
		return rows
	}
	out := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		keep := true
		for col, want := range eq {
			if !mockValueEq(r[col], want) {
				keep = false
				break
			}
		}
		if keep {
			for col, set := range inSet {
				if !set[mockValueText(r[col])] {
					keep = false
					break
				}
			}
		}
		if keep {
			out = append(out, r)
		}
	}
	return out
}

// mockValueText 把行里的数字字段归一成十进制文本（排除 3 写成 3.0 的假不匹配）。
// 数字之外一律用原文（token_hash/alias 等）。
func mockValueText(v any) string {
	switch n := v.(type) {
	case float64:
		return strconv.FormatInt(int64(n), 10)
	case int:
		return strconv.FormatInt(int64(n), 10)
	case int64:
		return strconv.FormatInt(n, 10)
	case string:
		return n
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}

func mockValueEq(v any, want string) bool {
	return mockValueText(v) == want
}

// keyRow 必须用明文算 token_hash，且把 v1 的 key_index 换成 sort_order。
// 空 token → NULL（不是空串）：唯一索引是 ... WHERE token_hash IS NOT NULL，
// 多条动态令牌占位凭据写空串会互相撞约束。
func TestKeyRowV2NaturalKey(t *testing.T) {
	row := keyRow(&models.PlatformKey{
		PlatformID: 7, KeyIndex: 3, Token: "sk-live-abc", Label: "prod", Enabled: true,
	})
	if got, want := row["token_hash"], models.TokenHash("sk-live-abc"); got != want {
		t.Errorf("token_hash = %v, want %v (sha256(plaintext)[:16])", got, want)
	}
	if got, want := row["sort_order"], 3; got != want {
		t.Errorf("sort_order = %v, want %v (v2 轮换序号)", got, want)
	}
	if _, ok := row["key_index"]; ok {
		t.Error("row still carries key_index; v2 credential has no such column")
	}
	if row["token"] != "sk-live-abc" {
		t.Errorf("token = %v, want plaintext (caller overwrites with ciphertext)", row["token"])
	}

	empty := keyRow(&models.PlatformKey{PlatformID: 1, Token: ""})
	if empty["token_hash"] != nil {
		t.Errorf("empty token: token_hash = %#v, want nil (SQL NULL)", empty["token_hash"])
	}
}

// 读出时 sort_order → KeyIndex，且 token 解密回明文，上层对中心/本地无感知。
func TestCredRowToPlatformKeyMapsSortOrder(t *testing.T) {
	plain := func(s string) string { return s } // 中心明文，解密即恒等
	r := credRow{
		ID: 5, PlatformID: 2, TokenHash: models.TokenHash("sk-x"),
		SortOrder: 4, Token: "sk-x", Label: "L", Enabled: true, IsFree: true,
	}
	k := r.toPlatformKey(plain)
	if k.ID != 5 || k.PlatformID != 2 {
		t.Errorf("id/platform = %d/%d, want 5/2", k.ID, k.PlatformID)
	}
	if k.KeyIndex != 4 {
		t.Errorf("KeyIndex = %d, want 4 (sort_order)", k.KeyIndex)
	}
	if k.Token != "sk-x" || k.Label != "L" || !k.Enabled || !k.IsFree {
		t.Errorf("field mapping wrong: %+v", k)
	}
}

func TestGetAllPlatformKeysReadsCredentialBySortOrder(t *testing.T) {
	rt := newRouter()
	rt.tables["credential"] = []map[string]any{
		{"id": 9, "platform_id": 1, "token_hash": "h9", "sort_order": 0,
			"token": "sk-a", "label": "a", "enabled": true},
		{"id": 8, "platform_id": 1, "token_hash": "h8", "sort_order": 1,
			"token": "sk-b", "label": "b", "enabled": false},
	}
	srv := rt.serve(t)
	s, err := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	keys, err := s.GetAllPlatformKeys()
	if err != nil {
		t.Fatalf("GetAllPlatformKeys: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("got %d keys, want 2", len(keys))
	}
	if keys[0].KeyIndex != 0 || keys[1].KeyIndex != 1 {
		t.Errorf("KeyIndex = %d/%d, want 0/1 (from sort_order)", keys[0].KeyIndex, keys[1].KeyIndex)
	}
	if keys[0].Token != "sk-a" || keys[1].Token != "sk-b" {
		t.Errorf("token not decrypted to plaintext: %q/%q", keys[0].Token, keys[1].Token)
	}
}

// v2 的 rapi 表没有 key_ids 列 —— 带了就是 PostgREST 未知列错误。
func TestRapiRowHasNoKeyIDsColumn(t *testing.T) {
	row := rapiRow(&models.RAPI{PlatformID: 1, Alias: "m", Model: "gpt", KeyIDs: "4,5"})
	if _, ok := row["key_ids"]; ok {
		t.Error("rapiRow still emits key_ids; v2 rapi table has no such column")
	}
	if row["model"] != "gpt" || row["alias"] != "m" {
		t.Errorf("core fields lost: %+v", row)
	}
}

// listRAPIs 的 KeyIDs 必须来自 endpoint_credential，而不是 rapi.key_ids。
// 端点无绑定行 → KeyIDs 为空（= 用平台全部凭据，与本地语义同义）。
func TestListRAPIsKeyIDsComeFromBindingTable(t *testing.T) {
	rt := newRouter()
	rt.tables["rapi"] = []map[string]any{
		{"id": 100, "platform_id": 1, "alias": "bound", "model": "m1", "enabled": true},
		{"id": 200, "platform_id": 1, "alias": "unbound", "model": "m2", "enabled": true},
	}
	rt.tables["platform"] = []map[string]any{
		{"id": 1, "name": "P", "base_url": "https://x/v1", "enabled": true},
	}
	rt.tables["credential"] = []map[string]any{
		{"id": 11, "platform_id": 1, "token_hash": "h1", "sort_order": 0, "token": "sk-1", "enabled": true},
		{"id": 12, "platform_id": 1, "token_hash": "h2", "sort_order": 1, "token": "sk-2", "enabled": true},
	}
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 100, "credential_id": 12},
		{"rapi_id": 100, "credential_id": 11},
	}
	srv := rt.serve(t)
	s, err := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	rapis, err := s.GetRAPIs()
	if err != nil {
		t.Fatalf("GetRAPIs: %v", err)
	}
	if len(rapis) != 2 {
		t.Fatalf("got %d rapis, want 2", len(rapis))
	}
	byID := map[int64]models.RAPIWithPlatform{}
	for _, r := range rapis {
		byID[r.ID] = r
	}
	if got := byID[100].KeyIDs; got != "12,11" {
		t.Errorf("rapi 100 KeyIDs = %q, want %q (credential id CSV from bindings)", got, "12,11")
	}
	if got := byID[200].KeyIDs; got != "" {
		t.Errorf("rapi 200 KeyIDs = %q, want \"\" (no binding = all platform creds)", got)
	}
	if len(byID[100].Keys) != 2 {
		t.Errorf("rapi 100 Keys = %d, want 2", len(byID[100].Keys))
	}
}

// DetachKeyFromRAPIs：v2 只需删绑定行，并回报受影响端点的 alias。
func TestDetachKeyFromRAPIsDeletesBindingRows(t *testing.T) {
	rt := newRouter()
	rt.tables["endpoint_credential"] = []map[string]any{
		{"rapi_id": 100, "credential_id": 12},
		{"rapi_id": 200, "credential_id": 12},
	}
	rt.tables["rapi"] = []map[string]any{
		{"id": 100, "alias": "alpha", "model": "m1"},
		{"id": 200, "alias": "beta", "model": "m2"},
		{"id": 300, "alias": "gamma", "model": "m3"},
	}
	srv := rt.serve(t)
	s, err := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, err := s.DetachKeyFromRAPIs(12)
	if err != nil {
		t.Fatalf("DetachKeyFromRAPIs: %v", err)
	}
	if q := rt.deleteQuery("endpoint_credential"); q != "credential_id=eq.12" {
		t.Errorf("deleted binding rows with %q, want credential_id=eq.12", q)
	}
	if len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Errorf("affected aliases = %v, want [alpha beta]", got)
	}
}

// 凭据无绑定 → (nil, nil)，不该发任何删除。
func TestDetachKeyFromRAPIsNoBindingIsNoop(t *testing.T) {
	rt := newRouter()
	rt.tables["endpoint_credential"] = []map[string]any{}
	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	got, err := s.DetachKeyFromRAPIs(12)
	if err != nil {
		t.Fatalf("DetachKeyFromRAPIs: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("affected = %v, want empty", got)
	}
	if q := rt.deleteQuery("endpoint_credential"); q != "" {
		t.Errorf("issued a delete (%q) despite no bindings", q)
	}
}

// v2 起凭据全局唯一，重复 token 会撞 idx_credential_token_hash → 409。
// 必须翻成中文提示，否则 dashboard 只显示裸 PostgREST 错误。
func TestCredConflictErrorTranslated(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"23505","details":null,` +
			`"hint":null,"message":"duplicate key value violates unique constraint \"idx_credential_token_hash\""}`))
	}))
	defer srv.Close()
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	err := s.AddPlatformKey(&models.PlatformKey{PlatformID: 1, Token: "sk-dup"})
	if err == nil {
		t.Fatal("expected error on 409")
	}
	if !strings.Contains(err.Error(), "该 token 已登记过") {
		t.Errorf("error not translated: %v", err)
	}
}

func TestSplitCSV(t *testing.T) {
	cases := []struct {
		in   string
		want []int64
	}{
		{"", nil},
		{"   ", nil},
		{"5", []int64{5}},
		{"1,2,3", []int64{1, 2, 3}},
		{" 1 , 2 ,, 3 ", []int64{1, 2, 3}},
		{"1,abc,3", []int64{1, 3}}, // 坏值跳过，不整批失败
		{"1,,3", []int64{1, 3}},
	}
	for _, c := range cases {
		got := splitCSV(c.in)
		if len(got) != len(c.want) {
			t.Errorf("splitCSV(%q) = %v, want %v", c.in, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("splitCSV(%q) = %v, want %v", c.in, got, c.want)
				break
			}
		}
	}
}

// replaceBindings：先删该端点全部绑定，再逐条插新绑定。
func TestReplaceBindings(t *testing.T) {
	rt := newRouter()
	srv := rt.serve(t)
	s, _ := New(Config{URL: srv.URL, ServiceKey: "k"}, nil)

	if err := s.replaceBindings(100, "3, 4"); err != nil {
		t.Fatalf("replaceBindings: %v", err)
	}
	if q := rt.deleteQuery("endpoint_credential"); q != "rapi_id=eq.100" {
		t.Errorf("delete query = %q, want rapi_id=eq.100", q)
	}
	posts := rt.writesTo("endpoint_credential")
	if len(posts) != 2 {
		t.Fatalf("posted %d binding rows, want 2", len(posts))
	}
	for i, want := range []float64{3, 4} {
		if got := posts[i].Body["credential_id"]; got != want {
			t.Errorf("binding[%d].credential_id = %v, want %v", i, got, want)
		}
		if got := posts[i].Body["rapi_id"]; got != float64(100) {
			t.Errorf("binding[%d].rapi_id = %v, want 100", i, got)
		}
	}

	// 空 KeyIDs = 不绑定：只删不插。
	rt2 := newRouter()
	srv2 := rt2.serve(t)
	s2, _ := New(Config{URL: srv2.URL, ServiceKey: "k"}, nil)
	if err := s2.replaceBindings(100, ""); err != nil {
		t.Fatalf("replaceBindings(empty): %v", err)
	}
	if n := len(rt2.writesTo("endpoint_credential")); n != 0 {
		t.Errorf("posted %d rows for empty KeyIDs, want 0", n)
	}
}

// ReplaceAll 绝不能触发 onChanged：调用方持有 syncOpMu，而 onChanged 是
// syncOnce(true)（要取同一把锁）—— 触发即死锁。这里用计数回调锁住：回归时
// 测试直接失败，而不是挂死整个测试进程。
func TestReplaceAllDoesNotFireOnChanged(t *testing.T) {
	rt := newRouter()
	srv := rt.serve(t)
	var fired int
	var mu sync.Mutex
	s, err := New(Config{URL: srv.URL, ServiceKey: "k"}, func() {
		mu.Lock()
		fired++
		mu.Unlock()
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReplaceAll(LocalSnapshot{
		Platforms: []models.Platform{{ID: 1, Name: "p", BaseURL: "https://example.com"}},
	}); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if fired != 0 {
		t.Fatalf("ReplaceAll fired onChanged %d time(s); callers hold syncOpMu → deadlock", fired)
	}
}
