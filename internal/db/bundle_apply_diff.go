package db

import (
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"strings"

	"gateway/internal/crypto"
)

// 同步应用的「真的改了没有」判定。
//
// ApplyBundle 是业务键 upsert：每一轮都会把包里每一行重新写一遍。若直接按
// 受影响行数记 delta，每轮同步都会报成「平台 ~27 / 模型 ~72 全变了」——审计
// 日志立刻失去信息量，真正的改动反而看不出来（2026-12-12 实测）。
//
// 做法：写之前把现有行读回来，用同一组业务字段算规范化签名；只有内容真的
// 不同才计 updated。
//
// 有意不参与比较的字段：
//   - token：库里是密文（每次加密随机 nonce），必须解密回明文再比。
//   - 时间戳（last_token_fetch / expires_at）：SQLite 存的是文本，Go 侧是
//     time.Time，两侧表示不同，比较只会产生噪声；它们几乎总是跟随其它字段变。
//   - 健康态（available / failure_* / key_model_blocks）：每次 apply 都会显式
//     归零，属于运行时状态而非定义变更（见 ApplyBundle 第 6 步）。
//
// 宁可少报也不多报：签名口径与 apply 实际写入的字段保持一致，改字段时两边
// 要一起改，否则会出现「改了却报 ~0」的假阴性。

// rowSig 把一组列值规范化成可比较的签名（列之间用不可见分隔符）。
func rowSig(vals ...any) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte(0x1f)
		}
		b.WriteString(anyText(v))
	}
	return b.String()
}

// anyText 归一列值：数字统一成十进制文本（3 / int64(3) / float64(3) 相等），
// NULL 与空串等价（栏位语义上都是“没值”）。
func anyText(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		if x == math.Trunc(x) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case bool:
		if x {
			return "1"
		}
		return "0"
	}
	return fmt.Sprint(v)
}

// plainTokenOf 把库里的 token 密文解回明文。
// 解密失败（历史/外来数据）给出不可能等于任何明文的哨兵 —— 宁可多记一次
// 变更，也不能把失败当成“没变”。
func plainTokenOf(v any) string {
	enc := anyText(v)
	if enc == "" {
		return ""
	}
	plain, err := crypto.Decrypt(enc)
	if err != nil {
		return "\x00undecryptable"
	}
	return plain
}

// loadPrevRows 读回现有行（每行是列值的切片，顺序与 SELECT 一致），
// 供上面各表算签名。列值走 *any，按驱动给的原始类型（int64 / string / nil…）。
func loadPrevRows(tx *sql.Tx, query string) ([][]any, error) {
	rows, err := tx.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := make([][]any, 0, 64)
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

// --- 各表的“写入字段 → 签名”映射（与 ApplyBundle 的 SET 列表保持一致） ---

// platSig 对应 platform UPDATE 里除 last_token_fetch / available / updated_at
// 之外的字段。
func platSig(name, plainToken string, enabled int, notes, formats, endpoints, headers, account string, sortOrder int) string {
	return rowSig(name, plainToken, enabled, notes, formats, endpoints, headers, account, sortOrder)
}

// credSig 对应 credential UPDATE 里除 failure_* / expires_at / updated_at 之外的字段。
func credSig(platformID int64, plainToken, label string, enabled, sortOrder, isFree int) string {
	return rowSig(platformID, plainToken, label, enabled, sortOrder, isFree)
}

// rapiSig 对应 rapi UPDATE 里除 available / updated_at 之外的字段。
// 顺序必须与 loadPrevRows 的 SELECT 列表一致。
func rapiSig(platformID int64, model, alias string, enabled int, baseCost, highCost,
	rpm, rph, rpd, tpm, tph, tpd int, timePeriodRules, formats, headers, source,
	series, modelName, version, vendor, suffix, notes string, sortOrder int, muid string) string {
	return rowSig(platformID, model, alias, enabled, baseCost, highCost,
		rpm, rph, rpd, tpm, tph, tpd, timePeriodRules, formats, headers, source,
		series, modelName, version, vendor, suffix, notes, sortOrder, muid)
}

// lapiSig 对应 lapi UPDATE 的字段（source 恒写 'auto'）。
func lapiSig(notes string, enabled int, vendor, series, modelName, version, suffix, source string) string {
	return rowSig(notes, enabled, vendor, series, modelName, version, suffix, source)
}

// anyInt 把列值归一成 int64（SQLite 数字列可能是 int64 / float64）。
func anyInt(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	}
	return 0
}

// chainPos 是路由链的差量键：同一接口 + 同一模型。
type chainPos struct {
	lapiID int64
	rapiID int64
}
