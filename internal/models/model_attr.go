package models

import "strings"

// ModelAttrOption 是模型属性词表里的一条路径：厂商 / 系列 / 版本 / 后缀。
// 比较一律不区分大小写（Normalized 后比较）；存储保留用户录入时的原始大小写。
type ModelAttrOption struct {
	Vendor  string `json:"vendor"`
	Series  string `json:"series"`
	Version string `json:"version"`
	Suffix  string `json:"suffix"`
}

// Normalized 返回去空白、转小写后的副本，用于不区分大小写的比较。
func (o ModelAttrOption) Normalized() ModelAttrOption {
	return ModelAttrOption{
		Vendor:  strings.ToLower(strings.TrimSpace(o.Vendor)),
		Series:  strings.ToLower(strings.TrimSpace(o.Series)),
		Version: strings.ToLower(strings.TrimSpace(o.Version)),
		Suffix:  strings.ToLower(strings.TrimSpace(o.Suffix)),
	}
}

// IsEmpty 报告四个属性是否全为空。
func (o ModelAttrOption) IsEmpty() bool {
	n := o.Normalized()
	return n.Vendor == "" && n.Series == "" && n.Version == "" && n.Suffix == ""
}

// Equal 报告两条路径是否相同（不区分大小写）。
func (o ModelAttrOption) Equal(other ModelAttrOption) bool {
	return o.Normalized() == other.Normalized()
}

// MatchesPrefix 报告 o 是否匹配 filter 里每个非空字段：空字段是通配。
// 用于「删除该项及下属各项」——只填厂商即删该厂商下全部路径。
func (o ModelAttrOption) MatchesPrefix(filter ModelAttrOption) bool {
	n, f := o.Normalized(), filter.Normalized()
	if f.Vendor != "" && n.Vendor != f.Vendor {
		return false
	}
	if f.Series != "" && n.Series != f.Series {
		return false
	}
	if f.Version != "" && n.Version != f.Version {
		return false
	}
	if f.Suffix != "" && n.Suffix != f.Suffix {
		return false
	}
	return true
}

// AddModelAttrOption 把 o 追加进 opts；已存在等价路径（不区分大小写）时不重复添加。
func AddModelAttrOption(opts []ModelAttrOption, o ModelAttrOption) []ModelAttrOption {
	o = ModelAttrOption{
		Vendor:  strings.TrimSpace(o.Vendor),
		Series:  strings.TrimSpace(o.Series),
		Version: strings.TrimSpace(o.Version),
		Suffix:  strings.TrimSpace(o.Suffix),
	}
	if o.IsEmpty() {
		return opts
	}
	for _, e := range opts {
		if e.Equal(o) {
			return opts
		}
	}
	return append(opts, o)
}

// RemoveModelAttrOptions 删除所有匹配 filter 非空字段的路径（含下属各路径）。
// 空 filter 是"全部通配"，绝不能当成"删全部"——直接原样返回。
func RemoveModelAttrOptions(opts []ModelAttrOption, filter ModelAttrOption) []ModelAttrOption {
	if filter.IsEmpty() {
		return opts
	}
	kept := make([]ModelAttrOption, 0, len(opts))
	for _, e := range opts {
		if e.MatchesPrefix(filter) {
			continue
		}
		kept = append(kept, e)
	}
	return kept
}
