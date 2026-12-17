package models

import "testing"

// 属性选项比较不区分大小写：GLM 与 glm 是同一个系列。
func TestModelAttrOptionEqualCaseInsensitive(t *testing.T) {
	a := ModelAttrOption{Vendor: "z.ai", Series: "GLM", Version: "5.3", Suffix: "Flash"}
	b := ModelAttrOption{Vendor: "Z.AI", Series: "glm", Version: "5.3", Suffix: "flash"}
	if !a.Equal(b) {
		t.Error("options differing only in case must be equal")
	}
	c := ModelAttrOption{Vendor: "z.ai", Series: "glm", Version: "5.4", Suffix: "flash"}
	if a.Equal(c) {
		t.Error("different version must not be equal")
	}
}

// AddModelAttrOption 去重（大小写无关），空路径不加入。
func TestAddModelAttrOptionDedupe(t *testing.T) {
	opts := []ModelAttrOption{}
	opts = AddModelAttrOption(opts, ModelAttrOption{Vendor: "z.ai", Series: "GLM", Version: "5.3"})
	opts = AddModelAttrOption(opts, ModelAttrOption{Vendor: "Z.AI", Series: "glm", Version: "5.3"})
	if len(opts) != 1 {
		t.Fatalf("duplicate case variant added: %v", opts)
	}
	opts = AddModelAttrOption(opts, ModelAttrOption{})
	if len(opts) != 1 {
		t.Errorf("empty option added: %v", opts)
	}
	opts = AddModelAttrOption(opts, ModelAttrOption{Vendor: "z.ai", Series: "glm", Version: "5.3", Suffix: "flash"})
	if len(opts) != 2 {
		t.Errorf("distinct suffix not added: %v", opts)
	}
}

// RemoveModelAttrOptions 删除匹配前缀的路径及其下属各项。
func TestRemoveModelAttrOptionsPrefix(t *testing.T) {
	opts := []ModelAttrOption{
		{Vendor: "z.ai", Series: "glm", Version: "5.3", Suffix: "flash"},
		{Vendor: "z.ai", Series: "glm", Version: "5.3", Suffix: ""},
		{Vendor: "z.ai", Series: "glm", Version: "5.4", Suffix: ""},
		{Vendor: "openai", Series: "gpt", Version: "6.3", Suffix: "astra"},
	}
	// 只填厂商 → 删该厂商下全部路径。
	got := RemoveModelAttrOptions(opts, ModelAttrOption{Vendor: "Z.AI"})
	if len(got) != 1 || got[0].Vendor != "openai" {
		t.Errorf("remove by vendor = %v", got)
	}
	// 填厂商+系列+版本 → 只删该组合（含后缀变体）。
	got = RemoveModelAttrOptions(opts, ModelAttrOption{Vendor: "z.ai", Series: "GLM", Version: "5.3"})
	if len(got) != 2 {
		t.Errorf("remove by series+version = %v", got)
	}
	// 填厂商+系列 → 删该系列下全部版本。
	got = RemoveModelAttrOptions(opts, ModelAttrOption{Vendor: "z.ai", Series: "glm"})
	if len(got) != 1 || got[0].Vendor != "openai" {
		t.Errorf("remove by series = %v", got)
	}
	// 全空条件不删任何东西（由调用方拦截，这里确认匹配语义）。
	got = RemoveModelAttrOptions(opts, ModelAttrOption{})
	if len(got) != len(opts) {
		t.Errorf("empty filter removed rows: %v", got)
	}
}
