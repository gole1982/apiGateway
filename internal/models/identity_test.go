package models

import "testing"

// 身份定义：系列 + 版本齐全即可，厂商与后缀可空。
func TestIdentityComplete(t *testing.T) {
	cases := []struct {
		vendor, series, version, suffix string
		want                            bool
	}{
		{"z.ai", "glm", "5.3", "", true},    // 厂商有、后缀空 → 完整
		{"", "glm", "5.3", "", true},        // 厂商空 → 仍完整
		{"", "glm", "5.3", "flash", true},   // 四段齐全
		{"z.ai", "glm", "", "flash", false}, // 缺版本 → 不完整
		{"z.ai", "", "5.3", "flash", false}, // 缺系列 → 不完整
		{"", "", "", "", false},             // 全空 → 不完整
		{"z.ai", "  ", "5.3", "", false},    // 空白系列不算
		{"z.ai", "glm", "  ", "", false},    // 空白版本不算
	}
	for _, tc := range cases {
		if got := IdentityComplete(tc.vendor, tc.series, tc.version, tc.suffix); got != tc.want {
			t.Errorf("IdentityComplete(%q,%q,%q,%q) = %v, want %v",
				tc.vendor, tc.series, tc.version, tc.suffix, got, tc.want)
		}
	}
}
