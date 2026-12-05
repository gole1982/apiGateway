package models

import "testing"

// SplitModelName 是 ComputeModelName 的逆运算：模型名拆成四段身份后，
// 拼回去必须还原原名（否则接口归并会把不同模型算成同一个）。
func TestSplitModelName(t *testing.T) {
	tests := []struct {
		name                            string
		in                              string
		vendor, series, version, suffix string
	}{
		{
			name:   "vendor slash + version + suffix",
			in:     "deepseek-ai/DeepSeek-V4.1-Flash-1017",
			vendor: "deepseek-ai", series: "DeepSeek", version: "V4.1", suffix: "Flash-1017",
		},
		{
			name:   "no vendor, suffix after version",
			in:     "gpt-5.2-mini",
			series: "gpt", version: "5.2", suffix: "mini",
		},
		{
			name:   "no vendor, version only",
			in:     "gpt-5.2",
			series: "gpt", version: "5.2",
		},
		{
			name:   "multi-word series before version",
			in:     "claude-sonnet-4.6",
			series: "claude-sonnet", version: "4.6",
		},
		{
			name:   "vendor with dots",
			in:     "z.ai/glm-4.7",
			vendor: "z.ai", series: "glm", version: "4.7",
		},
		{
			name:   "no version token stays series",
			in:     "o4-high",
			series: "o4-high",
		},
		{
			name:   "digit inside first segment is not a version",
			in:     "qwen3.5-max",
			series: "qwen3.5-max",
		},
		{
			name:   "plain word",
			in:     "ping",
			series: "ping",
		},
		{
			name: "empty",
			in:   "",
		},
		{
			name:   "leading slash has no vendor",
			in:     "/gpt-5.2",
			series: "gpt", version: "5.2",
		},
		{
			name:   "nested path keeps only first vendor",
			in:     "openai/v1/gpt-5.2",
			vendor: "openai", series: "v1/gpt", version: "5.2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, s, ver, suf := SplitModelName(tc.in)
			if v != tc.vendor || s != tc.series || ver != tc.version || suf != tc.suffix {
				t.Errorf("SplitModelName(%q) = (%q,%q,%q,%q), want (%q,%q,%q,%q)",
					tc.in, v, s, ver, suf, tc.vendor, tc.series, tc.version, tc.suffix)
			}
			// 往返：拼回去必须和输入一致。空串与前导 "/" 是退化输入，
			// 前者没有身份可言，后者本来就不表达厂商，跳过。
			if tc.in == "" || tc.in[0] == '/' {
				return
			}
			got := ComputeModelName(v, s, ver, suf, "", "")
			if got != tc.in {
				t.Errorf("round-trip of %q = %q", tc.in, got)
			}
		})
	}
}
