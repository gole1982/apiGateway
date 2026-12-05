package service

import (
	"testing"
	"unicode/utf8"
)

// utf8SafeSplit 是流式直测端点的关键前置：上游 chunk 边界可以落在任意字节，
// 把半个多字节字符交给 json.Marshal 会变成 U+FFFD，中文回复直接花掉。
func TestUTF8SafeSplit(t *testing.T) {
	tests := []struct {
		name     string
		in       string
		wantHead string
		wantTail string
	}{
		{"ascii", "hello", "hello", ""},
		{"complete cjk", "网关", "网关", ""},
		{"half rune", "网\xe5", "网", "\xe5"},
		{"two bytes of three", "网\xe5\x85", "网", "\xe5\x85"},
		{"empty", "", "", ""},
		{"only partial", "\xe5\x85", "", "\xe5\x85"},
		{"emoji", "a😀", "a😀", ""},
		{"emoji cut", "a\xf0\x9f", "a", "\xf0\x9f"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			head, tail := utf8SafeSplit([]byte(tc.in))
			if string(head) != tc.wantHead {
				t.Errorf("head = %q, want %q", string(head), tc.wantHead)
			}
			if string(tail) != tc.wantTail {
				t.Errorf("tail = %q, want %q", string(tail), tc.wantTail)
			}
			if !utf8.Valid(head) {
				t.Errorf("head %q is not valid UTF-8", string(head))
			}
			// head+tail 必须无损重组，否则流式转发会丢字节。
			if string(head)+string(tail) != tc.in {
				t.Errorf("head+tail = %q, want %q", string(head)+string(tail), tc.in)
			}
		})
	}
}

// 逐字节喂入同一段中文，模拟最坏情况下的 chunk 切分：
// 每次都必须产出合法 UTF-8，拼起来还要还原原文。
func TestUTF8SafeSplitByteByByte(t *testing.T) {
	const want = "模型返回：中文测试 ✅ 完成"
	var got []byte
	var pend []byte
	for i := 0; i < len(want); i++ {
		pend = append(pend, want[i])
		head, tail := utf8SafeSplit(pend)
		if !utf8.Valid(head) {
			t.Fatalf("byte %d: head %q invalid UTF-8", i, string(head))
		}
		got = append(got, head...)
		pend = append(pend[:0], tail...)
	}
	got = append(got, pend...)
	if string(got) != want {
		t.Errorf("reassembled = %q, want %q", string(got), want)
	}
}
