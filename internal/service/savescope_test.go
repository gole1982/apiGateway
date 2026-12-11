package service

import (
	"sync/atomic"
	"testing"
)

// saveScope 的核心承诺：作用域内 N 次写只补一次拉回。
// 这里不碰 syncOnce（它要网络），只验证抑制/合并的计数语义。
func TestSaveScopeCoalescesWrites(t *testing.T) {
	// 清干净全局状态（测试间共享）
	saveScopeDepth.Store(0)
	saveScopePending.Store(false)

	var pulls atomic.Int32
	// 模拟 Store 的 onChanged 回调
	onWrite := func() {
		if noteSaveScopeWrite() {
			return
		}
		pulls.Add(1)
	}

	// 作用域外：每次写都立即拉回
	onWrite()
	onWrite()
	if got := pulls.Load(); got != 2 {
		t.Fatalf("outside scope pulls = %d, want 2", got)
	}

	// 作用域内：5 次写，零次立即拉回
	pulls.Store(0)
	end := beginSaveScope()
	for i := 0; i < 5; i++ {
		onWrite()
	}
	if got := pulls.Load(); got != 0 {
		t.Errorf("inside scope pulls = %d, want 0 (suppressed)", got)
	}
	if !saveScopePending.Load() {
		t.Error("pending must be set after writes inside scope")
	}
	end()
	// end() 里会调 syncOnce(true)，单测环境 sync 未配置 → 立即返回错误，
	// 但 pending 必须已被消费掉。
	if saveScopePending.Load() {
		t.Error("pending must be consumed after scope exit")
	}
	if got := saveScopeDepth.Load(); got != 0 {
		t.Errorf("depth = %d, want 0 after exit", got)
	}
}

// 嵌套作用域：内层退出不拉回，最外层退出才收尾。
func TestSaveScopeNested(t *testing.T) {
	saveScopeDepth.Store(0)
	saveScopePending.Store(false)

	var pulls atomic.Int32
	onWrite := func() {
		if noteSaveScopeWrite() {
			return
		}
		pulls.Add(1)
	}

	outer := beginSaveScope()
	onWrite()
	inner := beginSaveScope()
	onWrite()
	inner()
	// 内层退出后，外层仍在 → 不应拉回
	if got := pulls.Load(); got != 0 {
		t.Errorf("after inner exit pulls = %d, want 0 (outer still open)", got)
	}
	if saveScopeDepth.Load() != 1 {
		t.Errorf("depth = %d, want 1", saveScopeDepth.Load())
	}
	outer()
	if saveScopeDepth.Load() != 0 {
		t.Errorf("depth = %d, want 0", saveScopeDepth.Load())
	}
	if saveScopePending.Load() {
		t.Error("pending must be consumed")
	}
}

// 作用域内无写：退出时不拉回（不产生空转往返）。
func TestSaveScopeNoWritesNoPull(t *testing.T) {
	saveScopeDepth.Store(0)
	saveScopePending.Store(false)

	end := beginSaveScope()
	end()
	if saveScopePending.Load() {
		t.Error("no writes → pending must stay false")
	}
	if saveScopeDepth.Load() != 0 {
		t.Errorf("depth = %d, want 0", saveScopeDepth.Load())
	}
}
