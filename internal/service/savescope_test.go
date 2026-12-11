package service

import (
	"sync/atomic"
	"testing"
	"time"
)

// 重置全局状态，避免测试间互相污染。
func resetSaveScope() {
	saveScopeDepth.Store(0)
	saveScopePending.Store(false)
	mirrorRefreshRunning.Store(false)
}

// waitPendingConsumed 等后台 worker 把 pending 消费掉（最多 2s）。
// 异步刷新的语义是"最终会跑"，测试要等它落地而不是同步断言。
func waitPendingConsumed(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !saveScopePending.Load() && !mirrorRefreshRunning.Load() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("mirror refresh did not settle: pending=%v running=%v",
		saveScopePending.Load(), mirrorRefreshRunning.Load())
}

// 作用域内 N 次写只调度一次刷新（合并），且不阻塞调用方。
func TestSaveScopeCoalescesWrites(t *testing.T) {
	resetSaveScope()

	var immediate atomic.Int32
	onWrite := func() {
		if noteSaveScopeWrite() {
			return
		}
		immediate.Add(1)
	}

	// 作用域外：noteSaveScopeWrite 返回 false，调用方应自行调度
	onWrite()
	onWrite()
	if got := immediate.Load(); got != 2 {
		t.Fatalf("outside scope immediate = %d, want 2", got)
	}

	// 作用域内：5 次写全部被抑制，零次立即执行
	immediate.Store(0)
	end := beginSaveScope()
	for i := 0; i < 5; i++ {
		onWrite()
	}
	if got := immediate.Load(); got != 0 {
		t.Errorf("inside scope immediate = %d, want 0 (suppressed)", got)
	}
	if !saveScopePending.Load() {
		t.Error("pending must be set after writes inside scope")
	}
	end()
	// end() 只调度后台刷新，不阻塞
	waitPendingConsumed(t)
	if saveScopeDepth.Load() != 0 {
		t.Errorf("depth = %d, want 0 after exit", saveScopeDepth.Load())
	}
}

// 嵌套作用域：内层退出不调度，最外层退出才收尾。
func TestSaveScopeNested(t *testing.T) {
	resetSaveScope()

	outer := beginSaveScope()
	if !noteSaveScopeWrite() {
		t.Fatal("write inside outer scope must be suppressed")
	}
	inner := beginSaveScope()
	if !noteSaveScopeWrite() {
		t.Fatal("write inside inner scope must be suppressed")
	}
	inner()
	if saveScopeDepth.Load() != 1 {
		t.Errorf("depth = %d, want 1 (outer still open)", saveScopeDepth.Load())
	}
	outer()
	if saveScopeDepth.Load() != 0 {
		t.Errorf("depth = %d, want 0", saveScopeDepth.Load())
	}
	waitPendingConsumed(t)
}

// 作用域内无写：退出时不调度刷新（不产生空转往返）。
func TestSaveScopeNoWritesNoPull(t *testing.T) {
	resetSaveScope()

	end := beginSaveScope()
	end()
	if saveScopePending.Load() {
		t.Error("no writes → pending must stay false")
	}
	if mirrorRefreshRunning.Load() {
		t.Error("no writes → worker must not start")
	}
	if saveScopeDepth.Load() != 0 {
		t.Errorf("depth = %d, want 0", saveScopeDepth.Load())
	}
}

// 单飞：刷新进行中再来写，只置 pending，不并发起第二个 worker。
func TestScheduleMirrorRefreshSingleFlight(t *testing.T) {
	resetSaveScope()

	// 占住 worker 槽位，模拟"正在刷新"
	if !mirrorRefreshRunning.CompareAndSwap(false, true) {
		t.Fatal("setup: slot should be free")
	}
	scheduleMirrorRefresh() // 应只置 pending，不起新 worker
	if !saveScopePending.Load() {
		t.Error("pending must be set even when a worker is already running")
	}
	// 释放槽位，让 worker 逻辑能收尾（这里没有真 worker，手工清）
	mirrorRefreshRunning.Store(false)
	saveScopePending.Store(false)
}
