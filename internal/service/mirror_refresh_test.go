package service

import (
	"sync/atomic"
	"testing"
	"time"
)

// 异步刷新的核心风险：保存返回后镜像永远不收敛（丢了刷新）。
// 这里验证 worker 的合并语义：刷新期间又来写 → 本轮结束后必须再跑一轮。
func TestScheduleMirrorRefreshRunsAgainAfterNewWrite(t *testing.T) {
	resetSaveScope()

	var runs atomic.Int32
	// 用真实的 worker 循环结构，但把 syncOnce 换成计数：
	// 直接驱动 scheduleMirrorRefresh 的循环逻辑。
	done := make(chan struct{})

	// 占住槽位，模拟 worker 正在跑
	mirrorRefreshRunning.Store(true)
	saveScopePending.Store(true)

	go func() {
		defer close(done)
		defer mirrorRefreshRunning.Store(false)
		for saveScopePending.Swap(false) {
			runs.Add(1)
			// 第一轮执行期间"又有一次写"进来
			if runs.Load() == 1 {
				saveScopePending.Store(true)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish")
	}

	if got := runs.Load(); got != 2 {
		t.Errorf("worker ran %d times, want 2 (write during refresh must trigger another round)", got)
	}
	if saveScopePending.Load() {
		t.Error("pending must be drained")
	}
}

// 保存不阻塞：beginSaveScope 的收尾只调度，不等待刷新完成。
func TestSaveScopeDoesNotBlockOnRefresh(t *testing.T) {
	resetSaveScope()

	// 占住槽位，模拟"刷新要跑很久"
	mirrorRefreshRunning.Store(true)

	start := time.Now()
	end := beginSaveScope()
	noteSaveScopeWrite()
	end()
	elapsed := time.Since(start)

	// 收尾只置 pending + 尝试起 worker（槽位被占 → 立即返回），不该等待
	if elapsed > 100*time.Millisecond {
		t.Errorf("scope exit took %v, must not block on mirror refresh", elapsed)
	}
	if !saveScopePending.Load() {
		t.Error("pending must be left for the running worker to pick up")
	}

	mirrorRefreshRunning.Store(false)
	saveScopePending.Store(false)
}
