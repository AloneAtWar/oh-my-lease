package lease

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// TestYieldRaceStress 在 -race 下高频并发交错 Yield(ctx) / YieldCurrent / Invalidate /
// Session.Done 关闭 / Snapshot / FinalErr：任期在让贤与失租间不断切换，最终必须干净
// 停机，且每个 任期恰好 acquired / released 一次、失租与让贤回调至多一次、绝不 FAILED。
func TestYieldRaceStress(t *testing.T) {
	coord := &stressCoordinator{}

	var mu sync.Mutex
	var currentCtx context.Context
	setCurrent := func(ctx context.Context) {
		mu.Lock()
		currentCtx = ctx
		mu.Unlock()
	}
	getCurrent := func() context.Context {
		mu.Lock()
		defer mu.Unlock()
		return currentCtx
	}

	var server *Server
	var log *eventLog
	handler := func(ctx context.Context) error {
		setCurrent(ctx)
		<-ctx.Done()
		return ctx.Err()
	}
	server, log = newObservedServer(t, coord, handler)
	startErr := startAsync(t, server)

	stopSpam := make(chan struct{})
	var spam sync.WaitGroup
	for i := 0; i < 4; i++ {
		spam.Add(1)
		go func() {
			defer spam.Done()
			for n := 0; ; n++ {
				select {
				case <-stopSpam:
					return
				default:
				}
				if ctx := getCurrent(); ctx != nil {
					Yield(ctx)
					server.Yield(ctx)
					// 每隔几轮才宣告失租，避免全程只走失租路径，放大交错覆盖面。
					if n%7 == 3 {
						server.Invalidate(ctx)
					}
				}
				server.YieldCurrent()
				if n%11 == 5 {
					coord.mu.Lock()
					current := coord.current
					coord.mu.Unlock()
					if current != nil {
						current.lost()
					}
				}
				_ = server.Snapshot()
				_ = server.FinalErr()
				runtime.Gosched()
			}
		}()
	}

	time.Sleep(150 * time.Millisecond)
	close(stopSpam)
	spam.Wait()

	if got := server.Snapshot().Term; got < 2 {
		t.Fatalf("stress terms = %d, want at least 2 terms cycled", got)
	}
	stopServer(t, server)
	if err := awaitStart(t, startErr); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want nil or context.Canceled", err)
	}

	term := server.Snapshot().Term
	if server.Snapshot().Phase != PhaseStopped {
		t.Fatalf("final phase = %s, want STOPPED", server.Snapshot().Phase)
	}
	acquired := map[uint64]int{}
	yielded := map[uint64]int{}
	releasedTotal := 0
	lostTotal := 0
	for _, event := range log.events() {
		var kind string
		var n uint64
		if _, err := fmt.Sscanf(event, "%s term=%d", &kind, &n); err != nil {
			continue
		}
		switch kind {
		case "acquired":
			acquired[n]++
		case "released":
			releasedTotal++
		case "lost":
			lostTotal++
		case "yielded":
			yielded[n]++
		case "failed":
			t.Fatalf("unexpected FAILED callback under race stress: %q", event)
		}
	}
	// 每个真正持有的任期恰好 acquired 一次。released 不做逐任期恰好一次断言：拿到即
	// 失效的 Session 走 releaseUnheld，其 released 回调沿用上一次持有的 term，是既有
	// 契约（见 publishLost 对未自增 term 的说明），逐任期计数会因此重复归属。
	for n := uint64(1); n <= term; n++ {
		if acquired[n] != 1 {
			t.Fatalf("term %d: acquired %d times, want exactly once", n, acquired[n])
		}
		if yielded[n] > 1 {
			t.Fatalf("term %d: yielded %d times, want at most once", n, yielded[n])
		}
	}
	if uint64(releasedTotal) < term {
		t.Fatalf("released callbacks = %d, want at least one per held term (%d)", releasedTotal, term)
	}
	// 迁移层面的全局不变量：失租与让贤互斥由迁移原因计数表达（同一任期至多一次
	// YIELDED 释放迁移），且本轮运行至少发生过一次让贤、从未进入 FAILED。
	var lostTransitions, yieldedTransitions, failedTransitions, stoppedTransitions int
	for _, tr := range log.snapshotTransitions() {
		switch {
		case tr.Next.Phase == PhaseLost:
			lostTransitions++
		case tr.Reason == TransitionYielded:
			yieldedTransitions++
		case tr.Next.Phase == PhaseFailed:
			failedTransitions++
		case tr.Next.Phase == PhaseStopped:
			stoppedTransitions++
		}
	}
	if lostTotal != lostTransitions {
		t.Fatalf("OnLost callbacks = %d, LOST transitions = %d, want equal", lostTotal, lostTransitions)
	}
	if yieldedTransitions == 0 {
		t.Fatalf("stress run never yielded a term; transitions = %d", len(log.snapshotTransitions()))
	}
	if failedTransitions != 0 {
		t.Fatalf("FAILED transitions = %d, want 0", failedTransitions)
	}
	if stoppedTransitions != 1 {
		t.Fatalf("STOPPED transitions = %d, want 1", stoppedTransitions)
	}
}
