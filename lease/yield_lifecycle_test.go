package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 本文件覆盖让贤的仲裁优先级：真实失租 > 让贤、收尾期致命错误与 panic 不吞、
// Stop > 让贤重抢，以及让贤释放失败的语义（见总规范第 3 节）。

// gracefulTerm 是让贤收尾窗口的编排夹具：Handler 在任期 ctx 取消后停在收尾阶段，
// 直到测试关闭 allowExit 才返回，从而让测试能确定性地在窗口内注入第二类信号。
type gracefulChannels struct {
	started    chan struct{}
	graceful   chan struct{}
	allowExit  chan struct{}
	ctxCapture chan context.Context
}

func newGracefulChannels() *gracefulChannels {
	return &gracefulChannels{
		started:    make(chan struct{}, 1),
		graceful:   make(chan struct{}, 1),
		allowExit:  make(chan struct{}),
		ctxCapture: make(chan context.Context, 1),
	}
}

// waitGraceful 在 Handler 进入收尾阶段后返回它收到的 ctx。
func (g *gracefulChannels) waitGraceful(t *testing.T) context.Context {
	t.Helper()
	select {
	case <-g.graceful:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not enter graceful cleanup")
	}
	return <-g.ctxCapture
}

// TestSessionDoneDuringYieldGracefulWins 覆盖优先级 1：让贤收尾窗口内 Session.Done
// 关闭时改判失租（PhaseLost(SESSION_DONE) + OnLost），不走 OnYielded。这要求 watcher
// 在 Handler context 被 Yield 取消后仍然存活（监听 watcherStop 而非 handlerCtx.Done），
// 因此本测试在放行 Handler 退出之前就等待 LOST 事件出现。
func TestSessionDoneDuringYieldGracefulWins(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	g := newGracefulChannels()
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		g.ctxCapture <- ctx
		g.started <- struct{}{}
		<-ctx.Done() // Yield 取消了 context，开始优雅收尾
		log.add("handler graceful cleanup")
		g.graceful <- struct{}{}
		<-g.allowExit // 收尾窗口：测试在此期间关闭 Done
		log.add("handler exiting term=1")
		return nil
	})

	startErr := startAsync(t, server)
	<-g.started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	g.waitGraceful(t)
	session1.lost()
	// Handler 尚未退出，LOST 就必须已发布（watcher 在收尾窗口内仍然监听 Done）。
	waitForEvent(t, log, "T[HELD>LOST SESSION_DONE] term=1")
	if got := server.Snapshot(); got.Phase != PhaseLost {
		t.Fatalf("phase during graceful loss = %s, want LOST", got.Phase)
	}
	close(g.allowExit)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"handler graceful cleanup",
		"T[HELD>LOST SESSION_DONE] term=1",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=SESSION_DONE err=<nil>",
		"handler exiting term=1",
		"T[LOST>RELEASING SESSION_DONE] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

// TestInvalidateDuringYieldGracefulWins 覆盖优先级 1 的另一半：让贤收尾窗口内 Invalidate
// 改判失租（PhaseLost(INVALIDATED) + OnLost + InvalidatableSession.Invalidate）。
func TestInvalidateDuringYieldGracefulWins(t *testing.T) {
	session1 := &invalidatableSession{
		fakeSession: newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}),
	}
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	g := newGracefulChannels()
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newQueuedCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		g.ctxCapture <- ctx
		g.started <- struct{}{}
		<-ctx.Done()
		log.add("handler graceful cleanup")
		g.graceful <- struct{}{}
		<-g.allowExit
		log.add("handler exiting term=1")
		return nil
	})
	session1.note = func(event string) { log.add("%s", event) }

	startErr := startAsync(t, server)
	<-g.started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	termCtx := g.waitGraceful(t)
	if !server.Invalidate(termCtx) {
		t.Fatal("Invalidate during graceful yield = false, want true (loss wins over yield)")
	}
	waitForEvent(t, log, "session invalidated")
	close(g.allowExit)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"handler graceful cleanup",
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
		"session invalidated",
		"handler exiting term=1",
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
	if causes := session1.invalidateCauses(); len(causes) != 1 || !errors.Is(causes[0], ErrClaimInvalidated) {
		t.Fatalf("session Invalidate causes = %v, want exactly one wrapping ErrClaimInvalidated", causes)
	}
}

// TestInvalidatedReturnDuringYieldWins 覆盖：让贤收尾期间 Handler 返回包装
// ErrClaimInvalidated 的错误，finish 第 1 优先级改判失租，不走让贤。
func TestInvalidatedReturnDuringYieldWins(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	started := make(chan struct{}, 1)
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		started <- struct{}{}
		<-ctx.Done()
		return fmt.Errorf("%w: fenced during cleanup", ErrClaimInvalidated)
	})

	startErr := startAsync(t, server)
	<-started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	const cause = "lease: claim invalidated: fenced during cleanup"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>LOST INVALIDATED] term=1 err="+cause,
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err="+cause,
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

// TestFatalErrorDuringYieldGracefulFails 覆盖优先级 2：让贤收尾期间返回真实业务错误
// 时走 PhaseFailed(HANDLER_ERROR) 并释放 Session，绝不被静默吞成让贤。
func TestFatalErrorDuringYieldGracefulFails(t *testing.T) {
	errBoom := errors.New("flush write failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	started := make(chan struct{}, 1)
	var log *eventLog
	server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
		log.add("handler started term=1")
		started <- struct{}{}
		<-ctx.Done()
		return errBoom
	})

	startErr := startAsync(t, server)
	<-started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	err := awaitStart(t, startErr)
	if !errors.Is(err, errBoom) {
		t.Fatalf("Start error = %v, want the fatal cleanup error %v", err, errBoom)
	}
	if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) || !errors.Is(got.LastError, errBoom) {
		t.Fatalf("final snapshot = %+v, want FAILED with no claim and the fatal error", got)
	}
	if !session.isReleased() {
		t.Fatal("session was not released after the fatal cleanup error")
	}
	if stopErr := server.Stop(t.Context()); !errors.Is(stopErr, errBoom) {
		t.Fatalf("Stop error = %v, want the same fatal error", stopErr)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>FAILED HANDLER_ERROR] term=1 err=flush write failed",
		"failed term=1 claim=chainscanner-eth/node-1#1 err=flush write failed",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
	)
}

// TestPanicDuringYieldGracefulFails 覆盖优先级 2 的 panic 分支（含 panic 值本身为
// ErrYield）：致命 panic 绝不能被当成让贤，先发 PhaseFailed 再释放 Session。
func TestPanicDuringYieldGracefulFails(t *testing.T) {
	tests := []struct {
		name       string
		panicValue any
	}{
		{name: "string panic during cleanup", panicValue: "boom during graceful cleanup"},
		{name: "panic with ErrYield", panicValue: ErrYield},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
			started := make(chan struct{}, 1)
			var log *eventLog
			server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
				log.add("handler started term=1")
				started <- struct{}{}
				<-ctx.Done()
				panic(tt.panicValue)
			})

			startErr := startAsync(t, server)
			<-started
			if !server.YieldCurrent() {
				t.Fatal("YieldCurrent = false, want true")
			}
			err := awaitStart(t, startErr)
			if !errors.Is(err, ErrHandlerPanic) {
				t.Fatalf("Start error = %v, want it to wrap ErrHandlerPanic", err)
			}
			if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) {
				t.Fatalf("final snapshot = %+v, want FAILED with no claim (panic must not be treated as yield)", got)
			}
			if !session.isReleased() {
				t.Fatal("session was not released after the panic")
			}
			requireEvents(t, log,
				"T[STARTING>ACQUIRING START] term=0",
				"T[ACQUIRING>HELD ACQUIRED] term=1",
				"acquired term=1 claim=chainscanner-eth/node-1#1",
				"handler started term=1",
				"T[HELD>FAILED HANDLER_ERROR] term=1 err="+formatErr(err),
				"failed term=1 claim=chainscanner-eth/node-1#1 err="+formatErr(err),
				"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
			)
		})
	}
}

// TestLostThenYieldReturnsFalse 覆盖：任期已失租后 Yield / YieldCurrent 一律 false 无副作用。
func TestLostThenYieldReturnsFalse(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	g := newGracefulChannels()
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		g.ctxCapture <- ctx
		g.started <- struct{}{}
		<-ctx.Done()
		g.graceful <- struct{}{}
		<-g.allowExit
		return nil
	})

	startErr := startAsync(t, server)
	<-g.started
	session1.lost()
	termCtx := g.waitGraceful(t)
	waitForEvent(t, log, "T[HELD>LOST SESSION_DONE] term=1")
	if Yield(termCtx) || server.Yield(termCtx) || server.YieldCurrent() {
		t.Error("Yield after loss = true, want false")
	}
	close(g.allowExit)
	waitForEvent(t, log, "handler started term=2")
	if Yield(termCtx) {
		t.Error("Yield with the lost term's context after reacquire = true, want false")
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != 2 {
		t.Fatalf("snapshot = %+v, want HELD with term 2", got)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	if countEvents(log, "yielded term=") != 0 || countEvents(log, "YIELDED") != 0 {
		t.Fatalf("a lost term published a yield: %q", log.events())
	}
}

// waitStopped 轮询等待 Stop 的 stopCh 关闭，使随后的收尾结论确定性地落在“Stop 已到达”。
func waitStopped(t *testing.T, server *Server) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !isClosed(server.stopCh) {
		if time.Now().After(deadline) {
			t.Fatal("stopCh was not closed by Stop")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestStopDuringYieldGracefulCleanRelease 覆盖优先级 3：让贤期间 Stop 到达且释放正常时
// 走 PhaseStopped(STOP)，不触发 OnYielded，Start / Stop 都视为正常停机。
func TestStopDuringYieldGracefulCleanRelease(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	g := newGracefulChannels()
	var log *eventLog
	server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
		log.add("handler started term=1")
		g.ctxCapture <- ctx
		g.started <- struct{}{}
		<-ctx.Done()
		g.graceful <- struct{}{}
		<-g.allowExit
		return nil
	})

	startErr := startAsync(t, server)
	<-g.started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	g.waitGraceful(t)

	stopDone := make(chan error, 1)
	go func() { stopDone <- server.Stop(context.Background()) }()
	waitStopped(t, server)
	close(g.allowExit)

	if err := <-stopDone; err != nil {
		t.Fatalf("Stop error = %v, want nil", err)
	}
	if err := awaitStart(t, startErr); err != nil {
		t.Fatalf("Start error = %v, want nil (clean shutdown wins over yield)", err)
	}
	if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 {
		t.Fatalf("final snapshot = %+v, want STOPPED with term 1", got)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>RELEASING STOP] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=1",
		"stopped term=1",
	)
}

// TestStopDuringYieldReleaseFailureFails 覆盖优先级 3 的释放失败分支：让贤期间 Stop
// 到达，Handler 返回 ErrYield，释放失败时走 PhaseFailed(RELEASE_ERROR)，Start 与 Stop
// 报同一释放错误，且错误里不含 ErrYield。
func TestStopDuringYieldReleaseFailureFails(t *testing.T) {
	releaseErr := errors.New("release unlock failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session.releaseFn = func(context.Context) error { return releaseErr }
	g := newGracefulChannels()
	var log *eventLog
	server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
		log.add("handler started term=1")
		g.ctxCapture <- ctx
		g.started <- struct{}{}
		<-ctx.Done()
		g.graceful <- struct{}{}
		<-g.allowExit
		return ErrYield
	})

	startErr := startAsync(t, server)
	<-g.started
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	g.waitGraceful(t)

	stopDone := make(chan error, 1)
	go func() { stopDone <- server.Stop(context.Background()) }()
	waitStopped(t, server)
	close(g.allowExit)

	startGot := awaitStart(t, startErr)
	var stopGot error
	select {
	case stopGot = <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
	if startGot == nil || !errors.Is(startGot, releaseErr) || !errors.Is(startGot, ErrReleaseFailed) {
		t.Fatalf("Start error = %v, want the release error", startGot)
	}
	if errors.Is(startGot, ErrYield) {
		t.Fatalf("Start error = %v, must not wrap ErrYield", startGot)
	}
	if stopGot != startGot {
		t.Fatalf("Stop error = %v, want the same value Start returned (%v)", stopGot, startGot)
	}
	if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) {
		t.Fatalf("final snapshot = %+v, want FAILED with no claim", got)
	}
	const joined = "lease: release failed | release unlock failed"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>RELEASING STOP] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err="+joined,
		"T[RELEASING>FAILED RELEASE_ERROR] term=1 err="+joined,
		"failed term=1 claim=chainscanner-eth/node-1#1 err="+joined,
	)
}

// TestYieldReleaseFailureWithoutStopReacquires 覆盖优先级 4：未收到 Stop 时释放失败
// 照常记入 Snapshot.LastError 并触发 OnReleased（带释放错误），其余与失租路径一致继续
// 进入下一轮 ACQUIRING（旧锁由 TTL 兜底），不因单次解锁抖动打死进程。
func TestYieldReleaseFailureWithoutStopReacquires(t *testing.T) {
	releaseErr := errors.New("release unlock failed")
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session1.releaseFn = func(context.Context) error { return releaseErr }
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		return ErrYield
	})

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	snap := server.Snapshot()
	if !errors.Is(snap.LastError, releaseErr) || !errors.Is(snap.LastError, ErrReleaseFailed) {
		t.Fatalf("LastError = %v, want the yield release error", snap.LastError)
	}
	if errors.Is(snap.LastError, ErrYield) {
		t.Fatalf("LastError = %v, must not wrap ErrYield", snap.LastError)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	const joined = "lease: release failed | release unlock failed"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
		"released term=1 claim=chainscanner-eth/node-1#1 err="+joined,
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

// TestConcurrentYieldExactlyOneWins 覆盖并发幂等：收尾窗口内多 goroutine 并发
// YieldCurrent / Yield(ctx)，恰好一个成功，其余全部 false。
func TestConcurrentYieldExactlyOneWins(t *testing.T) {
	g1 := newGracefulChannels()
	g2 := newGracefulChannels()
	var (
		log  *eventLog
		runs atomic.Int32
	)
	handler := func(ctx context.Context) error {
		switch runs.Add(1) {
		case 1:
			g1.ctxCapture <- ctx
			g1.started <- struct{}{}
			<-ctx.Done()
			g1.graceful <- struct{}{}
			<-g1.allowExit
			return ctx.Err()
		case 2:
			g2.ctxCapture <- ctx
			g2.started <- struct{}{}
			<-ctx.Done()
			g2.graceful <- struct{}{}
			<-g2.allowExit
			return ctx.Err()
		default:
			<-ctx.Done()
			return ctx.Err()
		}
	}
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	session3 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 3})
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2, session3), handler)

	burst := func(termCtx context.Context) int32 {
		var won atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if server.YieldCurrent() {
					won.Add(1)
				}
				if server.Yield(termCtx) {
					won.Add(1)
				}
				if Yield(termCtx) {
					won.Add(1)
				}
			}()
		}
		wg.Wait()
		return won.Load()
	}

	startErr := startAsync(t, server)
	<-g1.started
	termCtx1 := <-g1.ctxCapture
	if got := burst(termCtx1); got != 1 {
		t.Fatalf("concurrent yield attempts on term 1 succeeded %d times, want exactly 1", got)
	}
	<-g1.graceful
	close(g1.allowExit)

	<-g2.started
	termCtx2 := <-g2.ctxCapture
	if got := burst(termCtx2); got != 1 {
		t.Fatalf("concurrent yield attempts on term 2 succeeded %d times, want exactly 1", got)
	}
	<-g2.graceful
	close(g2.allowExit)

	waitForEvent(t, log, "T[ACQUIRING>HELD ACQUIRED] term=3")
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	if got := countEvents(log, "yielded term="); got != 2 {
		t.Fatalf("yielded callbacks = %d, want 2: %q", got, log.events())
	}
	if got := countEvents(log, "lost term="); got != 0 {
		t.Fatalf("lost callbacks = %d, want 0: %q", got, log.events())
	}
}
