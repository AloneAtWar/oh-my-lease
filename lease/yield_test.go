package lease

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// TestYieldSentinelReacquiresWithoutLoss 覆盖让贤入口 1（顶层返回包装 ErrYield）：
// 完整序列 HELD -> RELEASING(YIELDED) -> OnYielded -> OnReleased -> ACQUIRING(REACQUIRE)
// -> HELD，不进 PhaseLost、不触发 OnLost、不污染 LastError / FinalErr。
func TestYieldSentinelReacquiresWithoutLoss(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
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
		// Handler 已自行完成收尾落盘；此刻 Session 尚未被释放或宣告失租。
		log.add("handler cleanup sessionInvalidates=0 released=%v", session1.isReleased())
		return fmt.Errorf("step down after flush: %w", ErrYield)
	})

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	if got := server.Snapshot(); got.LastError != nil {
		t.Fatalf("LastError after yield = %v, want nil (ErrYield must not pollute it)", got.LastError)
	}
	if got := server.FinalErr(); got != nil {
		t.Fatalf("FinalErr after yield = %v, want nil (ErrYield must not pollute it)", got)
	}
	if countEvents(log, "lost term=") != 0 || countEvents(log, "T[HELD>LOST") != 0 {
		t.Fatalf("yield published a loss: %q", log.events())
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"handler cleanup sessionInvalidates=0 released=false",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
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
	if !session1.isReleased() {
		t.Fatal("yielded session was not released after the Handler exited")
	}
}

// TestYieldDoesNotInvalidateSession 覆盖 InvalidatableSession 在优雅让贤期间绝不被调用
// Invalidate：只有 Handler 退出后被 Server 正常 Release。
func TestYieldDoesNotInvalidateSession(t *testing.T) {
	session1 := &invalidatableSession{
		fakeSession: newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}),
	}
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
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
		log.add("handler cleanup sessionInvalidates=%d", len(session1.invalidateCauses()))
		return ErrYield
	})
	session1.note = func(event string) { log.add("%s", event) }

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	if causes := session1.invalidateCauses(); len(causes) != 0 {
		t.Fatalf("session Invalidate was called %d times during a graceful yield, want 0: %v", len(causes), causes)
	}
	if !session1.isReleased() {
		t.Fatal("session was not released after the yielding Handler exited")
	}
	// 收尾时刻的计数为 0 且全程没有 session invalidated 事件，仅 Handler 退出后 Release。
	if got := countEvents(log, "session invalidated"); got != 0 {
		t.Fatalf("session invalidated events = %d, want 0: %q", got, log.events())
	}
	if countEvents(log, "handler cleanup sessionInvalidates=0") != 1 {
		t.Fatalf("cleanup-time invalidate count not recorded as 0: %q", log.events())
	}
}

// TestYieldViaContextFunctions 覆盖让贤入口 2：包级 Yield（含 WithoutCancel 派生）与
// Server.Yield；重复让贤、过期任期 ctx 调用都返回 false 且不误伤新任期。
func TestYieldViaContextFunctions(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	session3 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 3})
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
		stale  context.Context
	)
	handler := func(ctx context.Context) error {
		switch runs.Add(1) {
		case 1:
			stale = ctx
			log.add("handler started term=1")
			// 深层组件只拿得到 ctx，用 WithoutCancel 派生触发让贤。
			if !Yield(context.WithoutCancel(ctx)) {
				t.Error("package-level Yield(WithoutCancel) on the running term = false, want true")
			}
			if Yield(ctx) {
				t.Error("second Yield on the same term = true, want false (already yielding)")
			}
			select {
			case <-ctx.Done():
			default:
				t.Error("handler context was not canceled when Yield returned")
			}
			// 让贤只是置位并通知收尾：尚未发布迁移，Phase 仍是 HELD，不是 LOST。
			if got := server.Snapshot(); got.Phase != PhaseHeld {
				t.Errorf("phase when Yield returned = %s, want HELD (yield must not publish LOST/RELEASING early)", got.Phase)
			}
			return nil
		case 2:
			log.add("handler started term=2")
			if !server.Yield(ctx) {
				t.Error("Server.Yield on the running term = false, want true")
			}
			<-ctx.Done()
			return ctx.Err()
		default:
			log.add("handler started term=3")
			<-ctx.Done()
			return ctx.Err()
		}
	}
	server, log = newObservedServer(t, newFakeCoordinator(session1, session2, session3), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=3")
	// 过期任期的 ctx 不会误伤新任期。
	if Yield(stale) || server.Yield(stale) {
		t.Error("Yield with a finished term's context = true, want false")
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != 3 {
		t.Fatalf("snapshot after stale Yield = %+v, want HELD with term 3", got)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING YIELDED] term=2",
		"yielded term=2 claim=chainscanner-eth/node-1#2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=2",
		"T[ACQUIRING>HELD ACQUIRED] term=3",
		"acquired term=3 claim=chainscanner-eth/node-1#3",
		"handler started term=3",
		"T[HELD>RELEASING STOP] term=3",
		"released term=3 claim=chainscanner-eth/node-1#3 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=3 err=context canceled",
		"stopped term=3",
	)
}

// TestServerYieldRejectsForeignContext 覆盖 Server.Yield 只认本 Server 的任期：
// 其他 Server 的任期 ctx 返回 false 且无副作用，包级 Yield 则认任期所属的 Server。
func TestServerYieldRejectsForeignContext(t *testing.T) {
	capture := func(ch chan<- context.Context) Handler {
		return func(ctx context.Context) error {
			ch <- ctx
			<-ctx.Done()
			return ctx.Err()
		}
	}
	ctxA := make(chan context.Context, 1)
	ctxB := make(chan context.Context, 1)
	serverA, logA := newObservedServer(t, newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})), capture(ctxA))
	serverB, logB := newObservedServer(t, newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})), capture(ctxB))

	startA, startB := startAsync(t, serverA), startAsync(t, serverB)
	termCtxA, termCtxB := <-ctxA, <-ctxB

	if serverA.Yield(termCtxB) || serverB.Yield(termCtxA) {
		t.Error("Server.Yield with another Server's term context = true, want false")
	}
	if Yield(context.Background()) || serverA.Yield(context.Background()) {
		t.Error("Yield with an unbound context = true, want false")
	}
	if gotA, gotB := serverA.Snapshot(), serverB.Snapshot(); gotA.Phase != PhaseHeld || gotB.Phase != PhaseHeld {
		t.Fatalf("a foreign Yield changed a term: A %s, B %s, want both HELD", gotA.Phase, gotB.Phase)
	}
	// 包级函数不需要 *Server：拿着 A 的任期 ctx 调用，让贤的是 A，B 不受影响。
	if !Yield(termCtxA) {
		t.Error("package-level Yield with server A's term context = false, want true")
	}
	if got := serverB.Snapshot(); got.Phase != PhaseHeld {
		t.Fatalf("package-level Yield on A changed B: phase = %s, want HELD", got.Phase)
	}
	// 等 REACQUIRE 发布之后再 Stop A：否则 Stop 可能落在任期 1 的释放阶段。
	waitForEvent(t, logA, "T[RELEASING>ACQUIRING REACQUIRE] term=1")
	stopServer(t, serverA)
	stopServer(t, serverB)
	_ = awaitStart(t, startA)
	_ = awaitStart(t, startB)
	requireEvents(t, logA,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
	requireEvents(t, logB,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>RELEASING STOP] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
}

// TestYieldCurrentReacquires 覆盖让贤入口 3：控制面 YieldCurrent 命中活跃任期，
// 重复调用以及过期任期都返回 false。
func TestYieldCurrentReacquires(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	started := make(chan struct{}, 2)
	ctxs := make(chan context.Context, 2)
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		term := runs.Add(1)
		ctxs <- ctx
		log.add("handler started term=%d", term)
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})

	if server.YieldCurrent() {
		t.Error("YieldCurrent before Start = true, want false (no active term)")
	}
	startErr := startAsync(t, server)
	<-started // 任期 1 的 Handler 正在运行
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent on the active term = false, want true")
	}
	if server.YieldCurrent() {
		t.Error("second YieldCurrent = true, want false (already yielding or already ended)")
	}
	<-started // 任期 2 已重抢并运行
	stale := <-ctxs
	if Yield(stale) || server.Yield(stale) {
		t.Error("Yield with the yielded term's context = true, want false")
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != 2 {
		t.Fatalf("snapshot after stale Yield = %+v, want HELD with term 2", got)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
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

// TestYieldCurrentWithoutActiveTerm 覆盖非持锁阶段的安全性：STARTING、ACQUIRING、
// STOPPED 时 YieldCurrent 一律返回 false 且无副作用。
func TestYieldCurrentWithoutActiveTerm(t *testing.T) {
	coord := newBlockingCoordinator()
	server, log := newObservedServer(t, coord, func(context.Context) error { return nil })

	if server.YieldCurrent() {
		t.Error("YieldCurrent in STARTING = true, want false")
	}
	startErr := startAsync(t, server)
	<-coord.started // 已进入 ACQUIRING 并挂在 Acquire 上，尚无活跃任期
	if server.YieldCurrent() {
		t.Error("YieldCurrent in ACQUIRING = true, want false")
	}
	if got := server.Snapshot(); got.Phase != PhaseAcquiring {
		t.Fatalf("phase = %s, want ACQUIRING", got.Phase)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	if server.YieldCurrent() {
		t.Error("YieldCurrent in STOPPED = true, want false")
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>STOPPED STOP] term=0 err=context canceled",
		"stopped term=0",
	)
}

// TestYieldResetsInvalidationStreak 覆盖让贤对连续失租退避的复位：连续两次 Invalidate
// 后 Yield 一次，再 Invalidate 时退避回到 attempt 0；Yield 本身不调用 Backoff。
func TestYieldResetsInvalidationStreak(t *testing.T) {
	coord := &stressCoordinator{}
	var (
		server *Server
		log    *eventLog
	)
	backoff := &recordingBackoff{note: func(attempt int) {
		log.add("backoff attempt=%d phase=%s", attempt, server.Snapshot().Phase)
	}}
	handler := func(ctx context.Context) error {
		term := server.Snapshot().Term
		log.add("handler started term=%d", term)
		switch term {
		case 1, 2, 4:
			return fmt.Errorf("%w: fenced by downstream", ErrClaimInvalidated)
		case 3:
			return ErrYield
		default:
			<-ctx.Done()
			return ctx.Err()
		}
	}
	server, log = newObservedServer(t, coord, handler, WithBackoff(backoff))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=5")
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}

	const cause = "lease: claim invalidated: fenced by downstream"
	claim := func(term int) string { return fmt.Sprintf("chainscanner-eth/node-1#%d", term) }
	invalidated := func(term int, attempt int) []string {
		return []string{
			fmt.Sprintf("T[ACQUIRING>HELD ACQUIRED] term=%d", term),
			fmt.Sprintf("acquired term=%d claim=%s", term, claim(term)),
			fmt.Sprintf("handler started term=%d", term),
			fmt.Sprintf("T[HELD>LOST INVALIDATED] term=%d err=%s", term, cause),
			fmt.Sprintf("lost term=%d claim=%s reason=INVALIDATED err=%s", term, claim(term), cause),
			fmt.Sprintf("T[LOST>RELEASING INVALIDATED] term=%d", term),
			fmt.Sprintf("released term=%d claim=%s err=<nil>", term, claim(term)),
			fmt.Sprintf("T[RELEASING>ACQUIRING REACQUIRE] term=%d", term),
			fmt.Sprintf("backoff attempt=%d phase=ACQUIRING", attempt),
		}
	}
	want := []string{"T[STARTING>ACQUIRING START] term=0"}
	want = append(want, invalidated(1, 0)...)
	want = append(want, invalidated(2, 1)...)
	want = append(want,
		"T[ACQUIRING>HELD ACQUIRED] term=3",
		"acquired term=3 claim="+claim(3),
		"handler started term=3",
		"T[HELD>RELEASING YIELDED] term=3",
		"yielded term=3 claim="+claim(3),
		"released term=3 claim="+claim(3)+" err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=3",
	)
	want = append(want, invalidated(4, 0)...)
	want = append(want,
		"T[ACQUIRING>HELD ACQUIRED] term=5",
		"acquired term=5 claim="+claim(5),
		"handler started term=5",
		"T[HELD>RELEASING STOP] term=5",
		"released term=5 claim="+claim(5)+" err=<nil>",
		"T[RELEASING>STOPPED STOP] term=5 err=context canceled",
		"stopped term=5",
	)
	requireEvents(t, log, want...)
	// 退避只发生在宣告失租之后（attempt 0、1、让贤复位后重新 0），让贤本身不退避。
	if got := backoff.waitedAttempts(); !slices.Equal(got, []int{0, 1, 0}) {
		t.Fatalf("backoff attempts = %v, want [0 1 0]", got)
	}
}

// TestYieldCooldownDelaysReacquireWithoutBackoff 覆盖 WithYieldCooldown 的固定冷却：
// 让贤释放后在 ACQUIRING 等待冷却再 Acquire，且不叠加 Backoff 退避。
func TestYieldCooldownDelaysReacquireWithoutBackoff(t *testing.T) {
	const cooldown = 60 * time.Millisecond
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := &timedCoordinator{fakeCoordinator: newFakeCoordinator(session1, session2)}
	backoff := &recordingBackoff{}
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, coord, func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		return ErrYield
	}, WithBackoff(backoff), WithYieldCooldown(cooldown))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	times := coord.acquireTimes()
	if len(times) != 2 {
		t.Fatalf("Acquire calls = %d, want 2", len(times))
	}
	var reacquireAt time.Time
	for _, tr := range log.snapshotTransitions() {
		if tr.Prev.Phase == PhaseReleasing && tr.Next.Phase == PhaseAcquiring {
			reacquireAt = tr.Next.Since
		}
	}
	if elapsed := times[1].Sub(reacquireAt); elapsed < cooldown-timerSlack {
		t.Fatalf("second Acquire started %v after RELEASING -> ACQUIRING, want at least ~%v of yield cooldown", elapsed, cooldown)
	}
	if got := backoff.waitedAttempts(); len(got) != 0 {
		t.Fatalf("yield cooldown stacked Backoff waits %v, want none", got)
	}
	if countEvents(log, "yielded term=1 ") != 1 {
		t.Fatalf("OnYielded events = %d, want 1: %q", countEvents(log, "yielded term=1 "), log.events())
	}
}

// TestStopInterruptsYieldCooldown 覆盖冷却期的 Stop：立即打断冷却进 PhaseStopped，
// 不再发出 Acquire，YieldCurrent 在冷却期返回 false。
func TestStopInterruptsYieldCooldown(t *testing.T) {
	coord := newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
	server, log := newObservedServer(t, coord, func(context.Context) error {
		return ErrYield
	}, WithYieldCooldown(time.Hour))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "T[RELEASING>ACQUIRING REACQUIRE] term=1")
	if got := server.Snapshot(); got.Phase != PhaseAcquiring {
		t.Fatalf("phase during the yield cooldown = %s, want ACQUIRING", got.Phase)
	}
	if server.YieldCurrent() {
		t.Error("YieldCurrent during the yield cooldown = true, want false (no active term)")
	}
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if got := coord.acquireCount.Load(); got != 1 {
		t.Fatalf("Acquire calls = %d, want 1 (the cooldown must not issue another Acquire)", got)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>RELEASING YIELDED] term=1",
		"yielded term=1 claim=chainscanner-eth/node-1#1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
}

// TestObserverOnlyOnYieldedRegisters 覆盖 Observer.isEmpty 纳入 OnYielded：
// 只注册 OnYielded 的观测者不能被当作空观测者丢弃。
func TestObserverOnlyOnYieldedRegisters(t *testing.T) {
	var yielded atomic.Int32
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var runs atomic.Int32
	server, err := NewServer(newFakeCoordinator(session1, session2), testResource, func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		return ErrYield
	}, WithBackoff(NoBackoff()), WithYieldCooldown(0),
		WithObserver(Observer{OnYielded: func(uint64, Claim) { yielded.Add(1) }}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if len(server.observers) != 1 {
		t.Fatalf("registered observers = %d, want 1 (OnYielded-only observer must not be dropped)", len(server.observers))
	}

	startErr := startAsync(t, server)
	deadline := time.Now().Add(5 * time.Second)
	for yielded.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("OnYielded was not called for an OnYielded-only observer")
		}
		time.Sleep(time.Millisecond)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	if got := yielded.Load(); got != 1 {
		t.Fatalf("OnYielded calls = %d, want 1", got)
	}
}

func TestWithYieldCooldownOption(t *testing.T) {
	newOpts := func(opts ...Option) *options {
		o := defaultOptions()
		for _, opt := range opts {
			opt(o)
		}
		return o
	}
	if got := newOpts().yieldCooldown; got != defaultYieldCooldown {
		t.Fatalf("default yield cooldown = %s, want %s", got, defaultYieldCooldown)
	}
	if defaultYieldCooldown != time.Second {
		t.Fatalf("defaultYieldCooldown = %s, want 1s", defaultYieldCooldown)
	}
	const custom = 5 * time.Second
	if got := newOpts(WithYieldCooldown(custom)).yieldCooldown; got != custom {
		t.Fatalf("yield cooldown = %s, want %s", got, custom)
	}
	// 0 显式关闭固定等待；负值被忽略保持默认。
	if got := newOpts(WithYieldCooldown(0)).yieldCooldown; got != 0 {
		t.Fatalf("explicit zero yield cooldown = %s, want 0", got)
	}
	if got := newOpts(WithYieldCooldown(-time.Second)).yieldCooldown; got != defaultYieldCooldown {
		t.Fatalf("negative yield cooldown = %s, want the default %s", got, defaultYieldCooldown)
	}
}

// TestTermControlYieldArbitration 直接驱动 termControl，逐条钉死 finish 的仲裁优先级：
// ErrClaimInvalidated > Session.Done > ErrHandlerPanic > 让贤收尾结论 > 顶层 ErrYield。
func TestTermControlYieldArbitration(t *testing.T) {
	errBoom := errors.New("boom")
	wrappedYield := fmt.Errorf("flush done: %w", ErrYield)
	wrappedInvalidated := fmt.Errorf("%w: fenced", ErrClaimInvalidated)

	assertYielded := func(t *testing.T, f *termFixture) {
		t.Helper()
		lost, _, _ := f.control.outcome()
		if lost {
			t.Error("outcome lost = true, want false for a yielded term")
		}
		if !f.control.isYielded() {
			t.Error("isYielded = false, want true")
		}
		f.assertNoLoss()
	}
	assertExited := func(t *testing.T, f *termFixture) {
		t.Helper()
		lost, _, _ := f.control.outcome()
		if lost || f.control.isYielded() {
			t.Errorf("outcome = (lost %t, yielded %t), want neither (termExited)", lost, f.control.isYielded())
		}
		f.assertNoLoss()
	}

	t.Run("yield then finish nil", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		if !f.control.yield() {
			t.Fatal("yield on the active term = false, want true")
		}
		if f.control.yield() {
			t.Error("second yield = true, want false")
		}
		if f.ctx.Err() == nil {
			t.Error("handler context not canceled by yield")
		}
		f.control.finish(nil)
		assertYielded(t, f)
	})

	t.Run("yield then finish cancel only", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		f.control.finish(context.Canceled)
		assertYielded(t, f)
	})

	t.Run("yield then finish ErrYield", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		f.control.finish(wrappedYield)
		assertYielded(t, f)
	})

	t.Run("active finish ErrYield", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.finish(wrappedYield)
		assertYielded(t, f)
	})

	t.Run("yield then finish ErrClaimInvalidated loses", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		f.control.finish(wrappedInvalidated)
		f.assertOutcome(true, LostReasonInvalidated)
		if f.control.isYielded() {
			t.Error("isYielded = true, want false when loss wins")
		}
		f.assertSingleLoss(LostReasonInvalidated, "lease: claim invalidated: fenced")
	})

	t.Run("yield then lose session done", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		if !f.control.lose(LostReasonSessionDone, nil) {
			t.Fatal("lose(SessionDone) during graceful yield = false, want true")
		}
		f.control.finish(nil)
		f.assertOutcome(true, LostReasonSessionDone)
		f.assertSingleLoss(LostReasonSessionDone, "<nil>")
	})

	t.Run("yield then finish fatal error exits", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		f.control.finish(errBoom)
		assertExited(t, f)
	})

	t.Run("yield then finish panic error exits", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.yield()
		f.control.finish(panicError(ErrYield))
		assertExited(t, f)
	})

	t.Run("active finish panic of ErrYield exits", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.finish(panicError(ErrYield))
		assertExited(t, f)
	})

	t.Run("active finish panic of ErrClaimInvalidated loses as before", func(t *testing.T) {
		// 既有契约：panic 值是 ErrClaimInvalidated 时 errors.Is 同样成立，按失租处理，
		// 不因 panic 而改判 FAILED（见 handler_panic_test 的既有行为）。
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		f.control.finish(panicError(wrappedInvalidated))
		lost, reason, _ := f.control.outcome()
		if !lost || reason != LostReasonInvalidated {
			t.Fatalf("outcome = (lost %t, reason %s), want lost with INVALIDATED", lost, reason)
		}
	})

	t.Run("lose then yield is rejected", func(t *testing.T) {
		f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
		if !f.control.lose(LostReasonSessionDone, nil) {
			t.Fatal("lose = false, want true")
		}
		if f.control.yield() {
			t.Error("yield after loss = true, want false")
		}
		f.assertSingleLoss(LostReasonSessionDone, "<nil>")
	})

	t.Run("setCancel after yield cancels immediately", func(t *testing.T) {
		// 边界：YieldCurrent 在 cancel 绑定之前命中（cancel 仍是 nil），setCancel 必须
		// 在持有 mu 时发现 termYielding 并立即调用新绑定的 cancel，不漏取消。
		session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		server, _ := newObservedServer(t, newFakeCoordinator(), func(context.Context) error { return nil })
		control := newTermControl(server, session.Claim(), session)
		server.enterHeld(session.Claim(), control)
		if !control.yield() {
			t.Fatal("yield before setCancel = false, want true")
		}
		var canceled atomic.Bool
		control.setCancel(func() { canceled.Store(true) })
		if !canceled.Load() {
			t.Error("setCancel did not cancel immediately for a yielding term")
		}
		if !control.isYielding() {
			t.Error("isYielding = false, want true")
		}
	})

	t.Run("runHandler does not start handler on an already-yielding term", func(t *testing.T) {
		// 边界的另一半：有效性复查发现已在让贤的任期时不启动 Handler，按让贤终结。
		var runs atomic.Int32
		session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		server, log := newObservedServer(t, newFakeCoordinator(), func(context.Context) error {
			runs.Add(1)
			return nil
		})
		control := newTermControl(server, session.Claim(), session)
		server.enterHeld(session.Claim(), control)
		if !control.yield() {
			t.Fatal("yield = false, want true")
		}
		if err := server.runHandler(t.Context(), control); err != nil {
			t.Fatalf("runHandler error = %v, want nil", err)
		}
		if got := runs.Load(); got != 0 {
			t.Fatalf("handler runs = %d, want 0 on an already-yielding term", got)
		}
		if !control.isYielded() {
			t.Error("isYielded = false, want true after runHandler")
		}
		requireEvents(t, log,
			"T[STARTING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
		)
	})
}
