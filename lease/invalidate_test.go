package lease

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// invalidatableSession 是实现了 InvalidatableSession 的可控 Session，记录每次 Invalidate。
type invalidatableSession struct {
	*fakeSession
	// note 在每次 Invalidate 被调用时记一条事件，用来与 Handler 侧的事件排序。
	note func(string)

	invalidateErr error
	mu            sync.Mutex
	causes        []error
}

func (s *invalidatableSession) Invalidate(cause error) error {
	s.mu.Lock()
	s.causes = append(s.causes, cause)
	s.mu.Unlock()
	s.note("session invalidated")
	return s.invalidateErr
}

// invalidateCauses 返回记录到的失租原因。
func (s *invalidatableSession) invalidateCauses() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.causes)
}

// timedCoordinator 在发放 Session 的同时记录每次 Acquire 的时刻。
type timedCoordinator struct {
	*fakeCoordinator
	mu    sync.Mutex
	times []time.Time
}

func (c *timedCoordinator) Acquire(ctx context.Context, resource string) (Session, error) {
	c.mu.Lock()
	c.times = append(c.times, time.Now())
	c.mu.Unlock()
	return c.fakeCoordinator.Acquire(ctx, resource)
}

// acquireTimes 返回每次 Acquire 的时刻。
func (c *timedCoordinator) acquireTimes() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.times)
}

// cancelRacingCoordinator 模拟 Acquire 恰好在 context 取消时才返回 Session。
type cancelRacingCoordinator struct {
	session *fakeSession
	started chan struct{}
}

func (c *cancelRacingCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	close(c.started)
	<-ctx.Done()
	return c.session, nil
}

// queuedCoordinator 按顺序发放传入的 Session，不限定 Session 的具体类型。
type queuedCoordinator struct {
	sessions chan Session
}

func newQueuedCoordinator(sessions ...Session) *queuedCoordinator {
	c := &queuedCoordinator{sessions: make(chan Session, len(sessions)+1)}
	for _, s := range sessions {
		c.sessions <- s
	}
	return c
}

func (c *queuedCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	select {
	case session := <-c.sessions:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestInvalidateAnnouncesLossAndReacquires(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
		stale  context.Context
	)
	handler := func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		stale = ctx
		if !server.Invalidate(ctx) {
			t.Error("Invalidate on the running term = false, want true")
		}
		// 宣告是幂等的，并且返回时 Handler context 已经取消、PhaseLost 已经发布。
		if server.Invalidate(ctx) {
			t.Error("second Invalidate on the same term = true, want false")
		}
		select {
		case <-ctx.Done():
		default:
			t.Error("handler context was not canceled when Invalidate returned")
		}
		if got := server.Snapshot(); got.Phase != PhaseLost {
			t.Errorf("phase when Invalidate returned = %s, want LOST", got.Phase)
		}
		// 返回值不需要包装 ErrClaimInvalidated：宣告本身已经足够触发重抢。
		return errors.New("downstream write rejected")
	}
	server, log = newObservedServer(t, newFakeCoordinator(session1, session2), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	// 旧任期的 ctx 不会误伤新任期。
	if server.Invalidate(stale) {
		t.Error("Invalidate with a finished term's context = true, want false")
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != 2 {
		t.Fatalf("snapshot after stale Invalidate = %+v, want HELD with term 2", got)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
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

func TestInvalidateWithCauseKeepsCause(t *testing.T) {
	errStaleEpoch := errors.New("stale lease epoch 7")
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
	)
	handler := func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		if !server.InvalidateWithCause(ctx, errStaleEpoch) {
			t.Error("InvalidateWithCause on the running term = false, want true")
		}
		<-ctx.Done()
		return ctx.Err()
	}
	server, log = newObservedServer(t, newFakeCoordinator(session1, session2), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	const cause = "lease: claim invalidated: stale lease epoch 7"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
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
	// 原因保留在最近一次失租迁移与 LastError 里，且外层一定包装哨兵。
	lost := log.snapshotTransitions()[2]
	if !errors.Is(lost.Err, ErrClaimInvalidated) || !errors.Is(lost.Err, errStaleEpoch) {
		t.Fatalf("LOST transition err = %v, want it to wrap both ErrClaimInvalidated and the cause", lost.Err)
	}
	if last := server.Snapshot().LastError; !errors.Is(last, errStaleEpoch) {
		t.Fatalf("LastError = %v, want it to keep the invalidation cause", last)
	}
}

func TestInvalidationCauseAlwaysWrapsSentinel(t *testing.T) {
	wrapped := fmt.Errorf("%w: already wrapped", ErrClaimInvalidated)
	plain := errors.New("stale epoch")
	tests := []struct {
		name  string
		cause error
		want  string
	}{
		{name: "nil falls back to the sentinel", cause: nil, want: "lease: claim invalidated"},
		{name: "already wrapped is kept as is", cause: wrapped, want: wrapped.Error()},
		{name: "other causes are wrapped once", cause: plain, want: "lease: claim invalidated: stale epoch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := invalidationCause(tt.cause)
			if !errors.Is(got, ErrClaimInvalidated) || got.Error() != tt.want {
				t.Fatalf("invalidationCause() = %q, want %q wrapping ErrClaimInvalidated", got, tt.want)
			}
		})
	}
	if got := invalidationCause(plain); !errors.Is(got, plain) {
		t.Fatalf("invalidationCause() = %v, want it to keep the original cause", got)
	}
}

func TestHandlerReturningErrClaimInvalidatedReacquires(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		log  *eventLog
		runs atomic.Int32
	)
	handler := func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		claim, err := RequireClaim(ctx)
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: epoch %d rejected by downstream", ErrClaimInvalidated, claim.Epoch)
	}
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	const cause = "lease: claim invalidated: epoch 1 rejected by downstream"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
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

// TestLostTermDoesNotFailOnHandlerError 覆盖 Issue #42 的第 4 项：失租判定先于失败判定。
// 失租伴随下游写错时走 LOST -> RELEASING -> ACQUIRING，绝不误发 PhaseFailed。
func TestLostTermDoesNotFailOnHandlerError(t *testing.T) {
	writeErr := errors.New("downstream write rejected")
	tests := []struct {
		name    string
		handler func(context.Context, *fakeSession) error
	}{
		{
			name: "handler error after observing the loss",
			handler: func(ctx context.Context, _ *fakeSession) error {
				<-ctx.Done()
				return writeErr
			},
		},
		{
			// Done 在 Handler 运行期间关闭，但 Handler 先于 watcher 返回：
			// 返回后的同步复查必须把它判定为失租。
			name: "handler error returned as Done closes",
			handler: func(_ context.Context, session *fakeSession) error {
				session.lost()
				return writeErr
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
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
				return tt.handler(ctx, session1)
			})

			startErr := startAsync(t, server)
			waitForEvent(t, log, "handler started term=1")
			session1.lost()
			waitForEvent(t, log, "handler started term=2")
			stopServer(t, server)
			_ = awaitStart(t, startErr)

			events := log.events()
			if got := slices.Index(events, "handler started term=2"); got < 0 {
				t.Fatalf("Server did not reacquire after the loss: %q", events)
			}
			requireEvents(t, log,
				"T[STARTING>ACQUIRING START] term=0",
				"T[ACQUIRING>HELD ACQUIRED] term=1",
				"acquired term=1 claim=chainscanner-eth/node-1#1",
				"handler started term=1",
				"T[HELD>LOST SESSION_DONE] term=1",
				"lost term=1 claim=chainscanner-eth/node-1#1 reason=SESSION_DONE err=<nil>",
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
		})
	}
}

func TestInvalidateIgnoresUnboundOrForeignContext(t *testing.T) {
	// 1) ctx 没有绑定任期：没有 Claim，或只有 Claim 而没有任期控制器。方法与包级函数都返回 false。
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	hold := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	server, log := newObservedServer(t, newFakeCoordinator(session), hold)
	startErr := startAsync(t, server)
	waitForEvent(t, log, "T[ACQUIRING>HELD ACQUIRED] term=1")

	for _, invalidate := range []func(context.Context) bool{server.Invalidate, Invalidate} {
		if invalidate(context.Background()) {
			t.Error("Invalidate with a plain context = true, want false")
		}
		if invalidate(WithClaim(context.Background(), session.Claim())) {
			t.Error("Invalidate with a context that only carries a Claim = true, want false")
		}
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != 1 {
		t.Fatalf("unbound Invalidate changed the running term: %+v, want HELD with term 1", got)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	// 2) ctx 绑定的是另一个 Server 的任期：方法只认自己的 Server，包级函数认任期所属的 Server。
	first := make(chan context.Context, 1)
	second := make(chan context.Context, 1)
	serverA, logA := newObservedServer(t, newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})),
		func(ctx context.Context) error {
			first <- ctx
			<-ctx.Done()
			return ctx.Err()
		})
	serverB, logB := newObservedServer(t, newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})),
		func(ctx context.Context) error {
			second <- ctx
			<-ctx.Done()
			return ctx.Err()
		})
	startA, startB := startAsync(t, serverA), startAsync(t, serverB)
	ctxA, ctxB := <-first, <-second

	if serverA.Invalidate(ctxB) || serverB.Invalidate(ctxA) {
		t.Error("Invalidate with another Server's term context = true, want false")
	}
	if gotA, gotB := serverA.Snapshot(), serverB.Snapshot(); gotA.Phase != PhaseHeld || gotB.Phase != PhaseHeld {
		t.Fatalf("a foreign method Invalidate changed a term: A %s, B %s", gotA.Phase, gotB.Phase)
	}
	// 包级函数不需要 *Server：拿着 A 的任期 ctx 调用，失租的是 A，B 不受影响。
	if !Invalidate(ctxA) {
		t.Error("package-level Invalidate with server A's term context = false, want true")
	}
	if got := serverB.Snapshot(); got.Phase != PhaseHeld {
		t.Fatalf("package-level Invalidate on A changed B: phase = %s, want HELD", got.Phase)
	}
	if serverB.Invalidate(ctxA) {
		t.Error("Invalidate with the finished term of another Server = true, want false")
	}
	// 等 REACQUIRE 发布之后再 Stop：否则 Stop 可能落在任期 1 的释放阶段，走的是另一条合法路径。
	waitForEvent(t, logA, "T[RELEASING>ACQUIRING REACQUIRE] term=1")
	stopServer(t, serverA)
	stopServer(t, serverB)
	_ = awaitStart(t, startA)
	_ = awaitStart(t, startB)
	requireEvents(t, logA,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
		"T[LOST>RELEASING INVALIDATED] term=1",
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

func TestInvalidatableSessionIsNotifiedBeforeHandlerCancellation(t *testing.T) {
	newSession := func() *invalidatableSession {
		return &invalidatableSession{fakeSession: newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})}
	}
	t.Run("notified once before cancellation", func(t *testing.T) {
		session1 := newSession()
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var (
			server *Server
			log    *eventLog
			runs   atomic.Int32
		)
		handler := func(ctx context.Context) error {
			if runs.Add(1) > 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			server.Invalidate(ctx)
			<-ctx.Done()
			log.add("handler canceled")
			return ctx.Err()
		}
		server, log = newObservedServer(t, newQueuedCoordinator(session1, session2), handler)
		session1.note = func(event string) { log.add("%s", event) }

		startErr := startAsync(t, server)
		// 等任期 2 持锁之后再 Stop：否则 Stop 可能落在任期 1 的释放阶段，走的是另一条合法路径。
		waitForEvent(t, log, "acquired term=2")
		stopServer(t, server)
		_ = awaitStart(t, startErr)

		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
			"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
			"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
			"session invalidated",
			"handler canceled",
			"T[LOST>RELEASING INVALIDATED] term=1",
			"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
			"T[RELEASING>ACQUIRING REACQUIRE] term=1",
			"T[ACQUIRING>HELD ACQUIRED] term=2",
			"acquired term=2 claim=chainscanner-eth/node-1#2",
			"T[HELD>RELEASING STOP] term=2",
			"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
			"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
			"stopped term=2",
		)
		causes := session1.invalidateCauses()
		if len(causes) != 1 || !errors.Is(causes[0], ErrClaimInvalidated) {
			t.Fatalf("session Invalidate causes = %v, want exactly one wrapping ErrClaimInvalidated", causes)
		}
	})

	t.Run("invalidate error joins the release result", func(t *testing.T) {
		session1 := newSession()
		session1.invalidateErr = errors.New("heartbeat stop failed")
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var (
			server *Server
			log    *eventLog
			runs   atomic.Int32
		)
		handler := func(ctx context.Context) error {
			if runs.Add(1) > 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return fmt.Errorf("%w: fenced", ErrClaimInvalidated)
		}
		server, log = newObservedServer(t, newQueuedCoordinator(session1, session2), handler)
		session1.note = func(string) {}

		startErr := startAsync(t, server)
		waitForEvent(t, log, "T[LOST>RELEASING INVALIDATED] term=1")
		released := fmt.Sprintf("released term=1 claim=%s err=%s", formatClaim(session1.Claim()),
			"lease: release failed | session invalidate: heartbeat stop failed")
		waitForEvent(t, log, released)
		stopServer(t, server)
		_ = awaitStart(t, startErr)
	})

	t.Run("not notified when the coordinator reports the loss", func(t *testing.T) {
		session1 := newSession()
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		noted := atomic.Int32{}
		session1.note = func(string) { noted.Add(1) }
		var runs atomic.Int32
		server, log := newObservedServer(t, newQueuedCoordinator(session1, session2), func(ctx context.Context) error {
			if runs.Add(1) > 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			<-ctx.Done()
			return ctx.Err()
		})

		startErr := startAsync(t, server)
		waitForEvent(t, log, "T[ACQUIRING>HELD ACQUIRED] term=1")
		session1.lost()
		stopServer(t, server)
		_ = awaitStart(t, startErr)

		if got := noted.Load(); got != 0 {
			t.Fatalf("session Invalidate was called %d times after Session.Done, want 0", got)
		}
	})
}

func TestWithInvalidateCooldownDelaysReacquire(t *testing.T) {
	const cooldown = 60 * time.Millisecond
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := &timedCoordinator{fakeCoordinator: newFakeCoordinator(session1, session2)}
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
	)
	handler := func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		server.Invalidate(ctx)
		<-ctx.Done()
		return nil
	}
	server, log = newObservedServer(t, coord, handler, WithInvalidateCooldown(cooldown))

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
	// 冷却从发布 RELEASING -> ACQUIRING 开始，到下一次 Acquire 之前结束。
	if elapsed := times[1].Sub(reacquireAt); elapsed < cooldown {
		t.Fatalf("second Acquire started %v after RELEASING -> ACQUIRING, want at least %v", elapsed, cooldown)
	}
	if countEvents(log, "T[ACQUIRING>HELD ACQUIRED] term=2") != 1 {
		t.Fatalf("server did not reacquire after the cooldown: %q", log.events())
	}
}

func TestStopInterruptsInvalidateCooldown(t *testing.T) {
	coord := newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
	var (
		server *Server
		log    *eventLog
	)
	handler := func(ctx context.Context) error {
		server.Invalidate(ctx)
		<-ctx.Done()
		return nil
	}
	server, log = newObservedServer(t, coord, handler, WithInvalidateCooldown(time.Hour))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "T[RELEASING>ACQUIRING REACQUIRE] term=1")
	if got := server.Snapshot(); got.Phase != PhaseAcquiring {
		t.Fatalf("phase during the cooldown = %s, want ACQUIRING", got.Phase)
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
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
}

func TestWithInvalidateCooldownOption(t *testing.T) {
	newServer := func(opts ...Option) *options {
		o := defaultOptions()
		for _, opt := range opts {
			opt(o)
		}
		return o
	}
	if got := newServer().invalidateCooldown; got != defaultInvalidateCooldown {
		t.Fatalf("default invalidate cooldown = %s, want %s", got, defaultInvalidateCooldown)
	}
	const custom = 5 * time.Second
	if got := newServer(WithInvalidateCooldown(custom)).invalidateCooldown; got != custom {
		t.Fatalf("invalidate cooldown = %s, want %s", got, custom)
	}
	// 0 显式关闭固定冷却（只剩下的退避仍然生效，见 invalidation_backoff_test.go）；负值被忽略。
	if got := newServer(WithInvalidateCooldown(0)).invalidateCooldown; got != 0 {
		t.Fatalf("explicit zero invalidate cooldown = %s, want 0", got)
	}
	if got := newServer(WithInvalidateCooldown(-time.Second)).invalidateCooldown; got != defaultInvalidateCooldown {
		t.Fatalf("negative invalidate cooldown = %s, want the default %s", got, defaultInvalidateCooldown)
	}
}

func TestConcurrentInvalidatePublishesSingleLoss(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	var server *Server
	var accepted atomic.Int32
	handler := func(ctx context.Context) error {
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if server.Invalidate(ctx) {
					accepted.Add(1)
				}
			}()
		}
		wg.Wait()
		<-ctx.Done()
		return ctx.Err()
	}
	server, log := newObservedServer(t, newFakeCoordinator(session), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "T[RELEASING>ACQUIRING REACQUIRE] term=1")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	if got := accepted.Load(); got != 1 {
		t.Fatalf("Invalidate accepted %d times, want exactly 1", got)
	}
	if got := countEvents(log, "T[HELD>LOST INVALIDATED] term=1"); got != 1 {
		t.Fatalf("LOST transitions = %d, want 1: %q", got, log.events())
	}
	if got := countEvents(log, "lost term=1 "); got != 1 {
		t.Fatalf("OnLost callbacks = %d, want 1: %q", got, log.events())
	}
}

// TestLostDuringStop 覆盖 Issue #42 的第 6 项：失租期间恰逢 Stop 时的收尾语义。
// Handler 的返回值由失租解释、不决定终态；只有非取消的释放错误才让服务落入 PhaseFailed，
// 并且 Start 与 Stop 返回同一个错误。
func TestLostDuringStop(t *testing.T) {
	const claim = "claim=chainscanner-eth/node-1#1"
	t.Run("release failure fails the Server consistently", func(t *testing.T) {
		releaseErr := errors.New("release failed")
		server, log, startErr, stopErr := loseWhileStopping(t, releaseErr)

		if startErr == nil || !errors.Is(startErr, releaseErr) || !errors.Is(startErr, ErrReleaseFailed) {
			t.Fatalf("Start error = %v, want the release error", startErr)
		}
		if stopErr != startErr {
			t.Fatalf("Stop error = %v, want the same value Start returned (%v)", stopErr, startErr)
		}
		if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) {
			t.Fatalf("final snapshot = %+v, want FAILED with no claim", got)
		}
		const joined = "downstream write rejected | lease: release failed | release failed"
		// RELEASE_ERROR 与 HANDLER_ERROR 一致：FAILED 携带该任期的 Claim 发布，Start 与 Stop 返回同一个错误。
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 "+claim,
			"T[HELD>LOST SESSION_DONE] term=1",
			"lost term=1 "+claim+" reason=SESSION_DONE err=<nil>",
			"T[LOST>RELEASING SESSION_DONE] term=1",
			"released term=1 "+claim+" err=lease: release failed | release failed",
			"T[RELEASING>FAILED RELEASE_ERROR] term=1 err="+joined,
			"failed term=1 "+claim+" err="+joined,
		)
	})

	t.Run("clean release is a clean shutdown", func(t *testing.T) {
		server, log, startErr, stopErr := loseWhileStopping(t, nil)

		if startErr != nil {
			t.Fatalf("Start error = %v, want nil (the loss explains the Handler error)", startErr)
		}
		if stopErr != nil {
			t.Fatalf("Stop error = %v, want nil", stopErr)
		}
		if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 || got.Claim != (Claim{}) {
			t.Fatalf("final snapshot = %+v, want STOPPED with term 1 and no claim", got)
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 "+claim,
			"T[HELD>LOST SESSION_DONE] term=1",
			"lost term=1 "+claim+" reason=SESSION_DONE err=<nil>",
			"T[LOST>RELEASING SESSION_DONE] term=1",
			"released term=1 "+claim+" err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1",
			"stopped term=1",
		)
	})
}

// TestAlreadyLostSessionSkipsHeldAndKeepsTerm 覆盖 Issue #42 的第 2 项：
// 拿到时即已失效的 Session 不发布假 HELD，也不消耗任期号。
func TestAlreadyLostSessionSkipsHeldAndKeepsTerm(t *testing.T) {
	dead := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	dead.lost() // Acquire 返回之前租约就已经丢了
	next := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
	)
	server, log = newObservedServer(t, newFakeCoordinator(dead, next), func(ctx context.Context) error {
		runs.Add(1)
		log.add("handler started term=%d", server.Snapshot().Term)
		<-ctx.Done()
		return ctx.Err()
	})

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=1")
	stopServer(t, server)
	_ = awaitStart(t, startErr)

	if got := runs.Load(); got != 1 {
		t.Fatalf("handler runs = %d, want 1 (a dead-on-arrival session must not run the Handler)", got)
	}
	if !dead.isReleased() || !next.isReleased() {
		t.Fatal("both sessions must be released")
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>LOST SESSION_DONE] term=0",
		"lost term=0 claim=chainscanner-eth/node-1#1 reason=SESSION_DONE err=<nil>",
		"T[LOST>RELEASING SESSION_DONE] term=0",
		"released term=0 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#2",
		"handler started term=1",
		"T[HELD>RELEASING STOP] term=1",
		"released term=1 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
}

// TestStopRacingAcquireSkipsHeld 覆盖 Issue #42 的第 2 项的另一半：
// 停机恰逢 Acquire 返回 Session 时不发布 HELD，直接释放后停机。
func TestStopRacingAcquireSkipsHeld(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	coord := &cancelRacingCoordinator{session: session, started: make(chan struct{})}
	server, log := newObservedServer(t, coord, func(context.Context) error {
		t.Error("Handler must not run when Stop races Acquire")
		return nil
	})

	startErr := startAsync(t, server)
	<-coord.started
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if !session.isReleased() {
		t.Fatal("the session returned by the racing Acquire was not released")
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>RELEASING STOP] term=0",
		"released term=0 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=0 err=context canceled",
		"stopped term=0",
	)
}

// countEvents 统计日志中以 prefix 开头的事件次数。
func countEvents(log *eventLog, prefix string) int {
	count := 0
	for _, event := range log.events() {
		if strings.HasPrefix(event, prefix) {
			count++
		}
	}
	return count
}

// loseWhileStopping 把“失租期间恰逢 Stop”的交错顺序钉死，并交回 Start / Stop 的结果：
// 先等 Handler 观察到 ctx 被 Stop 取消（此时任期尚未失租；Stop 的信号是经 goroutine 异步
// 传到主循环的，不能靠 stopCh 关闭来判断），再制造失租并放行 Handler。
func loseWhileStopping(t *testing.T, releaseErr error) (server *Server, log *eventLog, startErr, stopErr error) {
	t.Helper()
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session.releaseFn = func(context.Context) error { return releaseErr }
	started := make(chan struct{}, 1)
	handlerCanceled := make(chan struct{}, 1)
	allowReturn := make(chan struct{})
	server, log = newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		handlerCanceled <- struct{}{}
		<-allowReturn
		// 失租伴随下游写错：它解释不了终态，只有释放错误才行。
		return errors.New("downstream write rejected")
	})

	startDone := startAsync(t, server)
	<-started
	stopDone := make(chan error, 1)
	go func() { stopDone <- server.Stop(t.Context()) }()
	<-handlerCanceled
	session.lost()
	close(allowReturn)

	startErr = awaitStart(t, startDone)
	select {
	case stopErr = <-stopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
	return server, log, startErr, stopErr
}
