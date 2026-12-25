package lease

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chainValueKey 是链式执行测试在 ctx 里传递的序号值键。
type chainValueKey struct{}

// syncRenewKey 是同步续锁端到端测试里透传续约闭包的键。
type syncRenewKey struct{}

// errSyncRenewLost 是同步续约确认失租时返回的错误。
var errSyncRenewLost = errors.New("sync renew confirmed lease lost")

// handlerStart 是 Handler 把交给测试协程的观察结果。
type handlerStart struct {
	claim    Claim
	claimErr error
	ctx      context.Context
}

// TestTermContextFuncsChainInOrderAndNilSkipped 覆盖多次注册的链式执行：按注册顺序依次
// 执行，WithTermContext(nil) 被忽略，回调返回 nil 时沿用前一个 ctx；首个回调拿到的
// ctx 已经携带当前任期 Claim，但尚未绑定任期控制器。
func TestTermContextFuncsChainInOrderAndNilSkipped(t *testing.T) {
	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 7}
	session := newFakeSession(claim)
	var (
		order             []string
		callbackClaim     Claim
		callbackSession   Session
		callbackHadTermOK bool
	)
	first := func(ctx context.Context, s Session) context.Context {
		order = append(order, "first")
		callbackClaim, _ = ClaimFromContext(ctx)
		callbackSession = s
		callbackHadTermOK = ctx.Value(termContextKey{}) != nil
		return context.WithValue(ctx, chainValueKey{}, 1)
	}
	returnsNil := func(ctx context.Context, _ Session) context.Context {
		order = append(order, "nil")
		return nil
	}
	second := func(ctx context.Context, _ Session) context.Context {
		order = append(order, "second")
		return context.WithValue(ctx, chainValueKey{}, ctx.Value(chainValueKey{}).(int)+1)
	}
	handler := func(ctx context.Context) error {
		if got := ctx.Value(chainValueKey{}).(int); got != 2 {
			return fmt.Errorf("chained ctx value = %d, want 2", got)
		}
		got, err := RequireClaim(ctx)
		if err != nil || got != claim {
			return fmt.Errorf("handler claim = %+v err = %v, want %+v", got, err, claim)
		}
		return nil
	}
	server, err := NewServer(newFakeCoordinator(session), testResource, handler,
		WithBackoff(NoBackoff()),
		WithTermContext(nil),
		WithTermContext(first),
		WithTermContext(returnsNil),
		WithTermContext(second),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !slices.Equal(order, []string{"first", "nil", "second"}) {
		t.Fatalf("term context callback order = %q, want [first nil second]", order)
	}
	if callbackClaim != claim {
		t.Fatalf("first callback claim = %+v, want %+v", callbackClaim, claim)
	}
	if callbackSession != Session(session) {
		t.Fatalf("first callback session = %v, want the held session", callbackSession)
	}
	if callbackHadTermOK {
		t.Fatal("first callback ctx already carries a term controller, want none before the outer wrap")
	}
	if !session.isReleased() {
		t.Fatal("session was not released after the handler completed")
	}
}

// TestTermContextFuncNotCalledForSkippedTerms 覆盖调用时机：拿到即失效、或拿到时父
// ctx 已取消（releaseUnheld 路径）的任期不触发钩子；OnAcquired 回调期间才失效或才取消
// 的任期同样不触发；真正启动 Handler 的任期（含失租重抢后的新任期）严格触发一次。
func TestTermContextFuncNotCalledForSkippedTerms(t *testing.T) {
	t.Run("already lost unheld session", func(t *testing.T) {
		lostSession := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		lostSession.lost()
		nextSession := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var calls, runs atomic.Int32
		server, _ := newObservedServer(t, newFakeCoordinator(lostSession, nextSession),
			func(context.Context) error { runs.Add(1); return nil },
			WithTermContext(func(ctx context.Context, _ Session) context.Context {
				calls.Add(1)
				return ctx
			}))
		if err := server.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if calls.Load() != 1 || runs.Load() != 1 {
			t.Fatalf("term context calls = %d, handler runs = %d, want exactly 1 each (only the valid term)",
				calls.Load(), runs.Load())
		}
		if !lostSession.isReleased() || !nextSession.isReleased() {
			t.Fatal("both sessions must be released")
		}
	})

	t.Run("already canceled unheld session", func(t *testing.T) {
		claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
		session := newFakeSession(claim)
		// cancelRacingCoordinator 在父 ctx 取消时才把 Session 返回给 Server，
		// 模拟“Acquire 与取消竞速、拿到 Session 时父 ctx 已取消”：任期走
		// releaseUnheld 停机路径，不消耗任期号、不触发钩子与 Handler。
		coord := &cancelRacingCoordinator{session: session, started: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls, runs atomic.Int32
		server, log := newObservedServer(t, coord, func(context.Context) error {
			runs.Add(1)
			return nil
		}, WithTermContext(func(ctx context.Context, _ Session) context.Context {
			calls.Add(1)
			return ctx
		}))

		startErr := make(chan error, 1)
		go func() { startErr <- server.Start(ctx) }()
		<-coord.started
		cancel()
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 0 || runs.Load() != 0 {
			t.Fatalf("term context calls = %d, handler runs = %d, want 0 each", calls.Load(), runs.Load())
		}
		if !session.isReleased() {
			t.Fatal("session taken with an already-canceled parent ctx was not released")
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>RELEASING STOP] term=0",
			"released term=0 claim="+formatClaim(claim)+" err=<nil>",
			"T[RELEASING>STOPPED STOP] term=0 err=context canceled",
			"stopped term=0",
		)
	})

	t.Run("lost during OnAcquired", func(t *testing.T) {
		session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var (
			server *Server
			log    *eventLog
			calls  atomic.Int32
			runs   atomic.Int32
		)
		server, log = newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
			runs.Add(1)
			log.add("handler started term=%d", server.Snapshot().Term)
			<-ctx.Done()
			return ctx.Err()
		}, WithObserver(Observer{OnAcquired: func(term uint64, _ Claim) {
			if term == 1 {
				session1.lost()
			}
		}}), WithTermContext(func(ctx context.Context, _ Session) context.Context {
			calls.Add(1)
			return ctx
		}))

		startErr := startAsync(t, server)
		waitForEvent(t, log, "handler started term=2")
		stopServer(t, server)
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 1 || runs.Load() != 1 {
			t.Fatalf("term context calls = %d, handler runs = %d, want exactly 1 each (only term 2)",
				calls.Load(), runs.Load())
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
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

	t.Run("canceled during OnAcquired", func(t *testing.T) {
		claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
		session := newFakeSession(claim)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls, runs atomic.Int32
		server, log := newObservedServer(t, newFakeCoordinator(session), func(context.Context) error {
			runs.Add(1)
			return nil
		}, WithObserver(Observer{OnAcquired: func(uint64, Claim) { cancel() }}),
			WithTermContext(func(ctx context.Context, _ Session) context.Context {
				calls.Add(1)
				return ctx
			}))

		startErr := make(chan error, 1)
		go func() { startErr <- server.Start(ctx) }()
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 0 || runs.Load() != 0 {
			t.Fatalf("term context calls = %d, handler runs = %d, want 0 each", calls.Load(), runs.Load())
		}
		if !session.isReleased() {
			t.Fatal("the session of the canceled term was not released")
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim="+formatClaim(claim),
			"T[HELD>RELEASING STOP] term=1",
			"released term=1 claim="+formatClaim(claim)+" err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
			"stopped term=1",
		)
	})
}

// badTermContext 是错误实现的钩子：返回非派生自父 ctx 的 Background，并试图用
// WithClaim 把 Claim 覆盖成错误值。外层保护必须让这两件事都不产生效果。
func badTermContext(counter *atomic.Int32) TermContextFunc {
	return func(context.Context, Session) context.Context {
		counter.Add(1)
		return WithClaim(context.Background(), Claim{Resource: "wrong", Owner: "wrong", Epoch: 99})
	}
}

// TestTermContextNonDerivedContextProtections 覆盖非派生 ctx 防护：错误 Claim 被外层
// 还原、Invalidate 照常工作、Session.Done 关闭与 Stop / Start ctx 取消照常取消
// handlerCtx，且 Stop 不会被误判为失租。
func TestTermContextNonDerivedContextProtections(t *testing.T) {
	t.Run("claim restored and invalidate works", func(t *testing.T) {
		session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var calls atomic.Int32
		starts := make(chan handlerStart, 2)
		server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
			claim, err := RequireClaim(ctx)
			starts <- handlerStart{claim: claim, claimErr: err, ctx: ctx}
			<-ctx.Done()
			return ctx.Err()
		}, WithTermContext(badTermContext(&calls)))

		startErr := startAsync(t, server)
		first := <-starts
		if first.claimErr != nil || first.claim != session1.Claim() {
			t.Fatalf("first handler claim = %+v err = %v, want %+v restored by the outer wrap",
				first.claim, first.claimErr, session1.Claim())
		}
		if !Invalidate(first.ctx) {
			t.Fatal("package-level Invalidate on the Background-derived handler ctx = false, want true")
		}
		second := <-starts
		if second.claimErr != nil || second.claim != session2.Claim() {
			t.Fatalf("second handler claim = %+v err = %v, want %+v", second.claim, second.claimErr, session2.Claim())
		}
		if !server.Invalidate(second.ctx) {
			t.Fatal("Server.Invalidate on the Background-derived handler ctx = false, want true")
		}
		waitForEvent(t, log, "released term=2")
		stopServer(t, server)
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("term context calls = %d, want 2 (one per started term)", calls.Load())
		}
		if !hasEvent(log, "lost term=1 claim="+formatClaim(session1.Claim())+" reason=INVALIDATED") ||
			!hasEvent(log, "lost term=2 claim="+formatClaim(session2.Claim())+" reason=INVALIDATED") {
			t.Fatalf("want both terms lost via INVALIDATED, events = %q", log.events())
		}
	})

	t.Run("session done cancels handler ctx", func(t *testing.T) {
		session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var calls, runs atomic.Int32
		started := make(chan struct{}, 2)
		server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
			runs.Add(1)
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, WithTermContext(badTermContext(&calls)))

		startErr := startAsync(t, server)
		<-started
		session1.lost()
		<-started // 第二任期 Handler 已启动：第一任期的 ctx 必已被取消并重抢成功
		stopServer(t, server)
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 2 || runs.Load() != 2 {
			t.Fatalf("term context calls = %d, handler runs = %d, want 2 each", calls.Load(), runs.Load())
		}
		if !hasEvent(log, "lost term=1 claim="+formatClaim(session1.Claim())+" reason=SESSION_DONE err=<nil>") {
			t.Fatalf("want term 1 lost via SESSION_DONE, events = %q", log.events())
		}
	})

	t.Run("stop cancels handler ctx without losing the term", func(t *testing.T) {
		claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
		session := newFakeSession(claim)
		var calls atomic.Int32
		started := make(chan struct{}, 1)
		server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, WithTermContext(badTermContext(&calls)))

		startErr := startAsync(t, server)
		<-started
		stopServer(t, server)
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("term context calls = %d, want 1", calls.Load())
		}
		// Stop 只取消 handlerCtx、不判失租：没有 LOST，收尾走 RELEASING(STOP) -> STOPPED。
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim="+formatClaim(claim),
			"T[HELD>RELEASING STOP] term=1",
			"released term=1 claim="+formatClaim(claim)+" err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
			"stopped term=1",
		)
	})

	t.Run("start ctx cancellation cancels handler ctx", func(t *testing.T) {
		claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
		session := newFakeSession(claim)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls atomic.Int32
		started := make(chan struct{}, 1)
		server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, WithTermContext(badTermContext(&calls)))

		startErr := make(chan error, 1)
		go func() { startErr <- server.Start(ctx) }()
		<-started
		cancel()
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("term context calls = %d, want 1", calls.Load())
		}
		if hasEvent(log, "lost term=") {
			t.Fatalf("Start ctx cancellation was misjudged as lease loss, events = %q", log.events())
		}
		if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 {
			t.Fatalf("final snapshot = %+v, want STOPPED with term 1", got)
		}
	})
}

// TestTermContextFuncPanicFailsTerm 覆盖钩子 panic 恢复：非 error 与 error 两种 panic 值
// 都被恢复成包装 ErrHandlerPanic 的错误，先发布 PhaseFailed、再正常 Release、不泄漏租约，
// Handler 不运行。
func TestTermContextFuncPanicFailsTerm(t *testing.T) {
	errBoom := errors.New("boom")
	tests := []struct {
		name       string
		panicValue any
		wrapped    error
	}{
		{name: "error value stays in the chain", panicValue: fmt.Errorf("wrapped: %w", errBoom), wrapped: errBoom},
		{name: "non-error value", panicValue: "boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 3}
			session := newFakeSession(claim)
			var calls, runs atomic.Int32
			server, log := newObservedServer(t, newFakeCoordinator(session), func(context.Context) error {
				runs.Add(1)
				return nil
			}, WithTermContext(func(context.Context, Session) context.Context {
				calls.Add(1)
				panic(tt.panicValue)
			}))

			err := server.Start(t.Context())
			if !errors.Is(err, ErrHandlerPanic) {
				t.Fatalf("Start error = %v, want it to wrap ErrHandlerPanic", err)
			}
			if tt.wrapped != nil && !errors.Is(err, tt.wrapped) {
				t.Fatalf("Start error = %v, want it to keep the panic value %v in its chain", err, tt.wrapped)
			}
			if !strings.Contains(err.Error(), "term_context_test.go") {
				t.Fatalf("Start error carries no stack of the panicking TermContextFunc:\n%v", err)
			}
			if calls.Load() != 1 || runs.Load() != 0 {
				t.Fatalf("term context calls = %d, handler runs = %d, want 1 and 0", calls.Load(), runs.Load())
			}
			if !session.isReleased() {
				t.Fatal("session was not released after the TermContextFunc panic")
			}
			requireEvents(t, log,
				"T[STARTING>ACQUIRING START] term=0",
				"T[ACQUIRING>HELD ACQUIRED] term=1",
				"acquired term=1 claim="+formatClaim(claim),
				"T[HELD>FAILED HANDLER_ERROR] term=1 err="+formatErr(err),
				"failed term=1 claim="+formatClaim(claim)+" err="+formatErr(err),
				"released term=1 claim="+formatClaim(claim)+" err=<nil>",
			)
			if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) || !errors.Is(got.LastError, ErrHandlerPanic) {
				t.Fatalf("final snapshot = %+v, want FAILED with no claim and the panic error", got)
			}
			if stopErr := server.Stop(t.Context()); !errors.Is(stopErr, ErrHandlerPanic) {
				t.Fatalf("Stop error = %v, want the same panic error Start returned", stopErr)
			}
		})
	}
}

// TestTermContextFuncPanicAfterSessionDoneLosesTerm 覆盖钩子期间 Session.Done 已经关闭
// 又 panic 的竞态：cancel 尚未绑定时 finish 判定失租（不 nil 解引用、不误发 FAILED），
// 与 Handler 在失租任期上 panic 的既有语义一致，随后重抢新任期。
func TestTermContextFuncPanicAfterSessionDoneLosesTerm(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		server *Server
		log    *eventLog
		calls  atomic.Int32
		runs   atomic.Int32
	)
	server, log = newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		runs.Add(1)
		log.add("handler started term=%d", server.Snapshot().Term)
		<-ctx.Done()
		return ctx.Err()
	}, WithTermContext(func(ctx context.Context, session Session) context.Context {
		if calls.Add(1) == 1 {
			session1.lost() // 钩子执行期间 Done 已关闭（cancel 尚未绑定）
			panic("boom")   // 随即 panic：必须走失租仲裁而非 nil 解引用
		}
		return ctx
	}))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if calls.Load() != 2 || runs.Load() != 1 {
		t.Fatalf("term context calls = %d, handler runs = %d, want 2 and 1", calls.Load(), runs.Load())
	}
	if !session1.isReleased() || !session2.isReleased() {
		t.Fatal("both sessions must be released (no leaked lease)")
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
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
}

// syncRenewSession 是不启后台续约协程的 Session：Renew 只在被主循环同步调用时执行，
// 累计到 failAt 次时确认失租——关闭自身 Done 并返回错误。
type syncRenewSession struct {
	claim     Claim
	doneCh    chan struct{}
	closeOnce sync.Once
	released  atomic.Int32
	renewMu   sync.Mutex
	renews    int
	failAt    int
}

// newSyncRenewSession 构造同步续约 Session，failAt 非正表示永不确认失租。
func newSyncRenewSession(claim Claim, failAt int) *syncRenewSession {
	return &syncRenewSession{claim: claim, doneCh: make(chan struct{}), failAt: failAt}
}

// Claim 返回该任期的凭证。
func (s *syncRenewSession) Claim() Claim { return s.claim }

// Done 在续约确认失租时关闭。
func (s *syncRenewSession) Done() <-chan struct{} { return s.doneCh }

// Release 标记该 Session 已释放。
func (s *syncRenewSession) Release(context.Context) error {
	s.released.Store(1)
	return nil
}

// Renew 同步续约一次；达到 failAt 时确认失租。
func (s *syncRenewSession) Renew(ctx context.Context) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.renewMu.Lock()
	s.renews++
	count := s.renews
	s.renewMu.Unlock()
	if s.failAt > 0 && count >= s.failAt {
		s.lost()
		return 0, errSyncRenewLost
	}
	return time.Minute, nil
}

// lost 关闭 Done，模拟续约确认失租。
func (s *syncRenewSession) lost() { s.closeOnce.Do(func() { close(s.doneCh) }) }

// isReleased 报告 Release 是否已被调用。
func (s *syncRenewSession) isReleased() bool { return s.released.Load() == 1 }

// renewCount 返回累计续约次数。
func (s *syncRenewSession) renewCount() int {
	s.renewMu.Lock()
	defer s.renewMu.Unlock()
	return s.renews
}

// syncRenewCoordinator 按队列发放同步续约 Session，不起任何后台协程。
type syncRenewCoordinator struct {
	sessions chan Session
}

// newSyncRenewCoordinator 用给定的 Session 构造协调器。
func newSyncRenewCoordinator(sessions ...*syncRenewSession) *syncRenewCoordinator {
	ch := make(chan Session, len(sessions))
	for _, s := range sessions {
		ch <- s
	}
	return &syncRenewCoordinator{sessions: ch}
}

// Acquire 返回下一个 Session 或 ctx 的错误。
func (c *syncRenewCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	select {
	case s := <-c.sessions:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestSyncRenewMainLoopReacquiresAfterConfirmedLoss 是端到端集成测试：“无后台续约
// 协程 + 主协程同步续锁 + 失租重抢”范式——协调器不启后台协程，组装处通过
// WithTermContext 注入受控续约闭包（不透传原始 Session），Handler 主循环步进执行并
// 同步续约，续约确认失租时关闭 Session.Done()。Handler 直接 return err（不等
// ctx.Done()），termControl.finish 零竞态复查 Done 后按失租重抢且不误发 PhaseFailed，
// 并成功接管下一任期。
func TestSyncRenewMainLoopReacquiresAfterConfirmedLoss(t *testing.T) {
	session1 := newSyncRenewSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}, 3)
	session2 := newSyncRenewSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2}, 0)
	var (
		log          *eventLog
		builderCalls atomic.Int32
		handlerRuns  atomic.Int32
		steps        atomic.Int32
	)
	handler := func(ctx context.Context) error {
		run := handlerRuns.Add(1)
		// 组装处只注入了 Renew 方法值：拿到的是受控续约闭包，而不是原始 Session。
		renew, ok := ctx.Value(syncRenewKey{}).(func(context.Context) (time.Duration, error))
		if !ok {
			return fmt.Errorf("sync renew closure missing from the term ctx (got %T)", ctx.Value(syncRenewKey{}))
		}
		for step := 1; ; step++ {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond):
			}
			steps.Add(1)
			log.add("step run=%d step=%d", run, step)
			if _, err := renew(ctx); err != nil {
				// 续约确认失租：Session.Done 已同步关闭，直接 return err 即可。
				// termControl.finish 会零竞态复查 Done 已关闭、按失租重抢，
				// 不会把该错误误判为 PhaseFailed（下方的断言正是验证这一点）。
				return err
			}
		}
	}
	server, lg := newObservedServer(t, newSyncRenewCoordinator(session1, session2), handler,
		WithTermContext(func(ctx context.Context, session Session) context.Context {
			builderCalls.Add(1)
			syncSession, ok := session.(*syncRenewSession)
			if !ok {
				return ctx
			}
			// 只透传 Renew 方法值这一受控子能力，不向下透传原始 Session。
			return context.WithValue(ctx, syncRenewKey{}, syncSession.Renew)
		}))
	log = lg

	startErr := startAsync(t, server)
	waitForEvent(t, log, "step run=2 step=2")
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled (stopped on term 2)", err)
	}

	if builderCalls.Load() != 2 || handlerRuns.Load() != 2 {
		t.Fatalf("term context calls = %d, handler runs = %d, want 2 each (one per term)",
			builderCalls.Load(), handlerRuns.Load())
	}
	if got := session1.renewCount(); got != 3 {
		t.Fatalf("term 1 renews = %d, want 3 (third renew confirmed the loss)", got)
	}
	if got := session2.renewCount(); got < 2 {
		t.Fatalf("term 2 renews = %d, want at least 2", got)
	}
	if !session1.isReleased() || !session2.isReleased() {
		t.Fatal("both sessions must be released")
	}
	if got := steps.Load(); got < 5 {
		t.Fatalf("total steps = %d, want at least 5 (3 on term 1 + 2 on term 2)", got)
	}
	lostTerm1 := 0
	for _, event := range log.events() {
		if strings.Contains(event, "FAILED") {
			t.Fatalf("unexpected FAILED event in the sync-renew flow: %q, events = %q", event, log.events())
		}
		if strings.HasPrefix(event, "lost term=1 ") {
			lostTerm1++
		}
	}
	if lostTerm1 != 1 || !hasEvent(log, "lost term=1 claim="+formatClaim(session1.Claim())+" reason=SESSION_DONE err=<nil>") {
		t.Fatalf("want exactly one SESSION_DONE loss for term 1, events = %q", log.events())
	}
	if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 2 {
		t.Fatalf("final snapshot = %+v, want STOPPED with term 2", got)
	}
}

// TestTermContextBackgroundUnderContention 在 -race 下覆盖并发安全：钩子返回
// context.Background() 的任期里，Session.Done 关闭、包级与 Server 级 Invalidate、
// Snapshot/FinalErr 读取、过期 ctx 的 Invalidate 与 Stop 并发交错，builder 与
// Handler 仍严格 1:1 同步，状态机不变量成立。
func TestTermContextBackgroundUnderContention(t *testing.T) {
	const lostTerms = 12
	coord := &stressCoordinator{}
	started := make(chan *fakeSession, lostTerms+1)
	ctxs := make(chan context.Context, lostTerms+1)
	var runs, builderCalls atomic.Int32
	handler := func(ctx context.Context) error {
		runs.Add(1)
		ctxs <- ctx
		coord.mu.Lock()
		session := coord.current
		coord.mu.Unlock()
		started <- session
		<-ctx.Done()
		return ctx.Err()
	}
	server, log := newObservedServer(t, coord, handler,
		WithTermContext(badTermContext(&builderCalls)))

	startErr := startAsync(t, server)
	var staleCtx context.Context
	for term := 1; term <= lostTerms; term++ {
		session := <-started
		handlerCtx := <-ctxs
		if staleCtx == nil {
			staleCtx = handlerCtx
		}
		// 四个 goroutine 同时以不同方式宣判当前任期失租：只有一个生效。
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				session.lost()
				_ = Invalidate(handlerCtx)
				_ = server.Invalidate(handlerCtx)
				_ = server.Snapshot()
			}()
		}
		wg.Wait()
	}
	<-started
	<-ctxs

	stopHammer := make(chan struct{})
	var spin sync.WaitGroup
	for range 4 {
		spin.Add(1)
		go func() {
			defer spin.Done()
			for {
				select {
				case <-stopHammer:
					return
				default:
				}
				// 过期任期的 ctx 只能空转返回 false，不会误伤最后任期。
				_ = Invalidate(staleCtx)
				_ = server.Invalidate(staleCtx)
				_ = server.Snapshot()
				_ = server.FinalErr()
				runtime.Gosched()
			}
		}()
	}
	stopServer(t, server)
	close(stopHammer)
	spin.Wait()

	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if builderCalls.Load() != lostTerms+1 || runs.Load() != lostTerms+1 {
		t.Fatalf("term context calls = %d, handler runs = %d, want %d each",
			builderCalls.Load(), runs.Load(), lostTerms+1)
	}
	assertStateMachineInvariants(t, log, lostTerms)
}
