package lease

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// eventLog 按发生顺序把观测回调记成可比较的字符串，并在每个回调内调用 Snapshot：
// 既验证回调内读取状态不会死锁，也验证回调参数与当时的快照一致
// （term 恒等于 Snapshot.Term，OnTransition 时快照恒等于 Next）。
type eventLog struct {
	t      *testing.T
	server *Server

	mu          sync.Mutex
	entries     []string
	transitions []Transition
}

// observer 返回把全部 7 个回调写入本日志的 Observer。
func (l *eventLog) observer() Observer {
	return Observer{
		OnAcquireError: func(term uint64, attempt int, err error) {
			l.checkTerm(term)
			l.add("acquire_error term=%d attempt=%d err=%s", term, attempt, formatErr(err))
		},
		OnAcquired: func(term uint64, claim Claim) {
			l.checkTerm(term)
			l.add("acquired term=%d claim=%s", term, formatClaim(claim))
		},
		OnLost: func(term uint64, claim Claim, reason LostReason, err error) {
			l.checkTerm(term)
			l.add("lost term=%d claim=%s reason=%s err=%s", term, formatClaim(claim), reason, formatErr(err))
		},
		OnYielded: func(term uint64, claim Claim) {
			l.checkTerm(term)
			l.add("yielded term=%d claim=%s", term, formatClaim(claim))
		},
		OnReleased: func(term uint64, claim Claim, err error) {
			l.checkTerm(term)
			l.add("released term=%d claim=%s err=%s", term, formatClaim(claim), formatErr(err))
		},
		OnFailed: func(term uint64, claim Claim, err error) {
			l.checkTerm(term)
			l.add("failed term=%d claim=%s err=%s", term, formatClaim(claim), formatErr(err))
		},
		OnStopped: func(term uint64) {
			l.checkTerm(term)
			l.add("stopped term=%d", term)
		},
		OnTransition: func(tr Transition) {
			l.checkTerm(tr.Next.Term)
			if snap := l.server.Snapshot(); !reflect.DeepEqual(snap, tr.Next) {
				l.t.Errorf("Snapshot() inside OnTransition = %+v, want Next %+v", snap, tr.Next)
			}
			l.mu.Lock()
			l.transitions = append(l.transitions, tr)
			l.mu.Unlock()
			if tr.Err != nil {
				l.add("T[%s>%s %s] term=%d err=%s", tr.Prev.Phase, tr.Next.Phase, tr.Reason, tr.Next.Term, formatErr(tr.Err))
				return
			}
			l.add("T[%s>%s %s] term=%d", tr.Prev.Phase, tr.Next.Phase, tr.Reason, tr.Next.Term)
		},
	}
}

// add 追加一条事件；Handler 等测试代码也用它往同一时间线里记标记。
func (l *eventLog) add(format string, args ...any) {
	l.mu.Lock()
	l.entries = append(l.entries, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

// events 返回到目前为止的事件副本。
func (l *eventLog) events() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.entries)
}

// checkTerm 验证回调的 term 与回调内读到的 Snapshot.Term 一致。
func (l *eventLog) checkTerm(term uint64) {
	if got := l.server.Snapshot().Term; got != term {
		l.t.Errorf("callback term = %d, want Snapshot.Term = %d", term, got)
	}
}

// stressCoordinator 每次都发放一个全新的 Session，并记录最近发放的那个。
type stressCoordinator struct {
	mu      sync.Mutex
	current *fakeSession
	granted atomic.Int32
}

func (c *stressCoordinator) Acquire(context.Context, string) (Session, error) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: uint64(c.granted.Add(1))})
	c.mu.Lock()
	c.current = session
	c.mu.Unlock()
	return session, nil
}

func TestObserverLifecycleWithoutLoss(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 7})
	server, log := newObservedServer(t, newFakeCoordinator(session),
		func(context.Context) error { return nil })

	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// ACQUIRING 只在进入抢锁循环时发布一次；Handler 正常返回后依次发布 RELEASING / STOPPED。
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#7",
		"T[HELD>RELEASING HANDLER_DONE] term=1",
		"released term=1 claim=chainscanner-eth/node-1#7 err=<nil>",
		"T[RELEASING>STOPPED COMPLETED] term=1",
		"stopped term=1",
	)
	if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 || got.Claim != (Claim{}) {
		t.Fatalf("final snapshot = %+v, want STOPPED with term 1 and no claim", got)
	}
}

func TestObserverReacquirePublishesEachTransitionOnce(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	started := make(chan struct{}, 2)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})

	startErr := startAsync(t, server)
	<-started // term 1
	session1.lost()
	<-started // term 2, after reacquire
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	// 失租只发布一次 LOST（而不是 watcher 与返回后复查各发一次），重抢只发布一次 ACQUIRING。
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
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

func TestObserverHandlerFailurePublishedOnceBeforeReleaseCompletes(t *testing.T) {
	handlerErr := errors.New("handler failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 3})
	releaseStarted := make(chan struct{})
	allowRelease := make(chan struct{})
	session.releaseFn = func(context.Context) error {
		close(releaseStarted)
		<-allowRelease
		return nil
	}
	server, log := newObservedServer(t, newFakeCoordinator(session),
		func(context.Context) error { return handlerErr })

	startErr := startAsync(t, server)
	waitFor(t, releaseStarted, "Release did not start")
	// FAILED 在 Release 完成之前就已发布，且带有当前 Claim。
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#3",
		"T[HELD>FAILED HANDLER_ERROR] term=1 err=handler failed",
		"failed term=1 claim=chainscanner-eth/node-1#3 err=handler failed",
	)
	if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim == (Claim{}) {
		t.Fatalf("snapshot during Release = %+v, want FAILED with the claim", got)
	}

	close(allowRelease)
	if err := awaitStart(t, startErr); !errors.Is(err, handlerErr) {
		t.Fatalf("Start error = %v, want handler error", err)
	}
	// Release 完成后只静默清零 Claim：没有第二次 FAILED 迁移，也没有补发 STOPPED。
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#3",
		"T[HELD>FAILED HANDLER_ERROR] term=1 err=handler failed",
		"failed term=1 claim=chainscanner-eth/node-1#3 err=handler failed",
		"released term=1 claim=chainscanner-eth/node-1#3 err=<nil>",
	)
	if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) || !errors.Is(got.LastError, handlerErr) {
		t.Fatalf("final snapshot = %+v, want FAILED with no claim and the handler error", got)
	}
}

func TestObserverReleaseFailurePublishedAsFailed(t *testing.T) {
	releaseErr := errors.New("release failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 4})
	session.releaseFn = func(context.Context) error { return releaseErr }
	server, log := newObservedServer(t, newFakeCoordinator(session),
		func(context.Context) error { return nil })

	err := server.Start(t.Context())
	if !errors.Is(err, releaseErr) || !errors.Is(err, ErrReleaseFailed) {
		t.Fatalf("Start error = %v, want the release error", err)
	}
	const joined = "lease: release failed | release failed"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#4",
		"T[HELD>RELEASING HANDLER_DONE] term=1",
		"released term=1 claim=chainscanner-eth/node-1#4 err="+joined,
		"T[RELEASING>FAILED RELEASE_ERROR] term=1 err="+joined,
		"failed term=1 claim=chainscanner-eth/node-1#4 err="+joined,
	)
	// FAILED 与 HANDLER_ERROR 一致地携带该任期的 Claim 发布；Release 已经结束，发布后静默清零。
	if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) {
		t.Fatalf("final snapshot = %+v, want FAILED with no claim", got)
	}
}

func TestObserverAcquireErrorsReportedPerTransientFailure(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 5})
	coord := newFakeCoordinator(session)
	coord.failRemaining.Store(3)
	server, log := newObservedServer(t, coord, func(context.Context) error { return nil })

	if err := server.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 每次瞬态失败各上报一次（attempt 从 0 起），ACQUIRING 不随重试重复发布，
	// 上报时的 term 是尚未持锁的 0。
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"acquire_error term=0 attempt=0 err=transient acquire failure",
		"acquire_error term=0 attempt=1 err=transient acquire failure",
		"acquire_error term=0 attempt=2 err=transient acquire failure",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#5",
		"T[HELD>RELEASING HANDLER_DONE] term=1",
		"released term=1 claim=chainscanner-eth/node-1#5 err=<nil>",
		"T[RELEASING>STOPPED COMPLETED] term=1",
		"stopped term=1",
	)
}

func TestObserverAcquireErrorNotReportedOnCancel(t *testing.T) {
	coord := newBlockingCoordinator()
	server, log := newObservedServer(t, coord, func(context.Context) error { return nil })

	startErr := startAsync(t, server)
	<-coord.started
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	// 停机导致的 context 错误不是获取失败，不触发 OnAcquireError。
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>STOPPED STOP] term=0 err=context canceled",
		"stopped term=0",
	)
}

func TestObserverCallbacksFollowRegistrationOrder(t *testing.T) {
	var (
		mu   sync.Mutex
		seen []string
	)
	// ordered 为名为 name 的观测者构造全部 7 个回调，每个回调只记录 "name:回调名"。
	ordered := func(name string) Observer {
		record := func(callback string) {
			mu.Lock()
			seen = append(seen, name+":"+callback)
			mu.Unlock()
		}
		return Observer{
			OnAcquireError: func(uint64, int, error) { record("acquire_error") },
			OnAcquired:     func(uint64, Claim) { record("acquired") },
			OnLost:         func(uint64, Claim, LostReason, error) { record("lost") },
			OnReleased:     func(uint64, Claim, error) { record("released") },
			OnFailed:       func(uint64, Claim, error) { record("failed") },
			OnStopped:      func(uint64) { record("stopped") },
			OnTransition:   func(Transition) { record("transition") },
		}
	}
	assertInterleaved := func() {
		t.Helper()
		mu.Lock()
		got := slices.Clone(seen)
		seen = nil
		mu.Unlock()
		if len(got) == 0 || len(got)%2 != 0 {
			t.Fatalf("recorded %d callbacks, want an even number: %q", len(got), got)
		}
		for i := 0; i < len(got); i += 2 {
			if !strings.HasPrefix(got[i], "A:") || got[i+1] != "B"+got[i][1:] {
				t.Fatalf("callbacks are not in registration order: %q", got)
			}
		}
	}

	t.Run("stopped", func(t *testing.T) {
		session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		coord := newFakeCoordinator(session1, session2)
		coord.failRemaining.Store(1)
		started := make(chan struct{}, 2)
		server, err := NewServer(coord, testResource, func(ctx context.Context) error {
			started <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, WithBackoff(NoBackoff()), WithObserver(ordered("A")), WithObserver(ordered("B")))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}

		startErr := startAsync(t, server)
		<-started
		session1.lost()
		<-started
		stopServer(t, server)
		_ = awaitStart(t, startErr)
		assertInterleaved()
	})

	t.Run("failed", func(t *testing.T) {
		server, err := NewServer(newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner})),
			testResource, func(context.Context) error { return errors.New("handler failed") },
			WithBackoff(NoBackoff()), WithObserver(ordered("A")), WithObserver(ordered("B")))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := server.Start(t.Context()); err == nil {
			t.Fatal("Start error = nil, want handler failure")
		}
		assertInterleaved()
	})
}

func TestObserverCallbacksRunBeforeHandlerAndCancellation(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var server *Server
	var log *eventLog
	handler := func(ctx context.Context) error {
		term := server.Snapshot().Term
		log.add("handler started term=%d", term)
		if term == 2 {
			server.Invalidate(ctx)
		}
		<-ctx.Done()
		log.add("handler canceled term=%d", term)
		return ctx.Err()
	}
	server, log = newObservedServer(t, newFakeCoordinator(session1, session2), handler)

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=1")
	session1.lost()
	// 等 REACQUIRE 发布之后再 Stop：否则 Stop 可能落在任期 2 的释放阶段，走的是另一条合法路径。
	waitForEvent(t, log, "T[RELEASING>ACQUIRING REACQUIRE] term=2")
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>LOST SESSION_DONE] term=1",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=SESSION_DONE err=<nil>",
		"handler canceled term=1",
		"T[LOST>RELEASING SESSION_DONE] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>LOST INVALIDATED] term=2 err=lease: claim invalidated",
		"lost term=2 claim=chainscanner-eth/node-1#2 reason=INVALIDATED err=lease: claim invalidated",
		"handler canceled term=2",
		"T[LOST>RELEASING INVALIDATED] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=2",
		"T[ACQUIRING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

func TestTransitionToCurrentPhaseIsNotPublished(t *testing.T) {
	server, log := newObservedServer(t, newFakeCoordinator(), func(context.Context) error { return nil })

	server.transition(PhaseStopped, Claim{}, TransitionStop, nil)
	stopped := server.Snapshot()
	// 重复进入同一 Phase：不发布事件，不刷新 Since，也不改动状态。
	server.transition(PhaseStopped, Claim{Resource: "stale"}, TransitionStop, nil)
	if got := server.Snapshot(); !got.Since.Equal(stopped.Since) || got.Claim != (Claim{}) {
		t.Fatalf("repeated STOPPED changed the snapshot: %+v, want %+v", got, stopped)
	}
	requireEvents(t, log,
		"T[STARTING>STOPPED STOP] term=0",
		"stopped term=0",
	)
}

func TestWithObserverRegistersObserversInOrder(t *testing.T) {
	o := defaultOptions()
	var calls []string
	WithObserver(Observer{})(o) // 没有任何回调的观测者被忽略
	WithObserver(Observer{OnStopped: func(uint64) { calls = append(calls, "first") }})(o)
	WithObserver(Observer{OnStopped: func(uint64) { calls = append(calls, "second") }})(o)
	WithObserver(Observer{})(o)

	if len(o.observers) != 2 {
		t.Fatalf("registered observers = %d, want 2", len(o.observers))
	}
	for _, obs := range o.observers {
		obs.OnStopped(1)
	}
	if !slices.Equal(calls, []string{"first", "second"}) {
		t.Fatalf("callback order = %q, want first then second", calls)
	}
}

func TestStoppedPublishedOnceWhenStopPrecedesStart(t *testing.T) {
	server, log := newObservedServer(t, newFakeCoordinator(), func(context.Context) error { return nil })

	stopServer(t, server)
	if err := server.Start(t.Context()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	// Stop 已经发布过 STOPPED：Start 不会再经过一次 ACQUIRING -> STOPPED。
	requireEvents(t, log,
		"T[STARTING>STOPPED STOP] term=0",
		"stopped term=0",
	)
}

func TestStartWithCanceledContextPublishesStoppedOnly(t *testing.T) {
	server, log := newObservedServer(t, newFakeCoordinator(), func(context.Context) error { return nil })

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := server.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	stopServer(t, server)
	requireEvents(t, log,
		"T[STARTING>STOPPED STOP] term=0 err=context canceled",
		"stopped term=0",
	)
}

// TestObserverStateMachineInvariantsUnderContention 让同一个 Server 连续经历多种失租来源
// （Done 关闭、Invalidate、返回 ErrClaimInvalidated、并发 Invalidate、失租伴随下游写错），
// 同时有其他 goroutine 不停读取 Snapshot / FinalErr。它必须在 -race 下通过，并且无论如何
// 交错，发布出来的迁移序列都必须满足状态机不变量。状态图见 docs/lease-and-keepalive.md。
func TestObserverStateMachineInvariantsUnderContention(t *testing.T) {
	const lostTerms = 24
	coord := &stressCoordinator{}
	started := make(chan *fakeSession, lostTerms+1)
	var (
		server *Server
		runs   atomic.Int32
	)
	handler := func(ctx context.Context) error {
		term := runs.Add(1)
		coord.mu.Lock()
		session := coord.current
		coord.mu.Unlock()
		started <- session
		switch (term - 1) % 6 {
		case 0: // 测试 goroutine 关闭 Done，Handler 带回取消错误
			<-ctx.Done()
			return ctx.Err()
		case 1: // 工作负载主动宣告
			server.Invalidate(ctx)
			<-ctx.Done()
			return nil
		case 2: // Handler 顶层返回包装 ErrClaimInvalidated 的错误
			return fmt.Errorf("%w: fenced by downstream", ErrClaimInvalidated)
		case 3: // 多个 goroutine 并发宣告，随后带回下游写错
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					server.Invalidate(ctx)
				}()
			}
			wg.Wait()
			<-ctx.Done()
			return errors.New("downstream write rejected")
		case 4: // Done 刚关闭，Handler 立即带回下游写错
			session.lost()
			return errors.New("downstream write rejected")
		default: // 测试 goroutine 关闭 Done，Handler 把取消归一化成 nil
			<-ctx.Done()
			return nil
		}
	}
	server, log := newObservedServer(t, coord, handler)

	startErr := startAsync(t, server)
	for term := 1; term <= lostTerms; term++ {
		session := <-started
		if mode := (term - 1) % 6; mode == 0 || mode == 5 {
			session.lost()
		}
	}
	<-started // 最后一个任期停在 Handler 里，直到 Stop 结束它

	stopSpin := make(chan struct{})
	var spin sync.WaitGroup
	for i := 0; i < 4; i++ {
		spin.Add(1)
		go func() {
			defer spin.Done()
			for {
				select {
				case <-stopSpin:
					return
				default:
				}
				_ = server.Snapshot()
				_ = server.FinalErr()
				runtime.Gosched()
			}
		}()
	}
	if got := server.Snapshot(); got.Phase != PhaseHeld || got.Term != lostTerms+1 {
		t.Fatalf("snapshot before Stop = %+v, want HELD with term %d", got, lostTerms+1)
	}
	stopServer(t, server)
	close(stopSpin)
	spin.Wait()
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}

	assertStateMachineInvariants(t, log, lostTerms)
}

// newObservedServer 构造注册了单个观测者的 Server，并返回记录回调的日志。默认用 NoBackoff 且
// 两种让贤冷却都关闭，状态机顺序测试不必等待；让贤冷却与连续失租的退避由专门测试覆盖，测试
// 里传入的同名 Option 会覆盖这里的默认值（Option 按注册顺序生效）。
func newObservedServer(t *testing.T, coord Coordinator, handler Handler, opts ...Option) (*Server, *eventLog) {
	t.Helper()
	log := &eventLog{t: t}
	server, err := NewServer(coord, testResource, handler,
		append([]Option{WithBackoff(NoBackoff()), WithObserver(log.observer()), WithInvalidateCooldown(0), WithYieldCooldown(0)}, opts...)...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	log.server = server
	return server, log
}

// requireEvents 断言日志与期望的事件序列逐条一致。
func requireEvents(t *testing.T, log *eventLog, want ...string) {
	t.Helper()
	got := log.events()
	if !slices.Equal(got, want) {
		t.Errorf("observer events mismatch\n got: %q\nwant: %q", got, want)
	}
}

// waitForEvent 等待日志中出现以 event 开头的事件，用于确认状态机已运行到某处后再继续。
func waitForEvent(t *testing.T, log *eventLog, event string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !hasEvent(log, event) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %q, got %q", event, log.events())
		}
		time.Sleep(time.Millisecond)
	}
}

// hasEvent 报告日志中是否已有以 prefix 开头的事件。
func hasEvent(log *eventLog, prefix string) bool {
	return slices.ContainsFunc(log.events(), func(event string) bool { return strings.HasPrefix(event, prefix) })
}

// startAsync 在后台启动 Server，返回接收 Start 结果的通道。
func startAsync(t *testing.T, server *Server) <-chan error {
	t.Helper()
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	return done
}

// awaitStart 等待 Start 返回并交出它的结果。
func awaitStart(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return")
		return nil
	}
}

// stopServer 以有界超时调用 Stop，并要求它把停机当作正常结束。
func stopServer(t *testing.T, server *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// waitFor 等待 ch 关闭，超时则失败。
func waitFor(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

// snapshotTransitions 返回到目前为止收到的迁移副本。
func (l *eventLog) snapshotTransitions() []Transition {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.transitions)
}

// assertStateMachineInvariants 校验一次“连续失租后停机”的运行所发布的迁移序列与回调计数。
func assertStateMachineInvariants(t *testing.T, log *eventLog, lostTerms int) {
	t.Helper()
	held := uint64(lostTerms + 1) // 失租任期 + 最后被 Stop 结束的任期
	allowed := map[Phase][]Phase{
		PhaseStarting:  {PhaseAcquiring, PhaseStopped},
		PhaseAcquiring: {PhaseHeld, PhaseLost, PhaseReleasing, PhaseStopped},
		PhaseHeld:      {PhaseLost, PhaseReleasing, PhaseFailed},
		PhaseLost:      {PhaseReleasing},
		PhaseReleasing: {PhaseAcquiring, PhaseStopped, PhaseFailed},
	}
	entered := map[Phase]int{}
	transitions := log.snapshotTransitions()
	var prev Snapshot
	for i, tr := range transitions {
		entered[tr.Next.Phase]++
		if tr.Prev.Phase == tr.Next.Phase {
			t.Fatalf("transition %d re-enters %s: %+v", i, tr.Next.Phase, tr)
		}
		if !slices.Contains(allowed[tr.Prev.Phase], tr.Next.Phase) {
			t.Fatalf("transition %d is not a legal edge: %s -> %s", i, tr.Prev.Phase, tr.Next.Phase)
		}
		if i > 0 && (tr.Prev.Phase != prev.Phase || tr.Prev.Term != prev.Term || tr.Prev.Claim != prev.Claim) {
			t.Fatalf("transition %d does not chain onto the previous one: prev %+v, want %+v", i, tr.Prev, prev)
		}
		prev = tr.Next
	}

	acquired, lost, released := map[uint64]int{}, map[uint64]int{}, map[uint64]int{}
	for _, event := range log.events() {
		var kind string
		var term uint64
		if _, err := fmt.Sscanf(event, "%s term=%d", &kind, &term); err != nil {
			continue
		}
		switch kind {
		case "acquired":
			acquired[term]++
		case "lost":
			lost[term]++
		case "released":
			released[term]++
		case "stopped":
			if term != held {
				t.Fatalf("stopped callback reported term %d, want %d", term, held)
			}
		case "failed", "acquire_error":
			t.Fatalf("unexpected %q callback: %q", kind, event)
		}
	}
	for term := uint64(1); term <= held; term++ {
		if acquired[term] != 1 || released[term] != 1 {
			t.Fatalf("term %d: acquired %d times, released %d times, want exactly once each", term, acquired[term], released[term])
		}
		if lost[term] > 1 {
			t.Fatalf("term %d lost %d times, want at most once", term, lost[term])
		}
	}
	if got := len(acquired); got != int(held) || entered[PhaseHeld] != int(held) {
		t.Fatalf("held terms = %d (HELD transitions %d), want %d", got, entered[PhaseHeld], held)
	}
	if got := len(lost) + entered[PhaseLost]; got != 2*lostTerms {
		t.Fatalf("lost terms = %d, LOST transitions = %d, want %d each", len(lost), entered[PhaseLost], lostTerms)
	}
	if entered[PhaseStopped] != 1 || entered[PhaseFailed] != 0 {
		t.Fatalf("terminal transitions: STOPPED %d, FAILED %d, want 1 and 0", entered[PhaseStopped], entered[PhaseFailed])
	}
}

// formatClaim 把 Claim 压成一行；零值显示为 "-"。
func formatClaim(claim Claim) string {
	if claim == (Claim{}) {
		return "-"
	}
	return fmt.Sprintf("%s/%s#%d", claim.Resource, claim.Owner, claim.Epoch)
}

// formatErr 把错误压成一行；errors.Join 产生的换行替换为 " | "。
func formatErr(err error) string {
	if err == nil {
		return "<nil>"
	}
	return strings.ReplaceAll(err.Error(), "\n", " | ")
}
