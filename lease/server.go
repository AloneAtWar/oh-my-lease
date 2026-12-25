package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	kratosTransport "github.com/go-kratos/kratos/v3/transport"
)

var _ kratosTransport.Server = (*Server)(nil)
var _ Snapshotter = (*Server)(nil)

// defaultReleaseTimeout bounds cooperative Session.Release implementations. It
// is independent of Stop's own context so cleanup can continue briefly after
// shutdown is signaled. A Release implementation must honor its context.
const defaultReleaseTimeout = 10 * time.Second

// defaultInvalidateCooldown is the fixed yield before reacquiring after the
// workload announces a lost term. On its own it would only bound a Handler that
// invalidates every term to one round per second; yieldAfterInvalidation adds
// the escalating Backoff on top. WithInvalidateCooldown(0) turns it off.
const defaultInvalidateCooldown = time.Second

// defaultYieldCooldown is the fixed wait in PhaseAcquiring before reacquiring
// after a graceful yield. Unlike invalidation it never stacks Backoff on top.
// WithYieldCooldown(0) turns the fixed wait off.
const defaultYieldCooldown = time.Second

// Server is a Kratos transport.Server that runs one Handler at a time while it
// holds the lease for resource. It is constructed with a Coordinator, the
// resource name, and the Handler to run. At most one Handler runs per Server at
// any time.
//
// Server 的生命周期可以用 WithObserver 注册的 Observer 观测；工作负载可以经 Invalidate（包级函数
// 或本类型的方法）主动宣告失租，或让 Handler 顶层返回包装 ErrClaimInvalidated 的错误，两者都会让
// Server 重新抢锁。计划内交棒则经 Yield（包级函数、Server 方法或 YieldCurrent）优雅让贤：不算
// 失租、不触发 OnLost，释放后在 Yield 冷却之后重抢。
type Server struct {
	coordinator        Coordinator
	resource           string
	handler            Handler
	backoff            Backoff
	releaseTimeout     time.Duration
	observers          []Observer
	termContextFuncs   []TermContextFunc
	invalidateCooldown time.Duration
	yieldCooldown      time.Duration
	// activeTerm 指向当前活跃任期的控制器，供 YieldCurrent 从控制面定位它；
	// 没有活跃任期时为 nil，任期终结时以 CompareAndSwap(ctl, nil) 清理，
	// 不会误指到下一任期。见 yield.go 与 term.go 的 runHandler。
	activeTerm atomic.Pointer[termControl]

	stopOnce sync.Once
	startMu  sync.Mutex
	started  bool
	// stopCh is closed by Stop to signal the run loop and any pending Acquire to
	// exit promptly.
	stopCh chan struct{}
	// runDone is closed when the Start run loop fully exits, giving Stop a
	// happens-before relationship with any Start-side state.
	runDone chan struct{}
	// handlerDone closes when the currently running Handler (if any) has fully
	// exited. It is recreated for each handler run so callers can wait precisely.
	handlerMu      sync.Mutex
	handlerDone    chan struct{}
	handlerRunning bool

	errMu    sync.Mutex
	finalErr error

	// notifyMu is the outer lock: every state change runs under notifyMu ->
	// stateMu, and stateMu is released before observer callbacks fire, so
	// Snapshot never deadlocks inside a callback. See transition.go.
	notifyMu sync.Mutex
	stateMu  sync.RWMutex
	state    Snapshot
}

// NewServer constructs a lease Server. coordinator, resource, and handler are
// required: a nil value returns ErrInvalidConfig.
func NewServer(coordinator Coordinator, resource string, handler Handler, opts ...Option) (*Server, error) {
	if coordinator == nil {
		return nil, fmt.Errorf("%w: nil coordinator", ErrInvalidConfig)
	}
	if resource == "" {
		return nil, fmt.Errorf("%w: empty resource", ErrInvalidConfig)
	}
	if handler == nil {
		return nil, fmt.Errorf("%w: nil handler", ErrInvalidConfig)
	}
	o := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return &Server{
		coordinator:        coordinator,
		resource:           resource,
		handler:            handler,
		backoff:            o.backoff,
		releaseTimeout:     o.releaseTimeout,
		observers:          o.observers,
		termContextFuncs:   o.termContextFuncs,
		invalidateCooldown: o.invalidateCooldown,
		yieldCooldown:      o.yieldCooldown,
		stopCh:             make(chan struct{}),
		runDone:            make(chan struct{}),
		handlerDone:        make(chan struct{}),
		state: Snapshot{
			Phase: PhaseStarting,
			Since: time.Now(),
		},
	}, nil
}

// Start acquires the lease and runs the Handler in the lease context. It blocks
// until the Handler returns (nil or non-nil) while the lease is still held, the
// context is canceled, or Stop is called. Only a lost lease triggers
// reacquire: Session.Done closing, Invalidate being called, or the Handler
// returning an error that wraps ErrClaimInvalidated. Any other Handler error
// returned while the lease is still held does not retry — the error is returned
// to Kratos so deterministic failures surface instead of spinning. A Handler
// panic is recovered and handled like such an error: FAILED is published, the
// Session is released, and Start returns an error wrapping ErrHandlerPanic.
//
// Start 获取租约并运行 Handler，直到 Handler 在仍持锁时返回、context 被取消或 Stop 被调用。
// 失租与优雅让贤都会触发重抢：Session.Done 关闭、调用 Invalidate / Yield，或 Handler 顶层
// 返回包装 ErrClaimInvalidated / ErrYield 的错误。未失租且未让贤时 Handler 返回的其他错误
// 不会重试，而是原样返回给 Kratos。Handler panic 同样按致命错误处理：发布 FAILED、释放
// Session，并返回包装 ErrHandlerPanic 的错误。
func (s *Server) Start(ctx context.Context) error {
	s.startMu.Lock()
	if s.started {
		s.startMu.Unlock()
		return errors.New("lease: server already started")
	}
	if err := ctx.Err(); err != nil {
		s.started = true
		s.setFinalErr(err)
		close(s.runDone)
		s.startMu.Unlock()
		s.transition(PhaseStopped, Claim{}, TransitionStop, err)
		return err
	}
	s.started = true
	s.startMu.Unlock()
	// outcome 是主循环退出时的结论，finish 据此发布终态：RELEASE_ERROR 要带上刚释放的任期 Claim。
	var outcome runOutcome
	defer func() {
		s.finish(ctx, outcome)
		close(s.runDone)
	}()

	stopCtx, stopCancel := context.WithCancel(ctx)
	defer stopCancel()
	s.watchStop(stopCtx, stopCancel)
	outcome = s.run(stopCtx)
	return outcome.err
}

// Snapshot returns a concurrent-safe value copy of the current lease lifecycle
// state. It performs no coordinator I/O and is safe to call from health probes
// and from inside Observer callbacks.
//
// Snapshot 返回当前生命周期状态的并发安全副本，不做协调器 I/O；健康探针与 Observer 回调内都可调用。
func (s *Server) Snapshot() Snapshot {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.state
}

// FinalErr returns the most recently recorded Start-loop error. While Start is
// active it may temporarily report an error from a lost lease before reacquire.
func (s *Server) FinalErr() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.finalErr
}

// Stop signals the run loop and any pending Acquire to exit, waits for the run
// loop to fully exit, and returns. It is bounded by ctx. Repeated calls are
// no-ops after the first. The returned error is the one recorded by Start
// (excluding context.Canceled, which is treated as a normal shutdown), so a
// release failure surfaces here exactly as it does from Start — including when
// the lease is lost while Stop is in progress.
//
// Stop 通知主循环与挂起的 Acquire 退出，并等待主循环完全结束；重复调用只有第一次生效。
// 返回值与 Start 的返回值一致（仅取消的 context 错误视为正常停机）。
func (s *Server) Stop(ctx context.Context) error {
	s.stopOnce.Do(func() { close(s.stopCh) })
	// Wait for the Start run loop to fully exit, honoring the Stop context. This
	// gives a happens-before relationship with Start's recorded error.
	s.startMu.Lock()
	started := s.started
	s.startMu.Unlock()
	if started {
		select {
		case <-s.runDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		s.transition(PhaseStopped, Claim{}, TransitionStop, nil)
	}
	err := s.FinalErr()
	if err != nil && (s.Snapshot().Phase == PhaseFailed || !isCancelOnly(err)) {
		return err
	}
	return nil
}

// watchStop cancels stopCtx as soon as Stop is called. Stop may have been
// called before Start got scheduled: check synchronously so we never Acquire
// (let alone run the Handler) after shutdown has been requested.
func (s *Server) watchStop(stopCtx context.Context, stopCancel context.CancelFunc) {
	if isClosed(s.stopCh) {
		stopCancel()
		return
	}
	go func() {
		select {
		case <-s.stopCh:
			stopCancel()
		case <-stopCtx.Done():
		}
	}()
}

// runOutcome 是主循环退出时的结论：err 是返回给调用方的错误；claim 是最近一次释放的任期的
// Claim（从未持有时为零值），Start 以 RELEASE_ERROR 收尾时 FAILED 迁移沿用它。
type runOutcome struct {
	err   error
	claim Claim
}

// run is the acquire loop. Each round publishes ACQUIRING once, yields after a
// workload-driven invalidation, acquires a Session, and runs it to completion
// (runTerm). Only a lost or gracefully yielded term starts another round; every
// other outcome exits.
func (s *Server) run(ctx context.Context) runOutcome {
	attempt := 0
	reason := TransitionStart
	// streak counts consecutive terms ended by workload-driven invalidation. It
	// decides how long yieldAfterInvalidation backs off before the next round.
	streak := 0
	// yieldCooldownPending marks that the previous term ended by a graceful
	// yield: the next round waits the fixed yield cooldown in PhaseAcquiring
	// (no Backoff stacking, no streak) before acquiring.
	yieldCooldownPending := false
	for {
		if err := ctx.Err(); err != nil {
			return runOutcome{err: err}
		}
		// ACQUIRING is published exactly once per round: STARTING -> ACQUIRING on
		// the first round, RELEASING -> ACQUIRING on every reacquire.
		s.transition(PhaseAcquiring, Claim{}, reason, nil)
		reason = TransitionReacquire
		if err := s.yieldAfterInvalidation(ctx, streak); err != nil {
			return runOutcome{err: err}
		}
		if yieldCooldownPending {
			yieldCooldownPending = false
			if err := s.waitYieldCooldown(ctx); err != nil {
				return runOutcome{err: err}
			}
		}
		session, err := s.acquireWithBackoff(ctx, &attempt)
		if err != nil {
			return runOutcome{err: err}
		}
		res := s.runTerm(ctx, session)
		s.setFinalErr(res.joined())
		if res.yielded && !res.lost {
			// 优雅让贤是计划内交棒：不累加连续失租退避，任期以非 INVALIDATED 方式
			// 结束使 streak 复位，下一轮只等固定的 Yield 冷却。
			streak = 0
			if ctx.Err() != nil || isClosed(s.stopCh) {
				// Stop 优先于让贤重抢：ErrYield 绝不能进 finish 误发 FAILED，
				// 只有非取消的释放错误让服务落入 PhaseFailed，Start 与 Stop 报同一错误。
				if res.releaseErr != nil && !isCancelOnly(res.releaseErr) {
					return runOutcome{err: res.joined(), claim: res.claim}
				}
				return runOutcome{}
			}
			yieldCooldownPending = true
			continue
		}
		if !res.lost {
			// No lease loss: the Handler decided completion. A nil error ends Start
			// normally; a non-nil error is returned to Kratos rather than retried in
			// a tight loop (deterministic failures such as bad config or corrupt
			// anchors would otherwise spin forever). Callers that want retry-on-error
			// can wrap their Handler or introduce an explicit retry policy.
			if res.failed {
				// PhaseFailed was already published before Release. Release is now
				// complete, so only clear Claim silently: no second FAILED transition.
				s.clearClaim()
			}
			return runOutcome{err: res.joined(), claim: res.claim}
		}
		if ctx.Err() != nil {
			// The lease was lost while Stop was requested. The loss explains the
			// Handler's exit, so its return value does not decide the outcome; only
			// a release failure fails the Server, and Start and Stop then report
			// the same error.
			if res.releaseErr != nil && !isCancelOnly(res.releaseErr) {
				return runOutcome{err: res.joined(), claim: res.claim}
			}
			return runOutcome{}
		}
		// A lost lease must always trigger reacquire, even when the Handler
		// returned nil. A Handler may normalize context cancellation to nil, so the
		// Handler return value alone cannot decide completion.
		//
		// Only a workload-driven invalidation yields before the next round: a
		// Handler that invalidates every term would otherwise reacquire in a tight
		// loop. A lease the coordinator revoked is retried immediately, and any
		// term not ended by invalidation resets the streak.
		if res.reason == LostReasonInvalidated {
			streak++
		} else {
			streak = 0
		}
	}
}

// finish runs when Start exits. It makes FinalErr agree with the value Start
// returns (so Stop reports the same outcome) and publishes the terminal phase.
// transition drops a publication whose phase is already current, which is what
// keeps terminal states from being published twice.
func (s *Server) finish(ctx context.Context, out runOutcome) {
	s.setFinalErr(out.err)
	stopping := ctx.Err() != nil || isClosed(s.stopCh)
	if out.err != nil && !(stopping && isCancelOnly(out.err)) {
		// The only non-cancellation error that reaches this point without FAILED
		// having been published earlier is a Release (or Invalidate) failure:
		// fatal Handler errors publish FAILED in runTerm, before Release. Like
		// HANDLER_ERROR, RELEASE_ERROR publishes FAILED with the term's Claim;
		// Release is already over, so the Claim is cleared right after.
		s.recordStateError(out.err)
		s.transition(PhaseFailed, out.claim, TransitionReleaseError, out.err)
		s.clearClaim()
		return
	}
	reason := TransitionCompleted
	if ctx.Err() != nil || isClosed(s.stopCh) {
		reason = TransitionStop
	}
	s.transition(PhaseStopped, Claim{}, reason, out.err)
}

func (s *Server) setFinalErr(err error) {
	s.errMu.Lock()
	s.finalErr = err
	s.errMu.Unlock()
}

// acquireWithBackoff obtains a Session, retrying transient failures with the
// configured backoff. It returns the context error when ctx is canceled.
func (s *Server) acquireWithBackoff(ctx context.Context, attempt *int) (Session, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		session, err := s.coordinator.Acquire(ctx, s.resource)
		if err == nil && session == nil {
			// A Coordinator must not return a nil Session with a nil error; treat it
			// as a transient acquire failure rather than dereferencing nil.
			err = errNilSession
		}
		if err == nil {
			*attempt = 0
			return session, nil
		}
		s.recordStateError(err)
		if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return nil, err
		}
		// Transient acquire failure: back off, then retry. The backoff honors ctx.
		s.notifyAcquireError(s.Snapshot().Term, *attempt, err)
		if !s.backoff.Wait(ctx, *attempt) {
			return nil, ctx.Err()
		}
		*attempt++
	}
}

// releaseSession releases the session using an independent, fixed-deadline
// context. The context is intentionally not derived from the Start context or
// canceled by stopCh: a coordinator that honors context cancellation must be
// allowed to finish releasing even after Stop is called, otherwise the lease
// lingers until its TTL.
//
// The deadline is a cooperative bound: it only helps when the Coordinator's
// Release respects its context. The Server cannot force a Release that ignores
// its context to return — such an implementation may block Start/Stop longer
// than the deadline (and is then only recovered by the lease TTL). See the
// Session.Release contract.
//
// ErrReleaseTimeout is reported only when the cleanup context itself expired
// (ctx.Err), so an unrelated internal DeadlineExceeded is not misreported as a
// cleanup timeout. Every non-nil Release result carries ErrReleaseFailed.
func releaseSession(session Session, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := session.Release(ctx)
	if err == nil {
		return nil
	}
	if ctx.Err() == context.DeadlineExceeded {
		return errors.Join(
			ErrReleaseFailed,
			fmt.Errorf("%w after %s", ErrReleaseTimeout, timeout),
			err,
		)
	}
	return errors.Join(ErrReleaseFailed, err)
}

// isCancelOnly reports whether err is composed solely of context cancellation
// errors (context.Canceled or context.DeadlineExceeded). A joined error that
// also contains a Release failure is not cancel-only, so the cleanup error is
// preserved instead of being swallowed by the shutdown path.
func isCancelOnly(err error) bool {
	leaves := leafErrors(err)
	if len(leaves) == 0 {
		return false
	}
	for _, leaf := range leaves {
		if !errors.Is(leaf, context.Canceled) && !errors.Is(leaf, context.DeadlineExceeded) {
			return false
		}
	}
	return true
}

// leafErrors flattens err into its non-nil leaf errors, following errors.Join
// multi-errors and single Unwrap chains. nil leaves are skipped.
func leafErrors(err error) []error {
	if err == nil {
		return nil
	}
	// errors.Join multi-error: its Unwrap returns []error.
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, sub := range multi.Unwrap() {
			out = append(out, leafErrors(sub)...)
		}
		return out
	}
	// Single unwrap chain.
	type unwrapper interface{ Unwrap() error }
	if u, ok := err.(unwrapper); ok {
		if inner := u.Unwrap(); inner != nil {
			return leafErrors(inner)
		}
	}
	return []error{err}
}
