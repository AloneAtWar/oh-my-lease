package lease

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
)

// termState 是 termControl 仲裁后的任期状态。
type termState uint8

const (
	// termActive 表示任期仍在进行：尚未判定失租或让贤，Handler 也尚未退出。
	termActive termState = iota
	// termYielding 表示已触发优雅让贤、Handler 正在优雅收尾：Handler context 已取消，
	// 但 PhaseLost 尚未发布、InvalidatableSession 尚未被通知；收尾窗口内真实失租仍可抢先。
	termYielding
	// termYielded 表示让贤已经终结：Handler 以 nil、仅取消错误或 ErrYield 收尾。
	termYielded
	// termLost 表示已判定失租，且 PhaseLost 已经发布、Handler context 已经取消。
	termLost
	// termExited 表示 Handler 已退出且未观测到失租，任期正常终结。
	termExited
)

// termControl 是任期局部的幂等控制器。Session.Done、Invalidate、Yield 与 Handler 退出四类
// 竞争者中只有第一个生效：失租由它发布该任期唯一的一次 PhaseLost 与 OnLost，让贤只置位
// 中间态并取消 Handler context（由 runTerm 在 Handler 退出后发布 RELEASING(YIELDED)），
// 其余竞争者没有副作用。真实失租始终优先于让贤：termYielding 期间仍可被 lose 抢先改判。
// Handler 退出后任期即终结：之后拿着旧任期 ctx 调用 Invalidate / Yield 一律返回 false，
// 不会误伤新任期。
//
// 锁序固定为 termControl.mu -> Server.notifyMu -> Server.stateMu。loseLocked 在持有 mu 期间
// 依次完成“发布 PhaseLost -> 通知协调器停止续约 -> 取消 Handler context”，所以任何观察到
// termLost 的调用方都能确定 PhaseLost 已经发布完毕，不会出现 RELEASING 先于 LOST 的乱序。
type termControl struct {
	server  *Server
	session Session
	claim   Claim

	mu            sync.Mutex
	state         termState
	reason        LostReason
	invalidateErr error
	cancel        context.CancelFunc
}

// newTermControl 为刚进入 PhaseHeld 的任期创建控制器。
func newTermControl(s *Server, claim Claim, session Session) *termControl {
	return &termControl{server: s, session: session, claim: claim}
}

// setCancel 绑定 Handler context 的取消函数，必须在 Handler 与 watcher 启动之前调用。
// 绑定时任期可能已经被 YieldCurrent 抢先让贤（或失租）而取消函数还是 nil：此时在持有 mu
// 期间立即调用 cancel，保证不会漏取消，也不会让已让贤的任期带着未取消的 context 启动。
func (c *termControl) setCancel(cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancel = cancel
	if c.state == termYielding || c.state == termLost {
		cancel()
	}
}

// yield 触发优雅让贤：只有任期仍处于 termActive 时生效，置为 termYielding 并取消 Handler
// context（若已绑定）。它不发布 PhaseLost、不通知 InvalidatableSession，Handler 仍在租约
// 有效期内完成收尾落盘，退出后由 runTerm 发布 RELEASING(YIELDED) 并统一 Release。其余状态
// （已让贤、已失租、已退出）一律返回 false 且没有副作用。
func (c *termControl) yield() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != termActive {
		return false
	}
	c.state = termYielding
	if c.cancel != nil {
		c.cancel()
	}
	return true
}

// isYielding 报告任期是否已触发让贤但尚未终结（Handler 正在收尾，或尚未启动）。
func (c *termControl) isYielding() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == termYielding
}

// isYielded 报告任期是否已经以让贤终结。
func (c *termControl) isYielded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == termYielded
}

// lose 判定任期失租：任期处于 termActive 或 termYielding（让贤收尾窗口）时首个调用方生效
// 并返回 true——真实失租始终优先于让贤，Yield 后 Handler 尚未退出时 Session.Done 关闭或
// Invalidate 仍能把任期改判为失租。之后针对同一任期的任何调用（Done、Invalidate、Yield
// 或 Handler 带回 ErrClaimInvalidated）都不再有副作用。
func (c *termControl) lose(reason LostReason, cause error) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != termActive && c.state != termYielding {
		return false
	}
	c.loseLocked(reason, cause)
	return true
}

// finish 在 Handler 返回后终结任期。任期已失租则维持既有结论；否则按严格优先级只仲裁一次：
// 返回包装 ErrClaimInvalidated 的错误 > Session.Done 已关闭 > panic（ErrHandlerPanic，绝不
// 当成让贤，哪怕 panic 值本身是 ErrYield）> 让贤收尾结论（仅 nil、仅取消错误或 ErrYield
// 算让贤终结，收尾期间的真实业务错误按致命错误走 PhaseFailed）> 顶层 ErrYield。
// Session.Done 一条用于兜底 watcher 尚未调度的情况——租约在 Handler 运行期间丢失，
// 但 Done 还没被观测到。panic 了 ErrClaimInvalidated 时 errors.Is 同样成立，按既有契约
// 先判失租，与普通返回 ErrClaimInvalidated 一致，不因 panic 而改判 FAILED。
func (c *termControl) finish(handlerErr error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state != termActive && c.state != termYielding {
		return
	}
	switch {
	case errors.Is(handlerErr, ErrClaimInvalidated):
		c.loseLocked(LostReasonInvalidated, handlerErr)
	case isClosed(c.session.Done()):
		c.loseLocked(LostReasonSessionDone, nil)
	case errors.Is(handlerErr, ErrHandlerPanic):
		c.state = termExited
	case c.state == termYielding:
		if handlerErr == nil || isCancelOnly(handlerErr) || errors.Is(handlerErr, ErrYield) {
			c.state = termYielded
		} else {
			c.state = termExited
		}
	default:
		if errors.Is(handlerErr, ErrYield) {
			c.state = termYielded
		} else {
			c.state = termExited
		}
	}
}

// outcome 返回任期的最终结论：是否失租、失租原因，以及通知协调器停止续约时产生的错误。
// 调用方必须已确保 Handler 退出（即任期已终结），此后结论不再变化。
func (c *termControl) outcome() (lost bool, reason LostReason, invalidateErr error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == termLost, c.reason, c.invalidateErr
}

// loseLocked 执行一次不可重复的失租发布，调用方必须已持有 mu 且任期处于 termActive 或 termYielding。
// cancel 可能尚未绑定（Handler context 还在 TermContextFunc 链式执行期间、或有效性
// 复查刚判定失租时），此时跳过取消：任期即将终结，defer 的清理会兜底，且绝不能 nil 解引用。
func (c *termControl) loseLocked(reason LostReason, cause error) {
	c.state = termLost
	c.reason = reason
	c.server.publishLost(c.claim, reason, cause)
	if reason == LostReasonInvalidated {
		c.invalidateErr = invalidateSession(c.session, cause)
	}
	if c.cancel != nil {
		c.cancel()
	}
}

// termResult 是一个 Session 从拿到到释放完毕的结论，供 Start 的主循环决定重抢还是退出。
type termResult struct {
	term   uint64
	claim  Claim
	lost   bool
	reason LostReason
	// yielded 表示任期以优雅让贤终结（与 lost 互斥）：不算失租、不触发 OnLost，
	// 主循环据此复位失租退避计数并在 Yield 冷却之后重抢。
	yielded bool
	// runErr 是本次运行带回的错误：通常是 Handler 的返回值（panic 被恢复后是包装 ErrHandlerPanic
	// 的错误）；Session 因停机而没有被持有时，Handler 并未运行，这里是停机的 context 错误。
	runErr     error
	releaseErr error
	// failed 表示 PhaseFailed 已在 Release 之前发布，Release 完成后只需静默清零 Claim。
	failed bool
}

// runTerm 走完一个 Session 的生命周期：有效性检查 -> HELD -> Handler -> 释放。
//
// 拿到 Session 后先同步检查停机与失效，二者都不进入 PhaseHeld、不消耗任期号：
//   - 已停机：直接释放，按未失租退出；
//   - 已失效（Session.Done 已关闭）：发布 PhaseLost 后释放，按失租重抢。
//
// 进入 PhaseHeld、OnAcquired 回调返回之后，runHandler 在启动 Handler 之前还会复查一次，
// 回调执行期间才失效 / 取消的任期同样不会运行 Handler。
//
// Handler 退出后，判定优先级为失租与让贤先于失败判定：只要任期已失租或已让贤，Handler 的
// 返回值就不决定终态——失租走 LOST -> RELEASING -> ACQUIRING，让贤走
// RELEASING(YIELDED) -> ACQUIRING（不进 PhaseLost）。让贤收尾期间的致命错误与 panic 已由
// finish 改判为 termExited，不会到这里被当成让贤。
func (s *Server) runTerm(ctx context.Context, session Session) termResult {
	claim := session.Claim()
	if ctx.Err() != nil || isClosed(session.Done()) {
		return s.releaseUnheld(ctx, session, claim)
	}
	// 任期控制器在 enterHeld 的状态切换临界区内与 PhaseHeld 同步登记为 activeTerm，
	// 既不会在 ACQUIRING 阶段被 YieldCurrent 提前命中，又能保证 OnAcquired 之后、绑定
	// Handler cancel 之前的窗口里 YieldCurrent 命中它（setCancel 会补取消）。
	ctl := newTermControl(s, claim, session)
	res := termResult{term: s.enterHeld(claim, ctl), claim: claim}
	res.runErr = s.runHandler(ctx, ctl)
	s.activeTerm.CompareAndSwap(ctl, nil)
	lost, reason, invalidateErr := ctl.outcome()
	res.lost, res.reason = lost, reason
	res.yielded = ctl.isYielded()
	stopping := ctx.Err() != nil || isClosed(s.stopCh)
	if !res.lost && !res.yielded && res.runErr != nil && !(stopping && isCancelOnly(res.runErr)) {
		// 未失租且 Handler 致命报错（含被恢复的 panic 与非停机时的内部超时/取消）：在 Release 完成之前就发布 PhaseFailed。
		res.failed = true
		s.transition(PhaseFailed, claim, TransitionHandlerError, res.runErr)
	} else {
		reason := res.releasingReason(ctx)
		if res.yielded && !res.lost && isClosed(s.stopCh) {
			// Stop 已到达（stopCtx 的取消可能尚未传播到这里）：Stop 优先于让贤，
			// 改走 TransitionStop，不触发 OnYielded。
			reason = TransitionStop
		}
		s.transition(PhaseReleasing, claim, reason, nil)
	}
	return s.releaseTerm(session, res, invalidateErr)
}

// releaseUnheld 释放一个从未进入 PhaseHeld 的 Session，不消耗任期号。停机优先于失效判定：
// 只有确实因租约失效而来时才发布 PhaseLost 并按失租处理。
func (s *Server) releaseUnheld(ctx context.Context, session Session, claim Claim) termResult {
	res := termResult{term: s.Snapshot().Term, claim: claim}
	reason := TransitionStop
	if ctx.Err() == nil {
		res.lost, res.reason = true, LostReasonSessionDone
		reason = TransitionSessionDone
		s.publishLost(claim, LostReasonSessionDone, nil)
	} else {
		res.runErr = ctx.Err()
	}
	s.transition(PhaseReleasing, claim, reason, nil)
	return s.releaseTerm(session, res, nil)
}

// releasingReason 返回任期进入 PhaseReleasing 的原因：
// Stop 在 ctx 中可观测到时优先于让贤：让贤期间收到 Stop 改走 TransitionStop。
func (r termResult) releasingReason(ctx context.Context) TransitionReason {
	switch {
	case r.lost:
		return r.reason.transition()
	case ctx.Err() != nil:
		// Stop / 取消打断了 Handler（让贤期间同样适用：Stop 优先，不走 YIELDED）。
		return TransitionStop
	case r.yielded:
		return TransitionYielded
	default:
		return TransitionHandlerDone
	}
}

// releaseTerm 释放 Session、通知 OnReleased，并把释放错误记入状态。invalidateErr 是通知协调器
// 停止续约时产生的错误（没有则为 nil），与 Release 的错误一并上报给调用方。
func (s *Server) releaseTerm(session Session, res termResult, invalidateErr error) termResult {
	// Release 使用独立的、有界的清理 context（见 releaseSession），不随 Stop 取消：
	// 尊重 context 的协调器在停机之后仍能完成释放，租约不会残留到 TTL 过期。
	res.releaseErr = errors.Join(invalidateErr, releaseSession(session, s.releaseTimeout))
	s.recordStateError(res.releaseErr)
	s.notifyReleased(res.term, res.claim, res.releaseErr)
	return res
}

// joined 返回该任期最终上报给调用方的错误：运行带回的错误与释放结果的合并。
// 让贤终结的任期只上报释放结果：ErrYield 与让贤取消的 context 错误都不是错误，
// 绝不能污染 FinalErr 或在 Stop 时把服务误判为失败。
func (r termResult) joined() error {
	if r.yielded {
		return r.releaseErr
	}
	return errors.Join(r.runErr, r.releaseErr)
}

// runHandler 在当前任期的 context 下执行 Handler，阻塞到它退出。返回 Handler 的错误（panic 被恢复后
// 是包装 ErrHandlerPanic 的错误）；有效性复查没有通过时 Handler 不运行，返回 nil（任期已失租或已让贤）或
// ctx 的错误（已停机）。任期的结论通过 ctl 读取；返回的任期已经终结——watcher 已经退出，之后不会再有
// 针对该任期的 PhaseLost。活跃任期登记在 activeTerm 上供 YieldCurrent 定位，终结时立即清理。
//
// TermContextFunc 链在 Handler 之前的同一次有效性复查之后执行，并与 Handler 共用同一个
// panic 恢复保护块：钩子 panic 同样被恢复为包装 ErrHandlerPanic 的错误，经 finish 终结任期。
func (s *Server) runHandler(ctx context.Context, ctl *termControl) error {
	s.handlerMu.Lock()
	for s.handlerRunning {
		// Wait for any prior handler to exit before starting a new one. This is the
		// single-writer guarantee: at most one Handler runs per Server.
		wait := s.handlerDone
		s.handlerMu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
		s.handlerMu.Lock()
	}
	s.handlerRunning = true
	s.handlerDone = make(chan struct{})
	done := s.handlerDone
	s.handlerMu.Unlock()
	// 登记活跃任期供 YieldCurrent 定位（runTerm 已在进入 HELD 前登记过一次，这里为
	// 直接调用 runHandler 的路径补登记）。任期终结后由闭包 defer 与这里的外层 defer
	// 以 CAS 清理：只清掉仍指向本 ctl 的指针，绝不误清下一任期的登记。
	s.activeTerm.Store(ctl)

	defer func() {
		s.handlerMu.Lock()
		s.handlerRunning = false
		close(done)
		s.handlerMu.Unlock()
	}()
	defer func() {
		s.activeTerm.CompareAndSwap(ctl, nil)
	}()

	// 有效性复查（第 1 次）：OnAcquired 回调执行期间租约可能已经失效、Start 的 context
	// 也可能已经被取消，而 runTerm 拿到 Session 时的那一次检查已经过去。复查没通过的任期
	// 在运行 Handler 之前就终结：TermContextFunc 链同样不触发。
	switch {
	case isClosed(ctl.session.Done()):
		// 与 watcher 观测到 Done 关闭同路：发布 PhaseLost，按失租重抢。
		// 此时 cancel 尚未绑定，loseLocked 的 nil 守卫负责跳过取消。
		ctl.lose(LostReasonSessionDone, nil)
		return nil
	case ctx.Err() != nil:
		// 停机打断：任期未失租，正常终结后由 runTerm 走 RELEASING -> STOPPED。
		ctl.finish(ctx.Err())
		return ctx.Err()
	case ctl.isYielding():
		// OnAcquired 返回后、Handler 启动前已收到 YieldCurrent：任期在失效的
		// context 上不启动 Handler，直接按让贤终结（真实失租在上面两条先行判定）。
		ctl.finish(nil)
		return nil
	}

	// TermContextFunc 链与 Handler 在同一个 panic 保护块内：钩子或 Handler 的 panic 都被
	// 恢复成包装 ErrHandlerPanic 的错误并经 finish 终结任期，runTerm 才能像对待其他致命
	// 错误一样先发布 FAILED 再释放 Session；放任它 unwind 会让 Server 以 COMPLETED 收尾，
	// Session 也要等到 TTL 才释放。
	//
	// cancel 与 watcherDone / watcherStop 在闭包外声明、闭包内不注册任何停 watcher 的
	// defer：这样 Handler 退出时只有闭包内唯一的 defer（recover + finish）先执行，
	// ctl.state 先被 finish 封死；闭包返回之后才在外部依次 cancel、close(watcherStop)
	// 与等 watcher 退出。若把停 watcher 的 defer 注册在闭包内，LIFO 会让它先于 finish
	// 执行，等 watcher 的窗口期内 watcher 仍能抢先以 SessionDone 覆盖 Invalidated 等结论。
	// watcher 监听 watcherStop 而非 handlerCtx.Done：Yield / YieldCurrent 取消
	// handlerCtx 通知 Handler 收尾时 watcher 必须继续监听 Session.Done 与父 ctx，
	// 收尾窗口内一旦真实失租立即发布 PhaseLost（见 lose 对 termYielding 的处理）。
	var cancel context.CancelFunc
	var watcherDone chan struct{}
	var watcherStop chan struct{}
	handlerErr := func() (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				err = panicError(recovered)
			}
			ctl.finish(err)
			s.activeTerm.CompareAndSwap(ctl, nil)
		}()

		// 链式执行 TermContextFunc：有回调时初始 ctx 基于 WithClaim(ctx, ctl.claim)，
		// 已携带当前任期 Claim 且继承父 stopCtx，但尚未放入 termContextKey 任期控制器；
		// 无回调的默认路径直接以 ctx 为基，避免多套一层 WithClaim。某个回调返回 nil 时
		// 沿用前一个 ctx（见 applyTermContextFuncs）。
		baseCtx := ctx
		if len(s.termContextFuncs) > 0 {
			baseCtx = WithClaim(ctx, ctl.claim)
		}
		customCtx := applyTermContextFuncs(baseCtx, ctl.session, s.termContextFuncs)

		// 在最外层无条件再包裹当前任期的 Claim、termControl 与 WithCancel：回调即使用
		// WithClaim 覆盖成错误 Claim、或返回非派生自父 ctx 的 context.Background()，Handler
		// 拿到的 Claim 仍是当前任期的真实 Claim，Invalidate 仍能定位本任期。termControl 只对
		// 本任期可见，是 Invalidate 定位“当前任期”的唯一入口。
		var handlerCtx context.Context
		handlerCtx, cancel = context.WithCancel(context.WithValue(WithClaim(customCtx, ctl.claim), termContextKey{}, ctl))
		ctl.setCancel(cancel)

		// 有效性复查（第 2 次）：TermContextFunc 执行期间租约才失效、父 ctx 才被取消，
		// 或 YieldCurrent 才命中本任期的，同样不在已经失效/取消的 context 上启动
		// Handler。结论统一交给 defer 中的 finish 仲裁：Session.Done 已关闭时发布
		// 失租，ctx 错误时正常终结，已经让贤时按让贤终结。
		switch {
		case isClosed(ctl.session.Done()):
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case ctl.isYielding():
			return nil
		}

		watcherDone = make(chan struct{})
		watcherStop = make(chan struct{})
		go func() {
			defer close(watcherDone)
			ctxDone := ctx.Done()
			for {
				select {
				case <-ctl.session.Done():
					ctl.lose(LostReasonSessionDone, nil)
					return
				case <-ctxDone:
					// 父 stopCtx 取消（Stop / Start 的 ctx 取消）只意味着停机，不判失租。
					// 钩子返回了非派生 ctx（如 context.Background()）时，外层 WithCancel 不会
					// 随父 ctx 取消，故在此仅取消 handlerCtx；随后 Handler 退出，finish 按
					// 非失租正常终结，runTerm 走 RELEASING -> STOPPED。
					// 取消后不退出：禁用本分支继续监听 Session.Done，直到 watcherStop，
					// 这样让贤收尾窗口内 Stop 已到、随后失租的交错也能立即发布 PhaseLost。
					cancel()
					ctxDone = nil
				case <-watcherStop:
					return
				}
			}
		}()

		return s.handler(handlerCtx)
	}()
	// 闭包返回即 finish 已封死 ctl.state；此后才依次取消 handlerCtx、关闭 watcherStop
	// 并等 watcher 退出，watcher 即使在此期间观测到 Done 关闭也只能空转，不会覆盖既有
	// 结论。finish 对 Session.Done 的同步复查同时兜底 watcher 尚未调度完成的竞态。
	// handlerCtx.Done 不再作为 watcher 的退出信号：让贤收尾期间 Handler context 已取消，
	// watcher 仍须存活到这里，才能在收尾窗口内把 Session.Done 关闭改判为失租。
	if cancel != nil {
		cancel()
	}
	if watcherStop != nil {
		close(watcherStop)
	}
	if watcherDone != nil {
		<-watcherDone
	}
	return handlerErr
}

// applyTermContextFuncs 按注册顺序依次执行 TermContextFunc 链，任何一个返回 nil 都被
// 忽略并沿用前一个 ctx。调用方把它放在与 Handler 相同的 panic 恢复保护块内执行，因此
// 回调 panic 与 Handler panic 得到完全一致的恢复与终结语义。
func applyTermContextFuncs(base context.Context, session Session, fns []TermContextFunc) context.Context {
	current := base
	for _, fn := range fns {
		if next := fn(current, session); next != nil {
			current = next
		}
	}
	return current
}

// panicError 把 Handler 或 TermContextFunc 的 panic 值包装成错误：外层一定是
// ErrHandlerPanic，并附上 panic 发生时的调用栈。panic 值本身是 error 时原样保留在包装链里，
// 调用方仍然可以用 errors.Is 识别它。
func panicError(recovered any) error {
	if err, ok := recovered.(error); ok {
		return fmt.Errorf("%w: %w\n%s", ErrHandlerPanic, err, debug.Stack())
	}
	return fmt.Errorf("%w: %v\n%s", ErrHandlerPanic, recovered, debug.Stack())
}

// isClosed 报告 ch 是否已经关闭（非阻塞）。
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
