package lease

// Observer 是 lease 生命周期的观测回调集合，风格参照 httptrace.ClientTrace：高层回调
// （OnAcquired / OnLost / OnYielded / OnReleased / OnFailed / OnStopped）与低层的 OnTransition 共存，
// 所有字段可选，为 nil 的字段不产生任何开销。通过 WithObserver 注册，可以注册多个。
//
// 观测约定：
//   - term 一律等于回调执行时 Snapshot.Term 的值：OnAcquired 是刚进入的新任期；
//     OnAcquireError 发生时尚未进入新任期，因此是上一次持有的任期（从未持有则为 0）。
//   - 回调由 Server 串行触发，全局顺序与状态机严格一致；每次 Phase 迁移先触发 OnTransition，
//     再触发对应的高层回调。回调可能来自不同 goroutine，但同一时刻只有一个在执行。
//   - 触发回调时不持有状态锁，回调内调用 Server.Snapshot 不会死锁，读到的就是 Transition.Next。
//   - OnAcquired 严格先于 Handler 执行；OnLost 严格先于 Handler context 被取消；
//     OnYielded 在进入 RELEASING(YIELDED) 时触发，让贤是计划内交棒而不是失租。
//
// 使用约束（违反会导致死锁或拖慢状态机）：
//   - 回调在状态机关键路径上同步执行，不得阻塞或执行慢 I/O；
//   - 回调内不得同步重入调用 Stop 或 Invalidate（包级函数与 Server 方法都算，含
//     InvalidateWithCause），也不得同步重入调用 Yield / YieldCurrent，需要时应另起
//     goroutine 或只置位标记。
type Observer struct {
	// OnAcquireError 在 Acquire 返回将被退避重试的瞬态错误时触发（每次失败一次）。
	// attempt 是本轮连续失败的序号，与 Backoff.Wait 的 attempt 一致，首次失败为 0；
	// Acquire 成功后序号复位。因 Stop / 取消而退出的 context 错误不触发本回调。
	// 工作负载宣告失租之后的让贤退避不算获取失败，也不触发本回调。
	OnAcquireError func(term uint64, attempt int, err error)
	// OnAcquired 在 Session 通过有效性检查、真正持锁（PhaseHeld 已发布）后触发，
	// 严格先于 Handler 执行。拿到时即已失效的 Session 不会触发本回调；回调执行期间
	// 租约才失效或 Start 才被取消的任期，Handler 同样不会运行。
	OnAcquired func(term uint64, claim Claim)
	// OnLost 在进入 PhaseLost 时触发，先于 Handler context 取消，同一任期至多一次。
	// 拿到时即已失效的 Session 不构成任期，它的 OnLost 携带当时未自增的 term 与该 Session 的 Claim。
	// reason 为 LostReasonInvalidated 时 err 一定包装 ErrClaimInvalidated；
	// LostReasonSessionDone 时 err 为 nil。
	OnLost func(term uint64, claim Claim, reason LostReason, err error)
	// OnYielded 在优雅让贤进入 PhaseReleasing（TransitionYielded）时触发，紧随同一次迁移的
	// OnTransition 之后在同一临界区内串行触发，同一任期至多一次。让贤不进入 PhaseLost、
	// 不触发 OnLost；Stop 在让贤期间到达并改走 TransitionStop 时不触发本回调。
	OnYielded func(term uint64, claim Claim)
	// OnReleased 在该任期的 Session.Release 完成后触发，err 是释放结果（成功时为 nil）：
	// 包含 Session.Release 的错误，以及 Session 实现 InvalidatableSession 时其 Invalidate 的错误。
	OnReleased func(term uint64, claim Claim, err error)
	// OnFailed 在进入 PhaseFailed 时触发，err 是导致失败的错误：Handler 的致命错误或被恢复的
	// panic（包装 ErrHandlerPanic），或释放错误。claim 是失败的那个任期的 Claim。
	OnFailed func(term uint64, claim Claim, err error)
	// OnStopped 在进入 PhaseStopped 时触发；term 是最后持有的任期（从未持有则为 0）。
	// 以 PhaseFailed 结束的 Server 不会触发本回调。
	OnStopped func(term uint64)
	// OnTransition 在每次 Phase 迁移发布后触发，先于同一迁移对应的高层回调。
	// Prev / Next 是迁移前后的只读快照；重复进入同一 Phase 不构成迁移，不会触发。
	OnTransition func(Transition)
}

// Transition 是一次已经发布的 Phase 迁移。Prev / Next 是迁移前后的状态副本，
// Reason 说明触发原因，Err 是与本次迁移相关的错误（没有则为 nil，或仅取消的 context 错误）。
type Transition struct {
	Prev   Snapshot
	Next   Snapshot
	Reason TransitionReason
	Err    error
}
