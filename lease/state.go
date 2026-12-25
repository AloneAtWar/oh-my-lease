package lease

import "time"

// Phase describes the observable lifecycle of a lease Server.
//
// Phase 是 lease Server 可观测的生命周期阶段，固定为下列 7 个状态；失租来源等维度由
// LostReason 与 TransitionReason 表达，不新增 Phase。
type Phase string

const (
	// PhaseStarting is the initial state before Start begins acquiring a lease.
	//
	// PhaseStarting 是 Start 开始抢锁之前的初始状态。
	PhaseStarting Phase = "STARTING"
	// PhaseAcquiring means the Server is waiting for a lease or backing off after
	// a transient acquisition failure or a workload-driven invalidation.
	//
	// PhaseAcquiring 表示正在等待租约，或在 Acquire 瞬态失败、工作负载宣告失租后的
	// 让贤冷却与退避期间等待。
	PhaseAcquiring Phase = "ACQUIRING"
	// PhaseHeld means the Server owns a lease and is about to run or is running
	// its Handler.
	//
	// PhaseHeld 表示真正持有租约，Handler 即将运行或正在运行；只有进入本状态时 Term 才自增。
	PhaseHeld Phase = "HELD"
	// PhaseLost means the current term is no longer valid: Session.Done closed
	// or the workload invalidated it. The Handler context is canceled only after
	// this phase has been published.
	//
	// PhaseLost 表示当前任期已失效：Session.Done 关闭，或工作负载主动宣告失租（Invalidate /
	// ErrClaimInvalidated）。Handler context 只在本阶段发布之后才取消。
	PhaseLost Phase = "LOST"
	// PhaseReleasing means the Handler has exited and the Session is being
	// released.
	//
	// PhaseReleasing 表示 Handler 已退出（或 Session 未被持有），正在释放 Session。
	PhaseReleasing Phase = "RELEASING"
	// PhaseStopped means the Server completed normally or was canceled/stopped.
	//
	// PhaseStopped 表示 Server 正常结束，或被取消 / 停止。
	PhaseStopped Phase = "STOPPED"
	// PhaseFailed means the Handler failed (a fatal error or a recovered panic)
	// or Start is exiting with another non-cancellation error.
	//
	// PhaseFailed 表示 Handler 致命报错（含被恢复的 panic），或 Start 以其他非取消错误退出
	// （例如释放失败）。
	PhaseFailed Phase = "FAILED"
)

// LostReason 说明一个任期为何失租，是 PhaseLost 的来源维度。
type LostReason string

const (
	// LostReasonSessionDone 表示协调器关闭了 Session.Done：租约被撤销、TTL 过期或连接断开。
	LostReasonSessionDone LostReason = "SESSION_DONE"
	// LostReasonInvalidated 表示工作负载主动宣告失租：调用了 Invalidate / InvalidateWithCause，
	// 或 Handler 顶层返回了包装 ErrClaimInvalidated 的错误。
	LostReasonInvalidated LostReason = "INVALIDATED"
)

// TransitionReason 说明一次 Phase 迁移的触发原因，随 Transition 交给 OnTransition。
type TransitionReason string

const (
	// TransitionStart 表示 Start 首次开始抢锁（STARTING -> ACQUIRING）。
	TransitionStart TransitionReason = "START"
	// TransitionReacquire 表示上一任期释放完毕后开始下一轮抢锁（RELEASING -> ACQUIRING）。
	TransitionReacquire TransitionReason = "REACQUIRE"
	// TransitionAcquired 表示拿到有效 Session 并真正持锁（ACQUIRING -> HELD）。
	TransitionAcquired TransitionReason = "ACQUIRED"
	// TransitionSessionDone 表示因 Session.Done 关闭进入 PhaseLost。
	TransitionSessionDone TransitionReason = "SESSION_DONE"
	// TransitionInvalidated 表示因工作负载主动宣告失租进入 PhaseLost。
	TransitionInvalidated TransitionReason = "INVALIDATED"
	// TransitionHandlerDone 表示 Handler 正常返回后开始释放（HELD -> RELEASING）。
	TransitionHandlerDone TransitionReason = "HANDLER_DONE"
	// TransitionYielded 表示当前合法主节点优雅让贤并开始释放租约（HELD -> RELEASING）。
	// 让贤不进入 PhaseLost、不触发 OnLost，释放后经 REACQUIRE 回到 ACQUIRING 并在 Yield
	// 冷却之后重抢；Stop 在让贤期间到达时改走 TransitionStop 且不触发 OnYielded。
	TransitionYielded TransitionReason = "YIELDED"
	// TransitionStop 表示 Stop 被调用或 Start 的 context 被取消。
	TransitionStop TransitionReason = "STOP"
	// TransitionCompleted 表示工作负载自行结束后 Server 正常停止（进入 PhaseStopped）。
	TransitionCompleted TransitionReason = "COMPLETED"
	// TransitionHandlerError 表示未失租且 Handler 返回了非取消错误，或 Handler panic 被恢复
	// （进入 PhaseFailed）。
	TransitionHandlerError TransitionReason = "HANDLER_ERROR"
	// TransitionReleaseError 表示释放任期的操作失败（进入 PhaseFailed）；与 HANDLER_ERROR 一样，
	// FAILED 携带该任期的 Claim。
	TransitionReleaseError TransitionReason = "RELEASE_ERROR"
)

// Snapshot is an immutable observation of a lease Server. Claim is populated
// while a Session is held, lost, or releasing; it is zero while no Session is
// associated with the current phase. LastError retains the latest non-context
// lifecycle error for diagnostics and may outlive the phase in which it arose.
//
// Snapshot 是 lease Server 的只读状态副本。Term 是至今真正持有过的任期数：每次进入
// PhaseHeld 时从 1 单调递增，失租后重抢不复位，从未持有时为 0；拿到时即已失效的 Session
// 不进入 PhaseHeld，因此不消耗任期号。
type Snapshot struct {
	Phase     Phase
	Claim     Claim
	Since     time.Time
	LastError error
	// Term 是至今真正持有过的任期数，仅在进入 PhaseHeld 时自增（从 1 开始）；
	// PhaseHeld 期间即当前任期，其余阶段是最近一次持有的任期。
	Term uint64
}

// Snapshotter exposes lease lifecycle state without coupling callers to Server.
// Implementations must be safe for concurrent use and return a value copy.
type Snapshotter interface {
	Snapshot() Snapshot
}
