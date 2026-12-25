package lease

import "errors"

// Sentinels for lease transport failures.
var (
	// ErrNoClaim is returned by RequireClaim when the context carries no Claim.
	ErrNoClaim = errors.New("lease: context carries no claim")
	// ErrInvalidConfig is returned by NewServer when a required argument is nil.
	ErrInvalidConfig = errors.New("lease: invalid server configuration")
	// ErrReleaseFailed identifies any error returned while releasing a Session.
	// It distinguishes cleanup failures from Handler or lifecycle cancellation.
	ErrReleaseFailed = errors.New("lease: release failed")
	// ErrReleaseTimeout is returned when Session.Release does not complete within
	// the cleanup deadline. It is joined with ErrReleaseFailed.
	ErrReleaseTimeout = errors.New("lease: release timed out")
	// ErrClaimInvalidated 是工作负载主动宣告失租的哨兵错误：Handler 顶层返回包装它的 error 时，
	// Server 按失租处理（发布 PhaseLost 并重新抢锁），而不是当作确定性失败；
	// 由 Invalidate / InvalidateWithCause 触发的失租，其 OnLost 与 Transition 的 err 同样包装它。
	//
	// 哨兵路径只在错误能原样到达 Handler 顶层时生效。会自行重试错误的深层调用栈到不了顶层，
	// 例如 chainscanner.Scanner.Run 对 Consumer 返回的错误自动重试、不会把它们交还给调用方；
	// 这类场景必须在该组件内直接调用包级函数 lease.Invalidate(ctx) / lease.InvalidateWithCause(ctx, cause)。
	ErrClaimInvalidated = errors.New("lease: claim invalidated")
	// ErrHandlerPanic 表示 Handler 发生了 panic。Server 恢复它之后按致命的 Handler 错误处理：发布
	// PhaseFailed（TransitionHandlerError）、释放 Session，再把包装了本哨兵的错误从 Start 返回。
	// panic 值本身是 error 时原样保留在包装链里（errors.Is 仍然可以识别），消息中附有 panic 时的调用栈。
	ErrHandlerPanic = errors.New("lease: handler panicked")
	// ErrYield 是优雅让贤的哨兵错误：Handler 自行完成收尾落盘后顶层返回包装它的 error 时，
	// Server 按计划内交棒处理（HELD -> RELEASING(YIELDED) -> ACQUIRING），不发布 PhaseLost、
	// 不触发 OnLost，也不把 ErrYield 记入 Snapshot.LastError 或 FinalErr；随后释放 Session
	// 并在 Yield 冷却之后重抢。与 Yield(ctx) / (*Server).YieldCurrent() 的边界差异：哨兵路径
	// 只在错误能原样到达 Handler 顶层时生效，且不会提前取消 Handler context——Handler 必须
	// 自己先完成收尾再返回；而 Yield(ctx) / YieldCurrent() 是立即触发的控制面入口，会取消
	// Handler context 通知它开始优雅收尾，收尾返回 nil、仅取消错误或 ErrYield 都算让贤终结。
	// 注意 panic(ErrYield) 不是让贤：panic 一律按 ErrHandlerPanic 致命错误处理。
	ErrYield = errors.New("lease: term yielded")
	// errNilSession is the error produced when a Coordinator returns a nil
	// Session with a nil error. It is treated as a transient acquire failure.
	errNilSession = errors.New("lease: coordinator returned nil session")
)
