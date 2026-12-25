package lease

import (
	"context"
	"time"
)

// Option configures a lease Server.
type Option func(*options)

// TermContextFunc 在每次真正启动 Handler 之前调用，用于为当前任期派生 Handler context。
// 组装处可据此从 session 提取受控的能力子集（如续约闭包、剩余租期查询、etcd LeaseID）
// 或注入任期级日志/追踪字段，而无需由 lease 包默认暴露原始 Session（尤其是 Release）。
//
// 契约与使用约束（风格对齐 Observer）：
//   - 回调应基于传入的 ctx 派生（如 context.WithValue），不得阻塞或执行慢 I/O；
//     它在任期的关键路径上同步执行，阻塞会拖慢 Handler 启动与状态机推进。
//   - 不得在回调中调用 session.Release，也不建议把原始 Session 直接放入 ctx 透传给
//     下游业务；推荐仅提取所需的只读或受控子能力（续约闭包、剩余租期查询、etcd
//     LeaseID 等），把是否暴露、暴露哪个子集留给组装处决定。
//   - 不得在回调内同步调用 Server.Stop、Invalidate 或 Yield / YieldCurrent（包级函数
//     与 Server 方法都算，含 InvalidateWithCause），需要时应另起 goroutine 或只置位
//     标记；回调收到的 ctx 尚未绑定任期控制器，同步调用也不会作用于当前任期。
//   - 传入的 ctx 已携带当前任期的 Claim（WithClaim(ctx, ctl.claim)）且继承父
//     stopCtx；回调返回 nil 时沿用前一个 ctx。全部回调执行完毕后，Server 在最外层
//     再包裹当前任期的 Claim、任期控制器与带取消的 context：即使回调试图用 WithClaim
//     覆盖成错误 Claim，或返回非派生自父 ctx 的 context.Background()，外层保护与
//     watcher 的父 ctx 监听仍保证 Handler 拿到的 Claim 正确、且在失租/停机时被取消。
//
// TermContextFunc is invoked synchronously before each Handler start to derive
// that term's Handler context from the incoming ctx and the held Session.
// Implementations must derive from the passed ctx, must not block, must not
// call Session.Release, and must not synchronously call Server.Stop or
// Invalidate from inside the callback. Returning nil keeps the previous ctx.
type TermContextFunc func(ctx context.Context, session Session) context.Context

type options struct {
	backoff            Backoff
	releaseTimeout     time.Duration
	observers          []Observer
	termContextFuncs   []TermContextFunc
	invalidateCooldown time.Duration
	yieldCooldown      time.Duration
}

func defaultOptions() *options {
	return &options{
		backoff:            NewExponentialBackoff(),
		releaseTimeout:     defaultReleaseTimeout,
		invalidateCooldown: defaultInvalidateCooldown,
		yieldCooldown:      defaultYieldCooldown,
	}
}

// WithBackoff sets the retry strategy used between transient Acquire failures.
// The Backoff must honor context cancellation. Passing nil keeps the default
// exponential backoff.
func WithBackoff(b Backoff) Option {
	return func(o *options) {
		if b != nil {
			o.backoff = b
		}
	}
}

// WithReleaseTimeout sets the cleanup deadline used for Session.Release.
// Non-positive values keep the default timeout.
func WithReleaseTimeout(timeout time.Duration) Option {
	return func(o *options) {
		if timeout > 0 {
			o.releaseTimeout = timeout
		}
	}
}

// WithObserver 注册生命周期观测者，可以重复注册，回调按注册顺序依次通知。
// 所有字段均为 nil 的 Observer 会被忽略。回调的顺序保证与使用约束见 Observer。
func WithObserver(obs Observer) Option {
	return func(o *options) {
		if !obs.isEmpty() {
			o.observers = append(o.observers, obs)
		}
	}
}

// WithTermContext 注册任期上下文派生钩子，可多次注册并按注册顺序依次链式执行。
// 传 nil 时忽略；回调返回 nil 时忽略并沿用前一个 context。回调在有效性复查之后、
// Handler 启动之前同步执行，与 Handler 启动严格对应：拿到即失效/已停机、或在
// OnAcquired 回调期间才失效/取消的任期不会触发本钩子。回调 panic 与 Handler panic
// 同等处理（恢复为包装 ErrHandlerPanic 的致命错误）。契约约束见 TermContextFunc。
func WithTermContext(fn TermContextFunc) Option {
	return func(o *options) {
		if fn != nil {
			o.termContextFuncs = append(o.termContextFuncs, fn)
		}
	}
}

// WithInvalidateCooldown 设置工作负载主动宣告失租（调用 Invalidate，或让 Handler 顶层返回包装
// ErrClaimInvalidated 的错误）之后的让贤冷却：下一轮抢锁开始之前等待 d，期间处于 PhaseAcquiring，
// 可被 Stop 或 Start 的 context 取消打断。默认 1s。连续宣告失租时，冷却之后还会按 Backoff 递增
// 退避，这一层保护与 d 无关。
//
// 传 0 表示显式关闭固定冷却：每次宣告失租后只隔 Backoff 的基础延迟（默认 100ms）就重抢。
// Handler 如果每个任期都会宣告失租（例如下游持续以 Fencing Token 拒绝写入），前几轮的重抢会
// 明显变快，要等连续失租的退避涨上来才慢下来，需要自行确认这是想要的行为；负值被忽略，保持默认。
func WithInvalidateCooldown(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.invalidateCooldown = d
		}
	}
}

// WithYieldCooldown 设置优雅让贤（Handler 返回 ErrYield，或调用 Yield / YieldCurrent）释放
// 租约之后的让贤冷却：下一轮在 PhaseAcquiring 等待 d 再发起 Acquire，期间可被 Stop 或 Start
// 的 context 取消打断。默认 1s；负值被忽略，保持默认。
//
// 让贤冷却不叠加 Backoff 的递增退避，也不累加 Invalidate 的连续失租计数（任何非 INVALIDATED
// 结束的任期都会复位该计数，让贤同样复位）。传 0 表示显式关闭固定等待：Handler 若每任期都
// 立即让贤，会以最快速度反复重抢形成自抢热循环，只有确认交棒节奏由协调器或其他机制约束时
// 才这样配置。
func WithYieldCooldown(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.yieldCooldown = d
		}
	}
}
