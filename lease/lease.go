package lease

import "context"

// Claim is the lease ownership ticket propagated through the Handler context.
// OMB does not interpret Epoch's storage semantics; it only carries the value
// end to end.
//
// Claim 是通过 Handler context 传递的租约凭证（资源、持有者、任期 Epoch）。
// OMB 不解释 Epoch 的存储语义，只负责端到端透传，业务可用它做写入防护（fencing）。
type Claim struct {
	Resource string
	Owner    string
	Epoch    uint64
}

// Session is one held lease. Done closes when the lease is no longer held (for
// example, the coordinator revoked it or the connection dropped). Release
// relinquishes the lease explicitly.
//
// Release must honor its context. The Server calls Release with an independent,
// configurable-deadline context (not derived from Start/Stop cancellation) so a
// cooperative implementation can finish releasing even after Stop and is bounded
// by that deadline; the Server reports a deadline overrun as ErrReleaseTimeout.
// The Server cannot force an implementation that ignores its context to return:
// such an implementation may block Start/Stop longer than the deadline, and the
// lease is then only recovered by its TTL. Implementations should therefore
// respect cancellation.
//
// Session 是一次持有中的租约：Done 在失去租约（被撤销或连接断开）时关闭；
// Release 主动释放，Server 会用独立的带超时 context 调用它，实现必须尊重
// context，否则只能等租约 TTL 过期。Session 可以额外实现 InvalidatableSession：
// 工作负载主动宣告失租时，Server 会立即通知协调器停止续约。
type Session interface {
	Claim() Claim
	Done() <-chan struct{}
	Release(context.Context) error
}

// Coordinator grants leases for one resource. Acquire blocks until the lease is
// obtained or ctx is canceled. The Server treats every non-context Acquire error
// as transient and retries it with backoff. Implementations must therefore
// validate permanent configuration errors (for example credentials or malformed
// endpoints) when they are constructed, before they are passed to NewServer.
//
// Coordinator 为某个资源发放租约（例如基于 Redis / etcd 实现），Acquire 阻塞直到
// 拿到租约或 ctx 取消。非 context 错误都会被当作暂时错误带退避重试，所以配置类
// 的永久错误应在构造时就校验掉。
type Coordinator interface {
	Acquire(ctx context.Context, resource string) (Session, error)
}

// Handler runs the leased work. It receives a context that carries the Claim and
// is canceled when the lease is lost, gracefully yielded, or Stop is called. A nil
// error ends Start normally; a non-nil error is returned to Kratos (it does not
// trigger reacquire). Only a lost or yielded lease causes the Server to reacquire
// and re-run the Handler: Session.Done closing, Invalidate being called with the
// Handler context, or the Handler returning an error that wraps
// ErrClaimInvalidated; a graceful yield is triggered by Yield / YieldCurrent or by
// the Handler returning an error that wraps ErrYield after finishing its cleanup.
// The sentinel path only works when that error reaches the Handler's top level:
// a call stack that retries errors itself, such as chainscanner.Scanner.Run
// retrying every Consumer error, never returns it, so a deep component must
// call lease.Invalidate(ctx) (or lease.InvalidateWithCause(ctx, cause)) instead.
// A panic is recovered and handled like a fatal Handler error that wraps
// ErrHandlerPanic. Callers that want retry-on-error should wrap their Handler
// or introduce an explicit retry policy.
//
// Handler 是持有租约期间执行的工作（典型用法：加载最新扫描状态后调用
// Scanner.Run）。context 在失去租约、优雅让贤或 Stop 时取消；只有失租或让贤会让
// Server 重新抢租约并再次运行 Handler，Handler 自己返回其他错误不会触发重抢。
// 计划内交棒时 Handler 应先在租约仍有效期间完成收尾落盘，再返回包装 ErrYield 的
// 错误（或经 Yield / YieldCurrent 被取消后以 nil / 取消错误收尾）：让贤不算失租，
// 不触发 OnLost。下游通过
// Fencing Token 拒绝写入时，Handler 可以调用 lease.Invalidate(ctx)（包级函数，深层组件
// 拿不到 *Server 也能用），或直接返回包装 ErrClaimInvalidated 的错误，让这次失败按失租
// 重抢，而不是被当作确定性失败。注意哨兵路径只在错误能原样到达 Handler 顶层时生效：
// chainscanner.Scanner.Run 会自动重试 Consumer 返回的错误，不会把它交还给 Handler，
// 这类深层调用栈必须在组件内部直接调用 lease.Invalidate(ctx)。
type Handler func(context.Context) error

// WithClaim returns a copy of ctx that carries the lease Claim.
func WithClaim(ctx context.Context, claim Claim) context.Context {
	return context.WithValue(ctx, claimContextKey{}, claim)
}

// ClaimFromContext reports the lease Claim carried by ctx. ok is false when no
// Claim is present.
func ClaimFromContext(ctx context.Context) (claim Claim, ok bool) {
	claim, ok = ctx.Value(claimContextKey{}).(Claim)
	return claim, ok
}

// RequireClaim returns the lease Claim carried by ctx, or an error when no Claim
// is present. It fails closed: a handler must hold the lease to proceed.
func RequireClaim(ctx context.Context) (Claim, error) {
	claim, ok := ClaimFromContext(ctx)
	if !ok {
		return Claim{}, ErrNoClaim
	}
	return claim, nil
}

// claimContextKey is an unexported key type so external packages cannot collide.
type claimContextKey struct{}

// claimCarrier adapts claimContextKey to the context.Value lookup.
func (claimContextKey) String() string { return "lease.Claim" }
