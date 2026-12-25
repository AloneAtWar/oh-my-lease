package lease

import (
	"context"
	"time"
)

// Yield 主动触发 ctx 所绑定的当前任期优雅让贤（计划内交棒），是控制面触发入口，
// 语义与 Invalidate 对称但结论完全不同：优雅让贤不进入 PhaseLost、不触发 OnLost，
// 也不通知 InvalidatableSession；它只取消 Handler context 通知工作负载开始收尾，
// Handler 在租约仍有效期间完成落盘后退出，Server 再以 RELEASING(YIELDED) 发布迁移、
// 触发 OnYielded，在 Yield 冷却之后重抢。让贤期间真实失租（Session.Done 关闭或
// Invalidate）始终优先，一旦发生即改判失租。
//
// 这是包级函数：只需要 Handler 的 ctx，深层组件不必透传 *Server。任期按
// ctx.Value(termContextKey{}) 定位，所以保留 ctx 值的派生（例如
// context.WithoutCancel(ctx)）同样有效。与返回 ErrYield 的哨兵路径相比，Yield 是立即
// 触发：Handler 还在运行时就能通知它收尾，哨兵路径则要等 Handler 自己完成收尾并把
// 错误带回顶层。深层调用栈吞掉错误、到不了顶层时必须用本函数（或 YieldCurrent）。
//
// 返回 true 表示本次调用完成了让贤触发。以下情况返回 false 且没有任何副作用：ctx
// 没有绑定任期（例如来自任期之外的 context）、该任期已经结束、已经失租或已经让贤、
// ctx 绑定的是更早的任期。因此调用是幂等且并发安全的，不会误伤后续新任期。不得在
// Observer 回调内同步调用（重入约束与 Invalidate / Stop 一致），需要时应另起 goroutine 或只置位标记。
func Yield(ctx context.Context) bool {
	ctl, ok := ctx.Value(termContextKey{}).(*termControl)
	if !ok {
		return false
	}
	return ctl.yield()
}

// Yield 与包级函数 lease.Yield 语义相同，但只对绑定本 Server 的任期生效：ctx 绑定
// 的是其他 Server 的任期时返回 false。
func (s *Server) Yield(ctx context.Context) bool {
	ctl, ok := ctx.Value(termContextKey{}).(*termControl)
	if !ok || ctl.server != s {
		return false
	}
	return ctl.yield()
}

// YieldCurrent 从控制面触发当前活跃任期优雅让贤，适用于运维侧的计划内交棒（例如
// 收到 /step-down 信号的进程主动让出主节点）。它不需要 Handler 的 ctx：通过 Server
// 上独立登记的活跃任期指针定位当前任期，语义与 Yield(ctx) 相同——取消 Handler
// context 通知收尾，不发布 PhaseLost、不触发 OnLost、不调用
// InvalidatableSession.Invalidate。
//
// 返回 true 表示命中了活跃任期并完成了让贤触发。当前没有活跃任期时返回 false 且
// 没有任何副作用：STARTING / ACQUIRING（包括让贤冷却期）/ STOPPED / FAILED 阶段、
// 任期已失租、已让贤或已退出时都不命中。调用幂等、并发安全；不得在 Observer 回调
// 内同步调用，需要时应另起 goroutine 或只置位标记。
func (s *Server) YieldCurrent() bool {
	ctl := s.activeTerm.Load()
	if ctl == nil {
		return false
	}
	return ctl.yield()
}

// waitYieldCooldown 让贤冷却：等待 s.yieldCooldown，期间处于 PhaseAcquiring，可被
// Stop / Start 的 context 取消打断；返回 context 的错误（未取消时为 nil）。
// 冷却不叠加 Backoff 退避，也不触碰连续宣告失租的 streak 计数。
func (s *Server) waitYieldCooldown(ctx context.Context) error {
	return waitYieldCooldown(ctx, s.yieldCooldown)
}

// waitYieldCooldown 等待固定的让贤冷却 d；d 非正时不等待（但已取消的 ctx 仍返回其错误）。
func waitYieldCooldown(ctx context.Context, d time.Duration) error {
	return waitCooldown(ctx, d)
}
