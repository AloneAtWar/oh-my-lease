package lease

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// InvalidatableSession 是 Session 的可选扩展。工作负载主动宣告失租（调用 Invalidate，或 Handler
// 顶层返回包装 ErrClaimInvalidated 的错误）时，Server 会立即调用 Invalidate 通知协调器停止续约
// 心跳，不必等到 Handler 退出后的 Release。未实现该接口的 Session 不受影响。
//
// Invalidate 必须非阻塞并尽快返回：它在状态机的关键路径上被同步调用，且先于 Handler context 取消。
// 返回的 error 会并入该任期的释放结果，经 OnReleased、Start 与 Stop 一并上报。
type InvalidatableSession interface {
	Session

	// Invalidate 的 cause 是失租原因，一定包装 ErrClaimInvalidated。
	Invalidate(cause error) error
}

// Invalidate 主动宣告 ctx 所绑定的当前任期失租（Fencing Invalidation），用于本地 Session.Done
// 尚未感知、但下游已经通过 Fencing Token / 事务 Epoch 拒绝写入的场景（例如存储返回
// ErrStaleLeaseEpoch，或 Kafka 事务被 PRODUCER_FENCED）。
//
// 这是包级函数：只需要 Handler 的 ctx，深层组件不必透传 *Server。任期是按 ctx 携带的任期控制器
// 定位的，所以保留 ctx 值的派生（例如 context.WithoutCancel）同样有效。
//
// 生效时依次：发布 PhaseLost（触发 OnTransition / OnLost）-> 通知协调器停止续约（Session 实现
// InvalidatableSession 时）-> 取消 Handler context。随后 Server 释放该任期并重新抢锁，
// Handler 带回的错误不会被当作确定性失败。
//
// 返回 true 表示本次调用完成了宣告。以下情况返回 false 且没有任何副作用：ctx 没有绑定任期
// （例如来自任期之外的 context）、该任期已经结束或已经被宣告失租、ctx 绑定的是更早的任期。
// 因此调用是幂等且并发安全的，不会误伤后续新任期。不得在 Observer 回调内同步调用，会死锁。
//
// 何时用它而不是返回包装 ErrClaimInvalidated 的错误：哨兵路径只在错误能原样到达 Handler 顶层时
// 生效。chainscanner.Scanner.Run 这类会自动重试 Consumer 错误的深层调用栈不会把错误交还给
// Handler，下游拒绝写入时必须在组件内部直接调用本函数。
func Invalidate(ctx context.Context) bool {
	return InvalidateWithCause(ctx, ErrClaimInvalidated)
}

// InvalidateWithCause 与 Invalidate 相同，但用 cause 说明失租原因。cause 保留在 OnLost 与
// Transition 的 err 中，外层一定包装 ErrClaimInvalidated；cause 为 nil 时等同于 Invalidate。
func InvalidateWithCause(ctx context.Context, cause error) bool {
	ctl, ok := ctx.Value(termContextKey{}).(*termControl)
	if !ok {
		return false
	}
	return ctl.lose(LostReasonInvalidated, invalidationCause(cause))
}

// Invalidate 与包级函数 lease.Invalidate 语义相同，但只对绑定本 Server 的任期生效：
// ctx 绑定的是其他 Server 的任期时返回 false。
func (s *Server) Invalidate(ctx context.Context) bool {
	return s.InvalidateWithCause(ctx, ErrClaimInvalidated)
}

// InvalidateWithCause 与包级函数 lease.InvalidateWithCause 语义相同，但只对绑定本 Server 的任期生效。
func (s *Server) InvalidateWithCause(ctx context.Context, cause error) bool {
	ctl, ok := ctx.Value(termContextKey{}).(*termControl)
	if !ok || ctl.server != s {
		return false
	}
	return ctl.lose(LostReasonInvalidated, invalidationCause(cause))
}

// yieldAfterInvalidation 是工作负载宣告失租后的让贤：先等待固定的让贤冷却，再按 Backoff 对
// 连续宣告失租递增退避——连续第 streak 个任期被宣告失租时等待 Backoff.Wait(ctx, streak-1)，
// 所以第 1 次只等基础延迟，之后逐次递增。任何一个以其他方式结束的任期都会让 streak 复位。
// 没有退避的话，每个任期都确定性宣告失租的 Handler 会无间隔地反复抢锁。
//
// 等待期间处于 PhaseAcquiring，可被 Stop 或 Start 的 context 取消打断；返回 context 的错误
// （未取消时为 nil）。streak 非正时不等待。
func (s *Server) yieldAfterInvalidation(ctx context.Context, streak int) error {
	if streak <= 0 {
		return nil
	}
	if err := waitCooldown(ctx, s.invalidateCooldown); err != nil {
		return err
	}
	if !s.backoff.Wait(ctx, streak-1) {
		return ctx.Err()
	}
	return nil
}

// invalidationCause 规范化工作负载宣告失租的原因，保证 LostReasonInvalidated 对应的 err 一定
// 包装 ErrClaimInvalidated：nil 回退为哨兵本身，未包装哨兵的 cause 在外层补上哨兵。
func invalidationCause(cause error) error {
	switch {
	case cause == nil:
		return ErrClaimInvalidated
	case errors.Is(cause, ErrClaimInvalidated):
		return cause
	default:
		return fmt.Errorf("%w: %w", ErrClaimInvalidated, cause)
	}
}

// invalidateSession 在 Session 实现 InvalidatableSession 时通知协调器停止续约；返回的错误与
// Release 的错误一样带有 ErrReleaseFailed 出处。未实现该接口时返回 nil。
func invalidateSession(session Session, cause error) error {
	invalidatable, ok := session.(InvalidatableSession)
	if !ok {
		return nil
	}
	if err := invalidatable.Invalidate(cause); err != nil {
		return errors.Join(ErrReleaseFailed, fmt.Errorf("session invalidate: %w", err))
	}
	return nil
}

// waitCooldown 等待让贤冷却 d 结束，d 非正时不等待。返回 context 的错误（未取消时为 nil）。
func waitCooldown(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// termContextKey 是任期控制器在 context 中的键类型，外部包无法伪造或碰撞。
type termContextKey struct{}

// String 返回该 context 键的描述。
func (termContextKey) String() string { return "lease.term" }
