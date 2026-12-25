package ephemeral

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync/atomic"
	"time"
)

// Worker 是 New 所需的最小运行契约：Run 阻塞到本任期结束，并返回其结果。
type Worker interface {
	Run(context.Context) error
}

// ContextCloser 是可选的关闭契约：关闭时收到一个独立于运行 ctx、带上限的 context。
// 实现必须尊重 context，否则关闭会阻塞到它自行返回。
type ContextCloser interface {
	Close(context.Context) error
}

// Runner 把“构建 → 运行 → 关闭”收敛为可以反复调用的一次 Run，每次 Run 都是一个任期，
// 都构建并使用一个全新的实例。同一时刻最多只有一个任期：并发进入的 Run 立即返回
// ErrAlreadyRunning，不排队。
//
// Runner 必须通过 New 或 NewServer 构造，并且不得复制。
type Runner[T any] struct {
	slot         *Slot[T]
	build        func(context.Context) (T, error)
	run          func(context.Context, T, time.Duration) error
	stopTimeout  time.Duration
	closeTimeout time.Duration
	running      atomic.Bool
}

var _ Inspector[int] = (*Runner[int])(nil)

// New 构造用 Worker 契约驱动实例的 Runner。build 在每个任期开始时被调用一次，用于
// 构造该任期的新实例；它为 nil 时返回包装 ErrInvalidConfig 的错误。
func New[T Worker](build func(context.Context) (T, error), opts ...Option) (*Runner[T], error) {
	return newRunner(build, runWorker[T], opts...)
}

// NewServer 构造用 Server 契约驱动实例的 Runner：每个任期都委托 RunServer 运行实例，
// 因此 Stop 的超时由 WithStopTimeout 配置。它让 chainscanner.Server 这类一次性
// Kratos transport.Server 可以安全地跨多个任期反复重建。build 为 nil 时返回包装
// ErrInvalidConfig 的错误。
func NewServer[T Server](build func(context.Context) (T, error), opts ...Option) (*Runner[T], error) {
	return newRunner(build, runServer[T], opts...)
}

// Run 执行一个任期：构建新实例，在 Slot 中暴露它并运行，最后关闭它。
//
// 入口先检查 ctx 与并发：ctx 已取消时直接返回 ctx.Err()；已有任期在进行（包括正在
// 构建的阶段）时立即返回 ErrAlreadyRunning。随后：
//
//   - build 返回 error：原样返回该 error，不占用 Slot，也不调用 Close。
//   - build 在 error 为 nil 时返回 nil 实例（指针、接口等）：返回包装 ErrInvalidConfig
//     的错误，同样不占用 Slot、不调用 Close。
//   - build 期间 ctx 被取消：实例不运行也不暴露，但仍调用 Close 释放它刚占用的资源，
//     返回 errors.Join(ctx.Err(), closeErr)。
//   - 否则运行实例。运行期间 Inspect 可以读到它；运行结束、实例不再可见之后，
//     如果实例实现了 ContextCloser 或 io.Closer，就用独立的超时预算关闭它。
//
// 返回值是 errors.Join(runErr, closeErr)，运行错误与关闭错误都原样保留：即使运行
// 因 ctx 取消而结束，关闭错误也不会被取消掩盖。run panic 时 Run 不恢复它，但实例
// 仍然在撤出观测槽之后被关闭。
func (r *Runner[T]) Run(ctx context.Context) (runErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !r.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	defer r.running.Store(false)

	inst, err := r.build(ctx)
	if err != nil {
		return err
	}
	if isNil(inst) {
		return fmt.Errorf("%w: build returned a nil instance", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		// 构建期间 ctx 被取消：实例从未暴露，但它已经占用的资源必须释放。
		return errors.Join(err, closeInstance(inst, r.closeTimeout))
	}
	// 关闭放在 defer 里：run panic 时栈展开先执行 Expose 的撤出（实例不可见，也不再有
	// Inspect 回调持有它），再执行这里的关闭，与正常返回时的次序一致。
	defer func() {
		runErr = errors.Join(runErr, closeInstance(inst, r.closeTimeout))
	}()
	runErr = r.slot.Expose(inst, func() error {
		return r.run(ctx, inst, r.stopTimeout)
	})
	return runErr
}

// Inspect 在任期运行期间调用 fn 读取当前实例并返回 true；没有任期在运行时（包括
// 正在构建、正在关闭或已经结束）返回 false。回调约束与 Slot.Inspect 相同。
func (r *Runner[T]) Inspect(fn func(T)) bool {
	if r == nil {
		return false
	}
	return r.slot.Inspect(fn)
}

func newRunner[T any](
	build func(context.Context) (T, error),
	run func(context.Context, T, time.Duration) error,
	opts ...Option,
) (*Runner[T], error) {
	if build == nil {
		return nil, fmt.Errorf("%w: nil build function", ErrInvalidConfig)
	}
	o := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return &Runner[T]{
		slot:         &Slot[T]{},
		build:        build,
		run:          run,
		stopTimeout:  o.stopTimeout,
		closeTimeout: o.closeTimeout,
	}, nil
}

func runWorker[T Worker](ctx context.Context, inst T, _ time.Duration) error {
	return inst.Run(ctx)
}

func runServer[T Server](ctx context.Context, inst T, stopTimeout time.Duration) error {
	return RunServer(ctx, inst, stopTimeout)
}

// closeInstance 关闭实现了关闭契约的实例。ContextCloser 收到的 context 不派生自运行
// ctx（它此时多半已经取消），上限为 timeout；io.Closer 没有 context，直接同步调用。
// Close 在 timeout 到期之后才返回非 nil 错误时，结果还包含 ErrCloseTimeout；预算内返回
// 的错误原样透传，不带哨兵。
func closeInstance(inst any, timeout time.Duration) error {
	switch closer := inst.(type) {
	case ContextCloser:
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		err := closer.Close(ctx)
		if err != nil && ctx.Err() != nil {
			return errors.Join(fmt.Errorf("%w after %s", ErrCloseTimeout, timeout), err)
		}
		return err
	case io.Closer:
		return closer.Close()
	default:
		return nil
	}
}

// isNil 报告接口值是否为 nil 或持有 nil 指针等可空类型，避免在后续调用中解引用 nil。
func isNil(value any) bool {
	if value == nil {
		return true
	}
	switch rv := reflect.ValueOf(value); rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
