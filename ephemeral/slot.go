package ephemeral

import (
	"fmt"
	"sync"
)

// Slot 是并发安全的当前实例观测槽：同一时刻最多暴露一个实例，暴露期间任意并发
// 的 Inspect 都能读到它，未暴露时 Inspect 返回 false。
//
// Slot 是底层积木，不负责构建、运行或关闭实例，这些由调用方在 Expose 的 fn 内完成。
// 零值可直接使用。Slot 含有锁，必须以指针使用，不得复制。
type Slot[T any] struct {
	mu   sync.RWMutex
	held bool
	inst T
}

var _ Inspector[int] = (*Slot[int])(nil)

// Expose 在 fn 执行期间把 inst 设为当前可见实例，并返回 fn 的结果。
//
// 槽位已被占用时立即返回 ErrAlreadyRunning：不排队，也不等待对方的 fn 结束。唯一可能的
// 等待发生在对方正在释放时，需要先等它进行中的 Inspect 回调退出（回调按约定是瞬时的）。
// fn 为 nil 或 Slot 本身为 nil 时返回包装 ErrInvalidConfig 的错误，且不占用槽位。
//
// fn 返回后，Expose 先等待所有进行中的 Inspect 回调退出，再清空实例引用并释放槽位，
// 最后才返回。因此 Expose 返回时不再有任何回调持有 inst，调用方可以安全关闭它。
func (s *Slot[T]) Expose(inst T, fn func() error) error {
	if fn == nil {
		return fmt.Errorf("%w: nil expose function", ErrInvalidConfig)
	}
	if s == nil {
		return fmt.Errorf("%w: nil slot", ErrInvalidConfig)
	}
	s.mu.Lock()
	if s.held {
		s.mu.Unlock()
		return ErrAlreadyRunning
	}
	s.held = true
	s.inst = inst
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		var zero T
		s.inst = zero
		s.held = false
		s.mu.Unlock()
	}()

	return fn()
}

// Inspect 在实例暴露期间调用 fn 读取当前实例并返回 true；未暴露时返回 false 且不调用 fn，
// 探针因此自然 Fail-Closed。fn 为 nil 时只探测不回调。
//
// fn 在读锁保护下执行，必须是纯内存的瞬时读：不得阻塞或做 I/O，不得把实例引用保存到
// 回调之外，也不得在回调内再次调用 Inspect（读锁可重入的前提是没有写者排队，而写者
// 可能随时到来）。回调执行期间槽位无法完成释放，此后的 Inspect 会短暂等待。
func (s *Slot[T]) Inspect(fn func(T)) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.held {
		return false
	}
	if fn != nil {
		fn(s.inst)
	}
	return true
}

// Inspector 提供对当前实例的只读观测，Inspect 的回调约束与 Slot.Inspect 相同。
// *Slot[T] 与 *Runner[T] 均实现它。
type Inspector[T any] interface {
	Inspect(fn func(T)) bool
}

// InspectValue 在 src 当前有可见实例时用 fn 从该实例计算一个值，返回 (值, true)；
// 没有可见实例、src 为 nil 或 fn 为 nil 时返回 (零值, false)。
func InspectValue[T, R any](src Inspector[T], fn func(T) R) (R, bool) {
	var zero R
	if src == nil || fn == nil {
		return zero, false
	}
	var value R
	if !src.Inspect(func(inst T) { value = fn(inst) }) {
		return zero, false
	}
	return value, true
}
