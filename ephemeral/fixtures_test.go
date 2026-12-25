package ephemeral

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// eventLog 按发生顺序记录生命周期事件，用于断言调用次序。
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *eventLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// fakeServer 是可控的 Server 测试替身：start 与 stop 可注入行为，默认都立即返回 nil。
type fakeServer struct {
	log   *eventLog
	start func(context.Context) error
	stop  func(context.Context) error
}

func (s *fakeServer) Start(ctx context.Context) error {
	s.log.add("start")
	if s.start != nil {
		return s.start(ctx)
	}
	return nil
}

func (s *fakeServer) Stop(ctx context.Context) error {
	s.log.add("stop")
	if s.stop != nil {
		return s.stop(ctx)
	}
	return nil
}

// closingServer 同时实现 Server 与 ContextCloser：生命周期行为沿用 fakeServer，close 可注入。
type closingServer struct {
	*fakeServer
	close func(context.Context) error
}

func (s *closingServer) Close(ctx context.Context) error {
	s.log.add("close")
	if s.close != nil {
		return s.close(ctx)
	}
	return nil
}

// fakeWorker 同时实现 Worker 与 ContextCloser：run 与 close 可注入行为，默认立即返回 nil。
type fakeWorker struct {
	id    int
	log   *eventLog
	run   func(context.Context) error
	close func(context.Context) error
}

func (w *fakeWorker) Run(ctx context.Context) error {
	w.log.add("run")
	if w.run != nil {
		return w.run(ctx)
	}
	return nil
}

func (w *fakeWorker) Close(ctx context.Context) error {
	w.log.add("close")
	if w.close != nil {
		return w.close(ctx)
	}
	return nil
}

// ioClosedWorker 实现 Worker 与 io.Closer，closeFn 可注入行为。
type ioClosedWorker struct {
	log     *eventLog
	closeFn func() error
}

func (w *ioClosedWorker) Run(context.Context) error {
	w.log.add("run")
	return nil
}

func (w *ioClosedWorker) Close() error {
	w.log.add("io-close")
	if w.closeFn != nil {
		return w.closeFn()
	}
	return nil
}

// plainWorker 只实现 Worker，没有任何关闭契约。
type plainWorker struct {
	log *eventLog
}

func (w *plainWorker) Run(context.Context) error {
	w.log.add("run")
	return nil
}

// valueWorker 是零值即可运行的值类型 Worker，用来确认零值结构体不会被误判为 nil。
type valueWorker struct{}

func (valueWorker) Run(context.Context) error { return nil }

// termWorker 是带编号的并发测试实例：active 与 peak 由所有实例共享，
// 用来统计同时运行的实例数量；progress 由运行方写入、由探针读取。
type termWorker struct {
	id       int64
	progress atomic.Int64
	active   *atomic.Int64
	peak     *atomic.Int64
}

func (w *termWorker) Run(context.Context) error {
	current := w.active.Add(1)
	for {
		seen := w.peak.Load()
		if current <= seen || w.peak.CompareAndSwap(seen, current) {
			break
		}
	}
	w.active.Add(-1)
	return nil
}

// inspectorFunc 把函数适配为 Inspector，用来覆盖 *Slot 与 *Runner 之外的实现。
type inspectorFunc[T any] func(func(T)) bool

func (f inspectorFunc[T]) Inspect(fn func(T)) bool { return f(fn) }

// awaitSignal 等待 ch 关闭；超时说明被测代码没有推进，直接让测试失败。
func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatal("timed out waiting for a signal")
	}
}

// awaitError 等待并返回 ch 上的错误；超时说明被测代码没有推进，直接让测试失败。
func awaitError(t *testing.T, ch <-chan error) error {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case err := <-ch:
		return err
	case <-timer.C:
		t.Fatal("timed out waiting for a result")
	}
	return nil
}

var (
	errTestStart = errors.New("start failed")
	errTestPanic = errors.New("worker panicked")
)
