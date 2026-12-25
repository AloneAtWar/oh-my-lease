package ephemeral_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

// termSession 是可以被测试主动“失去”的 lease.Session。
type termSession struct {
	claim    lease.Claim
	done     chan struct{}
	once     sync.Once
	released atomic.Bool
}

func newTermSession(epoch uint64) *termSession {
	return &termSession{
		claim: lease.Claim{Resource: "scanner", Owner: "instance-a", Epoch: epoch},
		done:  make(chan struct{}),
	}
}

func (s *termSession) Claim() lease.Claim    { return s.claim }
func (s *termSession) Done() <-chan struct{} { return s.done }
func (s *termSession) Release(context.Context) error {
	s.released.Store(true)
	return nil
}

// lose 模拟租约丢失：关闭 Done。
func (s *termSession) lose() { s.once.Do(func() { close(s.done) }) }

// gatedCoordinator 只交出测试预先投递的 Session，用来把任期之间的空档固定住。
type gatedCoordinator struct {
	sessions     chan lease.Session
	acquireCount atomic.Int32
}

func newGatedCoordinator(sessions ...lease.Session) *gatedCoordinator {
	c := &gatedCoordinator{sessions: make(chan lease.Session, len(sessions)+1)}
	for _, session := range sessions {
		c.sessions <- session
	}
	return c
}

func (c *gatedCoordinator) Acquire(ctx context.Context, _ string) (lease.Session, error) {
	c.acquireCount.Add(1)
	select {
	case session := <-c.sessions:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// recorder 按发生顺序记录跨 goroutine 的事件，用于断言任期内的调用次序。
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (r *recorder) add(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

func (r *recorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// blockingWorker 运行到 ctx 取消为止。
type blockingWorker struct{}

func (*blockingWorker) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// closingWorker 运行到 ctx 取消为止，关闭时返回 closeErr。
type closingWorker struct{ closeErr error }

func (*closingWorker) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (w *closingWorker) Close(context.Context) error { return w.closeErr }

// stallingCloseWorker 运行到 ctx 取消为止；Close 模拟卡住的刷盘：尊重 context，但直到清理
// 预算耗尽才以 context 错误返回。
type stallingCloseWorker struct{}

func (*stallingCloseWorker) Run(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (*stallingCloseWorker) Close(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// stallingServer 的 Start 运行到 ctx 取消为止，Stop 与 stallingCloseWorker.Close 一样直到清理
// 预算耗尽才以 context 错误返回。
type stallingServer struct{}

func (*stallingServer) Start(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (*stallingServer) Stop(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// probedWorker 是健康状态确定的测试工作负载：运行期间 SERVING，其余时间 NOT_SERVING。
type probedWorker struct {
	running atomic.Bool
	started chan struct{}
}

func (w *probedWorker) Run(ctx context.Context) error {
	w.running.Store(true)
	w.started <- struct{}{}
	<-ctx.Done()
	w.running.Store(false)
	return ctx.Err()
}

func (w *probedWorker) Check() basekeepalive.Status {
	if w.running.Load() {
		return basekeepalive.StatusServing
	}
	return basekeepalive.StatusNotServing
}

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

// waitFor 轮询直到 cond 成立；超时则失败。
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// probeStatus 返回 endpoint 当前的 HTTP 状态码；连接失败时返回 0。
func probeStatus(t *testing.T, endpoint string) int {
	t.Helper()
	resp, err := http.Get(endpoint) //nolint:gosec // endpoint 是测试自建的回环监听地址
	if err != nil {
		return 0
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close probe response: %v", err)
	}
	return resp.StatusCode
}

// waitForStatus 轮询直到 endpoint 返回 want；超时信息里带上最后一次观测到的状态码。
func waitForStatus(t *testing.T, endpoint string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		last := probeStatus(t, endpoint)
		if last == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s status = %d, want %d", endpoint, last, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
