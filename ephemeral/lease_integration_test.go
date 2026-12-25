package ephemeral_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-lease/ephemeral"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

// oneShotTestServer 模拟按任期新建的一次性 Server（Start 阻塞到 Stop/ctx 取消，不可复用）。
type oneShotTestServer struct {
	cursor  int64
	started chan int64
	stopCh  chan struct{}
	stops   *atomic.Int32
}

func (s *oneShotTestServer) Start(ctx context.Context) error {
	s.started <- s.cursor
	select {
	case <-s.stopCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *oneShotTestServer) Stop(context.Context) error {
	s.stops.Add(1)
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	return nil
}

// currentServer 返回当前任期暴露的一次性 Server。
func currentServer(t *testing.T, runner *ephemeral.Runner[*oneShotTestServer]) *oneShotTestServer {
	t.Helper()
	server, ok := ephemeral.InspectValue(runner, func(server *oneShotTestServer) *oneShotTestServer {
		return server
	})
	if !ok || server == nil {
		t.Fatal("no server is exposed for the current term")
	}
	return server
}

// currentCursor 返回当前任期加载的游标。
func currentCursor(t *testing.T, runner *ephemeral.Runner[*oneShotTestServer]) (int64, bool) {
	t.Helper()
	return ephemeral.InspectValue(runner, func(server *oneShotTestServer) int64 {
		return server.cursor
	})
}

// wantCursor 等待并校验新任期启动时加载的游标。
func wantCursor(t *testing.T, started <-chan int64, want int64) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case got := <-started:
		if got != want {
			t.Fatalf("started cursor = %d, want %d", got, want)
		}
	case <-timer.C:
		t.Fatalf("timed out waiting for cursor %d", want)
	}
}

// TestLeaseRunnerRebuildsOneShotServerEachTerm 把一次性 Server 交给 ephemeral.NewServer 跨多个
// 租约任期重建：每个任期都构建新的 Server、重新加载状态并在结束时调用 Stop，build 能从 ctx 读到
// 本任期的 Claim；任期之间没有可见实例，上一任期的 Session 在下一任期开始前已经释放。
func TestLeaseRunnerRebuildsOneShotServerEachTerm(t *testing.T) {
	started := make(chan int64, 4)
	events := &recorder{}
	var loads atomic.Int64
	stops := &atomic.Int32{}
	runner, err := ephemeral.NewServer(func(ctx context.Context) (*oneShotTestServer, error) {
		claim, _ := lease.ClaimFromContext(ctx)
		events.add("build epoch=%d", claim.Epoch)
		cursor := 100 * loads.Add(1)
		events.add("load")
		return &oneShotTestServer{cursor: cursor, started: started, stopCh: make(chan struct{}), stops: stops}, nil
	}, ephemeral.WithStopTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	first, second := newTermSession(1), newTermSession(2)
	coordinator := newGatedCoordinator(first)
	leaseServer, err := lease.NewServer(coordinator, "scanner", runner.Run, lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("lease.NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	startErr := make(chan error, 1)
	go func() { startErr <- leaseServer.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = leaseServer.Stop(stopCtx)
	})

	// 任期 1：全新的 Server 从本任期加载到的游标开始运行。
	wantCursor(t, started, 100)
	firstServer := currentServer(t, runner)
	if got, ok := currentCursor(t, runner); !ok || got != 100 {
		t.Fatalf("cursor during term 1 = (%d, %v), want (100, true)", got, ok)
	}

	// 失去租约：任期 1 结束。第二个 Session 尚未投递，空档期内没有可见实例。
	first.lose()
	waitFor(t, "term 1 to end", func() bool { return !runner.Inspect(nil) })
	waitFor(t, "lease phase ACQUIRING", func() bool {
		return leaseServer.Snapshot().Phase == lease.PhaseAcquiring
	})
	if !first.released.Load() {
		t.Error("session of term 1 was not released before the next term could start")
	}
	// 失锁后由 RunServer 调用一次性 Server 的 Stop，而不是让它带着资源进入下一个任期。
	if got := stops.Load(); got != 1 {
		t.Fatalf("Stop calls after term 1 = %d, want 1", got)
	}
	waitFor(t, "the second acquire", func() bool { return coordinator.acquireCount.Load() == 2 })

	// 任期 2：重新构建的 Server 重新加载状态，而不是沿用任期 1 的游标。
	coordinator.sessions <- second
	wantCursor(t, started, 200)
	secondServer := currentServer(t, runner)
	if secondServer == firstServer {
		t.Fatal("term 2 reused the one-shot server of term 1 instead of rebuilding it")
	}
	if got, ok := currentCursor(t, runner); !ok || got != 200 {
		t.Fatalf("cursor during term 2 = (%d, %v), want (200, true)", got, ok)
	}

	cancel()
	if err := awaitError(t, startErr); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("lease Start error = %v, want nil or context.Canceled", err)
	}
	if runner.Inspect(nil) {
		t.Fatal("an instance is still visible after the lease server stopped")
	}
	if !second.released.Load() {
		t.Error("session of term 2 was not released on stop")
	}
	if got := stops.Load(); got != 2 {
		t.Fatalf("Stop calls after stop = %d, want 2 (one per term)", got)
	}
	if got, want := events.list(), []string{"build epoch=1", "load", "build epoch=2", "load"}; !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

// TestLeaseSurfacesBuildErrorWithoutReacquire 验证 build 失败时错误原样穿过 lease.Server：
// 不占用 Slot，Session 被释放，并且 lease 不会把确定性的构建失败当作失锁去重抢。
func TestLeaseSurfacesBuildErrorWithoutReacquire(t *testing.T) {
	buildErr := errors.New("build failed")
	session := newTermSession(1)
	// 额外准备一个可用 Session：如果 lease 错误地重抢，它会被第二个任期消耗掉。
	coordinator := newGatedCoordinator(session, newTermSession(2))
	runner, err := ephemeral.New(func(context.Context) (*blockingWorker, error) { return nil, buildErr })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	leaseServer, err := lease.NewServer(coordinator, "scanner", runner.Run, lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("lease.NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- leaseServer.Start(t.Context()) }()
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = leaseServer.Stop(stopCtx)
	})

	if err := awaitError(t, startErr); !errors.Is(err, buildErr) {
		t.Fatalf("lease Start error = %v, want the build error", err)
	}
	if !session.released.Load() {
		t.Error("session was not released after the build failure")
	}
	if got := coordinator.acquireCount.Load(); got != 1 {
		t.Fatalf("acquire count = %d, want 1 (a build failure must not trigger reacquire)", got)
	}
	if runner.Inspect(nil) {
		t.Fatal("a failed build still left an instance exposed")
	}
}

// stopLeaseDuringTerm 以 runner.Run 为 Handler 启动 lease.Server，等任期开始后调用 Stop 并等
// Start 返回。返回最终的租约快照以及 Stop 与 Start 的错误；返回前任期已经收尾：没有可见实例，
// Session 已释放。
func stopLeaseDuringTerm[T any](t *testing.T, runner *ephemeral.Runner[T]) (snapshot lease.Snapshot, stopErr, startErr error) {
	t.Helper()
	session := newTermSession(1)
	leaseServer, err := lease.NewServer(newGatedCoordinator(session), "scanner", runner.Run,
		lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("lease.NewServer: %v", err)
	}
	startCh := make(chan error, 1)
	go func() { startCh <- leaseServer.Start(t.Context()) }()
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = leaseServer.Stop(stopCtx)
	})
	waitFor(t, "the term to start", func() bool { return runner.Inspect(nil) })

	stopCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stopErr = leaseServer.Stop(stopCtx)
	snapshot = leaseServer.Snapshot()
	startErr = awaitError(t, startCh)
	if runner.Inspect(nil) {
		t.Error("an instance is still exposed after the term was stopped")
	}
	if !session.released.Load() {
		t.Error("session was not released on stop")
	}
	return snapshot, stopErr, startErr
}

// TestLeaseStopSurfacesCloseErrorAfterCancellation 验证运行因 Stop 而取消时，关闭错误不会被
// 取消掩盖，而是经由 Runner.Run 一路到达 lease.Server.Stop；关闭成功时 Stop 返回 nil。
func TestLeaseStopSurfacesCloseErrorAfterCancellation(t *testing.T) {
	tests := []struct {
		name     string
		closeErr error
	}{
		{name: "clean close", closeErr: nil},
		{name: "failing close", closeErr: errors.New("close failed")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner, err := ephemeral.New(func(context.Context) (*closingWorker, error) {
				return &closingWorker{closeErr: tt.closeErr}, nil
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, stopErr, startErr := stopLeaseDuringTerm(t, runner)
			if !errors.Is(stopErr, tt.closeErr) || (stopErr == nil) != (tt.closeErr == nil) {
				t.Fatalf("lease Stop error = %v, want %v", stopErr, tt.closeErr)
			}
			if startErr != nil && !errors.Is(startErr, context.Canceled) && !errors.Is(startErr, tt.closeErr) {
				t.Fatalf("lease Start error = %v, want cancellation or the close error", startErr)
			}
		})
	}
}

// TestLeaseStopSurfacesCloseTimeout 验证 Close 耗尽 WithCloseTimeout 的预算、以 context 错误
// 返回时不会被 lease 当作纯取消的正常停机：Runner 给它加上 ErrCloseTimeout，lease Stop 返回
// 包含该哨兵的错误，租约阶段停在 FAILED，LastError 记录这次清理失败。
func TestLeaseStopSurfacesCloseTimeout(t *testing.T) {
	runner, err := ephemeral.New(func(context.Context) (*stallingCloseWorker, error) {
		return &stallingCloseWorker{}, nil
	}, ephemeral.WithCloseTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	snapshot, stopErr, startErr := stopLeaseDuringTerm(t, runner)
	assertCleanupTimeout(t, stopErr, startErr, snapshot, ephemeral.ErrCloseTimeout)
}

// TestLeaseStopSurfacesStopTimeout 是 ErrStopTimeout 一侧的对应验证：一次性 Server 的 Stop 耗尽
// WithStopTimeout 的预算时，同样作为清理失败到达 lease.Server.Stop。
func TestLeaseStopSurfacesStopTimeout(t *testing.T) {
	runner, err := ephemeral.NewServer(func(context.Context) (ephemeral.Server, error) {
		return &stallingServer{}, nil
	}, ephemeral.WithStopTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	snapshot, stopErr, startErr := stopLeaseDuringTerm(t, runner)
	assertCleanupTimeout(t, stopErr, startErr, snapshot, ephemeral.ErrStopTimeout)
}

// assertCleanupTimeout 断言一次清理超时经 Runner.Run 到达 lease.Server 之后仍然可见。
func assertCleanupTimeout(t *testing.T, stopErr, startErr error, snapshot lease.Snapshot, sentinel error) {
	t.Helper()
	if !errors.Is(stopErr, sentinel) || !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Fatalf("lease Stop error = %v, want %v joined with context.DeadlineExceeded", stopErr, sentinel)
	}
	if !errors.Is(startErr, sentinel) {
		t.Fatalf("lease Start error = %v, want the cleanup timeout instead of a bare cancellation", startErr)
	}
	// 不带哨兵时这个结果是纯 context 错误：lease 把它当作正常停机，Stop 返回 nil，阶段停在 STOPPED。
	if snapshot.Phase != lease.PhaseFailed {
		t.Fatalf("lease phase = %s, want %s", snapshot.Phase, lease.PhaseFailed)
	}
	if !errors.Is(snapshot.LastError, sentinel) {
		t.Fatalf("lease LastError = %v, want the cleanup timeout", snapshot.LastError)
	}
}
