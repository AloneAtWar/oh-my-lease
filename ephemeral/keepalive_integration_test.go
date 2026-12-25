package ephemeral_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-lease/ephemeral"
	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
	leasekeepalive "github.com/AloneAtWar/oh-my-lease/lease/keepalive"
)

// TestLeaseKeepaliveProbeFollowsCurrentTerm 组合 lease.Server、leasekeepalive.Checker 与
// ephemeral.Runner：探针在任期运行期读取当前实例的健康状态，在任期空档期 Fail-Closed，
// 备节点等待态始终 SERVING，健康端点地址跨任期保持不变。
func TestLeaseKeepaliveProbeFollowsCurrentTerm(t *testing.T) {
	started := make(chan struct{}, 4)
	runner, err := ephemeral.New(func(context.Context) (*probedWorker, error) {
		return &probedWorker{started: started}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// 工作负载判定不持有任何实例引用：每次探测都从 Runner 读取当前任期。
	// 没有任期在运行时 InspectValue 返回 false，探针不会读到已经撤出的旧实例。
	workload := basekeepalive.CheckerFunc(func() basekeepalive.Status {
		status, ok := ephemeral.InspectValue(runner, func(worker *probedWorker) basekeepalive.Status {
			return worker.Check()
		})
		if !ok {
			return basekeepalive.StatusNotServing
		}
		return status
	})
	first, second := newTermSession(1), newTermSession(2)
	// 协调器从空队列开始：先观察备节点等待租约的状态，再由测试投递 Session 开启任期。
	coordinator := newGatedCoordinator()
	leaseServer, err := lease.NewServer(coordinator, "scanner", runner.Run, lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("lease.NewServer: %v", err)
	}
	runtimeChecker, err := leasekeepalive.NewChecker(leaseServer, workload)
	if err != nil {
		t.Fatalf("leasekeepalive.NewChecker: %v", err)
	}
	healthServer := basekeepalive.NewHTTPServer(
		basekeepalive.WithAddress("127.0.0.1:0"),
		basekeepalive.WithChecker(runtimeChecker),
		basekeepalive.WithNamedChecker("active", runtimeChecker.ActiveChecker()),
		basekeepalive.WithDetail(runtimeChecker.Detail),
	)
	if err := healthServer.Start(t.Context()); err != nil {
		t.Fatalf("start keepalive: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		if err := healthServer.Stop(stopCtx); err != nil {
			t.Errorf("stop keepalive: %v", err)
		}
	})
	endpoint := healthServer.Endpoint()
	health, active := endpoint, endpoint+"/active"

	ctx, cancel := context.WithCancel(t.Context())
	startErr := make(chan error, 1)
	go func() { startErr <- leaseServer.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer stopCancel()
		_ = leaseServer.Stop(stopCtx)
	})

	// 备节点等待租约：实例尚未运行，运行期探针 SERVING，主节点探针 NOT_SERVING。
	waitForStatus(t, health, http.StatusOK)
	waitForStatus(t, active, http.StatusServiceUnavailable)

	// 任期 1 运行：探针读到当前实例，两个视图都 SERVING。
	coordinator.sessions <- first
	awaitSignal(t, started)
	waitForStatus(t, active, http.StatusOK)
	waitForStatus(t, health, http.StatusOK)
	firstWorker, ok := ephemeral.InspectValue(runner, func(worker *probedWorker) *probedWorker { return worker })
	if !ok || firstWorker == nil {
		t.Fatalf("exposed worker during term 1 = (%v, %v), want a running instance", firstWorker, ok)
	}

	// 失去租约：空档期内没有可见实例，主节点探针 Fail-Closed，备节点保持 SERVING。
	first.lose()
	waitFor(t, "term 1 to end", func() bool { return !runner.Inspect(nil) })
	waitFor(t, "lease phase ACQUIRING", func() bool {
		return leaseServer.Snapshot().Phase == lease.PhaseAcquiring
	})
	waitForStatus(t, active, http.StatusServiceUnavailable)
	waitForStatus(t, health, http.StatusOK)

	// 任期 2 重建出新的实例，主节点探针恢复 SERVING。
	coordinator.sessions <- second
	awaitSignal(t, started)
	waitForStatus(t, active, http.StatusOK)
	secondWorker, ok := ephemeral.InspectValue(runner, func(worker *probedWorker) *probedWorker { return worker })
	if !ok || secondWorker == nil {
		t.Fatalf("exposed worker during term 2 = (%v, %v), want a running instance", secondWorker, ok)
	}
	if secondWorker == firstWorker {
		t.Fatal("term 2 reused the instance of term 1 instead of rebuilding it")
	}

	// 停止：实例撤出、租约停止，两个视图都 NOT_SERVING，健康端点地址保持不变。
	cancel()
	if err := awaitError(t, startErr); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("lease Start error = %v, want nil or context.Canceled", err)
	}
	waitForStatus(t, health, http.StatusServiceUnavailable)
	waitForStatus(t, active, http.StatusServiceUnavailable)
	if got := healthServer.Endpoint(); got != endpoint {
		t.Fatalf("keepalive endpoint changed across the lifecycle: got %q want %q", got, endpoint)
	}
}
