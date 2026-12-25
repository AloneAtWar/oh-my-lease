package leasekeepalive

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

// yieldSession 是可阻塞 Release 的 Session，用于把让贤后的 RELEASING 阶段停在可观测窗口。
type yieldSession struct {
	claim        lease.Claim
	done         chan struct{}
	releaseBlock chan struct{}
	releaseOnce  sync.Once
}

func (s *yieldSession) Claim() lease.Claim    { return s.claim }
func (s *yieldSession) Done() <-chan struct{} { return s.done }
func (s *yieldSession) Release(context.Context) error {
	if s.releaseBlock != nil {
		<-s.releaseBlock
	}
	return nil
}
func (s *yieldSession) allowRelease() {
	s.releaseOnce.Do(func() {
		if s.releaseBlock != nil {
			close(s.releaseBlock)
		}
	})
}

// TestYieldKeepsRuntimeServingButFlipsActiveProbe 覆盖优雅让贤全过程 HELD ->
// RELEASING(YIELDED) -> ACQUIRING（冷却期）-> HELD 与双视图探针的联动：运行期探针
// Check() 全程 SERVING，主节点路由探针 CheckActive() 在让贤释放与冷却期立即 NOT_SERVING，
// 重抢成功后恢复 SERVING。keepalive 子包本身零改动，行为由 Phase 自然决定。
func TestYieldKeepsRuntimeServingButFlipsActiveProbe(t *testing.T) {
	t.Parallel()

	first := &yieldSession{
		claim:        lease.Claim{Resource: "scanner:1", Owner: "instance-a", Epoch: 1},
		done:         make(chan struct{}),
		releaseBlock: make(chan struct{}),
	}
	second := &yieldSession{
		claim: lease.Claim{Resource: "scanner:1", Owner: "instance-a", Epoch: 2},
		done:  make(chan struct{}),
	}
	coordinator := &integrationCoordinator{sessions: make(chan lease.Session, 2)}
	coordinator.sessions <- first
	coordinator.sessions <- second

	handlerStarted := make(chan uint64, 2)
	leaseServer, err := lease.NewServer(coordinator, "scanner:1", func(ctx context.Context) error {
		claim, _ := lease.ClaimFromContext(ctx)
		handlerStarted <- claim.Epoch
		<-ctx.Done()
		return ctx.Err()
	},
		lease.WithBackoff(lease.NoBackoff()),
		lease.WithYieldCooldown(400*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() {
		first.allowRelease()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = leaseServer.Stop(ctx)
	})
	checker, err := NewChecker(leaseServer, basekeepalive.CheckerFunc(func() basekeepalive.Status {
		return basekeepalive.StatusServing
	}))
	if err != nil {
		t.Fatalf("NewChecker: %v", err)
	}

	startErr := make(chan error, 1)
	go func() { startErr <- leaseServer.Start(context.Background()) }()

	if epoch := <-handlerStarted; epoch != 1 {
		t.Fatalf("first handler epoch = %d, want 1", epoch)
	}
	if got := checker.CheckActive(); got != basekeepalive.StatusServing {
		t.Fatalf("CheckActive while HELD = %s, want SERVING", got)
	}
	if got := checker.Check(); got != basekeepalive.StatusServing {
		t.Fatalf("Check while HELD = %s, want SERVING", got)
	}

	// 控制面优雅交棒：任期 1 的 Handler 退出后 Release 被阻塞，停在 RELEASING。
	if !leaseServer.YieldCurrent() {
		t.Fatal("YieldCurrent = false, want true")
	}
	waitForPhase(t, leaseServer, lease.PhaseReleasing)
	if got := checker.Check(); got != basekeepalive.StatusServing {
		t.Fatalf("Check during RELEASING(YIELDED) = %s, want SERVING", got)
	}
	if got := checker.CheckActive(); got != basekeepalive.StatusNotServing {
		t.Fatalf("CheckActive during RELEASING(YIELDED) = %s, want NOT_SERVING", got)
	}
	if got := checker.Report(); got.Role != RoleStandby || got.Lease.Phase != lease.PhaseReleasing {
		t.Fatalf("report during RELEASING = %+v, want standby in RELEASING", got)
	}

	// 放行释放：进入 400ms 的 Yield 冷却（PhaseAcquiring），双视图保持切换状态。
	first.allowRelease()
	waitForPhase(t, leaseServer, lease.PhaseAcquiring)
	if got := checker.Check(); got != basekeepalive.StatusServing {
		t.Fatalf("Check during yield cooldown = %s, want SERVING", got)
	}
	if got := checker.CheckActive(); got != basekeepalive.StatusNotServing {
		t.Fatalf("CheckActive during yield cooldown = %s, want NOT_SERVING", got)
	}

	// 冷却结束重抢到任期 2：路由探针恢复 SERVING。
	select {
	case epoch := <-handlerStarted:
		if epoch != 2 {
			t.Fatalf("second handler epoch = %d, want 2", epoch)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not reacquire after the yield cooldown")
	}
	waitForPhase(t, leaseServer, lease.PhaseHeld)
	if got := checker.CheckActive(); got != basekeepalive.StatusServing {
		t.Fatalf("CheckActive after reacquire = %s, want SERVING", got)
	}
	if got := checker.Check(); got != basekeepalive.StatusServing {
		t.Fatalf("Check after reacquire = %s, want SERVING", got)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := leaseServer.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-startErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want nil or context.Canceled", err)
	}
}
