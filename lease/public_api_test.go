package lease_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AloneAtWar/oh-my-lease/lease"
)

// TestObserverAndInvalidateFromConsumerPackage 从包外验证生命周期观测与主动失租的公开 API：
// 观测回调、任期号、Invalidate 与哨兵错误都只通过导出符号就能完整使用，
// 事件顺序与状态机一致。
func TestObserverAndInvalidateFromConsumerPackage(t *testing.T) {
	first := &scannerSession{claim: lease.Claim{Resource: "scanner", Epoch: 1}, done: make(chan struct{})}
	second := &scannerSession{claim: lease.Claim{Resource: "scanner", Epoch: 2}, done: make(chan struct{})}
	third := &scannerSession{claim: lease.Claim{Resource: "scanner", Epoch: 3}, done: make(chan struct{})}
	fourth := &scannerSession{claim: lease.Claim{Resource: "scanner", Epoch: 4}, done: make(chan struct{})}
	coordinator := &scannerCoordinator{sessions: make(chan lease.Session, 4)}
	for _, session := range []*scannerSession{first, second, third, fourth} {
		coordinator.sessions <- session
	}

	errStaleEpoch := errors.New("stale lease epoch")
	var (
		server *lease.Server
		mu     sync.Mutex
		events []string
	)
	record := func(format string, args ...any) {
		mu.Lock()
		events = append(events, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	handler := func(ctx context.Context) error {
		claim, err := lease.RequireClaim(ctx)
		if err != nil {
			return err
		}
		switch claim.Epoch {
		case 1:
			// 任期 1：Handler 顶层返回包装哨兵的错误。
			return fmt.Errorf("%w: epoch fenced", lease.ErrClaimInvalidated)
		case 2:
			// 任期 2：拿得到 *lease.Server 的组件宣告，并带上原因。
			if !server.InvalidateWithCause(ctx, errStaleEpoch) {
				t.Error("InvalidateWithCause on the running term = false, want true")
			}
			<-ctx.Done()
			return ctx.Err()
		case 3:
			// 任期 3：深层组件只拿得到 ctx（还是 WithoutCancel 的派生），用包级函数宣告。
			// 它带回的错误不需要包装哨兵：宣告本身已经足够触发重抢。
			return fencedConsumer(context.WithoutCancel(ctx), errStaleEpoch)
		default:
			record("handler running epoch=%d term=%d", claim.Epoch, server.Snapshot().Term)
			<-ctx.Done()
			return ctx.Err()
		}
	}
	observer := lease.Observer{
		OnTransition: func(tr lease.Transition) {
			record("transition %s>%s %s term=%d", tr.Prev.Phase, tr.Next.Phase, tr.Reason, tr.Next.Term)
		},
		OnAcquired: func(term uint64, claim lease.Claim) {
			record("acquired term=%d epoch=%d", term, claim.Epoch)
		},
		OnLost: func(term uint64, claim lease.Claim, reason lease.LostReason, err error) {
			if reason == lease.LostReasonInvalidated && !errors.Is(err, lease.ErrClaimInvalidated) {
				t.Errorf("OnLost err = %v, want it to wrap ErrClaimInvalidated", err)
			}
			record("lost term=%d epoch=%d reason=%s err=%v", term, claim.Epoch, reason, err)
		},
		OnStopped: func(term uint64) { record("stopped term=%d", term) },
		OnFailed: func(term uint64, claim lease.Claim, err error) {
			t.Errorf("unexpected OnFailed for term %d: %v", term, err)
		},
		// 其余回调留空实现，确认字段全部导出。
		OnAcquireError: func(uint64, int, error) {},
		OnReleased:     func(uint64, lease.Claim, error) {},
	}
	server, err := lease.NewServer(coordinator, "scanner", handler,
		lease.WithBackoff(lease.NoBackoff()),
		lease.WithObserver(observer),
		lease.WithInvalidateCooldown(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(t.Context()) }()
	waitRecorded(t, &mu, &events, "handler running epoch=4 term=4")

	// 本地任期号与 Fencing Epoch 是两个维度：Term 从 1 单调递增，Epoch 来自协调器。
	if got := server.Snapshot(); got.Phase != lease.PhaseHeld || got.Term != 4 || got.Claim.Epoch != 4 {
		t.Fatalf("snapshot on the fourth term = %+v, want HELD with term 4 and epoch 4", got)
	}
	// 协调器撤销租约：本地任期 4 以 SESSION_DONE 失租。
	close(fourth.done)
	// 等 REACQUIRE 发布之后再 Stop，停机才会落在下一轮抢锁而不是任期 4 的释放阶段。
	waitRecorded(t, &mu, &events, "transition RELEASING>ACQUIRING REACQUIRE term=4")

	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-startErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return")
	}

	want := []string{
		"transition STARTING>ACQUIRING START term=0",
		"transition ACQUIRING>HELD ACQUIRED term=1",
		"acquired term=1 epoch=1",
		"transition HELD>LOST INVALIDATED term=1",
		"lost term=1 epoch=1 reason=INVALIDATED err=lease: claim invalidated: epoch fenced",
		"transition LOST>RELEASING INVALIDATED term=1",
		"transition RELEASING>ACQUIRING REACQUIRE term=1",
		"transition ACQUIRING>HELD ACQUIRED term=2",
		"acquired term=2 epoch=2",
		"transition HELD>LOST INVALIDATED term=2",
		"lost term=2 epoch=2 reason=INVALIDATED err=lease: claim invalidated: stale lease epoch",
		"transition LOST>RELEASING INVALIDATED term=2",
		"transition RELEASING>ACQUIRING REACQUIRE term=2",
		"transition ACQUIRING>HELD ACQUIRED term=3",
		"acquired term=3 epoch=3",
		"transition HELD>LOST INVALIDATED term=3",
		"lost term=3 epoch=3 reason=INVALIDATED err=lease: claim invalidated: stale lease epoch",
		"transition LOST>RELEASING INVALIDATED term=3",
		"transition RELEASING>ACQUIRING REACQUIRE term=3",
		"transition ACQUIRING>HELD ACQUIRED term=4",
		"acquired term=4 epoch=4",
		"handler running epoch=4 term=4",
		"transition HELD>LOST SESSION_DONE term=4",
		"lost term=4 epoch=4 reason=SESSION_DONE err=<nil>",
		"transition LOST>RELEASING SESSION_DONE term=4",
		"transition RELEASING>ACQUIRING REACQUIRE term=4",
		"transition ACQUIRING>STOPPED STOP term=4",
		"stopped term=4",
	}
	mu.Lock()
	got := slices.Clone(events)
	mu.Unlock()
	if !slices.Equal(got, want) {
		t.Errorf("observer events mismatch\n got: %q\nwant: %q", got, want)
	}
}

// termContextEpochKey 是包外测试在 TermContextFunc 里写入 epoch 值的 context 键。
type termContextEpochKey struct{}

// TestTermContextFuncFromConsumerPackage 从包外验证 WithTermContext：组装处在钩子中从
// Session 提取 epoch 注入 ctx，Handler 读到提取值，而钩子试图覆盖的错误 Claim 被外层
// 保护还原为当前任期的真实 Claim。
func TestTermContextFuncFromConsumerPackage(t *testing.T) {
	first := newScannerSession(1)
	second := newScannerSession(2)
	coordinator := newScannerCoordinator(first, second)

	var (
		mu     sync.Mutex
		events []string
	)
	record := func(format string, args ...any) {
		mu.Lock()
		events = append(events, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	handler := func(ctx context.Context) error {
		claim, err := lease.RequireClaim(ctx)
		extracted, _ := ctx.Value(termContextEpochKey{}).(uint64)
		if err != nil || claim.Epoch != extracted {
			record("handler bad claim=%+v extracted=%d err=%v", claim, extracted, err)
			return fmt.Errorf("claim %+v does not match extracted epoch %d: %w", claim, extracted, err)
		}
		record("handler epoch=%d extracted=%d", claim.Epoch, extracted)
		<-ctx.Done()
		return ctx.Err()
	}
	server, err := lease.NewServer(coordinator, "scanner", handler,
		lease.WithBackoff(lease.NoBackoff()),
		lease.WithTermContext(func(ctx context.Context, session lease.Session) context.Context {
			record("term context epoch=%d", session.Claim().Epoch)
			derived := context.WithValue(ctx, termContextEpochKey{}, session.Claim().Epoch)
			// 试图覆盖成错误 Claim：外层保护应把 Handler 读到的值还原为真实 Claim。
			return lease.WithClaim(derived, lease.Claim{Resource: "wrong", Epoch: 99})
		}),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(t.Context()) }()
	waitRecorded(t, &mu, &events, "handler epoch=1 extracted=1")
	close(first.done) // 任期 1 失租，Server 重抢并再次触发钩子
	waitRecorded(t, &mu, &events, "handler epoch=2 extracted=2")

	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-startErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return")
	}

	mu.Lock()
	got := slices.Clone(events)
	mu.Unlock()
	want := []string{
		"term context epoch=1",
		"handler epoch=1 extracted=1",
		"term context epoch=2",
		"handler epoch=2 extracted=2",
	}
	if !slices.Equal(got, want) {
		t.Errorf("consumer events mismatch\n got: %q\nwant: %q", got, want)
	}
}

// TestYieldFromConsumerPackage 从包外验证优雅让贤的四条公开路径：顶层返回包装
// lease.ErrYield、持 *lease.Server 的组件调用 Server.Yield、深层组件用包级 lease.Yield、
// 控制面调用 (*Server).YieldCurrent。整个序列不出现 PhaseLost / OnLost，ErrYield 不污染
// Snapshot.LastError，且跨 Server 的 Yield 返回 false。
func TestYieldFromConsumerPackage(t *testing.T) {
	sessions := make([]lease.Session, 0, 5)
	for epoch := uint64(1); epoch <= 5; epoch++ {
		sessions = append(sessions, newScannerSession(epoch))
	}
	coordinator := newScannerCoordinator(sessions...)

	otherServer, err := lease.NewServer(newScannerCoordinator(), "scanner",
		func(context.Context) error { return nil }, lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer(other): %v", err)
	}

	var (
		server *lease.Server
		mu     sync.Mutex
		events []string
	)
	record := func(format string, args ...any) {
		mu.Lock()
		events = append(events, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	handler := func(ctx context.Context) error {
		claim, err := lease.RequireClaim(ctx)
		if err != nil {
			return err
		}
		switch claim.Epoch {
		case 1:
			// 入口 1：Handler 自行收尾后顶层返回包装 ErrYield 的错误。
			return fmt.Errorf("flush done: %w", lease.ErrYield)
		case 2:
			// 入口 2：深层组件只拿得到 ctx（WithoutCancel 派生），用包级 Yield。
			return yieldingConsumer(ctx)
		case 3:
			// 入口 2 的方法形态：只认本 Server 的任期，其他 Server 的方法返回 false。
			if otherServer.Yield(ctx) {
				return errors.New("other Server.Yield on this term = true, want false")
			}
			if !server.Yield(ctx) {
				return errors.New("Server.Yield on the running term = false, want true")
			}
			<-ctx.Done()
			return ctx.Err()
		case 4:
			// 入口 3 由测试在控制面调用 YieldCurrent：ctx 被取消后带回 ErrYield。
			record("handler running epoch=%d term=%d", claim.Epoch, server.Snapshot().Term)
			<-ctx.Done()
			return lease.ErrYield
		default:
			record("handler running epoch=%d term=%d", claim.Epoch, server.Snapshot().Term)
			<-ctx.Done()
			return ctx.Err()
		}
	}
	observer := lease.Observer{
		OnTransition: func(tr lease.Transition) {
			record("transition %s>%s %s term=%d", tr.Prev.Phase, tr.Next.Phase, tr.Reason, tr.Next.Term)
		},
		OnAcquired: func(term uint64, claim lease.Claim) {
			record("acquired term=%d epoch=%d", term, claim.Epoch)
		},
		OnYielded: func(term uint64, claim lease.Claim) {
			record("yielded term=%d epoch=%d", term, claim.Epoch)
		},
		OnLost: func(term uint64, claim lease.Claim, reason lease.LostReason, err error) {
			t.Errorf("unexpected OnLost for a graceful yield: term=%d epoch=%d reason=%s err=%v", term, claim.Epoch, reason, err)
			record("lost term=%d epoch=%d reason=%s err=%v", term, claim.Epoch, reason, err)
		},
		OnReleased: func(term uint64, claim lease.Claim, err error) {
			record("released term=%d epoch=%d err=%v", term, claim.Epoch, err)
		},
		OnStopped: func(term uint64) { record("stopped term=%d", term) },
		OnFailed: func(term uint64, claim lease.Claim, err error) {
			t.Errorf("unexpected OnFailed for term %d: %v", term, err)
		},
		OnAcquireError: func(uint64, int, error) {},
	}
	server, err = lease.NewServer(coordinator, "scanner", handler,
		lease.WithBackoff(lease.NoBackoff()),
		lease.WithObserver(observer),
		lease.WithYieldCooldown(time.Millisecond),
		lease.WithInvalidateCooldown(time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if server.YieldCurrent() {
		t.Fatal("YieldCurrent before Start = true, want false")
	}

	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(t.Context()) }()
	waitRecorded(t, &mu, &events, "handler running epoch=4 term=4")

	// 控制面触发：任期 4 优雅让贤（不是失租），随后重抢到任期 5。
	if !server.YieldCurrent() {
		t.Fatal("YieldCurrent on the active term = false, want true")
	}
	waitRecorded(t, &mu, &events, "handler running epoch=5 term=5")
	if got := server.Snapshot(); got.Phase != lease.PhaseHeld || got.Term != 5 || got.LastError != nil {
		t.Fatalf("snapshot on term 5 = %+v, want HELD with term 5 and no LastError", got)
	}
	if got := server.FinalErr(); got != nil {
		t.Fatalf("FinalErr on term 5 = %v, want nil (ErrYield must not pollute it)", got)
	}
	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case err := <-startErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return")
	}
	if server.YieldCurrent() {
		t.Error("YieldCurrent after Stop = true, want false")
	}

	yieldedTerm := func(term, epoch int) []string {
		return []string{
			fmt.Sprintf("transition HELD>RELEASING YIELDED term=%d", term),
			fmt.Sprintf("yielded term=%d epoch=%d", term, epoch),
			fmt.Sprintf("released term=%d epoch=%d err=<nil>", term, epoch),
			fmt.Sprintf("transition RELEASING>ACQUIRING REACQUIRE term=%d", term),
		}
	}
	acquired := func(term, epoch int) []string {
		return []string{
			fmt.Sprintf("transition ACQUIRING>HELD ACQUIRED term=%d", term),
			fmt.Sprintf("acquired term=%d epoch=%d", term, epoch),
		}
	}
	want := []string{"transition STARTING>ACQUIRING START term=0"}
	want = append(want, acquired(1, 1)...)
	want = append(want, yieldedTerm(1, 1)...)
	want = append(want, acquired(2, 2)...)
	want = append(want, yieldedTerm(2, 2)...)
	want = append(want, acquired(3, 3)...)
	want = append(want, yieldedTerm(3, 3)...)
	want = append(want, acquired(4, 4)...)
	want = append(want, "handler running epoch=4 term=4")
	want = append(want, yieldedTerm(4, 4)...)
	want = append(want, acquired(5, 5)...)
	want = append(want,
		"handler running epoch=5 term=5",
		"transition HELD>RELEASING STOP term=5",
		"released term=5 epoch=5 err=<nil>",
		"transition RELEASING>STOPPED STOP term=5",
		"stopped term=5",
	)
	mu.Lock()
	got := slices.Clone(events)
	mu.Unlock()
	if !slices.Equal(got, want) {
		t.Errorf("consumer yield events mismatch\n got: %q\nwant: %q", got, want)
	}
}

// yieldingConsumer 模拟深层组件：只拿得到 ctx（WithoutCancel 派生），经包级 Yield
// 触发优雅让贤后在已取消的 Handler ctx 上收尾返回。
func yieldingConsumer(ctx context.Context) error {
	if !lease.Yield(context.WithoutCancel(ctx)) {
		return errors.New("package-level Yield on the running term = false")
	}
	<-ctx.Done()
	return nil
}

// fencedConsumer 模拟深层组件：它只拿得到 ctx（而且是 context.WithoutCancel 的派生），拿不到
// *lease.Server。它的调用方（例如 chainscanner.Scanner.Run）会自动重试它返回的错误，错误到不了
// Handler 顶层，所以下游拒绝写入时必须直接调用包级函数宣告失租。
func fencedConsumer(ctx context.Context, cause error) error {
	if !lease.InvalidateWithCause(ctx, cause) {
		return errors.New("package-level InvalidateWithCause on the running term = false")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("WithoutCancel context was canceled: %w", err)
	}
	// 宣告已经触发重抢：带回的错误不需要包装 ErrClaimInvalidated。
	return fmt.Errorf("write rejected: %w", cause)
}

// waitRecorded 等待事件列表中出现以 want 开头的记录。
func waitRecorded(t *testing.T, mu *sync.Mutex, events *[]string, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		found := slices.ContainsFunc(*events, func(event string) bool { return strings.HasPrefix(event, want) })
		mu.Unlock()
		if found {
			return
		}
		if time.Now().After(deadline) {
			mu.Lock()
			recorded := slices.Clone(*events)
			mu.Unlock()
			t.Fatalf("timed out waiting for %q, got %q", want, recorded)
		}
		time.Sleep(time.Millisecond)
	}
}
