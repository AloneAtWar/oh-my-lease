package lease

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// timerSlack 是时间断言允许的误差：定时器受平台时钟粒度影响可能提前几毫秒触发，这不代表没有等待。
const timerSlack = 10 * time.Millisecond

// recordingBackoff 记录每次 Wait 收到的 attempt，不实际等待；note 在每次 Wait 时被调用。
type recordingBackoff struct {
	note     func(attempt int)
	mu       sync.Mutex
	attempts []int
}

func (b *recordingBackoff) Wait(ctx context.Context, attempt int) bool {
	b.mu.Lock()
	b.attempts = append(b.attempts, attempt)
	b.mu.Unlock()
	if b.note != nil {
		b.note(attempt)
	}
	return ctx.Err() == nil
}

// waitedAttempts 返回记录到的 attempt 序列。
func (b *recordingBackoff) waitedAttempts() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.attempts)
}

// timedEndlessCoordinator 每次都发放全新的 Session，并记录每次 Acquire 的时刻。
type timedEndlessCoordinator struct {
	mu    sync.Mutex
	times []time.Time
}

func (c *timedEndlessCoordinator) Acquire(context.Context, string) (Session, error) {
	c.mu.Lock()
	c.times = append(c.times, time.Now())
	c.mu.Unlock()
	return newFakeSession(Claim{Resource: testResource, Owner: testOwner}), nil
}

// acquireTimes 返回每次 Acquire 的时刻。
func (c *timedEndlessCoordinator) acquireTimes() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.times)
}

// TestConsecutiveInvalidationsBackOffAndReset 覆盖 review M1：连续被工作负载宣告失租的任期让
// 让贤退避按 Backoff 递增（attempt 0、1……），任一以其他方式结束的任期（这里是协调器撤销租约）
// 把退避复位；协调器撤销租约本身不退避，立即重抢；退避期间处于 PhaseAcquiring。
func TestConsecutiveInvalidationsBackOffAndReset(t *testing.T) {
	const cause = "lease: claim invalidated: fenced by downstream"
	coord := &stressCoordinator{}
	var (
		server *Server
		log    *eventLog
	)
	backoff := &recordingBackoff{note: func(attempt int) {
		log.add("backoff attempt=%d phase=%s", attempt, server.Snapshot().Phase)
	}}
	handler := func(ctx context.Context) error {
		term := server.Snapshot().Term
		log.add("handler started term=%d", term)
		switch term {
		case 1, 2, 4: // 1、2 连续宣告失租；4 在复位之后重新开始
			return fmt.Errorf("%w: fenced by downstream", ErrClaimInvalidated)
		default: // 3 由协调器撤销，5 一直运行到 Stop
			<-ctx.Done()
			return ctx.Err()
		}
	}
	server, log = newObservedServer(t, coord, handler, WithBackoff(backoff))

	startErr := startAsync(t, server)
	waitForEvent(t, log, "handler started term=3")
	coord.mu.Lock()
	current := coord.current
	coord.mu.Unlock()
	current.lost()
	waitForEvent(t, log, "handler started term=5")
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}

	claim := func(term int) string { return fmt.Sprintf("chainscanner-eth/node-1#%d", term) }
	invalidated := func(term int, attempt int) []string {
		return []string{
			fmt.Sprintf("T[ACQUIRING>HELD ACQUIRED] term=%d", term),
			fmt.Sprintf("acquired term=%d claim=%s", term, claim(term)),
			fmt.Sprintf("handler started term=%d", term),
			fmt.Sprintf("T[HELD>LOST INVALIDATED] term=%d err=%s", term, cause),
			fmt.Sprintf("lost term=%d claim=%s reason=INVALIDATED err=%s", term, claim(term), cause),
			fmt.Sprintf("T[LOST>RELEASING INVALIDATED] term=%d", term),
			fmt.Sprintf("released term=%d claim=%s err=<nil>", term, claim(term)),
			fmt.Sprintf("T[RELEASING>ACQUIRING REACQUIRE] term=%d", term),
			fmt.Sprintf("backoff attempt=%d phase=ACQUIRING", attempt),
		}
	}
	want := []string{"T[STARTING>ACQUIRING START] term=0"}
	want = append(want, invalidated(1, 0)...)
	want = append(want, invalidated(2, 1)...)
	want = append(want,
		"T[ACQUIRING>HELD ACQUIRED] term=3",
		"acquired term=3 claim="+claim(3),
		"handler started term=3",
		"T[HELD>LOST SESSION_DONE] term=3",
		"lost term=3 claim="+claim(3)+" reason=SESSION_DONE err=<nil>",
		"T[LOST>RELEASING SESSION_DONE] term=3",
		"released term=3 claim="+claim(3)+" err=<nil>",
		// 协调器撤销租约不是工作负载宣告失租：不退避，直接重抢。
		"T[RELEASING>ACQUIRING REACQUIRE] term=3",
	)
	want = append(want, invalidated(4, 0)...)
	want = append(want,
		"T[ACQUIRING>HELD ACQUIRED] term=5",
		"acquired term=5 claim="+claim(5),
		"handler started term=5",
		"T[HELD>RELEASING STOP] term=5",
		"released term=5 claim="+claim(5)+" err=<nil>",
		"T[RELEASING>STOPPED STOP] term=5 err=context canceled",
		"stopped term=5",
	)
	requireEvents(t, log, want...)
	// 递增到 1 之后被任期 3 复位，任期 4 重新从 0 开始。
	if got := backoff.waitedAttempts(); !slices.Equal(got, []int{0, 1, 0}) {
		t.Fatalf("backoff attempts = %v, want [0 1 0]", got)
	}
}

// TestStopInterruptsInvalidationBackoff 覆盖让贤退避可以被 Stop 打断：退避不会拖住停机，
// 也不会再多发出一次 Acquire。
func TestStopInterruptsInvalidationBackoff(t *testing.T) {
	waiting := make(chan struct{}, 1)
	backoff := BackoffFunc(func(ctx context.Context, _ int) bool {
		select {
		case waiting <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return false
	})
	coord := newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))
	var server *Server
	server, log := newObservedServer(t, coord, func(ctx context.Context) error {
		server.Invalidate(ctx)
		<-ctx.Done()
		return nil
	}, WithBackoff(backoff))

	startErr := startAsync(t, server)
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatalf("the invalidation did not back off: %q", log.events())
	}
	if got := server.Snapshot(); got.Phase != PhaseAcquiring {
		t.Fatalf("phase during the backoff = %s, want ACQUIRING", got.Phase)
	}
	stopServer(t, server)
	if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if got := coord.acquireCount.Load(); got != 1 {
		t.Fatalf("Acquire calls = %d, want 1 (the backoff must not issue another Acquire)", got)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>STOPPED STOP] term=1 err=context canceled",
		"stopped term=1",
	)
}

// TestInvalidationYieldBoundsReacquireRate 覆盖 review M1 的默认配置：每个任期都确定性宣告失租的
// Handler 不会热循环——相邻两次 Acquire 至少相隔“让贤冷却 + 第 n 次连续失租的退避”。
// 显式把冷却设为 0 只是去掉固定冷却，退避仍然生效。
func TestInvalidationYieldBoundsReacquireRate(t *testing.T) {
	backoff := NewExponentialBackoff()
	tests := []struct {
		name      string
		acquires  int
		cooldown  time.Duration
		useOption bool
	}{
		{name: "defaults cool down before trying again", acquires: 2, cooldown: defaultInvalidateCooldown},
		{name: "explicit zero cooldown still backs off", acquires: 3, cooldown: 0, useOption: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var opts []Option
			if tt.useOption {
				opts = append(opts, WithInvalidateCooldown(tt.cooldown))
			}
			times := runDeterministicInvalidation(t, tt.acquires, opts...)
			for k := 1; k < len(times); k++ {
				// 第 k 个任期失租后（连续第 k 次）等 Backoff.Wait(ctx, k-1)。
				want := tt.cooldown + backoff.delay(k-1)
				if gap := times[k].Sub(times[k-1]); gap < want-timerSlack {
					t.Errorf("gap between Acquire %d and %d = %v, want at least %v", k-1, k, gap, want)
				}
			}
		})
	}
}

// runDeterministicInvalidation 用每个任期都返回包装哨兵错误的 Handler 运行 Server，直到协调器完成
// want 次 Acquire 后 Stop，返回每次 Acquire 的时刻。
func runDeterministicInvalidation(t *testing.T, want int, opts ...Option) []time.Time {
	t.Helper()
	coord := &timedEndlessCoordinator{}
	server, err := NewServer(coord, testResource, func(context.Context) error {
		return fmt.Errorf("%w: fenced by downstream", ErrClaimInvalidated)
	}, opts...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	startErr := startAsync(t, server)
	deadline := time.Now().Add(10 * time.Second)
	for len(coord.acquireTimes()) < want {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d Acquire calls, got %d", want, len(coord.acquireTimes()))
		}
		time.Sleep(time.Millisecond)
	}
	stopServer(t, server)
	_ = awaitStart(t, startErr)
	return coord.acquireTimes()
}
