package ephemeral

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// TestRunServerReturnsStartResultWithoutStopWhenStartExitsFirst 验证 Start 在 ctx 取消前
// 自行退出时，RunServer 原样返回其结果且不调用 Stop。每个用例都在 synctest 气泡内结束，
// 气泡会等待其中所有 goroutine 退出，因此遗留 goroutine 会让测试失败。
func TestRunServerReturnsStartResultWithoutStopWhenStartExitsFirst(t *testing.T) {
	tests := []struct {
		name     string
		startErr error
	}{
		{name: "error", startErr: errTestStart},
		{name: "nil", startErr: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				log := &eventLog{}
				srv := &fakeServer{log: log, start: func(runCtx context.Context) error {
					if runCtx != ctx {
						t.Error("Start did not receive the caller's context")
					}
					return tt.startErr
				}}

				err := RunServer(ctx, srv, time.Second)
				if !errors.Is(err, tt.startErr) {
					t.Fatalf("RunServer error = %v, want %v", err, tt.startErr)
				}
				if got, want := log.list(), []string{"start"}; !slices.Equal(got, want) {
					t.Fatalf("events = %v, want %v (Stop must not be called)", got, want)
				}
			})
		})
	}
}

func TestRunServerCancelStopsWithIndependentDeadlineAndJoinsErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const stopTimeout = 3 * time.Second
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopErr := errors.New("stop failed")
		type stopCall struct {
			err         error
			hasDeadline bool
			remaining   time.Duration
		}
		stopCalls := make(chan stopCall, 1)
		log := &eventLog{}
		srv := &fakeServer{log: log,
			start: func(runCtx context.Context) error {
				<-runCtx.Done()
				return runCtx.Err()
			},
			stop: func(stopCtx context.Context) error {
				deadline, hasDeadline := stopCtx.Deadline()
				stopCalls <- stopCall{err: stopCtx.Err(), hasDeadline: hasDeadline, remaining: time.Until(deadline)}
				return stopErr
			},
		}
		done := make(chan error, 1)
		go func() { done <- RunServer(ctx, srv, stopTimeout) }()
		synctest.Wait()
		cancel()

		err := <-done
		if !errors.Is(err, context.Canceled) || !errors.Is(err, stopErr) {
			t.Fatalf("RunServer error = %v, want it to contain both context.Canceled and the Stop error", err)
		}
		call := <-stopCalls
		// Stop 的 context 不派生自已取消的 ctx：它仍然有效，并带有独立的超时上限。
		if call.err != nil {
			t.Errorf("Stop context error = %v, want nil", call.err)
		}
		if !call.hasDeadline || call.remaining != stopTimeout {
			t.Errorf("Stop context deadline = (present %v, remaining %s), want (true, %s)", call.hasDeadline, call.remaining, stopTimeout)
		}
		if got, want := log.list(), []string{"start", "stop"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

func TestRunServerWaitsForStartToExitBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		finishStart := make(chan struct{})
		log := &eventLog{}
		srv := &fakeServer{log: log, start: func(context.Context) error {
			<-finishStart // 无视 ctx：只有测试放行才退出
			log.add("start-cleanup")
			return nil
		}}
		done := make(chan error, 1)
		go func() { done <- RunServer(ctx, srv, time.Second) }()
		synctest.Wait()
		cancel()
		synctest.Wait()

		// Stop 已经调用，但 Start 仍未退出：RunServer 不能返回。
		select {
		case err := <-done:
			t.Fatalf("RunServer returned %v before Start exited", err)
		default:
		}
		close(finishStart)

		if err := <-done; err != nil {
			t.Fatalf("RunServer error = %v, want nil", err)
		}
		if got, want := log.list(), []string{"start", "stop", "start-cleanup"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

func TestRunServerStopDeadlineIsCooperative(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const stopTimeout = 2 * time.Second
		begin := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		srv := &fakeServer{log: &eventLog{},
			start: func(runCtx context.Context) error {
				<-runCtx.Done()
				return runCtx.Err()
			},
			stop: func(stopCtx context.Context) error {
				<-stopCtx.Done() // 尊重 context 的 Stop：等到上限才返回
				return stopCtx.Err()
			},
		}
		done := make(chan error, 1)
		go func() { done <- RunServer(ctx, srv, stopTimeout) }()
		synctest.Wait()
		cancel()

		err := <-done
		if !errors.Is(err, context.Canceled) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunServer error = %v, want it to contain context.Canceled and context.DeadlineExceeded", err)
		}
		if got := time.Since(begin); got != stopTimeout {
			t.Fatalf("elapsed = %s, want exactly the stop timeout %s", got, stopTimeout)
		}
	})
}

// TestRunServerStopTimeoutIsReportedOnlyWhenStopBudgetExpires 验证 ErrStopTimeout 只标记真正
// 耗尽清理预算的 Stop：预算内返回的错误原样透传，Start 在 Stop 之后才退出所占用的时间也不算
// 在 Stop 头上。
func TestRunServerStopTimeoutIsReportedOnlyWhenStopBudgetExpires(t *testing.T) {
	stopFailure := errors.New("stop failed")
	tests := []struct {
		name     string
		outlasts bool // Stop 是否等到清理预算耗尽才返回
		lingers  bool // Start 是否在 Stop 返回之后仍停留到预算之外
		stopErr  error
	}{
		{name: "Stop outlasts the budget", outlasts: true, stopErr: context.DeadlineExceeded},
		{name: "Stop outlasts the budget with its own error", outlasts: true, stopErr: stopFailure},
		{name: "Stop returns an internal deadline error", stopErr: context.DeadlineExceeded},
		{name: "Stop fails within the budget", stopErr: stopFailure},
		{name: "Stop fails within the budget while Start lingers past it", lingers: true, stopErr: stopFailure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const stopTimeout = 2 * time.Second
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				log := &eventLog{}
				srv := &fakeServer{log: log,
					start: func(runCtx context.Context) error {
						<-runCtx.Done()
						if tt.lingers {
							time.Sleep(stopTimeout + time.Second) // 无视 ctx：Stop 返回之后才退出
						}
						return runCtx.Err()
					},
					stop: func(stopCtx context.Context) error {
						if tt.outlasts {
							<-stopCtx.Done() // 尊重 context 的 Stop：直到上限才返回
						}
						return tt.stopErr
					},
				}
				done := make(chan error, 1)
				go func() { done <- RunServer(ctx, srv, stopTimeout) }()
				synctest.Wait()
				cancel()

				err := <-done
				if !errors.Is(err, context.Canceled) || !errors.Is(err, tt.stopErr) {
					t.Fatalf("RunServer error = %v, want it to contain context.Canceled and the Stop error", err)
				}
				if got := errors.Is(err, ErrStopTimeout); got != tt.outlasts {
					t.Fatalf("RunServer error wraps ErrStopTimeout = %v, want %v: %v", got, tt.outlasts, err)
				}
			})
		})
	}
}

// TestRunServerStopsWhenStartCancelsContextOnItsWayOut 验证取消与 Start 退出相邻发生、
// 且取消先发生时，RunServer 仍然调用 Stop，并把 Start 的错误与 Stop 的错误一并返回。
func TestRunServerStopsWhenStartCancelsContextOnItsWayOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		releaseStart := make(chan struct{})
		stopErr := errors.New("stop failed")
		log := &eventLog{}
		srv := &fakeServer{log: log,
			start: func(context.Context) error {
				<-releaseStart
				cancel()
				return errTestStart
			},
			stop: func(context.Context) error { return stopErr },
		}
		done := make(chan error, 1)
		go func() { done <- RunServer(ctx, srv, time.Second) }()
		synctest.Wait()
		close(releaseStart)

		err := <-done
		if !errors.Is(err, errTestStart) || !errors.Is(err, stopErr) {
			t.Fatalf("RunServer error = %v, want it to contain both the Start and the Stop error", err)
		}
		if got, want := log.list(), []string{"start", "stop"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

// gatedContext 把「Start 先于 RunServer 的 select 退出」固定下来：select 在阻塞前先求值 ctx.Done()，
// 这发生在启动 Start 的 goroutine 之后，包装层在 Done 被调用时执行 onDone 并睡去。气泡只在这个
// goroutine 睡着之后才推进时间，醒来时 Start 一定已经返回，startDone 已经关闭。
type gatedContext struct {
	context.Context
	onDone func()
	delay  time.Duration
}

func (c *gatedContext) Done() <-chan struct{} {
	if c.onDone != nil {
		c.onDone()
	}
	time.Sleep(c.delay)
	return c.Context.Done()
}

// TestRunServerDecidesByContextStateWhenStartExitsBeforeTheSelect 是漏调 Stop 的回归测试。缺陷只在
// ctx 取消与 Start 退出都先于 RunServer 进入 select、两个 channel 同时就绪时暴露：select 只在进入
// 时对同时就绪的分支做一次伪随机选择，已经阻塞的 select 被哪个 channel 唤醒就走哪个分支。真实
// 调度下这个窗口只有启动 Start 到进入 select 之间的几条指令，循环碰运气复现不了，所以用
// gatedContext 把它固定下来：取消的用例里旧代码每轮有一半概率漏掉 Stop，100 轮全部漏掉的概率是
// 2^-100；ctx 仍然有效的对照用例确认同样的交错下不调用 Stop 的契约不变。
func TestRunServerDecidesByContextStateWhenStartExitsBeforeTheSelect(t *testing.T) {
	const rounds = 100
	stopErr := errors.New("stop failed")
	tests := []struct {
		name       string
		canceled   bool // RunServer 求值 Done 时是否取消 ctx，Start 随之返回
		wantErrs   []error
		wantEvents []string
	}{
		{
			name:       "canceled before the select",
			canceled:   true,
			wantErrs:   []error{context.Canceled, stopErr},
			wantEvents: []string{"start", "stop"},
		},
		{
			name:       "still valid when Start exits",
			wantErrs:   []error{errTestStart},
			wantEvents: []string{"start"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				for round := 1; round <= rounds; round++ {
					base, cancel := context.WithCancel(t.Context())
					var onDone func()
					start := func(context.Context) error { return errTestStart }
					if tt.canceled {
						onDone = cancel
						// Start 直接用底层 ctx 感知取消：经过包装层的 Done 会在 Start 的 goroutine 里再睡一次。
						start = func(context.Context) error {
							<-base.Done() // 响应取消后立即返回
							return base.Err()
						}
					}
					ctx := &gatedContext{Context: base, onDone: onDone, delay: time.Minute}
					log := &eventLog{}
					srv := &fakeServer{log: log, start: start, stop: func(context.Context) error { return stopErr }}
					done := make(chan error, 1)
					go func() { done <- RunServer(ctx, srv, time.Second) }()

					err := <-done
					cancel() // 释放本轮的 ctx；已经取消时是幂等重入
					for _, want := range tt.wantErrs {
						if !errors.Is(err, want) {
							t.Fatalf("round %d: RunServer error = %v, want it to contain %v", round, err, want)
						}
					}
					if got := log.list(); !slices.Equal(got, tt.wantEvents) {
						t.Fatalf("round %d: events = %v, want %v", round, got, tt.wantEvents)
					}
				}
			})
		})
	}
}

// TestRunServerReturnsStartResultWhenStartExitsBeforeCancel 验证 Start 先于取消退出时，
// 即使 ctx 随后被取消，RunServer 也只返回 Start 的结果且不调用 Stop。
func TestRunServerReturnsStartResultWhenStartExitsBeforeCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		log := &eventLog{}
		srv := &fakeServer{log: log, start: func(context.Context) error { return errTestStart }}

		err := RunServer(ctx, srv, time.Second)
		cancel()

		if !errors.Is(err, errTestStart) {
			t.Fatalf("RunServer error = %v, want the Start error", err)
		}
		if got, want := log.list(), []string{"start"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v (Stop must not be called)", got, want)
		}
	})
}

func TestRunServerRejectsInvalidInputBeforeTouchingServer(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	log := &eventLog{}
	live := &fakeServer{log: log, start: func(context.Context) error { return errTestStart }}
	tests := []struct {
		name        string
		srv         Server
		stopTimeout time.Duration
		ctx         context.Context
		want        error
	}{
		{name: "nil server", srv: nil, stopTimeout: time.Second, ctx: t.Context(), want: ErrInvalidConfig},
		{name: "typed nil server", srv: (*fakeServer)(nil), stopTimeout: time.Second, ctx: t.Context(), want: ErrInvalidConfig},
		{name: "zero stop timeout", srv: live, stopTimeout: 0, ctx: t.Context(), want: ErrInvalidConfig},
		{name: "negative stop timeout", srv: live, stopTimeout: -time.Second, ctx: t.Context(), want: ErrInvalidConfig},
		{name: "canceled context", srv: live, stopTimeout: time.Second, ctx: canceled, want: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := RunServer(tt.ctx, tt.srv, tt.stopTimeout)
			if !errors.Is(err, tt.want) {
				t.Fatalf("RunServer error = %v, want %v", err, tt.want)
			}
			if got := log.list(); len(got) != 0 {
				t.Fatalf("server was touched: %v", got)
			}
		})
	}
}

// TestRunServerPropagatesStartPanic 验证 srv.Start 内部的 panic 不会直接击穿子 goroutine 崩溃整进程，
// 而是重新抛出到调用方 goroutine，使上层 Runner 清理 Slot/Close 与 lease.Server 恢复生效。
func TestRunServerPropagatesStartPanic(t *testing.T) {
	srv := &fakeServer{
		log:   &eventLog{},
		start: func(context.Context) error { panic("boom in start") },
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_ = RunServer(t.Context(), srv, time.Second)
	}()
	if recovered != "boom in start" {
		t.Fatalf("recovered = %v, want %q", recovered, "boom in start")
	}
}
