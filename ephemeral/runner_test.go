package ephemeral

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestNewRejectsNilBuildFunction(t *testing.T) {
	if _, err := New[Worker](nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("New(nil) error = %v, want ErrInvalidConfig", err)
	}
	if _, err := NewServer[Server](nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("NewServer(nil) error = %v, want ErrInvalidConfig", err)
	}
}

func TestRunnerBuildsFreshInstancePerTerm(t *testing.T) {
	const terms = 3
	log := &eventLog{}
	seen := make(chan *fakeWorker, terms)
	var runner *Runner[*fakeWorker]
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		log.add("build")
		return &fakeWorker{log: log, run: func(context.Context) error {
			runner.Inspect(func(inst *fakeWorker) { seen <- inst })
			return nil
		}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for term := 1; term <= terms; term++ {
		if runner.Inspect(nil) {
			t.Fatalf("term %d: an instance is still visible before Run", term)
		}
		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("term %d: Run: %v", term, err)
		}
	}

	close(seen)
	distinct := make(map[*fakeWorker]bool)
	for inst := range seen {
		distinct[inst] = true
	}
	if len(distinct) != terms {
		t.Fatalf("distinct instances = %d, want one per term (%d)", len(distinct), terms)
	}
	// 每个任期都构建并运行一个新实例，并在运行结束后关闭它。
	var want []string
	for range terms {
		want = append(want, "build", "run", "close")
	}
	if got := log.list(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if runner.Inspect(nil) {
		t.Fatal("an instance is still visible after the last term")
	}
}

func TestRunnerBuildErrorSkipsSlotAndClose(t *testing.T) {
	buildErr := errors.New("build failed")
	closes := 0
	attempts := 0
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		attempts++
		// 即使 build 同时交出了实例，只要它返回 error，实例就既不暴露也不关闭。
		inst := &fakeWorker{log: &eventLog{}, close: func(context.Context) error {
			closes++
			return nil
		}}
		if attempts == 1 {
			return inst, buildErr
		}
		return inst, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := runner.Run(t.Context()); err != buildErr {
		t.Fatalf("Run error = %v, want the build error returned verbatim", err)
	}
	if closes != 0 {
		t.Fatalf("Close calls after a failed build = %d, want 0", closes)
	}
	if runner.Inspect(nil) {
		t.Fatal("a failed build still occupied the slot")
	}

	// 构建失败不会留下运行中状态，下一个任期照常进行并关闭实例。
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run after a failed build: %v", err)
	}
	if closes != 1 {
		t.Fatalf("Close calls after the successful term = %d, want 1", closes)
	}
}

// TestRunnerCanceledDuringBuildClosesInstanceWithoutRunning 验证构建期间 ctx 被取消：
// 刚构建的实例既不运行也不暴露，但它已经占用的资源仍被释放，取消与关闭错误一并返回。
func TestRunnerCanceledDuringBuildClosesInstanceWithoutRunning(t *testing.T) {
	closeErr := errors.New("close failed")
	tests := []struct {
		name     string
		closeErr error
	}{
		{name: "clean close", closeErr: nil},
		{name: "failing close", closeErr: closeErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := &eventLog{}
				runner, err := New(func(ctx context.Context) (*fakeWorker, error) {
					<-ctx.Done() // 构建很慢：任期在构建期间被取消，但实例已经分配好了资源
					return &fakeWorker{log: log, close: func(context.Context) error { return tt.closeErr }}, nil
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() { done <- runner.Run(ctx) }()
				synctest.Wait()
				cancel()

				err = <-done
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Run error = %v, want it to contain context.Canceled", err)
				}
				if tt.closeErr == nil {
					// 关闭成功时结果只含取消：上层照常把它当作正常停机。
					if err.Error() != context.Canceled.Error() {
						t.Fatalf("Run error = %q, want only %q", err, context.Canceled)
					}
				} else if !errors.Is(err, tt.closeErr) {
					t.Fatalf("Run error = %v, want it to contain the Close error", err)
				}
				// 实例没有被运行，也没有被暴露，但已经构建出来的资源被释放了。
				if got, want := log.list(), []string{"close"}; !slices.Equal(got, want) {
					t.Fatalf("events = %v, want %v", got, want)
				}
				if runner.Inspect(nil) {
					t.Fatal("the slot is still occupied after a canceled build")
				}
			})
		})
	}
}

func TestRunnerRejectsNilInstanceFromBuild(t *testing.T) {
	t.Run("nil pointer", func(t *testing.T) {
		runner, err := New(func(context.Context) (*fakeWorker, error) { return nil, nil }) //nolint:nilnil // 刻意返回 nil 实例
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Run error = %v, want ErrInvalidConfig", err)
		}
		if runner.Inspect(nil) {
			t.Fatal("a nil instance occupied the slot")
		}
	})
	t.Run("nil interface", func(t *testing.T) {
		runner, err := New(func(context.Context) (Worker, error) { return nil, nil }) //nolint:nilnil // 刻意返回 nil 实例
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Run error = %v, want ErrInvalidConfig", err)
		}
	})
	t.Run("zero value struct is a valid instance", func(t *testing.T) {
		runner, err := New(func(context.Context) (valueWorker, error) { return valueWorker{}, nil })
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("Run error = %v, want nil", err)
		}
	})
}

func TestRunnerClosesInstanceAfterItBecomesInvisible(t *testing.T) {
	log := &eventLog{}
	var runner *Runner[*fakeWorker]
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		return &fakeWorker{log: log, close: func(context.Context) error {
			// Close 开始时实例已经撤出观测槽：探针不可能读到正在关闭的实例。
			if runner.Inspect(nil) {
				log.add("still-visible")
			}
			return nil
		}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, want := log.list(), []string{"run", "close"}; !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestRunnerCloseContracts(t *testing.T) {
	t.Run("ContextCloser gets an independent bounded context", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const closeTimeout = 4 * time.Second
			closeInfo := make(chan string, 1)
			var runner *Runner[*fakeWorker]
			runner, err := New(func(context.Context) (*fakeWorker, error) {
				return &fakeWorker{log: &eventLog{},
					run: func(runCtx context.Context) error {
						<-runCtx.Done()
						return runCtx.Err()
					},
					close: func(closeCtx context.Context) error {
						deadline, hasDeadline := closeCtx.Deadline()
						closeInfo <- fmt.Sprintf("err=%v hasDeadline=%v remaining=%s",
							closeCtx.Err(), hasDeadline, time.Until(deadline))
						return nil
					}}, nil
			}, WithCloseTimeout(closeTimeout))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- runner.Run(ctx) }()
			synctest.Wait()
			cancel()

			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
			// 运行 ctx 此刻已经取消，Close 收到的却是独立、仍然有效且带上限的 context。
			if got, want := <-closeInfo, "err=<nil> hasDeadline=true remaining=4s"; got != want {
				t.Fatalf("Close context = %s, want %s", got, want)
			}
		})
	})
	t.Run("io.Closer is called directly", func(t *testing.T) {
		closeErr := errors.New("io close failed")
		log := &eventLog{}
		runner, err := New(func(context.Context) (*ioClosedWorker, error) {
			return &ioClosedWorker{log: log, closeFn: func() error { return closeErr }}, nil
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, closeErr) {
			t.Fatalf("Run error = %v, want the io.Closer error", err)
		}
		if got, want := log.list(), []string{"run", "io-close"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
	t.Run("instance without a closer", func(t *testing.T) {
		log := &eventLog{}
		runner, err := New(func(context.Context) (*plainWorker, error) { return &plainWorker{log: log}, nil })
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("Run error = %v, want nil", err)
		}
		if got, want := log.list(), []string{"run"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

func TestRunnerCloseErrorsArePreserved(t *testing.T) {
	closeErr := errors.New("close failed")
	newRunner := func(run func(context.Context) error) *Runner[*fakeWorker] {
		t.Helper()
		runner, err := New(func(context.Context) (*fakeWorker, error) {
			return &fakeWorker{log: &eventLog{}, run: run, close: func(context.Context) error { return closeErr }}, nil
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return runner
	}

	// 运行因取消而结束时，关闭错误不能被取消掩盖。
	t.Run("run canceled", func(t *testing.T) {
		started := make(chan struct{})
		runner := newRunner(func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		awaitSignal(t, started)
		cancel()

		err := awaitError(t, done)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run error = %v, want it to contain context.Canceled", err)
		}
		if !errors.Is(err, closeErr) {
			t.Errorf("Run error = %v, want it to contain the Close error (masked by cancellation)", err)
		}
	})
	// 运行正常结束时，关闭错误单独成为 Run 的结果。
	t.Run("run finished", func(t *testing.T) {
		runner := newRunner(func(context.Context) error { return nil })
		err := runner.Run(t.Context())
		if !errors.Is(err, closeErr) || errors.Is(err, context.Canceled) {
			t.Fatalf("Run error = %v, want only the Close error", err)
		}
	})
}

func TestRunnerCloseTimeoutIsCooperative(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const closeTimeout = 2 * time.Second
		begin := time.Now()
		runner, err := New(func(context.Context) (*fakeWorker, error) {
			return &fakeWorker{log: &eventLog{}, close: func(closeCtx context.Context) error {
				<-closeCtx.Done() // 尊重 context 的 Close：等到上限才返回
				return closeCtx.Err()
			}}, nil
		}, WithCloseTimeout(closeTimeout))
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		err = runner.Run(t.Context())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run error = %v, want context.DeadlineExceeded", err)
		}
		if got := time.Since(begin); got != closeTimeout {
			t.Fatalf("elapsed = %s, want exactly the close timeout %s", got, closeTimeout)
		}
	})
}

// TestRunnerCloseTimeoutIsReportedOnlyWhenCloseBudgetExpires 验证 ErrCloseTimeout 只标记真正
// 耗尽清理预算的 Close：预算内返回的错误原样透传，即使它是 context 错误也不带哨兵。
func TestRunnerCloseTimeoutIsReportedOnlyWhenCloseBudgetExpires(t *testing.T) {
	closeFailure := errors.New("flush failed")
	tests := []struct {
		name     string
		outlasts bool // Close 是否等到清理预算耗尽才返回
		closeErr error
	}{
		{name: "Close outlasts the budget", outlasts: true, closeErr: context.DeadlineExceeded},
		{name: "Close outlasts the budget with its own error", outlasts: true, closeErr: closeFailure},
		{name: "Close returns an internal deadline error", closeErr: context.DeadlineExceeded},
		{name: "Close fails within the budget", closeErr: closeFailure},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, err := New(func(context.Context) (*fakeWorker, error) {
					return &fakeWorker{log: &eventLog{}, close: func(closeCtx context.Context) error {
						if tt.outlasts {
							<-closeCtx.Done() // 尊重 context 的 Close：直到上限才返回
						}
						return tt.closeErr
					}}, nil
				}, WithCloseTimeout(2*time.Second))
				if err != nil {
					t.Fatalf("New: %v", err)
				}

				err = runner.Run(t.Context())
				if !errors.Is(err, tt.closeErr) {
					t.Fatalf("Run error = %v, want it to contain the Close error %v", err, tt.closeErr)
				}
				if got := errors.Is(err, ErrCloseTimeout); got != tt.outlasts {
					t.Fatalf("Run error wraps ErrCloseTimeout = %v, want %v: %v", got, tt.outlasts, err)
				}
			})
		})
	}
}

// TestRunnerClosesInterfaceTypedInstance 验证 T 是接口类型时关闭契约仍然生效：Runner 只持有
// Worker / Server 接口值，关闭时按实例的具体类型匹配 ContextCloser 或 io.Closer。
func TestRunnerClosesInterfaceTypedInstance(t *testing.T) {
	closeErr := errors.New("close failed")
	t.Run("New with a Worker that is also a ContextCloser", func(t *testing.T) {
		log := &eventLog{}
		runner, err := New(func(context.Context) (Worker, error) {
			return &fakeWorker{log: log, close: func(context.Context) error { return closeErr }}, nil
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, closeErr) {
			t.Fatalf("Run error = %v, want the Close error", err)
		}
		if got, want := log.list(), []string{"run", "close"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
	t.Run("New with a Worker that is also an io.Closer", func(t *testing.T) {
		log := &eventLog{}
		runner, err := New(func(context.Context) (Worker, error) {
			return &ioClosedWorker{log: log, closeFn: func() error { return closeErr }}, nil
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, closeErr) {
			t.Fatalf("Run error = %v, want the io.Closer error", err)
		}
		if got, want := log.list(), []string{"run", "io-close"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
	t.Run("NewServer with a Server that is also a ContextCloser", func(t *testing.T) {
		started := make(chan struct{})
		log := &eventLog{}
		srv := &closingServer{fakeServer: &fakeServer{log: log, start: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}}, close: func(context.Context) error { return closeErr }}
		runner, err := NewServer(func(context.Context) (Server, error) { return srv, nil })
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		awaitSignal(t, started)
		cancel()

		// Stop 由 RunServer 调用，Close 在实例撤出观测槽之后调用，两者都对这个接口值生效。
		if err := awaitError(t, done); !errors.Is(err, context.Canceled) || !errors.Is(err, closeErr) {
			t.Fatalf("Run error = %v, want it to contain context.Canceled and the Close error", err)
		}
		if got, want := log.list(), []string{"start", "stop", "close"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

// TestRunnerClosesInstanceWhenRunPanics 验证 run panic 时 Close 仍然执行：panic 原样传播，
// 传播途中实例先撤出观测槽再被关闭，Runner 随后可以开始下一个任期。
func TestRunnerClosesInstanceWhenRunPanics(t *testing.T) {
	log := &eventLog{}
	var runner *Runner[*fakeWorker]
	runs := 0
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		runs++
		return &fakeWorker{log: log,
			run: func(context.Context) error {
				if runs == 1 {
					panic(errTestPanic)
				}
				return nil
			},
			close: func(context.Context) error {
				// Close 开始时实例必须已经撤出观测槽，panic 路径也不例外。
				if runner.Inspect(nil) {
					log.add("still-visible")
				}
				return nil
			}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if recovered := func() (recovered any) {
		defer func() { recovered = recover() }()
		_ = runner.Run(t.Context())
		return nil
	}(); recovered != errTestPanic {
		t.Fatalf("recovered %v, want the panic raised by the Worker", recovered)
	}
	if got, want := log.list(), []string{"run", "close"}; !slices.Equal(got, want) {
		t.Fatalf("events after the panic = %v, want %v", got, want)
	}
	// 防重入标记已经复位：下一个任期照常运行，并关闭它自己的实例。
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run after a panic: %v", err)
	}
	if got, want := log.list(), []string{"run", "close", "run", "close"}; !slices.Equal(got, want) {
		t.Fatalf("events after the second term = %v, want %v", got, want)
	}
}

func TestRunnerConcurrentRunRejectedDuringBuildAndRun(t *testing.T) {
	buildStarted := make(chan struct{})
	releaseBuild := make(chan struct{})
	runStarted := make(chan struct{})
	builds := 0
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		builds++
		if builds == 1 {
			// 第一个任期停在构建阶段，直到测试放行。
			close(buildStarted)
			<-releaseBuild
		}
		return &fakeWorker{log: &eventLog{}, run: func(ctx context.Context) error {
			if builds == 1 {
				close(runStarted)
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := make(chan error, 1)
	go func() { first <- runner.Run(ctx) }()
	awaitSignal(t, buildStarted)

	// 构建阶段同样受防重入保护：此时没有可见实例，并发进入立即被拒绝。
	if err := runner.Run(t.Context()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("Run during build error = %v, want ErrAlreadyRunning", err)
	}
	if builds != 1 {
		t.Fatalf("build calls = %d, want 1", builds)
	}
	if runner.Inspect(nil) {
		t.Fatal("an instance is visible while it is still being built")
	}

	close(releaseBuild)
	awaitSignal(t, runStarted)
	if err := runner.Run(t.Context()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("Run during the running term error = %v, want ErrAlreadyRunning", err)
	}
	if builds != 1 {
		t.Fatalf("build calls = %d, want 1", builds)
	}

	cancel()
	if err := awaitError(t, first); !errors.Is(err, context.Canceled) {
		t.Fatalf("first Run error = %v, want context.Canceled", err)
	}
	// 任期结束后恢复可用。
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run after the first term ended: %v", err)
	}
	if builds != 2 {
		t.Fatalf("build calls after the second term = %d, want 2", builds)
	}
}

func TestRunnerConcurrentRunsAdmitExactlyOne(t *testing.T) {
	const attempts = 16
	release := make(chan struct{})
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		return &fakeWorker{log: &eventLog{}, run: func(context.Context) error {
			<-release
			return nil
		}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	results := make(chan error, attempts)
	for range attempts {
		go func() { results <- runner.Run(t.Context()) }()
	}

	// 唯一获得运行权的调用停在 run 里直到测试放行；其余调用必须全部被拒绝。
	for i := 1; i < attempts; i++ {
		if err := awaitError(t, results); !errors.Is(err, ErrAlreadyRunning) {
			t.Fatalf("concurrent Run %d error = %v, want ErrAlreadyRunning", i, err)
		}
	}
	close(release)
	if err := awaitError(t, results); err != nil {
		t.Fatalf("the admitted Run error = %v, want nil", err)
	}
	select {
	case err := <-results:
		t.Fatalf("more than one Run was admitted, extra result %v", err)
	default:
	}
}

func TestRunnerCanceledContextSkipsBuild(t *testing.T) {
	builds := 0
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		builds++
		return &fakeWorker{log: &eventLog{}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	if err := runner.Run(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run with a canceled context error = %v, want context.Canceled", err)
	}
	if builds != 0 {
		t.Fatalf("build calls = %d, want 0", builds)
	}
	// 入口处的拒绝不会留下运行中状态。
	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run after a rejected call: %v", err)
	}
	if builds != 1 {
		t.Fatalf("build calls = %d, want 1", builds)
	}
}

func TestRunnerServerDelegatesToRunServer(t *testing.T) {
	t.Run("Start exits by itself", func(t *testing.T) {
		log := &eventLog{}
		srv := &fakeServer{log: log, start: func(context.Context) error { return errTestStart }}
		runner, err := NewServer(func(context.Context) (*fakeServer, error) { return srv, nil })
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := runner.Run(t.Context()); !errors.Is(err, errTestStart) {
			t.Fatalf("Run error = %v, want the Start error", err)
		}
		if got, want := log.list(), []string{"start"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v (Stop must not be called)", got, want)
		}
	})
	t.Run("cancel applies WithStopTimeout through RunServer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const stopTimeout = 7 * time.Second
			stopErr := errors.New("stop failed")
			deadlineLeft := make(chan time.Duration, 1)
			log := &eventLog{}
			srv := &fakeServer{log: log,
				start: func(runCtx context.Context) error {
					<-runCtx.Done()
					return runCtx.Err()
				},
				stop: func(stopCtx context.Context) error {
					deadline, _ := stopCtx.Deadline()
					deadlineLeft <- time.Until(deadline)
					return stopErr
				},
			}
			runner, err := NewServer(func(context.Context) (*fakeServer, error) { return srv, nil },
				WithStopTimeout(stopTimeout))
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- runner.Run(ctx) }()
			synctest.Wait()
			if !runner.Inspect(func(got *fakeServer) {
				if got != srv {
					t.Errorf("Inspect saw %p, want the server built for this term %p", got, srv)
				}
			}) {
				t.Error("Inspect during the running term = false, want true")
			}
			cancel()

			err = <-done
			if !errors.Is(err, context.Canceled) || !errors.Is(err, stopErr) {
				t.Fatalf("Run error = %v, want it to contain context.Canceled and the Stop error", err)
			}
			// WithStopTimeout 没有在 Runner 里另起一套实现，而是经由 RunServer 生效。
			if got := <-deadlineLeft; got != stopTimeout {
				t.Fatalf("Stop budget = %s, want %s", got, stopTimeout)
			}
			if got, want := log.list(), []string{"start", "stop"}; !slices.Equal(got, want) {
				t.Fatalf("events = %v, want %v", got, want)
			}
		})
	})
}

// TestRunnerConcurrentInspectAcrossRepeatedTerms 在 -race 下反复启停，同时让多个 goroutine
// 高频 Inspect：任一时刻最多运行一个实例，每个探针看到的任期编号只增不减。
func TestRunnerConcurrentInspectAcrossRepeatedTerms(t *testing.T) {
	const (
		readers         = 8
		minTerms        = 200
		minObservations = 200
		probeBudget     = 2 * time.Second
	)
	var seq, active, peak, observed atomic.Int64
	runner, err := New(func(context.Context) (*termWorker, error) {
		return &termWorker{id: seq.Add(1), active: &active, peak: &peak}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	stop := make(chan struct{})
	violations := make(chan string, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := int64(0)
			for {
				select {
				case <-stop:
					return
				default:
				}
				runner.Inspect(func(inst *termWorker) {
					observed.Add(1)
					if inst.id < last {
						violations <- fmt.Sprintf("instance %d observed after instance %d", inst.id, last)
					}
					last = inst.id
				})
			}
		}()
	}

	// 任期很短，探针可能被调度器饿死：至少跑到探针真正读到 minObservations 次为止，
	// 避免本测试在没有任何观测的情况下空转通过。
	deadline := time.Now().Add(probeBudget)
	runs := 0
	for runs < minTerms || observed.Load() < minObservations {
		if time.Now().After(deadline) {
			t.Fatalf("probes starved: %d observations after %d terms", observed.Load(), runs)
		}
		runs++
		if err := runner.Run(t.Context()); err != nil {
			t.Fatalf("term %d: Run: %v", runs, err)
		}
	}
	close(stop)
	wg.Wait()
	close(violations)

	for violation := range violations {
		t.Errorf("concurrent Inspect violated term ordering: %s", violation)
	}
	if got := seq.Load(); got != int64(runs) {
		t.Fatalf("built instances = %d, want one per term (%d)", got, runs)
	}
	if got := peak.Load(); got != 1 {
		t.Fatalf("peak concurrent instances = %d, want 1", got)
	}
}
