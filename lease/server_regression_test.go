package lease

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

type acquireFunc func(ctx context.Context, resource string) (Session, error)

func (f acquireFunc) Acquire(ctx context.Context, resource string) (Session, error) {
	return f(ctx, resource)
}

// TestAcquireInternalDeadlineExceededRetriesInsteadOfStopping 验证 Coordinator.Acquire 内部超时返回
// context.DeadlineExceeded 时（Start ctx 未取消），Server 按瞬态失败退避重试，而不是直接正常停机。
func TestAcquireInternalDeadlineExceededRetriesInsteadOfStopping(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	var attempts atomic.Int32
	coord := acquireFunc(func(ctx context.Context, _ string) (Session, error) {
		if attempts.Add(1) == 1 {
			return nil, fmt.Errorf("etcd dial: %w", context.DeadlineExceeded)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return session, nil
	})
	handlerStarted := make(chan struct{})
	server, err := NewServer(coord, testResource, func(ctx context.Context) error {
		close(handlerStarted)
		<-ctx.Done()
		return ctx.Err()
	}, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startDone := startAsync(t, server)
	waitFor(t, handlerStarted, "server did not retry Acquire after internal DeadlineExceeded")
	stopServer(t, server)
	if err := awaitStart(t, startDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	if attempts.Load() < 2 {
		t.Fatalf("acquire attempts = %d, want >= 2", attempts.Load())
	}
}

// TestHandlerInternalDeadlineExceededFailsServerAndSurfacesFromStop 验证非停机期间 Handler 返回内部
// context.DeadlineExceeded 会进入 PhaseFailed，且 Start 与 Stop 均返回该错误而非吞成 nil。
func TestHandlerInternalDeadlineExceededFailsServerAndSurfacesFromStop(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	server, err := NewServer(newFakeCoordinator(session), testResource, func(context.Context) error {
		return fmt.Errorf("downstream query: %w", context.DeadlineExceeded)
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := server.Start(t.Context())
	if !errors.Is(startErr, context.DeadlineExceeded) {
		t.Fatalf("Start error = %v, want context.DeadlineExceeded", startErr)
	}
	if got := server.Snapshot().Phase; got != PhaseFailed {
		t.Fatalf("phase = %s, want FAILED", got)
	}
	if stopErr := server.Stop(t.Context()); !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Fatalf("Stop error = %v, want context.DeadlineExceeded", stopErr)
	}
}

// TestStartWithCanceledContextCannotBeResurrected 验证已取消 ctx 调用 Start 进入 STOPPED 后，
// 不能再被第二次 Start 复活，且 Observer 内调用 Stop 不会死锁。
func TestStartWithCanceledContextCannotBeResurrected(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	var server *Server
	var err error
	server, err = NewServer(newFakeCoordinator(session), testResource, func(context.Context) error {
		return nil
	}, WithObserver(Observer{
		OnStopped: func(uint64) {
			_ = server.Stop(context.Background())
		},
	}))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := server.Start(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("first Start error = %v, want context.Canceled", err)
	}
	if err := server.Start(t.Context()); err == nil {
		t.Fatal("second Start succeeded after Start(canceled), want already started error")
	}
}
