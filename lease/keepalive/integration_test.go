package leasekeepalive

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

type integrationSession struct {
	claim lease.Claim
	done  chan struct{}
	once  sync.Once
}

func (s *integrationSession) Claim() lease.Claim          { return s.claim }
func (s *integrationSession) Done() <-chan struct{}       { return s.done }
func (*integrationSession) Release(context.Context) error { return nil }
func (s *integrationSession) lose()                       { s.once.Do(func() { close(s.done) }) }

type integrationCoordinator struct {
	sessions chan lease.Session
}

func (c *integrationCoordinator) Acquire(ctx context.Context, _ string) (lease.Session, error) {
	select {
	case session := <-c.sessions:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestKeepaliveRemainsAvailableAcrossLeaseLifecycle(t *testing.T) {
	t.Parallel()

	coordinator := &integrationCoordinator{sessions: make(chan lease.Session, 1)}
	handlerStarted := make(chan struct{}, 1)
	leaseServer, err := lease.NewServer(coordinator, "scanner:1", func(ctx context.Context) error {
		handlerStarted <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}, lease.WithBackoff(lease.NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	runtimeChecker, err := NewChecker(leaseServer, basekeepalive.CheckerFunc(func() basekeepalive.Status {
		return basekeepalive.StatusServing
	}))
	if err != nil {
		t.Fatalf("NewChecker: %v", err)
	}
	healthServer := basekeepalive.NewHTTPServer(
		basekeepalive.WithAddress("127.0.0.1:0"),
		basekeepalive.WithChecker(runtimeChecker),
		basekeepalive.WithNamedChecker("active", runtimeChecker.ActiveChecker()),
		basekeepalive.WithDetail(runtimeChecker.Detail),
	)
	if err := healthServer.Start(context.Background()); err != nil {
		t.Fatalf("start keepalive: %v", err)
	}
	t.Cleanup(func() {
		if err := healthServer.Stop(context.Background()); err != nil {
			t.Errorf("stop keepalive: %v", err)
		}
	})
	endpoint := healthServer.Endpoint()

	startErr := make(chan error, 1)
	go func() { startErr <- leaseServer.Start(context.Background()) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = leaseServer.Stop(ctx)
	})
	waitForPhase(t, leaseServer, lease.PhaseAcquiring)
	waitForHTTPStatus(t, endpoint, http.StatusOK)
	waitForHTTPStatus(t, endpoint+"/active", http.StatusServiceUnavailable)

	session := &integrationSession{
		claim: lease.Claim{Resource: "scanner:1", Owner: "instance-a", Epoch: 7},
		done:  make(chan struct{}),
	}
	coordinator.sessions <- session
	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("leased handler did not start")
	}
	waitForHTTPStatus(t, endpoint+"/active", http.StatusOK)

	session.lose()
	waitForPhase(t, leaseServer, lease.PhaseAcquiring)
	waitForHTTPStatus(t, endpoint, http.StatusOK)
	waitForHTTPStatus(t, endpoint+"/active", http.StatusServiceUnavailable)
	if got := healthServer.Endpoint(); got != endpoint {
		t.Fatalf("keepalive endpoint changed across lease loss: got %q want %q", got, endpoint)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := leaseServer.Stop(stopCtx); err != nil {
		t.Fatalf("stop lease server: %v", err)
	}
	if err := <-startErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("lease Start error = %v, want nil or context.Canceled", err)
	}
	waitForHTTPStatus(t, endpoint, http.StatusServiceUnavailable)
}

func waitForPhase(t *testing.T, server lease.Snapshotter, want lease.Phase) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if got := server.Snapshot().Phase; got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease phase = %s, want %s", server.Snapshot().Phase, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForHTTPStatus(t *testing.T, endpoint string, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastStatus int
	var lastErr error
	for {
		resp, err := http.Get(endpoint) //nolint:gosec // endpoint is the test server's loopback listener
		lastErr = err
		if err == nil {
			lastStatus = resp.StatusCode
			_ = resp.Body.Close()
			if lastStatus == want {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s status = %d err = %v, want %d", endpoint, lastStatus, lastErr, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
