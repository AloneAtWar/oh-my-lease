package lease

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestServerSnapshotLifecycle(t *testing.T) {
	t.Parallel()

	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 11}
	session := newFakeSession(claim)
	coord := newFakeCoordinator(session)
	handlerStarted := make(chan struct{})
	handler := func(ctx context.Context) error {
		close(handlerStarted)
		<-ctx.Done()
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	initial := server.Snapshot()
	if initial.Phase != PhaseStarting || initial.Claim != (Claim{}) || initial.Since.IsZero() {
		t.Fatalf("initial snapshot = %+v", initial)
	}

	ctx, cancel := context.WithCancel(context.Background())
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(ctx) }()
	<-handlerStarted
	held := server.Snapshot()
	if held.Phase != PhaseHeld || held.Claim != claim || held.Since.Before(initial.Since) {
		t.Fatalf("held snapshot = %+v", held)
	}

	cancel()
	if err := <-startErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	stopped := server.Snapshot()
	if stopped.Phase != PhaseStopped || stopped.Claim != (Claim{}) || stopped.LastError != nil {
		t.Fatalf("stopped snapshot = %+v", stopped)
	}
}

func TestCanceledSecondStartDoesNotOverwriteRunningSnapshot(t *testing.T) {
	t.Parallel()

	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 15}
	session := newFakeSession(claim)
	handlerStarted := make(chan struct{})
	server, err := NewServer(newFakeCoordinator(session), testResource, func(ctx context.Context) error {
		close(handlerStarted)
		<-ctx.Done()
		return ctx.Err()
	}, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startCtx, cancelStart := context.WithCancel(context.Background())
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(startCtx) }()
	<-handlerStarted

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := server.Start(canceledCtx); err == nil || err.Error() != "lease: server already started" {
		t.Fatalf("second Start error = %v, want already started", err)
	}
	if snapshot := server.Snapshot(); snapshot.Phase != PhaseHeld || snapshot.Claim != claim {
		t.Fatalf("snapshot after second Start = %+v, want HELD with claim", snapshot)
	}

	cancelStart()
	if err := <-startErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("first Start error = %v, want context.Canceled", err)
	}
}

func TestLeaseLossPublishedBeforeHandlerCancellation(t *testing.T) {
	t.Parallel()

	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 12}
	session := newFakeSession(claim)
	coord := newFakeCoordinator(session)
	handlerStarted := make(chan struct{})
	observed := make(chan Snapshot, 1)
	var server *Server
	handler := func(ctx context.Context) error {
		close(handlerStarted)
		<-ctx.Done()
		observed <- server.Snapshot()
		return ctx.Err()
	}
	var err error
	server, err = NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	<-handlerStarted

	session.lost()
	select {
	case snapshot := <-observed:
		if snapshot.Phase != PhaseLost || snapshot.Claim != claim {
			t.Fatalf("snapshot at cancellation = %+v, want LOST with claim", snapshot)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not observe cancellation")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := <-startErr; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("Start after Stop = %v, want nil or context.Canceled", err)
	}
	if got := server.Snapshot().Phase; got != PhaseStopped {
		t.Fatalf("final phase = %s, want STOPPED", got)
	}
}

func TestHandlerFailurePublishedAsFailed(t *testing.T) {
	t.Parallel()

	handlerErr := errors.New("handler failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 13})
	server, err := NewServer(newFakeCoordinator(session), testResource,
		func(context.Context) error { return handlerErr }, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(context.Background()); !errors.Is(err, handlerErr) {
		t.Fatalf("Start error = %v, want handler failure", err)
	}
	snapshot := server.Snapshot()
	if snapshot.Phase != PhaseFailed || !errors.Is(snapshot.LastError, handlerErr) {
		t.Fatalf("failed snapshot = %+v", snapshot)
	}
}

func TestHandlerFailurePublishesFailedBeforeReleaseCompletes(t *testing.T) {
	t.Parallel()

	handlerErr := errors.New("handler failed before release")
	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 14}
	session := newFakeSession(claim)
	releaseStarted := make(chan struct{})
	allowRelease := make(chan struct{})
	session.releaseFn = func(context.Context) error {
		close(releaseStarted)
		<-allowRelease
		return nil
	}
	server, err := NewServer(newFakeCoordinator(session), testResource,
		func(context.Context) error { return handlerErr }, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	select {
	case <-releaseStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("Release did not start")
	}
	snapshot := server.Snapshot()
	if snapshot.Phase != PhaseFailed || snapshot.Claim != claim || !errors.Is(snapshot.LastError, handlerErr) {
		t.Fatalf("snapshot during Release = %+v, want FAILED with handler error", snapshot)
	}
	close(allowRelease)
	if err := <-startErr; !errors.Is(err, handlerErr) {
		t.Fatalf("Start error = %v, want handler error", err)
	}
}

func TestStopBeforeStartPublishesStopped(t *testing.T) {
	t.Parallel()

	server, err := NewServer(newFakeCoordinator(), testResource,
		func(context.Context) error { return nil }, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := server.Snapshot().Phase; got != PhaseStopped {
		t.Fatalf("phase = %s, want STOPPED", got)
	}
}
