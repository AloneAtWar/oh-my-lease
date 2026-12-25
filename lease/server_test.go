package lease

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- test Coordinator / Session ----

// fakeSession is a controllable Session. Closing doneCh simulates lease loss.
type fakeSession struct {
	claim     Claim
	doneCh    chan struct{}
	releaseMu sync.Mutex
	released  atomic.Int32
	releaseFn func(context.Context) error
	closeOnce sync.Once
}

func newFakeSession(claim Claim) *fakeSession {
	return &fakeSession{claim: claim, doneCh: make(chan struct{})}
}

func (s *fakeSession) Claim() Claim          { return s.claim }
func (s *fakeSession) Done() <-chan struct{} { return s.doneCh }
func (s *fakeSession) lost()                 { s.closeOnce.Do(func() { close(s.doneCh) }) }
func (s *fakeSession) isReleased() bool      { return s.released.Load() == 1 }
func (s *fakeSession) Release(ctx context.Context) error {
	s.releaseMu.Lock()
	defer s.releaseMu.Unlock()
	s.released.Store(1)
	if s.releaseFn != nil {
		return s.releaseFn(ctx)
	}
	return nil
}

// fakeCoordinator grants sessions on demand and records acquire attempts.
type fakeCoordinator struct {
	sessions     chan *fakeSession
	acquireCount atomic.Int32
	// failRemaining makes the next N Acquire calls return a transient error.
	failRemaining atomic.Int32
	err           error
}

func newFakeCoordinator(sessions ...*fakeSession) *fakeCoordinator {
	ch := make(chan *fakeSession, len(sessions)+8)
	for _, s := range sessions {
		ch <- s
	}
	return &fakeCoordinator{sessions: ch}
}

func (c *fakeCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	c.acquireCount.Add(1)
	if c.failRemaining.Load() > 0 {
		c.failRemaining.Add(-1)
		return nil, errors.New("transient acquire failure")
	}
	if c.err != nil {
		return nil, c.err
	}
	select {
	case s := <-c.sessions:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

const (
	testResource = "chainscanner-eth"
	testOwner    = "node-1"
)

// TestServerAcquiresAndRunsHandler verifies Start obtains the lease, injects the
// Claim into the handler context, and returns when the handler completes.
func TestServerAcquiresAndRunsHandler(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 7})
	coord := newFakeCoordinator(session)

	var gotClaim Claim
	handlerDone := make(chan struct{})
	handler := func(ctx context.Context) error {
		gotClaim, _ = RequireClaim(ctx)
		close(handlerDone)
		return nil
	}

	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	<-handlerDone
	if gotClaim.Resource != testResource || gotClaim.Owner != testOwner || gotClaim.Epoch != 7 {
		t.Fatalf("handler claim = %+v", gotClaim)
	}
	if !session.isReleased() {
		t.Fatalf("session was not released after handler completed")
	}
}

// TestClaimContextRoundTrip verifies WithClaim / ClaimFromContext / RequireClaim.
func TestClaimContextRoundTrip(t *testing.T) {
	claim := Claim{Resource: "r", Owner: "o", Epoch: 3}
	ctx := WithClaim(context.Background(), claim)
	got, ok := ClaimFromContext(ctx)
	if !ok || got != claim {
		t.Fatalf("ClaimFromContext = %+v ok=%v", got, ok)
	}
	required, err := RequireClaim(ctx)
	if err != nil || required != claim {
		t.Fatalf("RequireClaim = %+v err=%v", required, err)
	}
	if _, err := RequireClaim(context.Background()); !errors.Is(err, ErrNoClaim) {
		t.Fatalf("RequireClaim without claim err = %v, want ErrNoClaim", err)
	}
}

// TestSessionDoneCancelsHandler verifies that losing the lease (Session.Done)
// cancels the handler context.
func TestSessionDoneCancelsHandler(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	coord := newFakeCoordinator(session)

	handlerStarted := make(chan struct{})
	handlerCanceled := make(chan struct{})
	handler := func(ctx context.Context) error {
		close(handlerStarted)
		<-ctx.Done()
		close(handlerCanceled)
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()

	// Wait until the Handler is actually running before losing the lease, so the
	// loss is observed mid-run (not before the Handler starts, which would skip it).
	<-handlerStarted
	// Simulate lease loss; the handler context must be canceled.
	session.lost()
	select {
	case <-handlerCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not canceled after Session.Done")
	}
	// Stop the server to end the reacquire loop (the coordinator has no more
	// sessions).
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_ = server.Stop(stopCtx)
}

// TestSingleHandlerAtATime verifies that a new Handler never starts before the
// previous one has fully exited.
func TestSingleHandlerAtATime(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := newFakeCoordinator(session1, session2)

	var (
		mu             sync.Mutex
		concurrent     int
		maxConcurrent  int
		handlerExited  = make(chan struct{}, 4)
		handlerStarted = make(chan struct{}, 4)
	)
	handler := func(ctx context.Context) error {
		mu.Lock()
		concurrent++
		if concurrent > maxConcurrent {
			maxConcurrent = concurrent
		}
		mu.Unlock()
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		mu.Lock()
		concurrent--
		mu.Unlock()
		select {
		case handlerExited <- struct{}{}:
		default:
		}
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() { _ = server.Start(context.Background()) }()

	<-handlerStarted // first handler running on session1
	session1.lost()  // lose lease; handler1 ctx canceled
	<-handlerExited  // handler1 fully exits
	// Only after handler1 exits can session2 be acquired and handler2 start.
	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("second handler did not start after first exited")
	}
	mu.Lock()
	peak := maxConcurrent
	mu.Unlock()
	if peak != 1 {
		t.Fatalf("max concurrent handlers = %d, want 1", peak)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_ = server.Stop(stopCtx)
}

// TestReacquireAfterLeaseLoss verifies that after a lease loss the Server
// reacquires and re-runs the Handler.
func TestReacquireAfterLeaseLoss(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := newFakeCoordinator(session1, session2)

	var runs atomic.Int32
	handlerStarted := make(chan struct{}, 4)
	handler := func(ctx context.Context) error {
		runs.Add(1)
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() { _ = server.Start(context.Background()) }()

	<-handlerStarted // run 1
	session1.lost()  // lose lease
	<-handlerStarted // run 2 after reacquire
	if got := runs.Load(); got != 2 {
		t.Fatalf("handler runs = %d, want 2", got)
	}
	if got := coord.acquireCount.Load(); got < 2 {
		t.Fatalf("acquire count = %d, want >= 2", got)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_ = server.Stop(stopCtx)
}

// TestHandlerNormalReturnDoesNotRestart verifies that when the Handler returns
// nil, the Server stops without reacquiring.
func TestHandlerNormalReturnDoesNotRestart(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	coord := newFakeCoordinator(session)

	var runs atomic.Int32
	proceed := make(chan struct{})
	handler := func(ctx context.Context) error {
		runs.Add(1)
		<-proceed
		return nil
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	close(proceed)
	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("Start returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after normal handler completion")
	}
	if got := runs.Load(); got != 1 {
		t.Fatalf("handler runs = %d, want 1 (no restart on nil)", got)
	}
	if !session.isReleased() {
		t.Fatalf("session was not released after normal handler return")
	}
}

// TestHandlerErrorReturnsToKratos verifies the default restart policy: when the
// Handler returns a non-nil error and the lease is still held, Start releases
// the session and returns the error to Kratos instead of looping. Deterministic
// Handler failures (bad config, corrupt anchors) must surface, not spin. Only a
// lost lease triggers reacquire (see TestLeaseLostReacquiresEvenWhenHandlerReturnsNil).
func TestHandlerErrorReturnsToKratos(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	coord := newFakeCoordinator(session)

	var runs atomic.Int32
	handlerFailed := errors.New("handler failed")
	handler := func(context.Context) error {
		runs.Add(1)
		return handlerFailed
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	select {
	case err := <-startErr:
		if err == nil || !errors.Is(err, handlerFailed) {
			t.Fatalf("Start err = %v, want it to contain handlerFailed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after handler error")
	}
	if got := runs.Load(); got != 1 {
		t.Fatalf("handler runs = %d, want 1 (no reacquire on handler error)", got)
	}
	if got := coord.acquireCount.Load(); got != 1 {
		t.Fatalf("acquire count = %d, want 1 (no reacquire)", got)
	}
	if !session.isReleased() {
		t.Fatalf("session was not released after handler error")
	}
}

// TestAlreadyLostSessionSkipsHandlerAndReacquires verifies the P2 fix: when the
// Session is already Done before the Handler would run, the Server must NOT run
// the Handler on the invalid lease. It reports leaseLost and reacquires; only the
// next, valid session runs the Handler exactly once.
func TestAlreadyLostSessionSkipsHandlerAndReacquires(t *testing.T) {
	lostSession := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	lostSession.lost() // already done before the handler ever runs
	nextSession := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := newFakeCoordinator(lostSession, nextSession)

	var runs atomic.Int32
	handlerStarted := make(chan struct{}, 4)
	handler := func(context.Context) error {
		runs.Add(1)
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		return nil
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() { _ = server.Start(context.Background()) }()
	<-handlerStarted // the only run, on the next (valid) session
	if got := runs.Load(); got != 1 {
		t.Fatalf("handler runs = %d, want 1 (lost session must not run the Handler)", got)
	}
	if got := coord.acquireCount.Load(); got != 2 {
		t.Fatalf("acquire count = %d, want 2 (lost session then valid session)", got)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_ = server.Stop(stopCtx)
}

// TestReleaseContextNotCanceledByStop verifies the P2 fix: Release runs with an
// independent context that is not canceled when Stop closes stopCh. A
// coordinator that honors context cancellation must be allowed to finish
// releasing even after Stop.
func TestReleaseContextNotCanceledByStop(t *testing.T) {
	releaseStarted := make(chan struct{})
	releaseProceed := make(chan struct{})
	releaseCtxObserved := make(chan context.Context, 1)
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	session.releaseFn = func(ctx context.Context) error {
		close(releaseStarted)
		releaseCtxObserved <- ctx
		select {
		case <-releaseProceed:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	coord := newFakeCoordinator(session)

	handlerDone := make(chan struct{})
	handler := func(ctx context.Context) error {
		close(handlerDone)
		<-ctx.Done()
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() { _ = server.Start(context.Background()) }()
	<-handlerDone
	// Lose the lease so the run loop proceeds to Release, then call Stop while
	// Release is in flight.
	session.lost()
	<-releaseStarted

	// Stop should not wait for Release (Stop waits for the run loop via runDone,
	// which only closes after Release returns). Use a short Stop timeout and
	// confirm the release context is still alive (not canceled) during the wait.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	stopErr := make(chan error, 1)
	go func() { stopErr <- server.Stop(stopCtx) }()
	observed := <-releaseCtxObserved
	if err := observed.Err(); err != nil {
		t.Fatalf("release context was canceled during Stop: %v", err)
	}
	// Let Release finish so the run loop can exit and Stop can return.
	close(releaseProceed)
	stopCancel()
	select {
	case <-stopErr:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return after Release finished")
	}
}

// TestAcquireErrorBackoffCanceled verifies that a canceled context aborts the
// backoff wait between transient acquire failures.
func TestAcquireErrorBackoffCanceled(t *testing.T) {
	coord := newFakeCoordinator()
	coord.failRemaining.Store(1 << 30) // always fail transiently

	backoffCalls := atomic.Int32{}
	backoff := BackoffFunc(func(ctx context.Context, attempt int) bool {
		backoffCalls.Add(1)
		<-ctx.Done()
		return false
	})
	handler := func(context.Context) error { return nil }
	server, err := NewServer(coord, testResource, handler, WithBackoff(backoff))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(ctx) }()
	cancel()
	select {
	case <-startErr:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after context cancel during backoff")
	}
}

// TestStopDuringAcquireAndHandler verifies Stop cancels a pending Acquire and a
// running Handler, and waits for exit.
func TestStopDuringAcquireAndHandler(t *testing.T) {
	t.Run("stop during acquire", func(t *testing.T) {
		coord := newBlockingCoordinator()
		handler := func(context.Context) error { return nil }
		server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		go func() { _ = server.Start(context.Background()) }()
		<-coord.started
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		if err := server.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})
	t.Run("stop during handler", func(t *testing.T) {
		session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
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
		go func() { _ = server.Start(context.Background()) }()
		<-handlerStarted
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		if err := server.Stop(stopCtx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if !session.isReleased() {
			t.Fatalf("session was not released on Stop")
		}
	})
}

// TestReleaseErrorComposed verifies that a Release error is preserved via
// errors.Join and surfaced by Start even when the Handler returns nil (normal
// completion). Start returns the combined error rather than swallowing the
// cleanup failure.
func TestReleaseErrorComposed(t *testing.T) {
	releaseErr := errors.New("release failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	session.releaseFn = func(context.Context) error { return releaseErr }
	coord := newFakeCoordinator(session)

	handler := func(context.Context) error { return nil }
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	select {
	case err := <-startErr:
		// The Handler returned nil, but Release failed: Start returns the combined
		// error so the cleanup failure is not swallowed.
		if err == nil || !errors.Is(err, releaseErr) || !errors.Is(err, ErrReleaseFailed) {
			t.Fatalf("Start err = %v, want it to contain releaseErr", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after normal handler completion")
	}
}

// TestNewServerRejectsBadArguments verifies nil coordinator, empty resource, and
// nil handler are rejected.
func TestNewServerRejectsBadArguments(t *testing.T) {
	goodCoord := newFakeCoordinator()
	goodHandler := func(context.Context) error { return nil }
	tests := []struct {
		name        string
		coord       Coordinator
		resource    string
		handler     Handler
		wantErrText string
	}{
		{name: "nil coordinator", coord: nil, resource: testResource, handler: goodHandler, wantErrText: "nil coordinator"},
		{name: "empty resource", coord: goodCoord, resource: "", handler: goodHandler, wantErrText: "empty resource"},
		{name: "nil handler", coord: goodCoord, resource: testResource, handler: nil, wantErrText: "nil handler"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewServer(tt.coord, tt.resource, tt.handler)
			if err == nil || !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewServer err = %v, want ErrInvalidConfig", err)
			}
			if !contains(err.Error(), tt.wantErrText) {
				t.Fatalf("err %q does not contain %q", err.Error(), tt.wantErrText)
			}
		})
	}
}

func TestWithReleaseTimeout(t *testing.T) {
	newServer := func(opts ...Option) *Server {
		server, err := NewServer(newFakeCoordinator(), testResource, func(context.Context) error { return nil }, opts...)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return server
	}

	if got := newServer().releaseTimeout; got != defaultReleaseTimeout {
		t.Fatalf("default release timeout = %s, want %s", got, defaultReleaseTimeout)
	}
	const custom = 25 * time.Millisecond
	if got := newServer(WithReleaseTimeout(custom)).releaseTimeout; got != custom {
		t.Fatalf("custom release timeout = %s, want %s", got, custom)
	}
	if got := newServer(WithReleaseTimeout(0)).releaseTimeout; got != defaultReleaseTimeout {
		t.Fatalf("non-positive release timeout = %s, want default %s", got, defaultReleaseTimeout)
	}
}

// TestConcurrentStartStopNoRace exercises concurrent Start/Stop to detect data
// races and goroutine leaks (run with -race). It uses an endless coordinator
// that always grants a fresh session, and a handler that blocks until canceled.
func TestConcurrentStartStopNoRace(t *testing.T) {
	coord := &endlessCoordinator{}
	ready := make(chan struct{})
	var once sync.Once
	handler := func(ctx context.Context) error {
		once.Do(func() { close(ready) })
		<-ctx.Done()
		return ctx.Err()
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startDone := make(chan struct{})
	go func() {
		_ = server.Start(context.Background())
		close(startDone)
	}()
	<-ready
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-startDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after Stop")
	}
}

// endlessCoordinator always grants a fresh session for the resource.
type endlessCoordinator struct{}

func (endlessCoordinator) Acquire(_ context.Context, _ string) (Session, error) {
	return newFakeSession(Claim{Resource: testResource, Owner: testOwner}), nil
}

// blockingCoordinator never grants a session until ctx is canceled.
type blockingCoordinator struct {
	started chan struct{}
}

func newBlockingCoordinator() *blockingCoordinator {
	return &blockingCoordinator{started: make(chan struct{})}
}

func (b *blockingCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	close(b.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func contains(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return len(substr) == 0
}

// TestLeaseLostReacquiresEvenWhenHandlerReturnsNil verifies the core P1 fix: when
// the Session ends (lease lost), the Server must reacquire even if the Handler
// returns nil. This models any Handler that treats context cancellation as a
// normal shutdown. Without the leaseLost signal the Server would stop
// permanently after the first lease loss.
func TestLeaseLostReacquiresEvenWhenHandlerReturnsNil(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	coord := newFakeCoordinator(session1, session2)

	var runs atomic.Int32
	handlerStarted := make(chan struct{}, 4)
	handler := func(ctx context.Context) error {
		runs.Add(1)
		select {
		case handlerStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		// Intentionally normalize cancellation to nil. The Server must still
		// reacquire because the lease was lost.
		return nil
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	go func() { _ = server.Start(context.Background()) }()

	<-handlerStarted // run 1 starts on session1
	session1.lost()  // lease lost; handler1 ctx canceled, returns nil
	<-handlerStarted // run 2 must start after reacquire despite nil return
	if got := runs.Load(); got != 2 {
		t.Fatalf("handler runs = %d, want 2 (reacquire after lease loss + nil return)", got)
	}
	if got := coord.acquireCount.Load(); got < 2 {
		t.Fatalf("acquire count = %d, want >= 2", got)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	_ = server.Stop(stopCtx)
}

// TestHandlerCancelWithReleaseFailurePreserved verifies the P2 fix: when the
// Handler returns ctx.Err() (cancellation) but Release fails, Stop must surface
// the Release error rather than treating the whole joined error as a clean
// shutdown.
func TestHandlerCancelWithReleaseFailurePreserved(t *testing.T) {
	releaseErr := errors.New("release failed")
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	session.releaseFn = func(context.Context) error { return releaseErr }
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
	go func() { _ = server.Start(context.Background()) }()
	<-handlerStarted
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := server.Stop(stopCtx); err == nil || !errors.Is(err, releaseErr) || !errors.Is(err, ErrReleaseFailed) {
		t.Fatalf("Stop err = %v, want it to preserve releaseErr", err)
	}
}

// TestNilSessionTreatedAsAcquireFailure verifies a Coordinator returning
// (nil, nil) is treated as a transient acquire failure (no panic) and retried
// until a real Session is granted.
func TestNilSessionTreatedAsAcquireFailure(t *testing.T) {
	coord := &nilThenGrantCoordinator{realSession: newFakeSession(Claim{Resource: testResource, Owner: testOwner})}

	handler := func(context.Context) error { return nil }
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := coord.nilReturns.Load(); got < 1 {
		t.Fatalf("nil (nil,nil) returns = %d, want >= 1", got)
	}
}

// TestReleaseTimeoutReportedOnCooperativeDeadline verifies the P1 fix: when a
// cooperative Session.Release honors its context and outlasts the cleanup
// deadline, the Server converts the resulting DeadlineExceeded into
// ErrReleaseTimeout (rather than treating it as a clean Handler cancellation).
// The Release here blocks on its own context, so the deadline genuinely expires.
func TestReleaseTimeoutReportedOnCooperativeDeadline(t *testing.T) {
	releaseTimeout := 25 * time.Millisecond
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	// Release respects its context: block until the cleanup deadline expires,
	// then surface the context error.
	session.releaseFn = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	coord := newFakeCoordinator(session)

	handler := func(context.Context) error { return nil }
	server, err := NewServer(coord, testResource, handler,
		WithBackoff(NoBackoff()),
		WithReleaseTimeout(releaseTimeout),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	select {
	case err := <-startErr:
		if err == nil {
			t.Fatal("Start err = nil, want release timeout error")
		}
		if !errors.Is(err, ErrReleaseTimeout) {
			t.Fatalf("Start err = %v, want it to wrap ErrReleaseTimeout", err)
		}
		if !errors.Is(err, ErrReleaseFailed) {
			t.Fatalf("Start err = %v, want it to wrap ErrReleaseFailed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after release deadline")
	}
}

// TestReleaseInternalDeadlineExceededNotMisreported verifies the P1 fix: an
// internal DeadlineExceeded returned by Release (not caused by the cleanup
// context expiring) is passed through as-is, not misreported as ErrReleaseTimeout.
func TestReleaseInternalDeadlineExceededNotMisreported(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	session.releaseFn = func(context.Context) error { return context.DeadlineExceeded }
	got := releaseSession(session, time.Second)
	if errors.Is(got, ErrReleaseTimeout) {
		t.Fatalf("releaseSession misreported internal DeadlineExceeded as ErrReleaseTimeout: %v", got)
	}
	if !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("releaseSession = %v, want context.DeadlineExceeded passed through", got)
	}
	if !errors.Is(got, ErrReleaseFailed) {
		t.Fatalf("releaseSession = %v, want ErrReleaseFailed provenance", got)
	}
}

// TestReleaseCancellationErrorIsNotTreatedAsCleanShutdown verifies that an
// internal cancellation-shaped Release error remains distinguishable from the
// Handler cancellation that Stop intentionally suppresses.
func TestReleaseCancellationErrorIsNotTreatedAsCleanShutdown(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})
	session.releaseFn = func(context.Context) error { return context.DeadlineExceeded }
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
	go func() { _ = server.Start(context.Background()) }()
	<-handlerStarted

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	err = server.Stop(stopCtx)
	if !errors.Is(err, ErrReleaseFailed) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop err = %v, want ErrReleaseFailed and context.DeadlineExceeded", err)
	}
}

// TestStopBeforeStartDoesNotAcquireOrRunHandler verifies the P2 fix: when Stop is
// called before Start is scheduled, Start must not Acquire or run the Handler. A
// synchronous stopCh check prevents the race where Start would otherwise proceed
// to Acquire (and even run the Handler) before the watcher cancels stopCtx.
func TestStopBeforeStartDoesNotAcquireOrRunHandler(t *testing.T) {
	coord := &recordingAcquireCoordinator{}
	handlerRan := atomic.Int32{}
	handler := func(context.Context) error {
		handlerRan.Add(1)
		return nil
	}
	server, err := NewServer(coord, testResource, handler, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	// Stop before Start is scheduled.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := server.Stop(stopCtx); err != nil {
		t.Fatalf("Stop before Start: %v", err)
	}

	startErr := make(chan error, 1)
	go func() { startErr <- server.Start(context.Background()) }()
	select {
	case err := <-startErr:
		// Start observes the already-closed stopCh and returns without acquiring.
		_ = err
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after Stop-before-Start")
	}
	if got := coord.acquireCount.Load(); got != 0 {
		t.Fatalf("acquire count = %d, want 0 (must not Acquire after Stop)", got)
	}
	if got := handlerRan.Load(); got != 0 {
		t.Fatalf("handler runs = %d, want 0 (must not run Handler after Stop)", got)
	}
}

// TestRunTermSkipsCanceledParentContext verifies the P2 fix: when a Session is
// acquired after the context was canceled, the validity gate in runTerm does
// not enter HELD or run the Handler. The Start loop still releases the acquired
// Session. This is a deterministic check of the gate that the racy
// Acquire/cancel finish relies on.
func TestRunTermSkipsCanceledParentContext(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner})

	handlerRan := atomic.Int32{}
	server, err := NewServer(newFakeCoordinator(session), testResource,
		func(context.Context) error {
			handlerRan.Add(1)
			return nil
		}, WithBackoff(NoBackoff()))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // parent already canceled before the Handler would run
	res := server.runTerm(ctx, session)
	if got := handlerRan.Load(); got != 0 {
		t.Fatalf("handler runs = %d, want 0 (must not run on canceled parent context)", got)
	}
	if res.lost {
		t.Fatalf("leaseLost = true, want false for a parent-cancel (session still valid)")
	}
	if !session.isReleased() {
		t.Fatal("session was not released after a canceled parent context")
	}
	if got := server.Snapshot(); got.Phase != PhaseReleasing || got.Term != 0 {
		t.Fatalf("snapshot after canceled parent context = %+v, want RELEASING with term 0", got)
	}
}

// recordingAcquireCoordinator records Acquire calls and never grants a session
// (blocks on ctx).
type recordingAcquireCoordinator struct {
	acquireCount atomic.Int32
}

func (c *recordingAcquireCoordinator) Acquire(ctx context.Context, _ string) (Session, error) {
	c.acquireCount.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// nilThenGrantCoordinator returns (nil, nil) twice, then the real session.
type nilThenGrantCoordinator struct {
	realSession Session
	nilReturns  atomic.Int32
	grantedReal atomic.Bool
}

func (c *nilThenGrantCoordinator) Acquire(context.Context, string) (Session, error) {
	if !c.grantedReal.Load() {
		if c.nilReturns.Add(1) <= 2 {
			return nil, nil //nolint:nilnil // intentionally malformed to exercise the guard
		}
		c.grantedReal.Store(true)
	}
	return c.realSession, nil
}
