package lease

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// TestInvalidateDuringStop 覆盖 review m3：停机期间调用 Invalidate。Stop 取消了 Handler 的 ctx 但
// 任期尚未终结时，宣告仍然生效，任期按失租收尾（LOST -> RELEASING），随后因停机正常 STOPPED，
// 不重抢；任期终结之后再调用则返回 false，没有任何副作用。
func TestInvalidateDuringStop(t *testing.T) {
	t.Run("announced while Stop is in progress ends as a clean shutdown", func(t *testing.T) {
		session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		var (
			server    *Server
			log       *eventLog
			announced atomic.Bool
		)
		server, log = newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
			<-ctx.Done() // Stop 取消了 Handler ctx，任期尚未终结
			announced.Store(server.Invalidate(ctx))
			return nil
		})

		startDone := startAsync(t, server)
		waitForEvent(t, log, "acquired term=1")
		stopServer(t, server)
		if err := awaitStart(t, startDone); err != nil {
			t.Fatalf("Start error = %v, want nil (a loss during Stop is a clean shutdown)", err)
		}
		if !announced.Load() {
			t.Error("Invalidate after Stop canceled the Handler context = false, want true")
		}
		if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 {
			t.Fatalf("final snapshot = %+v, want STOPPED with term 1", got)
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
			"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
			"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
			"T[LOST>RELEASING INVALIDATED] term=1",
			"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1",
			"stopped term=1",
		)
	})

	t.Run("late call after the term ended is ignored", func(t *testing.T) {
		stale := make(chan context.Context, 1)
		server, log := newObservedServer(t, newFakeCoordinator(newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})),
			func(ctx context.Context) error {
				stale <- ctx
				<-ctx.Done()
				return ctx.Err()
			})

		startDone := startAsync(t, server)
		ctx := <-stale
		stopServer(t, server)
		_ = awaitStart(t, startDone)

		if server.Invalidate(ctx) || Invalidate(ctx) {
			t.Error("Invalidate with a term that ended during Stop = true, want false")
		}
		if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 {
			t.Fatalf("a late Invalidate changed the stopped Server: %+v", got)
		}
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
			"T[HELD>RELEASING STOP] term=1",
			"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
			"stopped term=1",
		)
	})
}

// TestInvalidateFromDetachedContext 覆盖 review m3：深层组件常在 context.WithoutCancel 派生的 ctx 上
// 做清理 / 审计。包级 Invalidate 按 ctx 携带的值定位任期，这类 ctx 同样能宣告失租，被取消的仍然是
// Handler 的 ctx；任期结束后再用同一个 ctx 调用不再有副作用。
func TestInvalidateFromDetachedContext(t *testing.T) {
	errStaleEpoch := errors.New("stale lease epoch")
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	detached := make(chan context.Context, 1)
	var (
		log  *eventLog
		runs atomic.Int32
	)
	server, log := newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		log.add("handler started term=1")
		detached <- context.WithoutCancel(ctx)
		<-ctx.Done()
		return ctx.Err()
	})

	startDone := startAsync(t, server)
	waitForEvent(t, log, "handler started term=1")
	cleanup := <-detached
	if !InvalidateWithCause(cleanup, errStaleEpoch) {
		t.Error("InvalidateWithCause with a context.WithoutCancel derivative = false, want true")
	}
	waitForEvent(t, log, "handler started term=2")
	// 宣告取消的是 Handler 的 ctx，派生出来的清理 ctx 保持有效。
	if err := cleanup.Err(); err != nil {
		t.Errorf("WithoutCancel context was canceled by the invalidation: %v", err)
	}
	if Invalidate(cleanup) {
		t.Error("Invalidate with the finished term's detached context = true, want false")
	}
	stopServer(t, server)
	_ = awaitStart(t, startDone)

	const cause = "lease: claim invalidated: stale lease epoch"
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
		"T[HELD>LOST INVALIDATED] term=1 err="+cause,
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err="+cause,
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
}

// selfClosingSession 的 Invalidate 在调用内部同步关闭 Done，模拟协调器一收到停止续约通知就撤销租约。
type selfClosingSession struct{ *invalidatableSession }

func (s *selfClosingSession) Invalidate(cause error) error {
	s.invalidatableSession.lost()
	return s.invalidatableSession.Invalidate(cause)
}

// TestSessionInvalidateClosingDonePublishesSingleLoss 覆盖 review m3：InvalidatableSession.Invalidate
// 在调用内部同步关闭 Done 时，Done 的关闭与本次宣告竞争同一个任期，仍然只发布一次 LOST、原因保持
// INVALIDATED，Session.Invalidate 与 Release 各调用一次，也不会死锁。
func TestSessionInvalidateClosingDonePublishesSingleLoss(t *testing.T) {
	session1 := &selfClosingSession{invalidatableSession: &invalidatableSession{
		fakeSession: newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}),
	}}
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
	var (
		server *Server
		log    *eventLog
		runs   atomic.Int32
	)
	handler := func(ctx context.Context) error {
		if runs.Add(1) > 1 {
			log.add("handler started term=2")
			<-ctx.Done()
			return ctx.Err()
		}
		server.Invalidate(ctx)
		<-ctx.Done()
		log.add("handler canceled")
		return ctx.Err()
	}
	server, log = newObservedServer(t, newQueuedCoordinator(session1, session2), handler)
	session1.note = func(event string) { log.add("%s", event) }

	startDone := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	_ = awaitStart(t, startDone)

	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>LOST INVALIDATED] term=1 err=lease: claim invalidated",
		"lost term=1 claim=chainscanner-eth/node-1#1 reason=INVALIDATED err=lease: claim invalidated",
		"session invalidated",
		"handler canceled",
		"T[LOST>RELEASING INVALIDATED] term=1",
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
		"T[RELEASING>ACQUIRING REACQUIRE] term=1",
		"T[ACQUIRING>HELD ACQUIRED] term=2",
		"acquired term=2 claim=chainscanner-eth/node-1#2",
		"handler started term=2",
		"T[HELD>RELEASING STOP] term=2",
		"released term=2 claim=chainscanner-eth/node-1#2 err=<nil>",
		"T[RELEASING>STOPPED STOP] term=2 err=context canceled",
		"stopped term=2",
	)
	if causes := session1.invalidateCauses(); len(causes) != 1 || !errors.Is(causes[0], ErrClaimInvalidated) {
		t.Fatalf("session Invalidate causes = %v, want exactly one wrapping ErrClaimInvalidated", causes)
	}
	if !session1.isReleased() {
		t.Fatal("the self-closing session was not released")
	}
}
