package lease

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

// termFixture 把一个任期装配成 runHandler 刚启动时的样子：已经进入 HELD，
// Handler ctx 可以取消，任期控制器已经绑定到它。
type termFixture struct {
	t       *testing.T
	log     *eventLog
	session *fakeSession
	control *termControl
	ctx     context.Context
}

// assertOutcome 断言任期的最终结论，以及 ctx 是否因为失租而被取消。
func (f *termFixture) assertOutcome(lost bool, reason LostReason) {
	f.t.Helper()
	gotLost, gotReason, invalidateErr := f.control.outcome()
	if gotLost != lost || (lost && gotReason != reason) || invalidateErr != nil {
		f.t.Errorf("outcome = (lost %t, reason %s, invalidateErr %v), want (lost %t, reason %s, nil)",
			gotLost, gotReason, invalidateErr, lost, reason)
	}
	if got := f.ctx.Err(); (got != nil) != lost {
		f.t.Errorf("handler ctx error = %v, want canceled = %t", got, lost)
	}
}

// assertSingleLoss 断言日志里恰好一次 LOST 迁移与一次 OnLost，且原因与错误一致。
func (f *termFixture) assertSingleLoss(reason LostReason, cause string) {
	f.t.Helper()
	claim := formatClaim(f.session.Claim())
	transition := "T[HELD>LOST " + string(reason.transition()) + "] term=1"
	if cause != formatErr(nil) {
		transition += " err=" + cause
	}
	lost := "lost term=1 claim=" + claim + " reason=" + string(reason) + " err=" + cause
	requireEvents(f.t, f.log,
		"T[STARTING>HELD ACQUIRED] term=1",
		"acquired term=1 claim="+claim,
		transition,
		lost,
	)
}

// assertNoLoss 断言日志里没有任何 LOST 迁移或 OnLost。
func (f *termFixture) assertNoLoss() {
	f.t.Helper()
	requireEvents(f.t, f.log,
		"T[STARTING>HELD ACQUIRED] term=1",
		"acquired term=1 claim="+formatClaim(f.session.Claim()),
	)
}

// TestTermControlFirstSignalWins 覆盖 Issue #42 的第 3 项：termControl 仲裁 Session.Done、
// Invalidate 与 Handler 退出，无论谁先到，同一任期都只发布一次 PhaseLost 与 OnLost，
// 其余竞争者没有副作用。
func TestTermControlFirstSignalWins(t *testing.T) {
	const (
		causeNone    = "<nil>"
		causeDefault = "lease: claim invalidated"
		causeFenced  = "lease: claim invalidated: fenced by downstream"
	)
	invalidated := fmt.Errorf("%w: fenced by downstream", ErrClaimInvalidated)
	tests := []struct {
		name       string
		arrange    func(f *termFixture)
		wantReason LostReason
		wantCause  string
		wantLost   bool
	}{
		{
			name: "session done observed by the watcher wins",
			arrange: func(f *termFixture) {
				f.session.lost()
				if !f.control.lose(LostReasonSessionDone, nil) {
					f.t.Error("first lose(SessionDone) = false, want true")
				}
				if f.control.lose(LostReasonInvalidated, ErrClaimInvalidated) {
					f.t.Error("lose(Invalidated) after the term is lost = true, want false")
				}
				f.control.finish(invalidated)
			},
			wantReason: LostReasonSessionDone,
			wantCause:  causeNone,
			wantLost:   true,
		},
		{
			name: "invalidate wins over a later session done",
			arrange: func(f *termFixture) {
				if !f.control.lose(LostReasonInvalidated, invalidationCause(nil)) {
					f.t.Error("lose(Invalidated) on the running term = false, want true")
				}
				f.session.lost()
				if f.control.lose(LostReasonSessionDone, nil) {
					f.t.Error("lose(SessionDone) after the term is invalidated = true, want false")
				}
				f.control.finish(nil)
			},
			wantReason: LostReasonInvalidated,
			wantCause:  causeDefault,
			wantLost:   true,
		},
		{
			name: "handler returns ErrClaimInvalidated",
			arrange: func(f *termFixture) {
				f.control.finish(invalidated)
			},
			wantReason: LostReasonInvalidated,
			wantCause:  causeFenced,
			wantLost:   true,
		},
		{
			name: "session done closes while the handler runs",
			arrange: func(f *termFixture) {
				f.session.lost()
				f.control.finish(nil)
			},
			wantReason: LostReasonSessionDone,
			wantCause:  causeNone,
			wantLost:   true,
		},
		{
			name: "handler exit wins and ends the term",
			arrange: func(f *termFixture) {
				f.control.finish(nil)
				// 任期终结后，迟到的 Done / Invalidate / ErrClaimInvalidated 都不再有副作用。
				f.session.lost()
				if f.control.lose(LostReasonSessionDone, nil) || f.control.lose(LostReasonInvalidated, ErrClaimInvalidated) {
					f.t.Error("lose after the handler exited = true, want false")
				}
				f.control.finish(invalidated)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newTermFixture(t, newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1}))

			tt.arrange(f)

			f.assertOutcome(tt.wantLost, tt.wantReason)
			if tt.wantLost {
				f.assertSingleLoss(tt.wantReason, tt.wantCause)
			} else {
				f.assertNoLoss()
			}
		})
	}
}

func TestRunHandlerSettlesTermBeforeReturning(t *testing.T) {
	claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
	const claimText = "chainscanner-eth/node-1#1"
	// run 装配一个已进入 HELD 的任期并执行一次 runHandler，交回事件日志、任期控制器与 Handler 的返回值。
	run := func(t *testing.T, session Session, handler Handler) (*eventLog, *termControl, error) {
		t.Helper()
		server, log := newObservedServer(t, newFakeCoordinator(), handler)
		control := newTermControl(server, session.Claim(), session)
		server.enterHeld(session.Claim(), control)
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		return log, control, server.runHandler(ctx, control)
	}

	t.Run("loss observed as the handler returns nil", func(t *testing.T) {
		session := newFakeSession(claim)
		log, control, err := run(t, session, func(context.Context) error {
			// 租约在运行期间丢失，Handler 不经过 ctx 取消而是直接返回 nil。
			session.lost()
			return nil
		})
		if err != nil {
			t.Fatalf("runHandler error = %v, want nil", err)
		}

		lost, reason, invalidateErr := control.outcome()
		if !lost || reason != LostReasonSessionDone || invalidateErr != nil {
			t.Fatalf("outcome = (lost %t, reason %s, invalidateErr %v), want lost with SESSION_DONE", lost, reason, invalidateErr)
		}
		// runHandler 返回的任期已经终结：迟到的信号不会再发布 PhaseLost。
		if control.lose(LostReasonInvalidated, ErrClaimInvalidated) {
			t.Fatal("late lose after runHandler returned = true, want false")
		}
		requireEvents(t, log,
			"T[STARTING>HELD ACQUIRED] term=1",
			"acquired term=1 claim="+claimText,
			"T[HELD>LOST SESSION_DONE] term=1",
			"lost term=1 claim="+claimText+" reason=SESSION_DONE err=<nil>",
		)
	})

	t.Run("handler error wrapping ErrClaimInvalidated notifies the session", func(t *testing.T) {
		stopErr := errors.New("heartbeat stop failed")
		session := &invalidatableSession{
			fakeSession:   newFakeSession(claim),
			invalidateErr: stopErr,
			note:          func(string) {},
		}
		fenced := fmt.Errorf("%w: fenced", ErrClaimInvalidated)
		log, control, err := run(t, session, func(context.Context) error { return fenced })
		if !errors.Is(err, ErrClaimInvalidated) {
			t.Fatalf("runHandler error = %v, want the Handler error", err)
		}

		lost, reason, invalidateErr := control.outcome()
		if !lost || reason != LostReasonInvalidated {
			t.Fatalf("outcome = (lost %t, reason %s), want lost with INVALIDATED", lost, reason)
		}
		if !errors.Is(invalidateErr, ErrReleaseFailed) || !errors.Is(invalidateErr, stopErr) {
			t.Fatalf("invalidateErr = %v, want it to wrap ErrReleaseFailed and the session error", invalidateErr)
		}
		if causes := session.invalidateCauses(); len(causes) != 1 || !errors.Is(causes[0], ErrClaimInvalidated) {
			t.Fatalf("session Invalidate causes = %v, want exactly one wrapping ErrClaimInvalidated", causes)
		}
		const cause = "lease: claim invalidated: fenced"
		requireEvents(t, log,
			"T[STARTING>HELD ACQUIRED] term=1",
			"acquired term=1 claim="+claimText,
			"T[HELD>LOST INVALIDATED] term=1 err="+cause,
			"lost term=1 claim="+claimText+" reason=INVALIDATED err="+cause,
		)
	})

	t.Run("plain session reports no invalidate error", func(t *testing.T) {
		session := newFakeSession(claim)
		_, control, _ := run(t, session, func(context.Context) error {
			return fmt.Errorf("%w: fenced", ErrClaimInvalidated)
		})

		lost, reason, invalidateErr := control.outcome()
		if !lost || reason != LostReasonInvalidated || invalidateErr != nil {
			t.Fatalf("outcome = (lost %t, reason %s, invalidateErr %v), want lost with INVALIDATED and nil error",
				lost, reason, invalidateErr)
		}
	})
}

// TestValidityRecheckAfterOnAcquiredSkipsHandler 覆盖 review m1：OnAcquired 回调执行期间租约才失效、
// 或 Start 的 context 才被取消的任期，Handler 不得在已经失效 / 取消的 context 上启动。
func TestValidityRecheckAfterOnAcquiredSkipsHandler(t *testing.T) {
	t.Run("lease lost during OnAcquired is treated as a lost term", func(t *testing.T) {
		session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
		session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
		var (
			server *Server
			log    *eventLog
		)
		server, log = newObservedServer(t, newFakeCoordinator(session1, session2), func(ctx context.Context) error {
			log.add("handler started term=%d", server.Snapshot().Term)
			<-ctx.Done()
			return ctx.Err()
		}, WithObserver(Observer{OnAcquired: func(term uint64, _ Claim) {
			if term == 1 {
				session1.lost() // 回调执行期间租约失效
			}
		}}))

		startErr := startAsync(t, server)
		waitForEvent(t, log, "handler started term=2")
		stopServer(t, server)
		_ = awaitStart(t, startErr)

		// 任期 1 没有运行 Handler：与 watcher 观测到 Done 关闭同路，LOST -> RELEASING -> ACQUIRING。
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim=chainscanner-eth/node-1#1",
			"T[HELD>LOST SESSION_DONE] term=1",
			"lost term=1 claim=chainscanner-eth/node-1#1 reason=SESSION_DONE err=<nil>",
			"T[LOST>RELEASING SESSION_DONE] term=1",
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
	})

	t.Run("Start canceled during OnAcquired skips the Handler", func(t *testing.T) {
		claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 1}
		session := newFakeSession(claim)
		ctx, cancel := context.WithCancel(t.Context())
		var handlerRuns atomic.Int32
		server, log := newObservedServer(t, newFakeCoordinator(session), func(context.Context) error {
			handlerRuns.Add(1)
			return nil
		}, WithObserver(Observer{OnAcquired: func(uint64, Claim) { cancel() }}))

		startErr := make(chan error, 1)
		go func() { startErr <- server.Start(ctx) }()
		if err := awaitStart(t, startErr); !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
		if got := handlerRuns.Load(); got != 0 {
			t.Fatalf("handler runs = %d, want 0 (the term was already canceled when OnAcquired returned)", got)
		}
		if !session.isReleased() {
			t.Fatal("the session of the canceled term was not released")
		}
		// 任期未失租：按停机收尾，HELD -> RELEASING -> STOPPED，不发布 LOST。
		requireEvents(t, log,
			"T[STARTING>ACQUIRING START] term=0",
			"T[ACQUIRING>HELD ACQUIRED] term=1",
			"acquired term=1 claim="+formatClaim(claim),
			"T[HELD>RELEASING STOP] term=1",
			"released term=1 claim="+formatClaim(claim)+" err=<nil>",
			"T[RELEASING>STOPPED STOP] term=1 err=context canceled",
			"stopped term=1",
		)
		if got := server.Snapshot(); got.Phase != PhaseStopped || got.Term != 1 {
			t.Fatalf("final snapshot = %+v, want STOPPED with term 1", got)
		}
	})
}

// newTermFixture 构造一个已进入 HELD、Handler ctx 可取消的任期。
func newTermFixture(t *testing.T, session *fakeSession) *termFixture {
	t.Helper()
	server, log := newObservedServer(t, newFakeCoordinator(), func(context.Context) error { return nil })
	control := newTermControl(server, session.Claim(), session)
	server.enterHeld(session.Claim(), control)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	control.setCancel(cancel)
	return &termFixture{
		t:       t,
		log:     log,
		session: session,
		control: control,
		ctx:     ctx,
	}
}
