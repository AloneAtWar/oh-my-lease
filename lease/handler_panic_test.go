package lease

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestHandlerPanicFailsTheServerAndReleasesSession 覆盖 review M3：Handler panic 被恢复后按致命的
// Handler 错误处理——先发布 FAILED（HANDLER_ERROR，OnFailed 携带 Claim），再正常 Release，最后把
// 包装 ErrHandlerPanic 的错误交给 Start 与 Stop；不再被标成 COMPLETED、把 Session 留到 TTL 过期。
func TestHandlerPanicFailsTheServerAndReleasesSession(t *testing.T) {
	errBoom := errors.New("boom")
	tests := []struct {
		name       string
		panicValue any
		wrapped    error // 期望保留在包装链里的 panic 值；非 error 的 panic 值为 nil
	}{
		{name: "error value stays in the chain", panicValue: fmt.Errorf("wrapped: %w", errBoom), wrapped: errBoom},
		{name: "non-error value", panicValue: "boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			claim := Claim{Resource: testResource, Owner: testOwner, Epoch: 3}
			session := newFakeSession(claim)
			releaseStarted := make(chan struct{})
			allowRelease := make(chan struct{})
			session.releaseFn = func(context.Context) error {
				close(releaseStarted)
				<-allowRelease
				return nil
			}
			server, log := newObservedServer(t, newFakeCoordinator(session), func(context.Context) error {
				panic(tt.panicValue)
			})

			startDone := startAsync(t, server)
			waitFor(t, releaseStarted, "Release did not start: the panicking term kept its Session")
			// FAILED 在 Release 开始之前就已发布，携带当前 Claim，与普通 Handler 致命错误一致。
			transitions := log.snapshotTransitions()
			if len(transitions) != 3 || transitions[2].Next.Phase != PhaseFailed {
				t.Fatalf("transitions before Release = %+v, want the third one to enter FAILED", transitions)
			}
			errText := formatErr(transitions[2].Err)
			requireEvents(t, log,
				"T[STARTING>ACQUIRING START] term=0",
				"T[ACQUIRING>HELD ACQUIRED] term=1",
				"acquired term=1 claim=chainscanner-eth/node-1#3",
				"T[HELD>FAILED HANDLER_ERROR] term=1 err="+errText,
				"failed term=1 claim=chainscanner-eth/node-1#3 err="+errText,
			)
			if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != claim {
				t.Fatalf("snapshot during Release = %+v, want FAILED with the claim", got)
			}

			close(allowRelease)
			err := awaitStart(t, startDone)
			if !errors.Is(err, ErrHandlerPanic) {
				t.Fatalf("Start error = %v, want it to wrap ErrHandlerPanic", err)
			}
			if tt.wrapped != nil && !errors.Is(err, tt.wrapped) {
				t.Fatalf("Start error = %v, want it to keep the panic value %v in its chain", err, tt.wrapped)
			}
			if !strings.Contains(err.Error(), "handler_panic_test.go") {
				t.Fatalf("Start error carries no stack of the panicking Handler:\n%v", err)
			}
			// Release 完成后只静默清零 Claim：没有第二次 FAILED，也没有补发 STOPPED。
			requireEvents(t, log,
				"T[STARTING>ACQUIRING START] term=0",
				"T[ACQUIRING>HELD ACQUIRED] term=1",
				"acquired term=1 claim=chainscanner-eth/node-1#3",
				"T[HELD>FAILED HANDLER_ERROR] term=1 err="+formatErr(err),
				"failed term=1 claim=chainscanner-eth/node-1#3 err="+formatErr(err),
				"released term=1 claim=chainscanner-eth/node-1#3 err=<nil>",
			)
			if got := server.Snapshot(); got.Phase != PhaseFailed || got.Claim != (Claim{}) || !errors.Is(got.LastError, ErrHandlerPanic) {
				t.Fatalf("final snapshot = %+v, want FAILED with no claim and the panic error", got)
			}
			// Stop 报告与 Start 相同的结果。
			if stopErr := server.Stop(t.Context()); !errors.Is(stopErr, ErrHandlerPanic) {
				t.Fatalf("Stop error = %v, want the same panic error Start returned", stopErr)
			}
		})
	}
}

// TestHandlerPanicOnLostTermReacquiresWithoutFailing 覆盖“失租判定先于失败判定”对 panic 同样成立：
// 任期已经失租时 Handler panic，由失租解释，不发布 FAILED，照常释放并重抢。
func TestHandlerPanicOnLostTermReacquiresWithoutFailing(t *testing.T) {
	session1 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	session2 := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 2})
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
		session1.lost() // 租约先丢
		panic("boom")   // Handler 随后 panic
	})

	startDone := startAsync(t, server)
	waitForEvent(t, log, "handler started term=2")
	stopServer(t, server)
	if err := awaitStart(t, startDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start error = %v, want context.Canceled", err)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"handler started term=1",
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
}

// TestHandlerPanicDuringStopFailsTheServer 覆盖停机时 Handler panic：与停机时 Handler 返回非取消
// 错误一样，Server 落入 FAILED，Start 与 Stop 返回同一个包装 ErrHandlerPanic 的错误。
func TestHandlerPanicDuringStopFailsTheServer(t *testing.T) {
	session := newFakeSession(Claim{Resource: testResource, Owner: testOwner, Epoch: 1})
	server, log := newObservedServer(t, newFakeCoordinator(session), func(ctx context.Context) error {
		<-ctx.Done()
		panic("boom at shutdown")
	})

	startDone := startAsync(t, server)
	waitForEvent(t, log, "acquired term=1")
	stopCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stopErr := server.Stop(stopCtx)
	startErr := awaitStart(t, startDone)

	if !errors.Is(startErr, ErrHandlerPanic) || stopErr != startErr {
		t.Fatalf("Start error = %v, Stop error = %v, want the same value wrapping ErrHandlerPanic", startErr, stopErr)
	}
	requireEvents(t, log,
		"T[STARTING>ACQUIRING START] term=0",
		"T[ACQUIRING>HELD ACQUIRED] term=1",
		"acquired term=1 claim=chainscanner-eth/node-1#1",
		"T[HELD>FAILED HANDLER_ERROR] term=1 err="+formatErr(startErr),
		"failed term=1 claim=chainscanner-eth/node-1#1 err="+formatErr(startErr),
		"released term=1 claim=chainscanner-eth/node-1#1 err=<nil>",
	)
	if got := server.Snapshot(); got.Phase != PhaseFailed {
		t.Fatalf("final snapshot = %+v, want FAILED", got)
	}
}
