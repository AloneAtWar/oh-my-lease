package leasekeepalive

import (
	"errors"
	"testing"
	"time"

	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

type staticLeaseState struct {
	snapshot lease.Snapshot
}

func (s *staticLeaseState) Snapshot() lease.Snapshot { return s.snapshot }

type staticWorkload struct {
	status basekeepalive.Status
}

func (w *staticWorkload) Check() basekeepalive.Status { return w.status }

func TestCheckerRuntimeAndActivePolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		phase       lease.Phase
		workload    basekeepalive.Status
		wantRuntime basekeepalive.Status
		wantActive  basekeepalive.Status
	}{
		{"starting", lease.PhaseStarting, basekeepalive.StatusNotServing, basekeepalive.StatusServing, basekeepalive.StatusNotServing},
		{"acquiring", lease.PhaseAcquiring, basekeepalive.StatusNotServing, basekeepalive.StatusServing, basekeepalive.StatusNotServing},
		{"held-serving", lease.PhaseHeld, basekeepalive.StatusServing, basekeepalive.StatusServing, basekeepalive.StatusServing},
		{"held-unhealthy", lease.PhaseHeld, basekeepalive.StatusNotServing, basekeepalive.StatusNotServing, basekeepalive.StatusNotServing},
		{"lost", lease.PhaseLost, basekeepalive.StatusNotServing, basekeepalive.StatusServing, basekeepalive.StatusNotServing},
		{"releasing", lease.PhaseReleasing, basekeepalive.StatusNotServing, basekeepalive.StatusServing, basekeepalive.StatusNotServing},
		{"stopped", lease.PhaseStopped, basekeepalive.StatusServing, basekeepalive.StatusNotServing, basekeepalive.StatusNotServing},
		{"failed", lease.PhaseFailed, basekeepalive.StatusServing, basekeepalive.StatusNotServing, basekeepalive.StatusNotServing},
		{"unknown", lease.Phase("UNKNOWN"), basekeepalive.StatusServing, basekeepalive.StatusNotServing, basekeepalive.StatusNotServing},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			checker, err := NewChecker(
				&staticLeaseState{snapshot: lease.Snapshot{Phase: tt.phase}},
				&staticWorkload{status: tt.workload},
			)
			if err != nil {
				t.Fatalf("NewChecker: %v", err)
			}
			if got := checker.Check(); got != tt.wantRuntime {
				t.Fatalf("runtime status = %s, want %s", got, tt.wantRuntime)
			}
			if got := checker.ActiveChecker().Check(); got != tt.wantActive {
				t.Fatalf("active status = %s, want %s", got, tt.wantActive)
			}
		})
	}
}

func TestCheckerReport(t *testing.T) {
	t.Parallel()

	now := time.Now()
	lifecycleErr := errors.New("last acquire failed")
	state := &staticLeaseState{snapshot: lease.Snapshot{
		Phase: lease.PhaseHeld,
		Claim: lease.Claim{Resource: "scanner:1", Owner: "instance-a", Epoch: 19},
		Since: now, LastError: lifecycleErr,
	}}
	checker, err := NewChecker(state, &staticWorkload{status: basekeepalive.StatusServing})
	if err != nil {
		t.Fatalf("NewChecker: %v", err)
	}
	report := checker.Report()
	if report.Status != basekeepalive.StatusServing || report.Active != basekeepalive.StatusServing || report.Role != RoleActive {
		t.Fatalf("report status = %+v", report)
	}
	if report.Lease.Phase != lease.PhaseHeld || report.Lease.Resource != "scanner:1" ||
		report.Lease.Owner != "instance-a" || report.Lease.Epoch != 19 ||
		!report.Lease.Since.Equal(now) || report.Lease.LastError != lifecycleErr.Error() {
		t.Fatalf("lease detail = %+v", report.Lease)
	}
	if detail, ok := checker.Detail().(Report); !ok || detail != report {
		t.Fatalf("Detail = %#v, want report %#v", checker.Detail(), report)
	}
}

func TestNewCheckerRejectsNilDependencies(t *testing.T) {
	t.Parallel()

	workload := &staticWorkload{status: basekeepalive.StatusServing}
	if _, err := NewChecker(nil, workload); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil state error = %v, want ErrInvalidConfig", err)
	}
	state := &staticLeaseState{}
	if _, err := NewChecker(state, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil workload error = %v, want ErrInvalidConfig", err)
	}
	var typedNilState *staticLeaseState
	if _, err := NewChecker(typedNilState, workload); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("typed nil state error = %v, want ErrInvalidConfig", err)
	}
}

func TestNilCheckerFuncFailsClosed(t *testing.T) {
	t.Parallel()

	var checker basekeepalive.CheckerFunc
	if got := checker.Check(); got != basekeepalive.StatusNotServing {
		t.Fatalf("nil CheckerFunc status = %s, want NOT_SERVING", got)
	}
}
