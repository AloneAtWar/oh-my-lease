package leasekeepalive

import (
	"errors"
	"fmt"
	"reflect"
	"time"

	basekeepalive "github.com/AloneAtWar/oh-my-lease/keepalive"
	"github.com/AloneAtWar/oh-my-lease/lease"
)

// ErrInvalidConfig identifies a missing state source or workload checker.
var ErrInvalidConfig = errors.New("lease keepalive: invalid configuration")

// Role describes whether this instance currently owns the leased workload.
type Role string

const (
	// RoleStandby means the instance does not currently own the lease.
	RoleStandby Role = "standby"
	// RoleActive means the instance currently owns the lease. The workload may
	// still be initializing or unhealthy; consult Workload and Active.
	RoleActive Role = "active"
)

// LeaseDetail is the serialization-friendly lease portion of a Report.
type LeaseDetail struct {
	Phase     lease.Phase `json:"phase"`
	Resource  string      `json:"resource,omitempty"`
	Owner     string      `json:"owner,omitempty"`
	Epoch     uint64      `json:"epoch,omitempty"`
	Since     time.Time   `json:"since"`
	LastError string      `json:"last_error,omitempty"`
}

// Report is a point-in-time view suitable for keepalive.WithDetail, metrics,
// and administrative status endpoints.
type Report struct {
	Status   basekeepalive.Status `json:"status"`
	Active   basekeepalive.Status `json:"active"`
	Role     Role                 `json:"role"`
	Lease    LeaseDetail          `json:"lease"`
	Workload basekeepalive.Status `json:"workload"`
}

// Checker combines a lease state source with the health of the workload run by
// that lease. Standby phases are healthy for the runtime checker, while the
// active checker serves only when the lease is held and the workload serves.
type Checker struct {
	leaseState lease.Snapshotter
	workload   basekeepalive.Checker
}

var _ basekeepalive.Checker = (*Checker)(nil)

// NewChecker constructs a lease-aware runtime checker. Both dependencies are
// required and are expected to provide non-blocking, in-memory observations.
func NewChecker(leaseState lease.Snapshotter, workload basekeepalive.Checker) (*Checker, error) {
	if isNil(leaseState) {
		return nil, fmt.Errorf("%w: nil lease state source", ErrInvalidConfig)
	}
	if isNil(workload) {
		return nil, fmt.Errorf("%w: nil workload checker", ErrInvalidConfig)
	}
	return &Checker{leaseState: leaseState, workload: workload}, nil
}

// Check reports runtime health. Waiting, losing, and releasing a lease are
// normal standby transitions and remain serving. While held, workload health
// determines runtime health. Failed, stopped, and unknown phases fail closed.
func (c *Checker) Check() basekeepalive.Status {
	snapshot := c.leaseState.Snapshot()
	if snapshot.Phase == lease.PhaseHeld {
		return c.workload.Check()
	}
	return standbyStatus(snapshot.Phase)
}

// CheckActive reports serving only while the lease is held and the workload is
// serving. It is useful for leader/active-worker monitoring and routing.
func (c *Checker) CheckActive() basekeepalive.Status {
	if c.leaseState.Snapshot().Phase != lease.PhaseHeld {
		return basekeepalive.StatusNotServing
	}
	return c.workload.Check()
}

// ActiveChecker returns a Checker view backed by CheckActive.
func (c *Checker) ActiveChecker() basekeepalive.Checker {
	return basekeepalive.CheckerFunc(c.CheckActive)
}

// Report returns a structured observation of runtime, active, lease, and
// workload state. It evaluates the workload checker once for internal
// consistency within the report.
func (c *Checker) Report() Report {
	snapshot := c.leaseState.Snapshot()
	workloadStatus := c.workload.Check()
	status := standbyStatus(snapshot.Phase)
	active := basekeepalive.StatusNotServing
	role := RoleStandby
	if snapshot.Phase == lease.PhaseHeld {
		status = workloadStatus
		active = workloadStatus
		role = RoleActive
	}
	lastError := ""
	if snapshot.LastError != nil {
		lastError = snapshot.LastError.Error()
	}
	return Report{
		Status: status,
		Active: active,
		Role:   role,
		Lease: LeaseDetail{
			Phase: snapshot.Phase, Resource: snapshot.Claim.Resource,
			Owner: snapshot.Claim.Owner, Epoch: snapshot.Claim.Epoch,
			Since: snapshot.Since, LastError: lastError,
		},
		Workload: workloadStatus,
	}
}

// Detail adapts Report to keepalive.WithDetail.
func (c *Checker) Detail() any { return c.Report() }

func standbyStatus(phase lease.Phase) basekeepalive.Status {
	switch phase {
	case lease.PhaseStarting, lease.PhaseAcquiring, lease.PhaseLost, lease.PhaseReleasing:
		return basekeepalive.StatusServing
	case lease.PhaseHeld, lease.PhaseStopped, lease.PhaseFailed:
		return basekeepalive.StatusNotServing
	default:
		return basekeepalive.StatusNotServing
	}
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
