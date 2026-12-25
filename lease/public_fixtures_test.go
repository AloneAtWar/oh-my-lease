package lease_test

import (
	"context"

	"github.com/AloneAtWar/oh-my-lease/lease"
)

type scannerSession struct {
	claim lease.Claim
	done  chan struct{}
}

func (s *scannerSession) Claim() lease.Claim          { return s.claim }
func (s *scannerSession) Done() <-chan struct{}       { return s.done }
func (*scannerSession) Release(context.Context) error { return nil }

type scannerCoordinator struct{ sessions chan lease.Session }

func (c *scannerCoordinator) Acquire(ctx context.Context, _ string) (lease.Session, error) {
	select {
	case session := <-c.sessions:
		return session, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newScannerSession(epoch uint64) *scannerSession {
	return &scannerSession{claim: lease.Claim{Resource: "scanner", Epoch: epoch}, done: make(chan struct{})}
}

func newScannerCoordinator(sessions ...lease.Session) *scannerCoordinator {
	coordinator := &scannerCoordinator{sessions: make(chan lease.Session, len(sessions))}
	for _, session := range sessions {
		coordinator.sessions <- session
	}
	return coordinator
}
