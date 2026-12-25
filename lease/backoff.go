package lease

import (
	"context"
	"math"
	"time"
)

// Backoff computes the delay before the next Acquire attempt after a transient
// failure. It must honor ctx cancellation: Wait returns false when ctx is done
// before the delay elapses.
type Backoff interface {
	Wait(ctx context.Context, attempt int) bool
}

// BackoffFunc adapts a function to Backoff.
type BackoffFunc func(ctx context.Context, attempt int) bool

// Wait invokes f.
func (f BackoffFunc) Wait(ctx context.Context, attempt int) bool { return f(ctx, attempt) }

// ExponentialBackoff doubles the delay on each failed attempt, capped by Max,
// starting from Base. It never waits longer than Max. A zero Base uses a sane
// default; a zero Max leaves the delay unbounded above the doubled Base.
type ExponentialBackoff struct {
	Base   time.Duration
	Max    time.Duration
	Factor float64
}

// NewExponentialBackoff constructs an exponential backoff with sensible defaults
// (100ms base, 30s cap, factor 2). Factor <= 1 defaults to 2.
func NewExponentialBackoff() *ExponentialBackoff {
	return &ExponentialBackoff{Base: 100 * time.Millisecond, Max: 30 * time.Second, Factor: 2}
}

// Wait sleeps for the computed delay unless ctx is canceled first. It returns
// false if ctx was canceled during the wait.
func (b *ExponentialBackoff) Wait(ctx context.Context, attempt int) bool {
	delay := b.delay(attempt)
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (b *ExponentialBackoff) delay(attempt int) time.Duration {
	base := b.Base
	if base <= 0 {
		base = 100 * time.Millisecond
	}
	factor := b.Factor
	if factor <= 1 {
		factor = 2
	}
	if attempt < 0 {
		attempt = 0
	}
	delay := base
	for i := 0; i < attempt; i++ {
		next := float64(delay) * factor
		if b.Max > 0 && next >= float64(b.Max) {
			delay = b.Max
			break
		}
		if next >= float64(math.MaxInt64) {
			delay = time.Duration(math.MaxInt64)
			break
		}
		delay = time.Duration(next)
	}
	if b.Max > 0 && delay > b.Max {
		delay = b.Max
	}
	return delay
}

// constantBackoff waits a fixed duration between attempts.
type constantBackoff struct{ d time.Duration }

func (c constantBackoff) Wait(ctx context.Context, _ int) bool {
	if c.d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(c.d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// NoBackoff returns a Backoff that does not wait between attempts (still honors
// ctx cancellation).
func NoBackoff() Backoff { return constantBackoff{d: 0} }
