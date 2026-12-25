package lease

import (
	"context"
	"testing"
	"time"
)

// TestExponentialBackoffHonorsCancel verifies the backoff aborts its wait when
// ctx is canceled, returning false.
func TestExponentialBackoffHonorsCancel(t *testing.T) {
	b := &ExponentialBackoff{Base: time.Second, Max: time.Second, Factor: 2}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if b.Wait(ctx, 0) {
		t.Fatalf("Wait returned true after cancel, want false")
	}
}

// TestExponentialBackoffDelayCapsAtMax verifies the computed delay never exceeds
// Max and grows with attempts up to the cap.
func TestExponentialBackoffDelayCapsAtMax(t *testing.T) {
	const capDelay = 50 * time.Millisecond
	b := &ExponentialBackoff{Base: 5 * time.Millisecond, Max: capDelay, Factor: 2}
	// attempt 0 → 5ms, 1 → 10ms, 2 → 20ms, 3 → 40ms, 4 → 50ms (capped), 10 → 50ms
	growth := true
	prev := time.Duration(0)
	for _, attempt := range []int{0, 1, 2, 3} {
		d := b.delay(attempt)
		if d > capDelay {
			t.Fatalf("attempt %d delay = %v, exceeds cap %v", attempt, d, capDelay)
		}
		if d <= prev {
			growth = false
		}
		prev = d
	}
	if !growth {
		t.Fatalf("delay did not grow across attempts")
	}
	if b.delay(10) > capDelay {
		t.Fatalf("attempt 10 delay = %v, exceeds cap %v", b.delay(10), capDelay)
	}
	if b.delay(10) != capDelay {
		t.Fatalf("attempt 10 delay = %v, want capped at %v", b.delay(10), capDelay)
	}
}

// TestExponentialBackoffWaits verifies a real (small) delay elapses and Wait
// returns true when ctx stays alive.
func TestExponentialBackoffWaits(t *testing.T) {
	b := &ExponentialBackoff{Base: 5 * time.Millisecond, Max: 5 * time.Millisecond, Factor: 2}
	start := time.Now()
	if !b.Wait(context.Background(), 0) {
		t.Fatalf("Wait returned false, want true")
	}
	if elapsed := time.Since(start); elapsed < 4*time.Millisecond {
		t.Fatalf("Wait elapsed = %v, want at least ~5ms", elapsed)
	}
}

// TestNoBackoff verifies NoBackoff returns immediately and honors ctx.
func TestNoBackoff(t *testing.T) {
	b := NoBackoff()
	if !b.Wait(context.Background(), 0) {
		t.Fatalf("NoBackoff Wait returned false with live ctx")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if b.Wait(ctx, 0) {
		t.Fatalf("NoBackoff Wait returned true after cancel")
	}
}

// TestExponentialBackoffDefaults verifies NewExponentialBackoff produces a usable
// backoff with sane defaults.
func TestExponentialBackoffDefaults(t *testing.T) {
	b := NewExponentialBackoff()
	if b.Base <= 0 || b.Max <= 0 || b.Factor <= 1 {
		t.Fatalf("defaults = %+v, want positive base/max and factor > 1", b)
	}
	// A canceled ctx must abort the wait regardless of defaults.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if b.Wait(ctx, 5) {
		t.Fatalf("default Wait returned true after cancel")
	}
}

// TestExponentialBackoffUnboundedDoesNotOverflow 验证 Max == 0（无上限）在大 attempt 下饱和到 MaxInt64，
// 不会溢出为负数而退化为 0 延迟热自旋。
func TestExponentialBackoffUnboundedDoesNotOverflow(t *testing.T) {
	b := &ExponentialBackoff{Base: time.Second, Max: 0, Factor: 2}
	for _, attempt := range []int{35, 40, 64, 100} {
		if d := b.delay(attempt); d <= 0 {
			t.Fatalf("attempt %d delay = %v, want positive saturated duration", attempt, d)
		}
	}
}
