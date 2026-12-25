package ephemeral

import (
	"context"
	"testing"
	"time"
)

func TestTimeoutOptions(t *testing.T) {
	newRunner := func(opts ...Option) *Runner[*fakeWorker] {
		t.Helper()
		runner, err := New(func(context.Context) (*fakeWorker, error) {
			return &fakeWorker{log: &eventLog{}}, nil
		}, opts...)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return runner
	}
	tests := []struct {
		name             string
		opts             []Option
		wantStopTimeout  time.Duration
		wantCloseTimeout time.Duration
	}{
		{
			name:             "defaults",
			wantStopTimeout:  defaultStopTimeout,
			wantCloseTimeout: defaultCloseTimeout,
		},
		{
			name: "custom",
			opts: []Option{
				WithStopTimeout(3 * time.Second),
				WithCloseTimeout(4 * time.Second),
			},
			wantStopTimeout:  3 * time.Second,
			wantCloseTimeout: 4 * time.Second,
		},
		{
			name: "non-positive values keep the defaults",
			opts: []Option{
				WithStopTimeout(0),
				WithCloseTimeout(-time.Second),
			},
			wantStopTimeout:  defaultStopTimeout,
			wantCloseTimeout: defaultCloseTimeout,
		},
		{
			name:             "nil option is ignored",
			opts:             []Option{nil},
			wantStopTimeout:  defaultStopTimeout,
			wantCloseTimeout: defaultCloseTimeout,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner := newRunner(tt.opts...)
			if runner.stopTimeout != tt.wantStopTimeout || runner.closeTimeout != tt.wantCloseTimeout {
				t.Fatalf("timeouts = (stop %s, close %s), want (stop %s, close %s)",
					runner.stopTimeout, runner.closeTimeout, tt.wantStopTimeout, tt.wantCloseTimeout)
			}
		})
	}
}
