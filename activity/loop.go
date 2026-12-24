// Package activity schedules serialized passes over durable work. A wake is
// a hint to read the host store, never the evidence or authority to act.
package activity

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater/activity/internal/fariactivity"
)

// Cause distinguishes prompt handling from periodic reconciliation.
type Cause uint8

const (
	Changed Cause = iota
	Reconcile
)

// Clock provides one-shot timers with the semantics of time.After.
type Clock interface {
	After(time.Duration) <-chan time.Time
}

// Loop allows a single active consumer. Create it with New or NewWithClock.
// Do not copy it.
type Loop struct {
	pending chan struct{}
	running atomic.Bool
	clock   Clock
}

// New creates a loop with a standard time.Ticker.
func New() *Loop { return NewWithClock(nil) }

// NewWithClock schedules reconciliation using clock. A nil clock selects the
// standard ticker. Signals do not postpone a scheduled reconciliation.
func NewWithClock(clock Clock) *Loop {
	return &Loop{pending: make(chan struct{}, 1), clock: clock}
}

// Signal is safe for concurrent producers and never waits for inference.
// Persist work first. One follow-up pass covers all signals during a pass.
func (l *Loop) Signal() {
	select {
	case l.pending <- struct{}{}:
	default:
	}
}

// Run requests a startup pass. handle runs synchronously and owns its own
// timeout and error policy. It must honor ctx and read all pending work or
// signal again for the next batch. The periodic pass recovers missed signals.
func (l *Loop) Run(ctx context.Context, every time.Duration, handle func(context.Context, Cause)) error {
	if ok, err := fariactivity.TryValidateLoopConfig(l != nil && l.pending != nil, int64(every), handle != nil); err != nil || !ok {
		return errors.New("activity: invalid loop configuration")
	}
	if !l.running.CompareAndSwap(false, true) {
		return errors.New("activity: already running")
	}
	defer l.running.Store(false)
	var tick <-chan time.Time
	if l.clock == nil {
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		tick = ticker.C
	} else {
		tick = l.clock.After(every)
	}
	l.Signal()
	for {
		var cause Cause
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.pending:
			cause = Changed
		case <-tick:
			cause = Reconcile
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if rearm, err := fariactivity.TryShouldRearmCustomClock(uint8(cause), l.clock != nil); err == nil && rearm {
			// Arm before the pass so a slow handler can leave one tick pending.
			tick = l.clock.After(every)
		}
		handle(ctx, cause)
	}
}
