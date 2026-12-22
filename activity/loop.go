// Package activity schedules serialized passes over durable work. A wake is
// a hint to read the host store, never the evidence or authority to act.
package activity

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// Cause distinguishes prompt handling from periodic reconciliation.
type Cause uint8

const (
	Changed Cause = iota
	Reconcile
)

// Loop allows a single active consumer. Create it with New. Do not copy it.
type Loop struct {
	pending chan struct{}
	running atomic.Bool
}

func New() *Loop { return &Loop{pending: make(chan struct{}, 1)} }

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
	if l == nil || l.pending == nil || every <= 0 || handle == nil {
		return errors.New("activity: invalid loop configuration")
	}
	if !l.running.CompareAndSwap(false, true) {
		return errors.New("activity: already running")
	}
	defer l.running.Store(false)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	l.Signal()
	for {
		var cause Cause
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.pending:
			cause = Changed
		case <-ticker.C:
			cause = Reconcile
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		handle(ctx, cause)
	}
}
