// Package mater runs one serialized, restartable-by-replacement decision loop.
// The host owns identity, all durable state and every external effect.
package mater

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater/activity"
)

// Kind is fixed by the embedding application, never chosen by a reducer.
type Kind uint8

const (
	Projection Kind = iota + 1 // Only the latest approved view matters.
	Obligation                 // The host retains each accepted input until resolved.
)

// String returns the canonical lowercase name of k.
func (k Kind) String() string {
	switch k {
	case Projection:
		return "projection"
	case Obligation:
		return "obligation"
	default:
		return fmt.Sprintf("Kind(%d)", k)
	}
}

// Scope is a stable namespace, not the identity of a process or a model.
type Scope struct {
	Tenant, Application, Subject string
	Kind                         Kind
}

// Validate checks that s names a complete tenant, application, subject, and Kind.
func (s Scope) Validate() error {
	if s.Tenant == "" || s.Application == "" || s.Subject == "" || (s.Kind != Projection && s.Kind != Obligation) {
		return errors.New("mater: invalid scope")
	}
	return nil
}

// Owner is a host-issued write fence. It is not a task lease.
type Owner struct {
	Scope Scope
	Epoch uint64
}

// Guard binds a proposal to exactly the read that produced it. Version binds
// all relevant evidence and policy pins. Trigger and Step name the logical work.
type Guard struct {
	Owner            Owner
	Revision         uint64
	Trigger, Version string
	Step             uint64
}

// Limits applies to one Ada. MaxBytes bounds the encoded batch, not its heap
// representation. The host must bound reads before allocation. PassTimeout also
// bounds cooperative recovery and release, each under a separate deadline.
type Limits struct {
	MaxItems, MaxBytes            int
	PassTimeout, Reconcile, Yield time.Duration
	StaleRetries                  int
}

// Validate checks that all batch, timing, and retry limits are positive (with
// StaleRetries >= 0).
func (l Limits) Validate() error {
	if l.MaxItems <= 0 || l.MaxBytes <= 0 || l.PassTimeout <= 0 || l.Reconcile <= 0 || l.Yield <= 0 || l.StaleRetries < 0 {
		return errors.New("mater: invalid limits")
	}
	return nil
}

// Snapshot is immutable for the duration of a pass. Include recorded time in
// Input if time affects the decision. Report actual size or a conservative bound.
type Snapshot[I any] struct {
	Guard        Guard
	Items, Bytes int
	Input        I
}

type Status uint8

const (
	Applied Status = iota + 1
	AlreadyApplied
	Stale
)

type Result struct {
	Status Status
	More   bool // Committed backlog needs another pass without waiting for a tick.
}

// LifecycleState tracks the monotone lifecycle phase of a single Ada invocation.
type LifecycleState uint8

const (
	StateIdle LifecycleState = iota
	StateRecovering
	StateReady
	StateDraining
	StateStopped
)

// String returns the canonical lowercase name of s.
func (s LifecycleState) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateRecovering:
		return "recovering"
	case StateReady:
		return "ready"
	case StateDraining:
		return "draining"
	case StateStopped:
		return "stopped"
	default:
		return fmt.Sprintf("LifecycleState(%d)", s)
	}
}

// Clock supplies time observations and one-shot timers for reconciliation and
// retry delays. Context deadlines, including PassTimeout, are independent.
type Clock interface {
	Now() time.Time
	After(time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// Options configures optional Clock and transition observers for NewWithOptions.
type Options struct {
	Clock        Clock
	OnTransition func(LifecycleState)
}

// Reducer decides an output proposal purely from an immutable input snapshot.
type Reducer[I, O any] interface {
	Decide(I) (O, error)
}

// ReducerFunc adapts a pure function to Reducer[I, O].
type ReducerFunc[I, O any] func(I) (O, error)

// Decide invokes f(in).
func (f ReducerFunc[I, O]) Decide(in I) (O, error) { return f(in) }

// Host provides the only I/O boundary. Recover verifies the checkpoint, resolves
// uncertain commits and obtains a nonzero epoch or leaves no ownership behind.
// Next must not consume work. Commit atomically checks the guard and publishes
// the view or stores the decision, cursor and named outbox slots. An ambiguous
// commit is an error, NOT Stale. Release checkpoints before surrendering custody.
type Host[I, O any] interface {
	Recover(context.Context, Scope) (uint64, error)
	Next(context.Context, Owner, Limits) (Snapshot[I], bool, error)
	Commit(context.Context, Guard, O) (Result, error)
	Release(context.Context, Owner) error
}

// Ada is a single invocation. Signal is concurrent, payload-free and lossy.
// Drain stops admission, waits for any admitted pass and joins Release. A wait
// timeout does not revoke the owner. Never call Drain inside a host callback.
type Ada interface {
	Run(context.Context) error
	Signal()
	Drain(context.Context) error
	State() LifecycleState
}

type runner[I, O any] struct {
	scope        Scope
	host         Host[I, O]
	decide       func(I) (O, error)
	limits       Limits
	loop         *activity.Loop
	clock        Clock
	onTransition func(LifecycleState)

	stateMu sync.Mutex // serializes state changes and OnTransition callbacks
	state   atomic.Uint32

	mu   sync.Mutex
	stop context.CancelFunc // set exactly once, on Run
	done chan struct{}
	err  error // published by closing done
}

// New binds a pure, bounded reducer to a host. The reducer cannot substitute
// its own guard. A request for model output belongs in O, not in a callback.
func New[I, O any](s Scope, h Host[I, O], decide func(I) (O, error), l Limits) (Ada, error) {
	return NewWithOptions(s, h, decide, l, Options{})
}

// NewWithOptions binds a pure, bounded reducer to a host with optional lifecycle
// Clock and state-transition hooks.
func NewWithOptions[I, O any](s Scope, h Host[I, O], decide func(I) (O, error), l Limits, opts Options) (Ada, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if h == nil || decide == nil {
		return nil, errors.New("mater: missing host, reducer or explicit limits")
	}
	if err := l.Validate(); err != nil {
		return nil, errors.New("mater: missing host, reducer or explicit limits")
	}
	clk := opts.Clock
	if clk == nil {
		clk = realClock{}
	}
	return &runner[I, O]{
		scope:        s,
		host:         h,
		decide:       decide,
		limits:       l,
		loop:         activity.NewWithClock(opts.Clock),
		clock:        clk,
		onTransition: opts.OnTransition,
		done:         make(chan struct{}),
	}, nil
}

// NewWithReducer binds a Reducer[I, O] implementation to a host with Options.
func NewWithReducer[I, O any](s Scope, h Host[I, O], r Reducer[I, O], l Limits, opts Options) (Ada, error) {
	if r == nil {
		return nil, errors.New("mater: missing host, reducer or explicit limits")
	}
	return NewWithOptions(s, h, r.Decide, l, opts)
}

func (a *runner[I, O]) State() LifecycleState {
	return LifecycleState(a.state.Load())
}

func (a *runner[I, O]) setState(next LifecycleState, allowedFrom ...LifecycleState) bool {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	cur := LifecycleState(a.state.Load())
	if cur == next || cur == StateStopped {
		return false
	}
	if len(allowedFrom) > 0 && !slices.Contains(allowedFrom, cur) {
		return false
	}
	a.state.Store(uint32(next))
	if a.onTransition != nil {
		a.onTransition(next)
	}
	return true
}

func (a *runner[I, O]) Signal() { a.loop.Signal() }

func (a *runner[I, O]) Drain(ctx context.Context) error {
	a.mu.Lock()
	stop := a.stop
	a.mu.Unlock()
	if stop == nil {
		return errors.New("mater: Run has not started")
	}
	stop()
	a.setState(StateDraining, StateIdle, StateRecovering, StateReady)
	select {
	case <-a.done:
		return a.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *runner[I, O]) Run(ctx context.Context) error {
	a.mu.Lock()
	if a.stop != nil {
		a.mu.Unlock()
		return errors.New("mater: create a new Ada for each invocation")
	}
	wake, stop := context.WithCancel(ctx)
	a.stop = stop
	a.mu.Unlock()
	defer close(a.done)
	defer stop()
	a.err = a.serve(ctx, wake, stop)
	return a.err
}

func (a *runner[I, O]) serve(ctx, wake context.Context, stop context.CancelFunc) (err error) {
	defer a.setState(StateStopped)
	if err := ctx.Err(); err != nil {
		return err
	}
	if wake.Err() != nil {
		return nil
	}
	if !a.setState(StateRecovering, StateIdle) {
		return ctx.Err()
	}
	l := a.limits
	recoverCtx, cancel := context.WithTimeout(ctx, l.PassTimeout)
	epoch, err := a.host.Recover(recoverCtx, a.scope)
	recoveryDeadline := recoverCtx.Err()
	cancel()
	if err != nil {
		return fmt.Errorf("mater: recover: %w", err)
	}
	if epoch == 0 {
		return errors.New("mater: invalid owner epoch")
	}
	owner := Owner{a.scope, epoch}
	defer func() {
		a.setState(StateDraining, StateIdle, StateRecovering, StateReady)
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.PassTimeout)
		defer cancel()
		if e := a.host.Release(cleanup, owner); e != nil {
			err = errors.Join(err, fmt.Errorf("mater: release: %w", e))
		}
	}()

	if recoveryDeadline != nil {
		return fmt.Errorf("mater: late recovery: %w", recoveryDeadline)
	}

	if wake.Err() != nil {
		a.setState(StateDraining, StateRecovering)
		return ctx.Err()
	}
	if !a.setState(StateReady, StateRecovering) {
		return ctx.Err()
	}

	var passErr error
	stales := 0
	loopErr := a.loop.Run(wake, l.Reconcile, func(_ context.Context, _ activity.Cause) {
		// Admission is the final wake check. Drain cancels wake, not a pass
		// already admitted. Parent cancellation still reaches all host I/O.
		if wake.Err() != nil {
			return
		}
		result, e := a.pass(ctx, owner)
		if e != nil {
			passErr = e
			stop()
			return
		}
		pause := l.Yield
		if result.Status == Stale {
			stales++
			if stales > l.StaleRetries {
				pause = max(l.Yield, l.Reconcile)
				stales = 0
			}
		} else {
			stales = 0
			if !result.More {
				return
			}
		}
		// A single queued hint covers both this retry and concurrent signals.
		select {
		case <-wake.Done():
		case <-a.clock.After(pause):
			a.Signal()
		}
	})
	if passErr != nil {
		return passErr
	}
	if errors.Is(loopErr, context.Canceled) {
		return ctx.Err() // nil on clean Drain
	}
	return loopErr
}

func (a *runner[I, O]) pass(parent context.Context, owner Owner) (Result, error) {
	l := a.limits
	ctx, cancel := context.WithTimeout(parent, l.PassTimeout)
	defer cancel()
	s, ready, err := a.host.Next(ctx, owner, l)
	if err != nil {
		return Result{}, fmt.Errorf("mater: next: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if !ready {
		return Result{}, nil
	}
	if s.Guard.Owner != owner || s.Guard.Trigger == "" || s.Guard.Version == "" || s.Items < 1 || s.Items > l.MaxItems || s.Bytes < 0 || s.Bytes > l.MaxBytes {
		return Result{}, errors.New("mater: invalid snapshot guard or batch size")
	}
	proposal, err := a.decide(s.Input)
	if err != nil {
		return Result{}, fmt.Errorf("mater: decide: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	r, err := a.host.Commit(ctx, s.Guard, proposal)
	if err != nil {
		return Result{}, fmt.Errorf("mater: commit: %w", err)
	}
	switch r.Status {
	case Applied, AlreadyApplied, Stale:
		return r, nil
	default:
		return Result{}, errors.New("mater: unknown commit outcome")
	}
}
