// Package mater runs one serialized, restartable-by-replacement decision loop.
// The host owns identity, all durable state and every external effect.
package mater

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater/activity"
	"github.com/WillBeebe/mater/internal/farimater"
)

// Kind is fixed by the embedding application, never chosen by a reducer.
type Kind uint8

const (
	Projection Kind = iota + 1 // Only the latest approved view matters.
	Obligation                 // The host retains each accepted input until resolved.
)

func toFariScope(s Scope) farimater.ScopeInput {
	return farimater.ScopeInput{HasTenant: s.Tenant != "", HasApplication: s.Application != "", HasSubject: s.Subject != "", Kind: uint8(s.Kind)}
}

func toFariLimits(l Limits) farimater.LimitsInput {
	return farimater.LimitsInput{
		MaxItems: int64(l.MaxItems), MaxBytes: int64(l.MaxBytes),
		PassTimeoutNs: int64(l.PassTimeout), ReconcileNs: int64(l.Reconcile),
		YieldNs: int64(l.Yield), StaleRetries: int64(l.StaleRetries),
	}
}

// String returns the canonical lowercase name of k.
func (k Kind) String() string {
	if s, err := farimater.TryKindName(uint8(k)); err == nil && s != "unknown" {
		return s
	}
	return fmt.Sprintf("Kind(%d)", k)
}

// Scope is a stable namespace, not the identity of a process or a model.
type Scope struct {
	Tenant, Application, Subject string
	Kind                         Kind
}

// Validate checks that s names a complete tenant, application, subject, and Kind.
func (s Scope) Validate() error {
	if ok, err := farimater.TryValidateScope(toFariScope(s)); err != nil || !ok {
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
	if ok, err := farimater.TryValidateLimits(toFariLimits(l)); err != nil || !ok {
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
	if name, err := farimater.TryLifecycleStateName(uint8(s)); err == nil && name != "unknown" {
		return name
	}
	return fmt.Sprintf("LifecycleState(%d)", s)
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
	if v, err := farimater.TryValidateRunnerInit(toFariScope(s), h != nil, decide != nil, toFariLimits(l)); err != nil {
		return nil, err
	} else if !v.Ok {
		return nil, errors.New(v.Message)
	}
	clk := opts.Clock
	if clk == nil {
		clk = realClock{}
	}
	return &runner[I, O]{
		scope: s, host: h, decide: decide, limits: l,
		loop: activity.NewWithClock(opts.Clock), clock: clk, onTransition: opts.OnTransition,
		done: make(chan struct{}),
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
	allowed := make([]uint8, len(allowedFrom))
	for i, s := range allowedFrom {
		allowed[i] = uint8(s)
	}
	if ok, err := farimater.TryCanTransitionState(uint8(cur), uint8(next), allowed); err != nil || !ok {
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
	epoch, recErr := a.host.Recover(recoverCtx, a.scope)
	recoveryDeadline := recoverCtx.Err()
	cancel()
	recOut, rerr := farimater.TryEvalRecoverOutcome(recErr != nil, epoch, recoveryDeadline != nil, wake.Err() != nil)
	if rerr != nil {
		return rerr
	}
	if !recOut.NeedsRelease {
		if recOut.Action == "recover_err" {
			return fmt.Errorf("mater: recover: %w", recErr)
		}
		return errors.New(recOut.Message)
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
	if recOut.Action == "late_deadline" {
		return fmt.Errorf("mater: late recovery: %w", recoveryDeadline)
	}
	if recOut.DrainState {
		a.setState(StateDraining, StateRecovering)
		return ctx.Err()
	}
	if !a.setState(StateReady, StateRecovering) {
		return ctx.Err()
	}

	var passErr error
	stales := 0
	loopErr := a.loop.Run(wake, l.Reconcile, func(_ context.Context, _ activity.Cause) {
		if wake.Err() != nil {
			return
		}
		result, e := a.pass(ctx, owner)
		if e != nil {
			passErr = e
			stop()
			return
		}
		follow, ferr := farimater.TryEvalPassFollowup(uint8(result.Status), result.More, int64(stales), int64(l.StaleRetries), int64(l.Yield), int64(l.Reconcile))
		if ferr != nil {
			passErr = ferr
			stop()
			return
		}
		stales = int(follow.NextStales)
		if follow.ShouldSleep {
			select {
			case <-wake.Done():
			case <-a.clock.After(time.Duration(follow.SleepNs)):
				a.Signal()
			}
		}
	})
	exitKind, eerr := farimater.TryClassifyLoopExit(passErr != nil, errors.Is(loopErr, context.Canceled))
	if eerr != nil {
		return eerr
	}
	switch exitKind {
	case "pass_err":
		return passErr
	case "ctx_err":
		return ctx.Err()
	default:
		return loopErr
	}
}

func (a *runner[I, O]) pass(parent context.Context, owner Owner) (Result, error) {
	l := a.limits
	ctx, cancel := context.WithTimeout(parent, l.PassTimeout)
	defer cancel()
	s, ready, err := a.host.Next(ctx, owner, l)
	nx, nerr := farimater.TryEvalNextOutcome(err != nil, ctx.Err() != nil, ready, farimater.PassGuardInput{
		OwnerMatches: s.Guard.Owner == owner, HasTrigger: s.Guard.Trigger != "", HasVersion: s.Guard.Version != "",
		Items: int64(s.Items), MaxItems: int64(l.MaxItems), Bytes: int64(s.Bytes), MaxBytes: int64(l.MaxBytes),
	})
	if nerr != nil {
		return Result{}, nerr
	}
	switch nx.Action {
	case "next_err":
		return Result{}, fmt.Errorf("mater: next: %w", err)
	case "ctx_err":
		return Result{}, ctx.Err()
	case "idle":
		return Result{}, nil
	case "bad_snapshot":
		return Result{}, errors.New(nx.Message)
	}
	proposal, err := a.decide(s.Input)
	if err != nil {
		return Result{}, fmt.Errorf("mater: decide: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	r, err := a.host.Commit(ctx, s.Guard, proposal)
	if cout, cerr := farimater.TryEvalCommitOutcome(err != nil, uint8(r.Status)); cerr != nil {
		return Result{}, cerr
	} else if !cout.Ok {
		if cout.Code == "commit_err" {
			return Result{}, fmt.Errorf("mater: commit: %w", err)
		}
		return Result{}, errors.New(cout.Message)
	}
	return r, nil
}
