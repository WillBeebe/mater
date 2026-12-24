// Package projection provides a generic read-only Mater Projection host for
// pinned local views. It executes loader I/O without holding the approval lock,
// invalidates cached values synchronously on approval or revocation, and
// enforces bounded snapshot limits before reducer evaluation.
package projection

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/projection/internal/fariproj"
)

func stepErr(ok bool, msg string, err error) error {
	if err != nil {
		return err
	}
	if !ok {
		return errors.New(msg)
	}
	return nil
}

// View manages a single read-only Mater Projection lifecycle and its latest
// published reading. Returned values from Current should be immutable or
// treated as point-in-time snapshots owned by the caller.
type View[I, O any] struct {
	mater.Ada

	load      func(context.Context, string, mater.Limits) (I, int, error)
	mu        sync.Mutex
	state     fariproj.ProjectionState
	owner     mater.Owner
	pin       string
	value     O
	published chan struct{}
}

// New constructs a Projection View with default Mater options.
func New[I, O any](scope mater.Scope, limits mater.Limits, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[I, O], error) {
	return NewWithOptions(scope, limits, mater.Options{}, load, decide)
}

// NewWithOptions constructs a Projection View on mater.NewWithOptions,
// requiring scope.Kind == mater.Projection and a non-nil loader.
func NewWithOptions[I, O any](scope mater.Scope, limits mater.Limits, opts mater.Options, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[I, O], error) {
	chk, err := fariproj.TryValidateInit(scope.Kind == mater.Projection, load != nil)
	if err = stepErr(chk.Ok, chk.Message, err); err != nil {
		return nil, err
	}
	v := &View[I, O]{load: load, state: chk.State, published: make(chan struct{}, 1)}
	ada, err := mater.NewWithOptions(scope, v, decide, limits, opts)
	if err != nil {
		return nil, err
	}
	v.Ada = ada
	return v, nil
}

// Approve replaces the desired pin, synchronously invalidates any cached
// value, and signals the projection loop. An empty pin revokes access.
func (v *View[I, O]) Approve(pin string) {
	v.ApproveSilent(pin)
	v.Signal()
}

// ApproveSilent replaces the desired pin and synchronously invalidates any
// cached value without emitting a wake signal.
func (v *View[I, O]) ApproveSilent(pin string) {
	v.mu.Lock()
	v.pin = pin
	if next, err := fariproj.TryApproveSilent(v.state, pin != ""); err == nil {
		v.state = next
	}
	var zero O
	v.value = zero
	v.mu.Unlock()
}

// Current returns the latest published value and whether a current value is
// available for the active approved pin.
func (v *View[I, O]) Current() (O, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.value, v.state.Ready
}

// Published returns a coalesced notification channel signaled on each
// successful publication. Callers should recheck Current after waking.
func (v *View[I, O]) Published() <-chan struct{} { return v.published }

// Recover claims projection ownership for scope and returns a nonzero fence
// epoch.
func (v *View[I, O]) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	res, err := fariproj.TryRecoverStep(v.state, scope.Kind == mater.Projection, scope.Validate() == nil)
	if err = stepErr(res.Ok, res.Message, err); err != nil {
		return 0, err
	}
	v.state = res.State
	v.owner = mater.Owner{Scope: scope, Epoch: res.Epoch}
	return res.Epoch, nil
}

// Next loads a bounded snapshot for the approved pin without holding the
// approval lock across loader I/O.
func (v *View[I, O]) Next(ctx context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[I], bool, error) {
	var snap mater.Snapshot[I]
	if err := ctx.Err(); err != nil {
		return snap, false, err
	}
	v.mu.Lock()
	res, err := fariproj.TryNextPreflight(v.state, v.owner == owner, int64(limits.MaxItems), int64(limits.MaxBytes))
	if err = stepErr(res.Ok, res.Message, err); err != nil || !res.ShouldLoad {
		v.mu.Unlock()
		return snap, false, err
	}
	guard := mater.Guard{Owner: owner, Revision: res.State.Revision, Trigger: "refresh", Version: v.pin}
	v.mu.Unlock()

	input, size, err := v.load(ctx, guard.Version, limits)
	if err != nil {
		return snap, false, err
	}
	if ok, serr := fariproj.TryNextValidateSize(int64(size), int64(limits.MaxBytes)); serr != nil || !ok {
		return snap, false, fmt.Errorf("projection: snapshot size %d exceeds max bytes %d", size, limits.MaxBytes)
	}
	return mater.Snapshot[I]{Guard: guard, Items: 1, Bytes: size, Input: input}, true, nil
}

// Commit validates guard against current ownership and approval state and
// publishes value on a fresh match.
func (v *View[I, O]) Commit(ctx context.Context, guard mater.Guard, value O) (mater.Result, error) {
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	res, err := fariproj.TryCommitStep(v.state, v.owner == guard.Owner, guard.Revision, v.pin == guard.Version)
	if err != nil {
		return mater.Result{}, err
	}
	v.state = res.State
	if res.ShouldNotify {
		v.value = value
		select {
		case v.published <- struct{}{}:
		default:
		}
	}
	return mater.Result{Status: mater.Status(res.CommitStatus)}, nil
}

// Release revokes projection ownership for owner and clears any cached value.
func (v *View[I, O]) Release(ctx context.Context, owner mater.Owner) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	res, err := fariproj.TryReleaseStep(v.state, v.owner == owner)
	if err = stepErr(res.Ok, res.Message, err); err != nil {
		return err
	}
	v.state = res.State
	var zero O
	v.value = zero
	return nil
}
