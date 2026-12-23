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
)

// View manages a single read-only Mater Projection lifecycle and its latest
// published reading. Returned values from Current should be immutable or
// treated as point-in-time snapshots owned by the caller.
type View[I, O any] struct {
	mater.Ada

	load func(context.Context, string, mater.Limits) (I, int, error)

	mu        sync.Mutex
	active    bool
	owner     mater.Owner
	revision  uint64
	pin       string
	ready     bool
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
	if scope.Kind != mater.Projection {
		return nil, errors.New("projection: scope kind must be projection")
	}
	if load == nil {
		return nil, errors.New("projection: loader is required")
	}
	v := &View[I, O]{
		load:      load,
		published: make(chan struct{}, 1),
	}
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
	v.revision++
	v.pin = pin
	v.invalidate()
	v.mu.Unlock()
}

// Current returns the latest published value and whether a current value is
// available for the active approved pin.
func (v *View[I, O]) Current() (O, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.value, v.ready
}

// Published returns a coalesced notification channel signaled on each
// successful publication. Callers should recheck Current after waking.
func (v *View[I, O]) Published() <-chan struct{} {
	return v.published
}

// Recover claims projection ownership for scope and returns a nonzero fence
// epoch.
func (v *View[I, O]) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.active || scope.Kind != mater.Projection {
		return 0, errors.New("projection: ownership unavailable")
	}
	if err := scope.Validate(); err != nil {
		return 0, err
	}
	v.active = true
	v.owner = mater.Owner{Scope: scope, Epoch: v.owner.Epoch + 1}
	return v.owner.Epoch, nil
}

// Next loads a bounded snapshot for the approved pin without holding the
// approval lock across loader I/O.
func (v *View[I, O]) Next(ctx context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[I], bool, error) {
	var snap mater.Snapshot[I]
	if err := ctx.Err(); err != nil {
		return snap, false, err
	}
	if limits.MaxItems < 1 || limits.MaxBytes <= 0 {
		return snap, false, errors.New("projection: invalid snapshot limits")
	}

	v.mu.Lock()
	if !v.active || v.owner != owner {
		v.mu.Unlock()
		return snap, false, errors.New("projection: no longer owner")
	}
	if v.ready || v.pin == "" {
		v.mu.Unlock()
		return snap, false, nil
	}
	guard := mater.Guard{
		Owner:    owner,
		Revision: v.revision,
		Trigger:  "refresh",
		Version:  v.pin,
	}
	v.mu.Unlock()

	// Loader I/O runs unlocked so approvals and reads never block on storage.
	// Commit checks owner, revision, and pin to reject superseded loads, even
	// across A -> B -> A pin changes.
	input, size, err := v.load(ctx, guard.Version, limits)
	if err != nil {
		return snap, false, err
	}
	if size < 0 || size > limits.MaxBytes {
		return snap, false, fmt.Errorf("projection: snapshot size %d exceeds max bytes %d", size, limits.MaxBytes)
	}
	return mater.Snapshot[I]{
		Guard: guard,
		Items: 1,
		Bytes: size,
		Input: input,
	}, true, nil
}

// Commit validates guard against current ownership and approval state and
// publishes value on a fresh match.
func (v *View[I, O]) Commit(ctx context.Context, guard mater.Guard, value O) (mater.Result, error) {
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.active || v.owner != guard.Owner || v.revision != guard.Revision || v.pin == "" || v.pin != guard.Version {
		return mater.Result{Status: mater.Stale}, nil
	}
	if v.ready {
		return mater.Result{Status: mater.AlreadyApplied}, nil
	}
	v.value = value
	v.ready = true
	select {
	case v.published <- struct{}{}:
	default:
	}
	return mater.Result{Status: mater.Applied}, nil
}

// Release revokes projection ownership for owner and clears any cached value.
func (v *View[I, O]) Release(ctx context.Context, owner mater.Owner) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.active || v.owner != owner {
		return errors.New("projection: owner changed before release")
	}
	v.active = false
	v.invalidate()
	return nil
}

func (v *View[I, O]) invalidate() {
	var zero O
	v.ready = false
	v.value = zero
}
