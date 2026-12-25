package projection

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/projection/internal/fariproj"
)

// InvalidationHub manages scoped invalidation subscriptions for projection
// views and read-only observers.
//
// Lock ordering: hub.mu is strictly a leaf lock. Prepare updates subscription
// epochs and snapshots active callbacks under hub.mu, then returns a dispatch
// closure that runs callbacks with zero locks held. Invalidation never detaches
// subscriptions so callers can re-approve pins after revocation; only Detach
// removes a subscription.
type InvalidationHub[K any] struct {
	mu      sync.Mutex
	nextID  uint64
	entries map[uint64]hubEntry[K]
}

type hubEntry[K any] struct {
	key K
	sub *Subscription
}

// NewInvalidationHub returns an empty scoped invalidation hub. The zero value
// of InvalidationHub is also ready for use.
func NewInvalidationHub[K any]() *InvalidationHub[K] {
	return &InvalidationHub[K]{}
}

// Subscription represents one active scoped registration on an InvalidationHub.
// Epoch and Detached are lock-free; Detach is idempotent.
type Subscription struct {
	epoch        atomic.Uint64
	detached     atomic.Bool
	onInvalidate func()
	detachOnce   sync.Once
	detachBody   func()
}

// Epoch returns the subscription's monotonically increasing invalidation epoch
// without acquiring any lock. A nil Subscription returns 0.
func (s *Subscription) Epoch() uint64 {
	if s == nil {
		return 0
	}
	return s.epoch.Load()
}

// Detached reports whether Detach has been invoked on s.
func (s *Subscription) Detached() bool {
	if s == nil {
		return true
	}
	return s.detached.Load()
}

// Detach idempotently unregisters s from its hub and advances its epoch so any
// concurrent readers or in-flight commits fence immediately. Concurrent callers
// block until the single deregistration completes.
func (s *Subscription) Detach() {
	if s == nil {
		return
	}
	s.detachOnce.Do(func() {
		if s.detachBody != nil {
			s.detachBody()
		}
	})
}

// Hooks returns the lock-free epoch reader and idempotent detach callback for s.
func (s *Subscription) Hooks() (epoch func() uint64, detach func()) {
	if s == nil {
		return nil, nil
	}
	return s.Epoch, s.Detach
}

// Subscribe registers key with an optional onInvalidate callback executed
// outside all hub locks whenever a matching invalidation is dispatched.
func (h *InvalidationHub[K]) Subscribe(key K, onInvalidate func()) *Subscription {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.entries == nil {
		h.entries = make(map[uint64]hubEntry[K])
	}
	h.nextID++
	id := h.nextID
	sub := &Subscription{onInvalidate: onInvalidate}
	sub.detachBody = func() {
		h.mu.Lock()
		sub.detached.Store(true)
		delete(h.entries, id)
		sub.epoch.Add(1)
		h.mu.Unlock()
	}
	h.entries[id] = hubEntry[K]{key: key, sub: sub}
	h.mu.Unlock()
	return sub
}

// Count returns the number of currently attached subscriptions.
func (h *InvalidationHub[K]) Count() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	n := len(h.entries)
	h.mu.Unlock()
	return n
}

// Prepare performs phase 1 of two-phase lock-free invalidation: under leaf
// hub.mu, it increments Epoch on every active subscription where match is nil
// or match(key) returns true, snapshots their callbacks, releases hub.mu, and
// returns an idempotent dispatch function that invokes those callbacks with
// zero locks held.
//
// match must be a pure predicate over K that does not acquire external locks or
// re-enter h.
func (h *InvalidationHub[K]) Prepare(match func(K) bool) func() {
	if h == nil {
		return func() {}
	}
	h.mu.Lock()
	var targets []*Subscription
	for _, entry := range h.entries {
		if match != nil && !match(entry.key) {
			continue
		}
		entry.sub.epoch.Add(1)
		if entry.sub.onInvalidate != nil {
			targets = append(targets, entry.sub)
		}
	}
	h.mu.Unlock()
	if len(targets) == 0 {
		return func() {}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for _, sub := range targets {
				if !sub.detached.Load() {
					sub.onInvalidate()
				}
			}
		})
	}
}

// Invalidate atomically fences all matching subscriptions and dispatches their
// invalidation callbacks with zero locks held.
func (h *InvalidationHub[K]) Invalidate(match func(K) bool) {
	h.Prepare(match)()
}

type onceDetach struct {
	once sync.Once
	fn   func()
}

func (d *onceDetach) Run() {
	if d == nil {
		return
	}
	d.once.Do(func() {
		if d.fn != nil {
			d.fn()
		}
	})
}

// FencedOptions configures optional invalidation hooks and per-pass guard and
// publication observers for NewFencedWithHooks. All callbacks execute with zero
// view locks held.
type FencedOptions[O any] struct {
	Mater     mater.Options
	Epoch     func() uint64
	Detach    func()
	OnGuard   func(mater.Guard)
	OnPublish func(mater.Guard, O)
}

// FencedView manages a single read-only Mater Projection lifecycle with
// approval-bound invalidation epoch fencing, synchronous fail-closed Revoke,
// idempotent Close, and automatic detach on StateStopped.
//
// Lock ordering: v.mu is strictly a leaf lock. All external callbacks (loader,
// detach, OnGuard, OnPublish, Signal) run outside v.mu. Epoch must be lock-free.
type FencedView[I, O any] struct {
	mater.Ada

	load      func(context.Context, string, mater.Limits) (I, int, error)
	onGuard   func(mater.Guard)
	onPublish func(mater.Guard, O)

	mu             sync.Mutex
	state          fariproj.ProjectionState
	owner          mater.Owner
	pin            string
	value          O
	published      chan struct{}
	epochFn        func() uint64
	detach         *onceDetach
	attachGen      uint64
	approvalEpoch  uint64
	publishedEpoch uint64
	closed         bool
	stopped        bool
}

// NewFenced constructs a FencedView with default Mater options.
func NewFenced[I, O any](scope mater.Scope, limits mater.Limits, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*FencedView[I, O], error) {
	return NewFencedWithHooks(scope, limits, FencedOptions[O]{}, load, decide)
}

// NewFencedWithOptions constructs a FencedView with Mater lifecycle options.
func NewFencedWithOptions[I, O any](scope mater.Scope, limits mater.Limits, opts mater.Options, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*FencedView[I, O], error) {
	return NewFencedWithHooks(scope, limits, FencedOptions[O]{Mater: opts}, load, decide)
}

// NewFencedWithHooks constructs a FencedView wired with optional invalidation
// epoch/detach hooks and per-pass guard/publication observers.
func NewFencedWithHooks[I, O any](scope mater.Scope, limits mater.Limits, opts FencedOptions[O], load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*FencedView[I, O], error) {
	chk, err := fariproj.TryValidateInit(scope.Kind == mater.Projection, load != nil)
	if err = stepErr(chk.Ok, chk.Message, err); err != nil {
		if opts.Detach != nil {
			opts.Detach()
		}
		return nil, err
	}
	v := &FencedView[I, O]{
		load:      load,
		onGuard:   opts.OnGuard,
		onPublish: opts.OnPublish,
		state:     chk.State,
		published: make(chan struct{}, 1),
		epochFn:   opts.Epoch,
	}
	if opts.Detach != nil {
		v.detach = &onceDetach{fn: opts.Detach}
	}
	v.approvalEpoch = v.invalidationEpochLocked()
	v.publishedEpoch = v.approvalEpoch

	mopts := opts.Mater
	userOnTransition := mopts.OnTransition
	mopts.OnTransition = func(s mater.LifecycleState) {
		if s == mater.StateStopped {
			v.onStopped()
		}
		if userOnTransition != nil {
			userOnTransition(s)
		}
	}
	ada, err := mater.NewWithOptions(scope, v, decide, limits, mopts)
	if err != nil {
		if v.detach != nil {
			v.detach.Run()
		}
		return nil, err
	}
	v.Ada = ada
	return v, nil
}

// AttachToHub subscribes view under key on hub with synchronous view.Revoke
// delivery and wires the subscription's lock-free Epoch and idempotent Detach
// hooks onto view.
func AttachToHub[K, I, O any](hub *InvalidationHub[K], key K, view *FencedView[I, O]) *Subscription {
	if hub == nil || view == nil {
		return nil
	}
	sub := hub.Subscribe(key, view.Revoke)
	view.AttachInvalidation(sub.Epoch, sub.Detach)
	return sub
}

// AttachInvalidation binds an external lock-free epoch reader and idempotent
// detach callback to v, synchronously clearing any prior pin/approval and
// cached value so callers must explicitly re-approve under the new epoch, and
// fencing any prior in-flight load/commit. If v is already closed or stopped,
// detach is invoked immediately outside v.mu. Replacing an existing attachment
// detaches the previous subscription outside v.mu.
func (v *FencedView[I, O]) AttachInvalidation(epoch func() uint64, detach func()) {
	v.mu.Lock()
	if v.closed || v.stopped {
		v.mu.Unlock()
		if detach != nil {
			detach()
		}
		return
	}
	prev := v.detach
	v.attachGen++
	v.epochFn = epoch
	if detach != nil {
		v.detach = &onceDetach{fn: detach}
	} else {
		v.detach = nil
	}
	v.pin = ""
	if next, err := fariproj.TryApproveSilent(v.state, false); err == nil {
		v.state = next
	} else {
		v.state.HasPin = false
		v.state.Ready = false
	}
	var zero O
	v.value = zero
	v.approvalEpoch = v.invalidationEpochLocked()
	v.publishedEpoch = v.approvalEpoch
	v.mu.Unlock()

	if prev != nil {
		prev.Run()
	}
}

func (v *FencedView[I, O]) invalidationEpochLocked() uint64 {
	if v.epochFn == nil {
		return 0
	}
	return v.epochFn()
}

func (v *FencedView[I, O]) onStopped() {
	v.mu.Lock()
	v.stopped = true
	detach := v.detach
	v.mu.Unlock()
	if detach != nil {
		detach.Run()
	}
}

func (v *FencedView[I, O]) approveSilentLocked(pin string) bool {
	if v.closed {
		return false
	}
	v.pin = pin
	v.approvalEpoch = v.invalidationEpochLocked()
	if next, err := fariproj.TryApproveSilent(v.state, pin != ""); err == nil {
		v.state = next
	} else {
		// Fail closed if revision advances trap (e.g. uint64 overflow).
		v.pin = ""
		v.state.HasPin = false
		v.state.Ready = false
	}
	var zero O
	v.value = zero
	return true
}

// Approve replaces the desired pin, binds it to the current invalidation epoch,
// synchronously invalidates any cached value, and signals the projection loop.
// Post-Close calls are no-ops.
func (v *FencedView[I, O]) Approve(pin string) {
	v.mu.Lock()
	ok := v.approveSilentLocked(pin)
	v.mu.Unlock()
	if ok && v.Ada != nil {
		v.Signal()
	}
}

// ApproveSilent replaces the desired pin, binds it to the current invalidation
// epoch, and synchronously invalidates any cached value without signaling.
// Post-Close calls are no-ops.
func (v *FencedView[I, O]) ApproveSilent(pin string) {
	v.mu.Lock()
	v.approveSilentLocked(pin)
	v.mu.Unlock()
}

// Revoke synchronously clears the desired pin and cached publication without
// emitting a wake signal. Safe to invoke concurrently or after Close.
func (v *FencedView[I, O]) Revoke() {
	v.mu.Lock()
	v.approveSilentLocked("")
	v.mu.Unlock()
}

// Close permanently closes v, synchronously clears any cached value and pin so
// future Approve/ApproveSilent calls are no-ops, and idempotently detaches any
// registered invalidation subscription outside v.mu.
func (v *FencedView[I, O]) Close() error {
	v.mu.Lock()
	v.closed = true
	v.pin = ""
	if next, err := fariproj.TryApproveSilent(v.state, false); err == nil {
		v.state = next
	} else {
		v.state.HasPin = false
		v.state.Ready = false
	}
	var zero O
	v.value = zero
	detach := v.detach
	v.mu.Unlock()
	if detach != nil {
		detach.Run()
	}
	return nil
}

// Current returns the latest published value iff v is not closed, a publication
// is ready, and the live invalidation epoch still matches the published epoch.
func (v *FencedView[I, O]) Current() (O, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed || !v.state.Ready || v.invalidationEpochLocked() != v.publishedEpoch {
		var zero O
		return zero, false
	}
	return v.value, true
}

// Published returns a coalesced notification channel signaled on each
// successful publication. Callers should recheck Current after waking.
func (v *FencedView[I, O]) Published() <-chan struct{} { return v.published }

// Recover claims projection ownership for scope and returns a nonzero fence
// epoch. Fails closed if v is already closed.
func (v *FencedView[I, O]) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return 0, errors.New("projection: view closed")
	}
	res, err := fariproj.TryRecoverStep(v.state, scope.Kind == mater.Projection, scope.Validate() == nil)
	if err = stepErr(res.Ok, res.Message, err); err != nil {
		return 0, err
	}
	v.state = res.State
	v.owner = mater.Owner{Scope: scope, Epoch: res.Epoch}
	return res.Epoch, nil
}

// Next loads a bounded snapshot for the approved pin without holding v.mu
// across loader I/O.
//
// Invariants:
//   - Preflight refuses to invoke the loader if v is closed or if the live
//     invalidation epoch differs from v.approvalEpoch (preventing stale loads
//     and busy-spins between Prepare and dispatch until explicit re-approval).
//   - On loader error (err != nil), stale errors from a closed, released,
//     superseded-revision, or invalidated-epoch pass are discarded so live
//     View.Run stays healthy; current unrevoked errors fail closed.
//   - On loader success (err == nil), snapshots are discarded before decide
//     only when v is closed, inactive/wrong-owner, or the invalidation epoch
//     advanced (preserving revision-only ABA commit fencing for Commit).
func (v *FencedView[I, O]) Next(ctx context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[I], bool, error) {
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
	if v.closed || v.invalidationEpochLocked() != v.approvalEpoch {
		v.mu.Unlock()
		return snap, false, nil
	}
	guardRev := res.State.Revision
	guardEpoch := v.approvalEpoch
	guardAttachGen := v.attachGen
	guard := mater.Guard{
		Owner:    owner,
		Revision: guardRev,
		Trigger:  "refresh",
		Version:  v.pin,
		Step:     guardEpoch,
	}
	onGuard := v.onGuard
	v.mu.Unlock()

	if onGuard != nil {
		onGuard(guard)
	}

	input, size, err := v.load(ctx, guard.Version, limits)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return snap, false, ctxErr
	}
	if err != nil {
		v.mu.Lock()
		curEpoch := v.invalidationEpochLocked()
		stale := v.closed || !v.state.Active || v.owner != owner || v.attachGen != guardAttachGen || v.state.Revision != guardRev || curEpoch != guardEpoch
		resignal := stale && !v.closed && v.state.Active && v.state.HasPin && !v.state.Ready && curEpoch == v.approvalEpoch
		v.mu.Unlock()
		if stale {
			if resignal && v.Ada != nil {
				v.Signal()
			}
			return snap, false, nil
		}
		return snap, false, err
	}

	v.mu.Lock()
	curEpoch := v.invalidationEpochLocked()
	discard := v.closed || !v.state.Active || v.owner != owner || v.attachGen != guardAttachGen || curEpoch != guardEpoch
	resignal := discard && !v.closed && v.state.Active && v.state.HasPin && !v.state.Ready && curEpoch == v.approvalEpoch
	v.mu.Unlock()
	if discard {
		if resignal && v.Ada != nil {
			v.Signal()
		}
		return snap, false, nil
	}

	if ok, serr := fariproj.TryNextValidateSize(int64(size), int64(limits.MaxBytes)); serr != nil || !ok {
		return snap, false, fmt.Errorf("projection: snapshot size %d exceeds max bytes %d", size, limits.MaxBytes)
	}
	return mater.Snapshot[I]{Guard: guard, Items: 1, Bytes: size, Input: input}, true, nil
}

// Commit validates guard against current ownership, approval revision, pin,
// close state, and invalidation epoch before publishing value.
func (v *FencedView[I, O]) Commit(ctx context.Context, guard mater.Guard, value O) (mater.Result, error) {
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	v.mu.Lock()
	curEpoch := v.invalidationEpochLocked()
	if v.closed || curEpoch != guard.Step || v.approvalEpoch != guard.Step {
		v.mu.Unlock()
		return mater.Result{Status: mater.Stale}, nil
	}
	res, err := fariproj.TryCommitStep(v.state, v.owner == guard.Owner, guard.Revision, v.pin == guard.Version)
	if err != nil {
		v.mu.Unlock()
		return mater.Result{}, err
	}
	v.state = res.State
	var onPub func(mater.Guard, O)
	if res.ShouldNotify {
		v.value = value
		v.publishedEpoch = guard.Step
		onPub = v.onPublish
		select {
		case v.published <- struct{}{}:
		default:
		}
	}
	v.mu.Unlock()
	if onPub != nil {
		onPub(guard, value)
	}
	return mater.Result{Status: mater.Status(res.CommitStatus)}, nil
}

// Release revokes projection ownership for owner and clears any cached value.
func (v *FencedView[I, O]) Release(ctx context.Context, owner mater.Owner) error {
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
