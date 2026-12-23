package projection_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/projection"
)

type projValue struct {
	pin         string
	value       string
	unavailable bool
}

type contractAdapter struct {
	*projection.View[projValue, projValue]
}

func (a *contractAdapter) Current() (string, string, bool, bool) {
	v, ok := a.View.Current()
	return v.pin, v.value, v.unavailable, ok
}

func newContractView(t *testing.T, hooks contracttest.ProjectionHooks) contracttest.ProjectionView {
	t.Helper()
	scope := mater.Scope{
		Tenant:      "conformance",
		Application: "projection-pkg",
		Subject:     "view",
		Kind:        mater.Projection,
	}
	var pass atomic.Int32
	load := func(_ context.Context, pin string, _ mater.Limits) (projValue, int, error) {
		val, ok := hooks.ValidPins[pin]
		damaged := hooks.DamagedPins[pin]
		return projValue{
			pin:         pin,
			value:       val,
			unavailable: damaged || !ok,
		}, len(pin) + len(val), nil
	}
	decide := func(in projValue) (projValue, error) {
		p := int(pass.Add(1))
		if hooks.OnCompute != nil {
			hooks.OnCompute(in.pin, p)
		}
		if p == 1 {
			if hooks.PassOneReady != nil {
				select {
				case hooks.PassOneReady <- struct{}{}:
				default:
				}
			}
			if hooks.BlockPassOne != nil {
				<-hooks.BlockPassOne
			}
		}
		if in.unavailable {
			return projValue{pin: in.pin, unavailable: true}, nil
		}
		return in, nil
	}
	v, err := projection.New(scope, hooks.Limits, load, decide)
	if err != nil {
		t.Fatalf("projection.New(%+v) failed: %v", scope, err)
	}
	return &contractAdapter{View: v}
}

func defaultLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     1024,
		PassTimeout:  time.Second,
		Reconcile:    time.Minute,
		Yield:        time.Millisecond,
		StaleRetries: 1,
	}
}

func validScope() mater.Scope {
	return mater.Scope{
		Tenant:      "tenant",
		Application: "app",
		Subject:     "subject",
		Kind:        mater.Projection,
	}
}

func TestContractProjections(t *testing.T) {
	contracttest.Projections(t, contracttest.ProjectionHarness{
		NewView: newContractView,
	})
}

func TestNewWithOptionsValidation(t *testing.T) {
	noopLoad := func(context.Context, string, mater.Limits) (string, int, error) {
		return "in", 2, nil
	}
	noopDecide := func(in string) (string, error) { return in, nil }
	badLimits := defaultLimits()
	badLimits.MaxBytes = 0

	tests := []struct {
		name   string
		scope  mater.Scope
		limits mater.Limits
		load   func(context.Context, string, mater.Limits) (string, int, error)
		decide func(string) (string, error)
	}{
		{
			name:   "obligation_scope_rejected",
			scope:  mater.Scope{Tenant: "t", Application: "a", Subject: "s", Kind: mater.Obligation},
			limits: defaultLimits(),
			load:   noopLoad,
			decide: noopDecide,
		},
		{
			name:   "empty_scope_rejected",
			scope:  mater.Scope{Kind: mater.Projection},
			limits: defaultLimits(),
			load:   noopLoad,
			decide: noopDecide,
		},
		{
			name:   "nil_loader_rejected",
			scope:  validScope(),
			limits: defaultLimits(),
			load:   nil,
			decide: noopDecide,
		},
		{
			name:   "nil_reducer_rejected",
			scope:  validScope(),
			limits: defaultLimits(),
			load:   noopLoad,
			decide: nil,
		},
		{
			name:   "invalid_limits_rejected",
			scope:  validScope(),
			limits: badLimits,
			load:   noopLoad,
			decide: noopDecide,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := projection.NewWithOptions(tc.scope, tc.limits, mater.Options{}, tc.load, tc.decide); err == nil {
				t.Errorf("projection.NewWithOptions(%+v, %+v) = nil error, want validation error", tc.scope, tc.limits)
			}
		})
	}
}

func TestNextBoundsAndLockFreeLoader(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	load := func(ctx context.Context, pin string, limits mater.Limits) (string, int, error) {
		switch pin {
		case "oversize":
			return "huge", limits.MaxBytes + 1, nil
		case "negative":
			return "neg", -1, nil
		case "block":
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return "", 0, ctx.Err()
			}
			return "blocked-val", 11, nil
		default:
			return "val:" + pin, len(pin) + 4, nil
		}
	}
	v, err := projection.New(validScope(), defaultLimits(), load, func(in string) (string, error) {
		return in, nil
	})
	if err != nil {
		t.Fatalf("projection.New() failed: %v", err)
	}

	scope := validScope()
	epoch, err := v.Recover(t.Context(), scope)
	if err != nil || epoch == 0 {
		t.Fatalf("Recover(%+v) = (%d, %v), want nonzero epoch and nil error", scope, epoch, err)
	}
	owner := mater.Owner{Scope: scope, Epoch: epoch}

	// Double Recover fails closed.
	if _, err := v.Recover(t.Context(), scope); err == nil {
		t.Errorf("second Recover(%+v) = nil error, want ownership error", scope)
	}

	// Verify lock-free Next: Approve and Current succeed while loader blocks.
	v.Approve("block")
	nextDone := make(chan error, 1)
	var snap mater.Snapshot[string]
	var ready bool
	go func() {
		var nextErr error
		snap, ready, nextErr = v.Next(t.Context(), owner, defaultLimits())
		nextDone <- nextErr
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Next() did not invoke loader within 1s")
	}

	// Perform A -> B -> A transition while loader for first A is still blocked.
	v.ApproveSilent("other")
	v.ApproveSilent("block")
	if got, ok := v.Current(); ok {
		t.Errorf("Current() during blocked load = (%q, %v), want (_, false)", got, ok)
	}
	close(release)
	if err := <-nextDone; err != nil || !ready {
		t.Fatalf("Next() = (ready=%v, err=%v), want (true, nil)", ready, err)
	}

	// Commit with superseded guard fails with Stale even though pin is "block" again.
	res, err := v.Commit(t.Context(), snap.Guard, "stale-val")
	if err != nil || res.Status != mater.Stale {
		t.Fatalf("Commit(superseded guard) = (%+v, %v), want Status=Stale, nil", res, err)
	}
	if got, ok := v.Current(); ok {
		t.Errorf("Current() after stale Commit = (%q, %v), want (_, false)", got, ok)
	}

	// Oversize and negative loader byte counts must fail closed in Next.
	for _, tc := range []struct {
		name   string
		pin    string
		limits mater.Limits
	}{
		{name: "oversize", pin: "oversize", limits: defaultLimits()},
		{name: "negative", pin: "negative", limits: defaultLimits()},
		{name: "zero_max_items", pin: "ok", limits: mater.Limits{MaxItems: 0, MaxBytes: 64}},
		{name: "zero_max_bytes", pin: "ok", limits: mater.Limits{MaxItems: 1, MaxBytes: 0}},
	} {
		v.ApproveSilent(tc.pin)
		if _, _, err := v.Next(t.Context(), owner, tc.limits); err == nil {
			t.Errorf("Next(%s, pin=%q) = nil error, want bounds error", tc.name, tc.pin)
		}
	}

	// Valid Next -> Commit -> AlreadyApplied -> Release flow.
	v.ApproveSilent("fresh")
	freshSnap, ok, err := v.Next(t.Context(), owner, defaultLimits())
	if err != nil || !ok {
		t.Fatalf("Next(pin=%q) = (ok=%v, err=%v), want (true, nil)", "fresh", ok, err)
	}
	res, err = v.Commit(t.Context(), freshSnap.Guard, "fresh-out")
	if err != nil || res.Status != mater.Applied {
		t.Fatalf("Commit(fresh) = (%+v, %v), want Status=Applied, nil", res, err)
	}
	dupRes, err := v.Commit(t.Context(), freshSnap.Guard, "overwrite")
	if err != nil || dupRes.Status != mater.AlreadyApplied {
		t.Fatalf("duplicate Commit(fresh) = (%+v, %v), want Status=AlreadyApplied, nil", dupRes, err)
	}
	if got, ok := v.Current(); !ok || got != "fresh-out" {
		t.Errorf("Current() = (%q, %v), want (%q, true)", got, ok, "fresh-out")
	}

	badOwner := mater.Owner{Scope: scope, Epoch: epoch + 1}
	if err := v.Release(t.Context(), badOwner); err == nil {
		t.Errorf("Release(wrong epoch) = nil error, want ownership error")
	}
	if err := v.Release(t.Context(), owner); err != nil {
		t.Fatalf("Release(owner) failed: %v", err)
	}
	if got, ok := v.Current(); ok || got != "" {
		t.Errorf("Current() after Release = (%q, %v), want (\"\", false)", got, ok)
	}
}

func TestContextCancellationAndLifecycleOptions(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	v, err := projection.New(validScope(), defaultLimits(), func(context.Context, string, mater.Limits) (string, int, error) {
		return "in", 2, nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatalf("projection.New() failed: %v", err)
	}
	if _, err := v.Recover(canceledCtx, validScope()); !errors.Is(err, context.Canceled) {
		t.Errorf("Recover(canceled) error = %v, want context.Canceled", err)
	}
	if _, _, err := v.Next(canceledCtx, mater.Owner{Scope: validScope(), Epoch: 1}, defaultLimits()); !errors.Is(err, context.Canceled) {
		t.Errorf("Next(canceled) error = %v, want context.Canceled", err)
	}
	if _, err := v.Commit(canceledCtx, mater.Guard{}, "out"); !errors.Is(err, context.Canceled) {
		t.Errorf("Commit(canceled) error = %v, want context.Canceled", err)
	}
	if err := v.Release(canceledCtx, mater.Owner{Scope: validScope(), Epoch: 1}); !errors.Is(err, context.Canceled) {
		t.Errorf("Release(canceled) error = %v, want context.Canceled", err)
	}

	var mu sync.Mutex
	var states []mater.LifecycleState
	limits := defaultLimits()
	limits.Reconcile = 15 * time.Millisecond
	opts := mater.Options{
		OnTransition: func(s mater.LifecycleState) {
			mu.Lock()
			states = append(states, s)
			mu.Unlock()
		},
	}
	live, err := projection.NewWithOptions(validScope(), limits, opts, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		return "raw:" + pin, len(pin) + 4, nil
	}, func(in string) (string, error) {
		return "cooked:" + in, nil
	})
	if err != nil {
		t.Fatalf("projection.NewWithOptions() failed: %v", err)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- live.Run(t.Context()) }()

	live.Approve("v1")
	select {
	case <-live.Published():
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Published() after Approve(v1)")
	}
	if got, ok := live.Current(); !ok || got != "cooked:raw:v1" {
		t.Errorf("Current() after Approve(v1) = (%q, %v), want (%q, true)", got, ok, "cooked:raw:v1")
	}

	live.ApproveSilent("v2")
	if got, ok := live.Current(); ok || got != "" {
		t.Errorf("Current() immediately after ApproveSilent(v2) = (%q, %v), want (\"\", false)", got, ok)
	}
	select {
	case <-live.Published():
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Published() reconcile after ApproveSilent(v2)")
	}
	if got, ok := live.Current(); !ok || got != "cooked:raw:v2" {
		t.Errorf("Current() after reconcile = (%q, %v), want (%q, true)", got, ok, "cooked:raw:v2")
	}

	if err := live.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() failed: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run() failed: %v", err)
	}

	wantStates := []mater.LifecycleState{mater.StateRecovering, mater.StateReady, mater.StateDraining, mater.StateStopped}
	mu.Lock()
	gotStates := slices.Clone(states)
	mu.Unlock()
	if !slices.Equal(gotStates, wantStates) {
		t.Errorf("OnTransition states = %v, want %v", gotStates, wantStates)
	}
}

func TestDistinctTypesAndConcurrentApprovals(t *testing.T) {
	type rawReading struct {
		pin string
		val int
	}
	type cookedView struct {
		pin     string
		doubled int
	}

	limits := defaultLimits()
	limits.Reconcile = 20 * time.Millisecond
	v, err := projection.New(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (rawReading, int, error) {
		return rawReading{pin: pin, val: len(pin)}, len(pin), nil
	}, func(in rawReading) (cookedView, error) {
		return cookedView{pin: in.pin, doubled: in.val * 2}, nil
	})
	if err != nil {
		t.Fatalf("projection.New() failed: %v", err)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- v.Run(t.Context()) }()

	var wg sync.WaitGroup
	pins := []string{"alpha", "beta", "", "gamma", "alpha"}
	for i := range 8 {
		wg.Go(func() {
			for j := range 20 {
				pin := pins[(i+j)%len(pins)]
				v.Approve(pin)
				_, _ = v.Current()
				v.Signal()
			}
		})
	}
	wg.Wait()

	v.Approve("final-pin")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := v.Current(); ok && got == (cookedView{pin: "final-pin", doubled: 18}) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if got, ok := v.Current(); !ok || got != (cookedView{pin: "final-pin", doubled: 18}) {
		t.Errorf("Current() after concurrent approvals = (%+v, %v), want ({final-pin 18}, true)", got, ok)
	}

	v.Approve("")
	if got, ok := v.Current(); ok || got != (cookedView{}) {
		t.Errorf("Current() after Approve(\"\") = (%+v, %v), want (zero, false)", got, ok)
	}

	if err := v.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() failed: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run() failed: %v", err)
	}
}
