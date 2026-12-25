package projection_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/mater/projection"
)

// soundScopeMatch implements r_revoke_v2's symmetric-wildcard revocation matcher.
// It NEVER excludes a subscription solely on rev.Purpose != scope.Purpose (H5),
// because empty-purpose records are visible across purposes and purged globally.
func soundScopeMatch(rev memory.Revocation) func(memory.Audience) bool {
	return func(scope memory.Audience) bool {
		if scope.Tenant != "" && rev.Tenant != "" && rev.Tenant != scope.Tenant {
			return false
		}
		if scope.Subject != "" && rev.Subject != "" && rev.Subject != scope.Subject {
			return false
		}
		if scope.Principal != "" && rev.Principal != "" && rev.Principal != scope.Principal {
			return false
		}
		if scope.Conversation != "" && rev.Conversation != "" && rev.Conversation != scope.Conversation {
			return false
		}
		return true
	}
}

type fencedContractAdapter struct {
	*projection.FencedView[projValue, projValue]
}

func (a *fencedContractAdapter) Current() (string, string, bool, bool) {
	v, ok := a.FencedView.Current()
	return v.pin, v.value, v.unavailable, ok
}

func newFencedContractView(t *testing.T, hooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
	t.Helper()
	scope := mater.Scope{
		Tenant:      "conformance",
		Application: "projection-fenced",
		Subject:     "view",
		Kind:        mater.Projection,
	}
	blockCall := hooks.BlockLoadCall
	if blockCall <= 0 && hooks.BlockLoadOnce != nil {
		blockCall = 1
	}
	var loadCalls atomic.Int32
	var guardCalls atomic.Int32
	var passCount atomic.Int32

	load := func(ctx context.Context, pin string, _ mater.Limits) (projValue, int, error) {
		call := int(loadCalls.Add(1))
		if hooks.OnLoad != nil {
			hooks.OnLoad(pin, call)
		}
		pause := func() error {
			if hooks.BlockLoadOnce != nil && call == blockCall {
				if hooks.LoadOnceReady != nil {
					select {
					case hooks.LoadOnceReady <- struct{}{}:
					default:
					}
				}
				select {
				case <-hooks.BlockLoadOnce:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		if hooks.BlockBeforeRead {
			if err := pause(); err != nil {
				return projValue{}, 0, err
			}
		}
		if err := hooks.LoadErrPins[pin]; err != nil {
			return projValue{}, 0, err
		}
		val, ok := hooks.ValidPins[pin]
		if hooks.DynamicPinValue != nil {
			if dv, dok := hooks.DynamicPinValue(pin, call); dok {
				val, ok = dv, true
			}
		}
		damaged := hooks.DamagedPins[pin]
		size := len(pin) + len(val)
		if ov, hasOv := hooks.OversizePins[pin]; hasOv {
			size = ov
		}
		if !hooks.BlockBeforeRead {
			if err := pause(); err != nil {
				return projValue{}, 0, err
			}
		}
		return projValue{pin: pin, value: val, unavailable: damaged || !ok}, size, nil
	}

	decide := func(in projValue) (projValue, error) {
		p := int(passCount.Add(1))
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
		if err := hooks.DecideErrPins[in.pin]; err != nil {
			return projValue{}, err
		}
		if in.unavailable {
			return projValue{pin: in.pin, unavailable: true}, nil
		}
		return in, nil
	}

	fopts := projection.FencedOptions[projValue]{
		Mater: mater.Options{
			Clock:        hooks.Clock,
			OnTransition: hooks.OnTransition,
		},
	}
	if hooks.OnPassGuard != nil {
		fopts.OnGuard = func(g mater.Guard) {
			hooks.OnPassGuard(contracttest.PassGuardEvent{
				Pin:   g.Version,
				Call:  int(guardCalls.Add(1)),
				Guard: g,
			})
		}
	}
	if hooks.OnPublish != nil {
		fopts.OnPublish = func(g mater.Guard, out projValue) {
			hooks.OnPublish(contracttest.PublishEvent{
				Pin:         out.pin,
				Value:       out.value,
				Unavailable: out.unavailable,
				Guard:       g,
			})
		}
	}

	v, err := projection.NewFencedWithHooks(scope, hooks.Limits, fopts, load, decide)
	if err != nil {
		t.Fatalf("projection.NewFencedWithHooks failed: %v", err)
	}
	return &fencedContractAdapter{FencedView: v}
}

func newSharedEngineFixture(t *testing.T, defaultScope memory.Audience, hooks contracttest.ProjectionInvalidationHooks) contracttest.EngineInvalidationFixture {
	t.Helper()
	store, err := memory.NewStore(defaultScope.Tenant, defaultScope.Subject)
	if err != nil {
		t.Fatalf("memory.NewStore: %v", err)
	}
	hub := projection.NewInvalidationHub[memory.Audience]()

	attach := func(t *testing.T, aud memory.Audience, vhooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
		t.Helper()
		scope := mater.Scope{
			Tenant:      aud.Tenant,
			Application: "projection-engine-view",
			Subject:     aud.Subject + ":" + aud.Principal + ":" + aud.Purpose,
			Kind:        mater.Projection,
		}
		blockCall := vhooks.BlockLoadCall
		if blockCall <= 0 && vhooks.BlockLoadOnce != nil {
			blockCall = 1
		}
		var loadCalls atomic.Int32
		var guardCalls atomic.Int32
		var passCount atomic.Int32

		load := func(ctx context.Context, pin string, _ mater.Limits) (projValue, int, error) {
			call := int(loadCalls.Add(1))
			if vhooks.OnLoad != nil {
				vhooks.OnLoad(pin, call)
			}
			pause := func() error {
				if vhooks.BlockLoadOnce != nil && call == blockCall {
					if vhooks.LoadOnceReady != nil {
						select {
						case vhooks.LoadOnceReady <- struct{}{}:
						default:
						}
					}
					select {
					case <-vhooks.BlockLoadOnce:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			if vhooks.BlockBeforeRead {
				if err := pause(); err != nil {
					return projValue{}, 0, err
				}
			}
			wake, err := store.FirstWake(aud, pin, memory.FirstWakeOptions{})
			if err != nil {
				return projValue{}, 0, err
			}
			if !vhooks.BlockBeforeRead {
				if err := pause(); err != nil {
					return projValue{}, 0, err
				}
			}
			val := wake.Checkpoint
			if wake.Claim != "" {
				val = wake.Claim
			}
			return projValue{pin: pin, value: val, unavailable: false}, len(pin) + len(val), nil
		}

		decide := func(in projValue) (projValue, error) {
			p := int(passCount.Add(1))
			if vhooks.OnCompute != nil {
				vhooks.OnCompute(in.pin, p)
			}
			if vhooks.DecideErrPins[in.pin] != nil {
				return projValue{}, vhooks.DecideErrPins[in.pin]
			}
			return in, nil
		}

		fopts := projection.FencedOptions[projValue]{
			Mater: mater.Options{
				Clock:        vhooks.Clock,
				OnTransition: vhooks.OnTransition,
			},
		}
		if vhooks.OnPassGuard != nil {
			fopts.OnGuard = func(g mater.Guard) {
				vhooks.OnPassGuard(contracttest.PassGuardEvent{
					Pin:   g.Version,
					Call:  int(guardCalls.Add(1)),
					Guard: g,
				})
			}
		}
		if vhooks.OnPublish != nil {
			fopts.OnPublish = func(g mater.Guard, out projValue) {
				vhooks.OnPublish(contracttest.PublishEvent{
					Pin:         out.pin,
					Value:       out.value,
					Unavailable: out.unavailable,
					Guard:       g,
				})
			}
		}

		v, err := projection.NewFencedWithHooks(scope, vhooks.Limits, fopts, load, decide)
		if err != nil {
			t.Fatalf("projection.NewFencedWithHooks: %v", err)
		}
		projection.AttachToHub(hub, aud, v)
		return &fencedContractAdapter{FencedView: v}
	}

	primary := attach(t, defaultScope, hooks)
	return contracttest.EngineInvalidationFixture{
		Engine: store,
		View:   primary,
		Revoke: func(rev memory.Revocation) error {
			if err := store.Revoke(rev); err != nil {
				return err
			}
			hub.Invalidate(soundScopeMatch(rev))
			return nil
		},
		AttachView: attach,
		SubscribeObserver: func(scope memory.Audience, onInvalidate func()) (func() uint64, func()) {
			sub := hub.Subscribe(scope, onInvalidate)
			return sub.Hooks()
		},
		AttachedCount: hub.Count,
	}
}

func TestContractProjectionInvalidation(t *testing.T) {
	contracttest.ProjectionInvalidation(t, contracttest.ProjectionInvalidationHarness{
		NewView:          newFencedContractView,
		NewEngineFixture: newSharedEngineFixture,
	})
}

// Shared Run-goroutine lifecycle fixtures per r_revoke_v2 Section 3 (zero time.Sleep).

func startAndPublishE[I, O any](baseCtx context.Context, v *projection.FencedView[I, O], pin string) (func(useCancel, allowRevoked bool) error, error) {
	runCtx, cancel := context.WithCancel(baseCtx)
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- v.Run(runCtx) }()
	v.Approve(pin)
	select {
	case <-v.Published():
	case err := <-runErrCh:
		cancel()
		return nil, fmt.Errorf("Run exited before publish: %w", err)
	case <-baseCtx.Done():
		cancel()
		<-runErrCh
		return nil, baseCtx.Err()
	}
	if _, ok := v.Current(); !ok {
		cancel()
		<-runErrCh
		return nil, errors.New("expected published reading")
	}
	return func(useCancel, allowRevoked bool) error {
		defer cancel()
		okErr := func(e error) bool {
			return e == nil || errors.Is(e, context.Canceled) || (allowRevoked && errors.Is(e, memory.ErrRevoked))
		}
		if useCancel {
			cancel()
			if err := <-runErrCh; !okErr(err) {
				return err
			}
			return nil
		}
		drainErr := v.Drain(baseCtx)
		runErr := <-runErrCh
		if !okErr(drainErr) {
			return drainErr
		}
		if !okErr(runErr) {
			return runErr
		}
		return nil
	}, nil
}

func startAndPublish[I, O any](t *testing.T, v *projection.FencedView[I, O], pin string) func(useCancel bool) {
	t.Helper()
	stopE, err := startAndPublishE(t.Context(), v, pin)
	if err != nil {
		t.Fatal(err)
	}
	return func(useCancel bool) {
		t.Helper()
		if err := stopE(useCancel, false); err != nil {
			t.Fatal(err)
		}
	}
}

func driveTransientView[I, O any](baseCtx context.Context, v *projection.FencedView[I, O], pin string, useCancel, allowRevoked bool, waitBeforeStop <-chan struct{}) error {
	runCtx, cancel := context.WithCancel(baseCtx)
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- v.Run(runCtx) }()
	v.Approve(pin)
	if waitBeforeStop != nil {
		<-waitBeforeStop
	}
	var drainErr error
	if useCancel {
		cancel()
	} else {
		if drainErr = v.Drain(baseCtx); drainErr != nil && drainErr.Error() == "mater: Run has not started" {
			cancel()
			drainErr = nil
		}
	}
	runErr := <-runErrCh
	okErr := func(e error) bool {
		return e == nil || errors.Is(e, context.Canceled) || (allowRevoked && errors.Is(e, memory.ErrRevoked))
	}
	if !okErr(drainErr) {
		return drainErr
	}
	if !okErr(runErr) {
		return runErr
	}
	return nil
}

// R1: 10,000 started-view lifecycle cycles (Drain + cancel) + 1,000 unstarted double-Close views.
func TestInvalidationLifecycle10000Cycles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hub := projection.NewInvalidationHub[string]()
		limits := defaultLimits()
		limits.Reconcile = time.Hour

		load := func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			return "val:" + pin, len(pin) + 4, nil
		}
		decide := func(in string) (string, error) { return in, nil }

		const startedCycles = 10_000
		for i := range startedCycles {
			v, err := projection.NewFenced(validScope(), limits, load, decide)
			if err != nil {
				t.Fatalf("cycle %d NewFenced: %v", i, err)
			}
			projection.AttachToHub(hub, "scope-a", v)
			stop := startAndPublish(t, v, "pin-a")
			stop(i%2 == 1)
		}
		if got := hub.Count(); got != 0 {
			t.Fatalf("hub.Count() after %d started cycles = %d, want 0", startedCycles, got)
		}

		const unstartedCycles = 1_000
		for i := range unstartedCycles {
			v, err := projection.NewFenced(validScope(), limits, load, decide)
			if err != nil {
				t.Fatalf("unstarted %d NewFenced: %v", i, err)
			}
			projection.AttachToHub(hub, "scope-a", v)
			if err := v.Drain(t.Context()); err == nil || err.Error() != "mater: Run has not started" {
				t.Fatalf("unstarted %d Drain = %v, want Run has not started", i, err)
			}
			if err := v.Close(); err != nil {
				t.Fatalf("unstarted %d Close #1: %v", i, err)
			}
			if err := v.Close(); err != nil {
				t.Fatalf("unstarted %d Close #2: %v", i, err)
			}
			v.Approve("pin-a")
			if got, ok := v.Current(); ok || got != "" {
				t.Fatalf("unstarted %d post-Close Current() = (%q, %v), want (\"\", false)", i, got, ok)
			}
		}
		if got := hub.Count(); got != 0 {
			t.Fatalf("hub.Count() after %d unstarted Close cycles = %d, want 0", unstartedCycles, got)
		}
	})
}

// R3: Scoped isolation, partial-scope wildcard, and empty-purpose soundness.
func TestInvalidationScopedIsolationAndEmptyPurpose(t *testing.T) {
	hub := projection.NewInvalidationHub[memory.Audience]()
	limits := defaultLimits()
	limits.Reconcile = time.Hour

	newView := func(aud memory.Audience) *projection.FencedView[string, string] {
		v, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			return aud.Principal + ":" + pin, len(pin) + len(aud.Principal) + 1, nil
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced: %v", err)
		}
		projection.AttachToHub(hub, aud, v)
		return v
	}

	audA := memory.Audience{Tenant: "demo", Subject: "ada", Principal: "alice", Conversation: "release", Purpose: "release"}
	audB := memory.Audience{Tenant: "demo", Subject: "ada", Principal: "bob", Conversation: "release", Purpose: "release"}
	audAudit := memory.Audience{Tenant: "demo", Subject: "ada", Principal: "alice", Conversation: "release", Purpose: "audit"}

	vA := newView(audA)
	vB := newView(audB)
	vAudit := newView(audAudit)

	var watcherCalls atomic.Int32
	watcherSub := hub.Subscribe(memory.Audience{Tenant: "demo", Subject: "ada"}, func() {
		watcherCalls.Add(1)
	})

	stopA := startAndPublish(t, vA, "pin-1")
	stopB := startAndPublish(t, vB, "pin-1")
	stopAudit := startAndPublish(t, vAudit, "pin-1")

	hub.Invalidate(soundScopeMatch(memory.Revocation{
		ID: "rev-r3", Tenant: "demo", Subject: "ada", Principal: "alice", Purpose: "release", SourceID: "src-sec",
	}))

	if _, ok := vA.Current(); ok {
		t.Fatal("R3: vA must be invalidated")
	}
	if _, ok := vAudit.Current(); ok {
		t.Fatal("R3: vAudit must be invalidated (empty-purpose soundness)")
	}
	if got := watcherCalls.Load(); got != 1 {
		t.Fatalf("R3: partial-scope watcher calls = %d, want 1", got)
	}
	if val, ok := vB.Current(); !ok || val != "bob:pin-1" {
		t.Fatalf("R3: disjoint vB Current() = (%q, %v), want (bob:pin-1, true)", val, ok)
	}

	stopA(false)
	stopB(false)
	stopAudit(false)
	if got := hub.Count(); got != 1 {
		t.Fatalf("R3: hub.Count() after draining 3 views = %d, want 1 (raw watcher still attached)", got)
	}
	watcherSub.Detach()
	watcherSub.Detach()
	if got := hub.Count(); got != 0 {
		t.Fatalf("R3: hub.Count() after watcher double Detach = %d, want 0", got)
	}
}

// R4a & R4b: Paused loader (Next epoch fence) + Post-Next/Pre-Commit pause (Commit fence) with same-pin re-approve.
func TestInvalidationPausedLoadAndPostNextCommitFence(t *testing.T) {
	t.Run("R4a_in_loader_epoch_fence", func(t *testing.T) {
		hub := projection.NewInvalidationHub[string]()
		limits := defaultLimits()
		limits.Reconcile = time.Hour

		afterLoad := make(chan struct{}, 1)
		releaseLoad := make(chan struct{})
		pubCh := make(chan string, 4)
		var loadCalls, decideCalls atomic.Int32
		var revoked atomic.Bool

		v, err := projection.NewFencedWithHooks(validScope(), limits, projection.FencedOptions[string]{
			OnPublish: func(_ mater.Guard, val string) { pubCh <- val },
		}, func(ctx context.Context, pin string, _ mater.Limits) (string, int, error) {
			c := loadCalls.Add(1)
			isRev := revoked.Load()
			if c == 1 {
				afterLoad <- struct{}{}
				select {
				case <-releaseLoad:
				case <-ctx.Done():
					return "", 0, ctx.Err()
				}
			}
			if isRev {
				return "post-revoke:" + pin, len(pin) + 12, nil
			}
			return "pre-revoke:" + pin, len(pin) + 11, nil
		}, func(in string) (string, error) {
			decideCalls.Add(1)
			return in, nil
		})
		if err != nil {
			t.Fatalf("NewFencedWithHooks: %v", err)
		}
		projection.AttachToHub(hub, "k", v)

		runErr := make(chan error, 1)
		go func() { runErr <- v.Run(t.Context()) }()
		v.Approve("same-pin")

		select {
		case <-afterLoad:
		case err := <-runErr:
			t.Fatalf("Run exited early: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pass 1 loader")
		}

		// Revoke (preserving same pin) then re-approve same pin before releasing pass 1.
		revoked.Store(true)
		hub.Invalidate(nil)
		v.Approve("same-pin")
		close(releaseLoad)

		select {
		case pub := <-pubCh:
			if pub != "post-revoke:same-pin" {
				t.Fatalf("R4a: published %q, want post-revoke:same-pin", pub)
			}
		case err := <-runErr:
			t.Fatalf("Run exited before pass 2 publish: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pass 2 publish")
		}
		if got := decideCalls.Load(); got != 1 {
			t.Fatalf("R4a: decideCalls = %d, want 1 (stale pass 1 discarded in Next before decide)", got)
		}
		if err := v.Drain(t.Context()); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := hub.Count(); got != 0 {
			t.Fatalf("R4a: hub.Count() = %d, want 0", got)
		}
	})

	t.Run("R4b_post_next_pre_commit_fence", func(t *testing.T) {
		hub := projection.NewInvalidationHub[string]()
		limits := defaultLimits()
		limits.Reconcile = time.Hour
		limits.StaleRetries = 2

		// Run-driven view paused in decide (after Next returned, before Commit).
		inDecide := make(chan struct{}, 1)
		releaseDecide := make(chan struct{})
		pubCh := make(chan string, 4)
		var passNum atomic.Int32
		var revoked atomic.Bool

		v, err := projection.NewFencedWithHooks(validScope(), limits, projection.FencedOptions[string]{
			OnPublish: func(_ mater.Guard, val string) { pubCh <- val },
		}, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			if revoked.Load() {
				return "post-revoke:" + pin, len(pin) + 12, nil
			}
			return "pre-revoke:" + pin, len(pin) + 11, nil
		}, func(in string) (string, error) {
			if passNum.Add(1) == 1 {
				inDecide <- struct{}{}
				<-releaseDecide
			}
			return in, nil
		})
		if err != nil {
			t.Fatalf("NewFencedWithHooks: %v", err)
		}
		projection.AttachToHub(hub, "k", v)

		runErr := make(chan error, 1)
		go func() { runErr <- v.Run(t.Context()) }()
		v.Approve("same-pin")

		select {
		case <-inDecide:
		case err := <-runErr:
			t.Fatalf("Run exited early: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for decide barrier")
		}

		revoked.Store(true)
		hub.Invalidate(nil)
		v.Approve("same-pin")
		close(releaseDecide)

		select {
		case pub := <-pubCh:
			if pub != "post-revoke:same-pin" {
				t.Fatalf("R4b: published %q, want post-revoke:same-pin", pub)
			}
		case err := <-runErr:
			t.Fatalf("Run exited before publish: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for post-revoke publish")
		}
		if err := v.Drain(t.Context()); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("Run: %v", err)
		}

		// Manual vDirect: Recover -> Next -> Invalidate -> Approve(same-pin) -> Commit(Stale) -> Release -> Close.
		vDirect, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			return "direct:" + pin, len(pin) + 7, nil
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced vDirect: %v", err)
		}
		projection.AttachToHub(hub, "k", vDirect)
		epoch, err := vDirect.Recover(t.Context(), validScope())
		if err != nil {
			t.Fatalf("vDirect.Recover: %v", err)
		}
		owner := mater.Owner{Scope: validScope(), Epoch: epoch}
		vDirect.ApproveSilent("same-pin")
		snap, ready, err := vDirect.Next(t.Context(), owner, limits)
		if err != nil || !ready {
			t.Fatalf("vDirect.Next = (ready=%v, err=%v), want (true, nil)", ready, err)
		}
		hub.Invalidate(nil)
		vDirect.ApproveSilent("same-pin")
		res, err := vDirect.Commit(t.Context(), snap.Guard, "stale-pre-revoke")
		if err != nil || res.Status != mater.Stale {
			t.Fatalf("vDirect.Commit(stale) = (%+v, %v), want Stale", res, err)
		}
		if _, ok := vDirect.Current(); ok {
			t.Fatal("vDirect.Current() after stale Commit must be false")
		}
		if err := vDirect.Release(t.Context(), owner); err != nil {
			t.Fatalf("vDirect.Release: %v", err)
		}
		if err := vDirect.Close(); err != nil {
			t.Fatalf("vDirect.Close: %v", err)
		}
		if got := hub.Count(); got != 0 {
			t.Fatalf("R4b: hub.Count() = %d, want 0", got)
		}
	})
}

// R5: Mid-load revoke before upstream read preserves live View.Run for both ErrRevoked and err==nil empty-claim snapshots.
func TestInvalidationMidLoadRevokePreservesLiveRun(t *testing.T) {
	for _, tc := range []struct {
		name      string
		returnErr error
	}{
		{name: "broad_err_revoked", returnErr: memory.ErrRevoked},
		{name: "item_empty_claim_nil_err", returnErr: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hub := projection.NewInvalidationHub[string]()
				limits := defaultLimits()
				limits.Reconcile = time.Hour

				beforeLoad := make(chan struct{}, 1)
				releaseLoad := make(chan struct{})
				var loadCalls, decideCalls atomic.Int32
				var revoked atomic.Bool

				v, err := projection.NewFenced(validScope(), limits, func(ctx context.Context, pin string, _ mater.Limits) (string, int, error) {
					if loadCalls.Add(1) == 1 {
						beforeLoad <- struct{}{}
						select {
						case <-releaseLoad:
						case <-ctx.Done():
							return "", 0, ctx.Err()
						}
					}
					if revoked.Load() && pin == "pin-revoked" {
						if tc.returnErr != nil {
							return "", 0, tc.returnErr
						}
						return "", 0, nil // empty claim snapshot; would fail decide if not discarded
					}
					return "clean:" + pin, len(pin) + 6, nil
				}, func(in string) (string, error) {
					decideCalls.Add(1)
					if in == "" {
						return "", errors.New("decide: empty claim")
					}
					return in, nil
				})
				if err != nil {
					t.Fatalf("NewFenced: %v", err)
				}
				projection.AttachToHub(hub, "k", v)

				runErr := make(chan error, 1)
				go func() { runErr <- v.Run(t.Context()) }()
				v.Approve("pin-revoked")

				<-beforeLoad
				revoked.Store(true)
				hub.Invalidate(nil)
				close(releaseLoad)
				synctest.Wait()

				if _, ok := v.Current(); ok {
					t.Fatalf("R5/%s: Current() must be false after mid-load revoke", tc.name)
				}
				if v.State() != mater.StateReady {
					t.Fatalf("R5/%s: State = %v, want StateReady (Run must survive mid-load revoke)", tc.name, v.State())
				}
				if got := decideCalls.Load(); got != 0 {
					t.Fatalf("R5/%s: decideCalls = %d, want 0", tc.name, got)
				}
				// Verify same live Run goroutine can publish a subsequent clean pin.
				v.Approve("pin-clean")
				<-v.Published()
				if got, ok := v.Current(); !ok || got != "clean:pin-clean" {
					t.Fatalf("R5/%s: follow-up Current() = (%q, %v), want (clean:pin-clean, true)", tc.name, got, ok)
				}
				if err := v.Drain(t.Context()); err != nil {
					t.Fatalf("R5/%s Drain: %v", tc.name, err)
				}
				if err := <-runErr; err != nil {
					t.Fatalf("R5/%s Run: %v", tc.name, err)
				}
				if got := hub.Count(); got != 0 {
					t.Fatalf("R5/%s hub.Count() = %d, want 0", tc.name, got)
				}
			})
		})
	}
}

// R6: Between Prepare and dispatch: zero callbacks under locks, Current/Commit fence,
// new Next refusal (approvalEpoch preflight), and exact intermediate/final counts.
func TestInvalidationPrepareVsDispatchFenceAndLockFreeCallback(t *testing.T) {
	hub := projection.NewInvalidationHub[string]()
	limits := defaultLimits()
	limits.Reconcile = time.Hour

	// v1: started & published at epoch 0.
	v1, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		return "v1:" + pin, len(pin) + 3, nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatalf("v1 NewFenced: %v", err)
	}
	projection.AttachToHub(hub, "k", v1)
	stop1 := startAndPublish(t, v1, "pin-1")

	// v2: manual view with in-flight pre-revoke guard captured at epoch 0.
	v2, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		return "v2:" + pin, len(pin) + 3, nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatalf("v2 NewFenced: %v", err)
	}
	projection.AttachToHub(hub, "k", v2)
	ep2, err := v2.Recover(t.Context(), validScope())
	if err != nil {
		t.Fatalf("v2.Recover: %v", err)
	}
	owner2 := mater.Owner{Scope: validScope(), Epoch: ep2}
	v2.ApproveSilent("pin-1")
	snap2, ready2, err := v2.Next(t.Context(), owner2, limits)
	if err != nil || !ready2 {
		t.Fatalf("v2.Next = (%v, %v), want (true, nil)", ready2, err)
	}

	// v3: manual view approved at epoch 0 that has NOT called Next yet.
	var v3Loads atomic.Int32
	v3, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		v3Loads.Add(1)
		return "v3:" + pin, len(pin) + 3, nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatalf("v3 NewFenced: %v", err)
	}
	projection.AttachToHub(hub, "k", v3)
	ep3, err := v3.Recover(t.Context(), validScope())
	if err != nil {
		t.Fatalf("v3.Recover: %v", err)
	}
	owner3 := mater.Owner{Scope: validScope(), Epoch: ep3}
	v3.ApproveSilent("pin-1")

	// Raw callback #4 that re-enters hub.Count and hub.Subscribe during dispatch (proving zero locks held).
	var cbCalls atomic.Int32
	cbSub := hub.Subscribe("k", func() {
		cbCalls.Add(1)
		_ = hub.Count()
		tmp := hub.Subscribe("tmp", nil)
		tmp.Detach()
	})
	if got := hub.Count(); got != 4 {
		t.Fatalf("R6: initial hub.Count() = %d, want 4", got)
	}

	// Simulate FileStore disk-write window: Prepare runs (bumping sub.epoch 0->1),
	// then pauses BEFORE dispatch().
	diskEntered := make(chan struct{})
	diskRelease := make(chan struct{})
	revokeDone := make(chan struct{})
	go func() {
		dispatch := hub.Prepare(nil)
		close(diskEntered)
		<-diskRelease
		dispatch()
		dispatch() // verify idempotent second dispatch does not double-fire
		close(revokeDone)
	}()

	<-diskEntered
	// (a) v1.Current() is already (_, false) before dispatch runs.
	if got, ok := v1.Current(); ok {
		t.Fatalf("R6(a): v1.Current() before dispatch = (%q, %v), want (_, false)", got, ok)
	}
	// (b) v2.Commit(...) returns mater.Stale before dispatch runs.
	if res, err := v2.Commit(t.Context(), snap2.Guard, "stale-v2"); err != nil || res.Status != mater.Stale {
		t.Fatalf("R6(b): v2.Commit before dispatch = (%+v, %v), want Stale", res, err)
	}
	// (c) v3.Next(...) refuses to load (loadCalls==0, returns (zero, false, nil)) until explicit re-approval.
	if _, ready3, err := v3.Next(t.Context(), owner3, limits); err != nil || ready3 || v3Loads.Load() != 0 {
		t.Fatalf("R6(c): v3.Next before dispatch = (ready=%v, err=%v, loads=%d), want (false, nil, 0)", ready3, err, v3Loads.Load())
	}

	close(diskRelease)
	<-revokeDone
	if got := cbCalls.Load(); got != 1 {
		t.Fatalf("R6(d): callback calls = %d, want 1", got)
	}

	// Explicit re-approval on v3 refreshes approvalEpoch and permits loading.
	v3.ApproveSilent("pin-2")
	snap3, ready3, err := v3.Next(t.Context(), owner3, limits)
	if err != nil || !ready3 || v3Loads.Load() != 1 || snap3.Guard.Step == 0 {
		t.Fatalf("R6: v3.Next after re-approval = (ready=%v, err=%v, loads=%d, step=%d)", ready3, err, v3Loads.Load(), snap3.Guard.Step)
	}

	// (e) Drain/join v1 -> count == 3; then close v2, v3 and detach cb -> count == 0.
	stop1(false)
	if got := hub.Count(); got != 3 {
		t.Fatalf("R6(e): hub.Count() after draining v1 = %d, want 3", got)
	}
	_ = v2.Close()
	_ = v3.Close()
	cbSub.Detach()
	if got := hub.Count(); got != 0 {
		t.Fatalf("R6(e): hub.Count() after closing v2/v3 and detaching cb = %d, want 0", got)
	}
}

// R8a & R8b: Concurrent attach/detach/revoke/drain stress + deterministic pre-commit barrier regression check.
func TestInvalidationConcurrentStressAndPreCommitBarrier(t *testing.T) {
	t.Run("R8a_stress_race", func(t *testing.T) {
		for _, broad := range []bool{false, true} {
			name := "item_revoke"
			if broad {
				name = "broad_revoke"
			}
			t.Run(name, func(t *testing.T) {
				hub := projection.NewInvalidationHub[string]()
				limits := defaultLimits()
				limits.Reconcile = time.Hour
				limits.StaleRetries = 2
				var revoked atomic.Bool
				errCh := make(chan error, 256)

				makeView := func() *projection.FencedView[string, string] {
					v, err := projection.NewFencedWithHooks(validScope(), limits, projection.FencedOptions[string]{
						OnPublish: func(g mater.Guard, val string) {
							// Any pass fenced at Step > 0 started after revoked.Store(true)+Prepare.
							if g.Step > 0 && (broad || val == "initial:pin-1") {
								errCh <- fmt.Errorf("post-revoke publication at step %d: %q", g.Step, val)
							}
						},
					}, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
						if revoked.Load() {
							if broad {
								return "", 0, memory.ErrRevoked
							}
							return "surviving:" + pin, len(pin) + 10, nil
						}
						return "initial:" + pin, len(pin) + 8, nil
					}, func(in string) (string, error) {
						return in, nil
					})
					if err != nil {
						t.Fatalf("NewFencedWithHooks: %v", err)
					}
					projection.AttachToHub(hub, "k", v)
					return v
				}

				// Pre-start and publish views on the test goroutine BEFORE opening the race gate.
				const preStarted = 8
				views := make([]*projection.FencedView[string, string], preStarted)
				stops := make([]func(bool, bool) error, preStarted)
				for i := range preStarted {
					views[i] = makeView()
					stop, err := startAndPublishE(t.Context(), views[i], "pin-1")
					if err != nil {
						t.Fatalf("pre-start view %d: %v", i, err)
					}
					stops[i] = stop
				}

				startCh := make(chan struct{})
				var wg sync.WaitGroup

				// Workers racing pre-started views (approve/revoke/stop).
				for i := range preStarted {
					idx := i
					wg.Go(func() {
						<-startCh
						views[idx].Approve("pin-1")
						if idx%2 == 0 {
							views[idx].Approve("")
						}
						if err := stops[idx](idx%3 == 0, broad); err != nil {
							errCh <- fmt.Errorf("pre-started %d: %w", idx, err)
						}
					})
				}

				// Workers racing transient views via driveTransientView (never requiring Published).
				for i := range 12 {
					idx := i
					wg.Go(func() {
						<-startCh
						tv := makeView()
						if err := driveTransientView(t.Context(), tv, "pin-1", idx%2 == 0, broad, nil); err != nil {
							errCh <- fmt.Errorf("transient %d: %w", idx, err)
						}
					})
				}

				// Workers racing unstarted double-Close views.
				for i := range 8 {
					idx := i
					wg.Go(func() {
						<-startCh
						uv := makeView()
						uv.Approve("pin-1")
						if err := uv.Close(); err != nil {
							errCh <- fmt.Errorf("unstarted %d close 1: %w", idx, err)
						}
						if err := uv.Close(); err != nil {
							errCh <- fmt.Errorf("unstarted %d close 2: %w", idx, err)
						}
					})
				}

				// Revoker goroutines.
				for range 3 {
					wg.Go(func() {
						<-startCh
						revoked.Store(true)
						hub.Invalidate(nil)
						for j := range preStarted {
							if val, ok := views[j].Current(); ok && (broad || val == "initial:pin-1") {
								errCh <- fmt.Errorf("view %d Current() observed revoked value %q after Invalidate", j, val)
							}
						}
					})
				}

				close(startCh)
				wg.Wait()
				close(errCh)

				for err := range errCh {
					t.Errorf("R8a/%s worker error: %v", name, err)
				}
				if got := hub.Count(); got != 0 {
					t.Fatalf("R8a/%s hub.Count() = %d, want 0", name, got)
				}
			})
		}
	})

	t.Run("R8b_pre_commit_barrier", func(t *testing.T) {
		hub := projection.NewInvalidationHub[string]()
		limits := defaultLimits()
		limits.Reconcile = time.Hour

		afterLoad := make(chan struct{}, 1)
		releaseLoad := make(chan struct{})
		readyToStop := make(chan struct{})

		v, err := projection.NewFenced(validScope(), limits, func(ctx context.Context, pin string, _ mater.Limits) (string, int, error) {
			afterLoad <- struct{}{}
			select {
			case <-releaseLoad:
			case <-ctx.Done():
				return "", 0, ctx.Err()
			}
			return "pre-revoke:" + pin, len(pin) + 11, nil
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced: %v", err)
		}
		projection.AttachToHub(hub, "k", v)

		done := make(chan error, 1)
		go func() {
			done <- driveTransientView(t.Context(), v, "pin-1", false, true, readyToStop)
		}()

		<-afterLoad
		hub.Invalidate(nil)
		close(releaseLoad)
		close(readyToStop)

		if err := <-done; err != nil {
			t.Fatalf("R8b driveTransientView: %v", err)
		}
		if _, ok := v.Current(); ok {
			t.Fatal("R8b: Current() must be false after pre-commit revoke")
		}
		if got := hub.Count(); got != 0 {
			t.Fatalf("R8b: hub.Count() = %d, want 0", got)
		}
	})
}

// Verify FencedView preserves TestNextBoundsAndLockFreeLoader ABA parity, stale superseded-pin
// error discard + resignal, and AttachInvalidation edge cases (re-attach, attach-after-Close/Stop).
func TestFencedViewABABoundsAndAttachmentEdgeCases(t *testing.T) {
	limits := defaultLimits()
	limits.Reconcile = time.Hour

	t.Run("ABA_and_bounds_parity", func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		v, err := projection.NewFenced(validScope(), limits, func(ctx context.Context, pin string, lim mater.Limits) (string, int, error) {
			switch pin {
			case "oversize":
				return "huge", lim.MaxBytes + 1, nil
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
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced: %v", err)
		}
		epoch, err := v.Recover(t.Context(), validScope())
		if err != nil {
			t.Fatalf("Recover: %v", err)
		}
		owner := mater.Owner{Scope: validScope(), Epoch: epoch}

		v.ApproveSilent("block")
		nextDone := make(chan error, 1)
		var snap mater.Snapshot[string]
		var ready bool
		go func() {
			var nerr error
			snap, ready, nerr = v.Next(t.Context(), owner, limits)
			nextDone <- nerr
		}()
		<-entered
		// A -> B -> A without invalidation epoch bump: Next returns ready=true, Commit returns Stale.
		v.ApproveSilent("other")
		v.ApproveSilent("block")
		close(release)
		if err := <-nextDone; err != nil || !ready {
			t.Fatalf("Next(ABA) = (ready=%v, err=%v), want (true, nil)", ready, err)
		}
		if res, err := v.Commit(t.Context(), snap.Guard, "stale"); err != nil || res.Status != mater.Stale {
			t.Fatalf("Commit(ABA stale) = (%+v, %v), want Stale", res, err)
		}

		for _, pin := range []string{"oversize", "negative"} {
			v.ApproveSilent(pin)
			if _, _, err := v.Next(t.Context(), owner, limits); err == nil {
				t.Errorf("Next(%s) = nil error, want bounds error", pin)
			}
		}

		v.ApproveSilent("fresh")
		fsnap, fok, err := v.Next(t.Context(), owner, limits)
		if err != nil || !fok {
			t.Fatalf("Next(fresh) = (%v, %v)", fok, err)
		}
		if res, err := v.Commit(t.Context(), fsnap.Guard, "out"); err != nil || res.Status != mater.Applied {
			t.Fatalf("Commit(fresh) = (%+v, %v), want Applied", res, err)
		}
		if res, err := v.Commit(t.Context(), fsnap.Guard, "dup"); err != nil || res.Status != mater.AlreadyApplied {
			t.Fatalf("Commit(dup) = (%+v, %v), want AlreadyApplied", res, err)
		}
		if err := v.Release(t.Context(), owner); err != nil {
			t.Fatalf("Release: %v", err)
		}
	})

	t.Run("superseded_loader_error_resignals_fresh_pin", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered, release := make(chan struct{}, 1), make(chan struct{})
			v, err := projection.NewFenced(validScope(), limits, func(ctx context.Context, pin string, _ mater.Limits) (string, int, error) {
				if pin == "pin-err" {
					entered <- struct{}{}
					<-release
					return "", 0, errors.New("transient stale pin error")
				}
				return "ok:" + pin, len(pin) + 3, nil
			}, func(in string) (string, error) { return in, nil })
			if err != nil {
				t.Fatalf("NewFenced: %v", err)
			}
			runErr := make(chan error, 1)
			go func() { runErr <- v.Run(t.Context()) }()
			v.Approve("pin-err")
			<-entered
			// Supersede pin-err with pin-ok while pin-err is blocked.
			v.Approve("pin-ok")
			close(release)
			<-v.Published()
			if got, ok := v.Current(); !ok || got != "ok:pin-ok" {
				t.Fatalf("Current() = (%q, %v), want (ok:pin-ok, true)", got, ok)
			}
			if err := v.Drain(t.Context()); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if err := <-runErr; err != nil {
				t.Fatalf("Run: %v", err)
			}
		})
	})

	t.Run("attach_reattach_and_attach_after_close_or_stop", func(t *testing.T) {
		hub := projection.NewInvalidationHub[string]()
		v, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			return pin, len(pin), nil
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced: %v", err)
		}
		sub1 := projection.AttachToHub(hub, "k1", v)
		if hub.Count() != 1 || sub1.Detached() {
			t.Fatalf("after first attach: count=%d detached=%v", hub.Count(), sub1.Detached())
		}
		// Replacing attachment detaches previous subscription automatically.
		sub2 := projection.AttachToHub(hub, "k2", v)
		if hub.Count() != 1 || !sub1.Detached() || sub2.Detached() {
			t.Fatalf("after re-attach: count=%d sub1=%v sub2=%v", hub.Count(), sub1.Detached(), sub2.Detached())
		}
		if err := v.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if hub.Count() != 0 || !sub2.Detached() {
			t.Fatalf("after Close: count=%d sub2=%v", hub.Count(), sub2.Detached())
		}
		// Recover fails closed after Close.
		if _, err := v.Recover(t.Context(), validScope()); err == nil {
			t.Fatal("Recover after Close succeeded, want error")
		}
		// Attaching after Close detaches immediately without leaking.
		sub3 := projection.AttachToHub(hub, "k3", v)
		if hub.Count() != 0 || !sub3.Detached() {
			t.Fatalf("after attach-post-Close: count=%d sub3=%v", hub.Count(), sub3.Detached())
		}
		// Constructor validation failures (TryValidateInit and mater.NewWithOptions) detach opts.Detach cleanly.
		subFail1 := hub.Subscribe("k-fail1", nil)
		if _, err := projection.NewFencedWithHooks(validScope(), limits, projection.FencedOptions[string]{
			Epoch: subFail1.Epoch, Detach: subFail1.Detach,
		}, nil, func(in string) (string, error) { return in, nil }); err == nil {
			t.Fatal("NewFencedWithHooks(nil load) succeeded, want error")
		}
		if hub.Count() != 0 || !subFail1.Detached() {
			t.Fatalf("after TryValidateInit fail: count=%d detached=%v", hub.Count(), subFail1.Detached())
		}
		subFail2 := hub.Subscribe("k-fail2", nil)
		badLimits := limits
		badLimits.MaxBytes = 0
		if _, err := projection.NewFencedWithHooks(validScope(), badLimits, projection.FencedOptions[string]{
			Epoch: subFail2.Epoch, Detach: subFail2.Detach,
		}, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			return pin, len(pin), nil
		}, func(in string) (string, error) { return in, nil }); err == nil {
			t.Fatal("NewFencedWithHooks(bad limits) succeeded, want error")
		}
		if hub.Count() != 0 || !subFail2.Detached() {
			t.Fatalf("after mater.NewWithOptions fail: count=%d detached=%v", hub.Count(), subFail2.Detached())
		}
	})

	// Regression for @vl-oai-2 m_life_v3 gen-1 dissent:
	// attach A -> Approve(P) -> A.Prepare(nil) -> reattach B -> dispatch A -> Next MUST NOT load P until explicit Approve.
	t.Run("prepare_reattach_dispatch_refuses_load_until_approve", func(t *testing.T) {
		hubA := projection.NewInvalidationHub[string]()
		hubB := projection.NewInvalidationHub[string]()
		var loads atomic.Int32

		v, err := projection.NewFenced(validScope(), limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			loads.Add(1)
			return "loaded:" + pin, len(pin) + 7, nil
		}, func(in string) (string, error) { return in, nil })
		if err != nil {
			t.Fatalf("NewFenced: %v", err)
		}
		subA := projection.AttachToHub(hubA, "scope-a", v)
		ep, err := v.Recover(t.Context(), validScope())
		if err != nil {
			t.Fatalf("Recover: %v", err)
		}
		owner := mater.Owner{Scope: validScope(), Epoch: ep}

		// Approve P under hubA, then advance hubA epoch via Prepare BEFORE dispatch.
		v.ApproveSilent("pin-revoked")
		dispatchA := hubA.Prepare(nil)

		// Reattach to fresh hubB (epoch 0) before dispatchA runs, then run dispatchA (subA detached).
		subB := projection.AttachToHub(hubB, "scope-b", v)
		if !subA.Detached() || hubA.Count() != 0 || hubB.Count() != 1 || subB.Detached() {
			t.Fatalf("after reattach: subA.Detached=%v hubA=%d hubB=%d subB.Detached=%v", subA.Detached(), hubA.Count(), hubB.Count(), subB.Detached())
		}
		dispatchA()

		// Next must refuse to load revoked P without explicit re-approval under hubB.
		if _, ready, err := v.Next(t.Context(), owner, limits); err != nil || ready || loads.Load() != 0 {
			t.Fatalf("Next after Prepare->reattach->dispatch = (ready=%v, err=%v, loads=%d), want (false, nil, 0)", ready, err, loads.Load())
		}
		if _, ok := v.Current(); ok {
			t.Fatal("Current() must be false before explicit re-approval under hubB")
		}

		// Explicit Approve under hubB loads and commits cleanly.
		v.ApproveSilent("pin-fresh")
		snap, ready, err := v.Next(t.Context(), owner, limits)
		if err != nil || !ready || loads.Load() != 1 {
			t.Fatalf("Next after explicit Approve under hubB = (ready=%v, err=%v, loads=%d), want (true, nil, 1)", ready, err, loads.Load())
		}
		if res, err := v.Commit(t.Context(), snap.Guard, snap.Input); err != nil || res.Status != mater.Applied {
			t.Fatalf("Commit after explicit Approve = (%+v, %v), want Applied", res, err)
		}
		if got, ok := v.Current(); !ok || got != "loaded:pin-fresh" {
			t.Fatalf("Current() = (%q, %v), want (loaded:pin-fresh, true)", got, ok)
		}
		if err := v.Release(t.Context(), owner); err != nil {
			t.Fatalf("Release: %v", err)
		}
		if err := v.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if hubA.Count() != 0 || hubB.Count() != 0 {
			t.Fatalf("final counts: hubA=%d hubB=%d, want 0/0", hubA.Count(), hubB.Count())
		}
	})

	// Mid-load Prepare -> reattach to fresh hubB (also epoch 0) must discard pass 1 before decide via attachGen.
	t.Run("prepare_reattach_mid_load_discards_before_decide", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			hubA := projection.NewInvalidationHub[string]()
			hubB := projection.NewInvalidationHub[string]()
			entered := make(chan struct{}, 1)
			release := make(chan struct{})
			var loadCalls, decideCalls atomic.Int32

			v, err := projection.NewFenced(validScope(), limits, func(ctx context.Context, pin string, _ mater.Limits) (string, int, error) {
				if loadCalls.Add(1) == 1 {
					entered <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
						return "", 0, ctx.Err()
					}
					return "", 0, nil // empty-claim snapshot that would fail decide if not discarded
				}
				return "fresh:" + pin, len(pin) + 6, nil
			}, func(in string) (string, error) {
				decideCalls.Add(1)
				if in == "" {
					return "", errors.New("decide: empty claim from stale attachment")
				}
				return in, nil
			})
			if err != nil {
				t.Fatalf("NewFenced: %v", err)
			}
			projection.AttachToHub(hubA, "scope-a", v)

			runErr := make(chan error, 1)
			go func() { runErr <- v.Run(t.Context()) }()
			v.Approve("pin-revoked")

			<-entered
			dispatchA := hubA.Prepare(nil)
			projection.AttachToHub(hubB, "scope-b", v)
			dispatchA()
			close(release)
			synctest.Wait()

			if decideCalls.Load() != 0 {
				t.Fatalf("decideCalls = %d, want 0 (stale pass 1 must discard before decide via attachGen)", decideCalls.Load())
			}
			if _, ok := v.Current(); ok {
				t.Fatal("Current() must be false after mid-load Prepare->reattach")
			}
			if v.State() != mater.StateReady {
				t.Fatalf("State = %v, want StateReady", v.State())
			}

			// Explicit re-approval under hubB publishes cleanly on the same live Run goroutine.
			v.Approve("pin-b")
			<-v.Published()
			if got, ok := v.Current(); !ok || got != "fresh:pin-b" {
				t.Fatalf("Current() = (%q, %v), want (fresh:pin-b, true)", got, ok)
			}
			if err := v.Drain(t.Context()); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if err := <-runErr; err != nil {
				t.Fatalf("Run: %v", err)
			}
			if hubA.Count() != 0 || hubB.Count() != 0 {
				t.Fatalf("final counts: hubA=%d hubB=%d, want 0/0", hubA.Count(), hubB.Count())
			}
		})
	})
}
