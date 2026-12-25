package contracttest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
)

// InvalidationView extends ProjectionView with explicit idempotent Close for
// unstarted and drained views tested by ProjectionInvalidation (P05-P10).
type InvalidationView interface {
	ProjectionView
	// Close synchronously invalidates any cached publication, ignores future
	// approvals, and idempotently detaches any registered invalidation hook.
	Close() error
}

// PassGuardEvent records one pass's captured guard metadata observed by
// ProjectionInvalidationHooks.OnPassGuard.
type PassGuardEvent struct {
	Pin   string
	Call  int
	Guard mater.Guard
}

// PublishEvent records one committed Applied publication observed by
// ProjectionInvalidationHooks.OnPublish.
type PublishEvent struct {
	Pin         string
	Value       string
	Unavailable bool
	Guard       mater.Guard
}

// ProjectionInvalidationHooks injects deterministic loader barriers, error and
// bounds faults, lifecycle observers, and explicit per-pass guard/publication
// callbacks into views tested by ProjectionInvalidation (P05-P10).
type ProjectionInvalidationHooks struct {
	ProjectionHooks
	// BlockLoadCall selects the 1-indexed loader call to pause (defaults to 1
	// when BlockLoadOnce != nil).
	BlockLoadCall int
	// BlockBeforeRead pauses the loader before reading upstream state when
	// true; when false, the loader reads upstream state first, signals
	// LoadOnceReady, and waits on BlockLoadOnce.
	BlockBeforeRead bool
	// LoadOnceReady is signaled (non-blocking) when BlockLoadCall reaches its
	// pause barrier.
	LoadOnceReady chan<- struct{}
	// BlockLoadOnce is closed by the test to release the paused loader (the
	// loader must also select on ctx.Done()).
	BlockLoadOnce <-chan struct{}
	// Clock supplies an optional deterministic mater.Clock.
	Clock mater.Clock
	// OnTransition observes ordered lifecycle state transitions.
	OnTransition func(mater.LifecycleState)
	// OnLoad observes every loader invocation with (pin, 1-indexed call).
	OnLoad func(pin string, call int)
	// OnPassGuard observes each pass's captured guard outside view locks.
	OnPassGuard func(PassGuardEvent)
	// OnPublish observes each committed Applied publication outside view locks
	// so conformance checks verify publication ordering and zero stale publish
	// deterministically without polling or time.Sleep.
	OnPublish func(PublishEvent)
	// DynamicPinValue optionally returns per-call (value, ok) for ABA checks.
	DynamicPinValue func(pin string, call int) (string, bool)
	// OversizePins maps pin -> reported byte size (> MaxBytes or < 0).
	OversizePins map[string]int
	// LoadErrPins maps pin -> injected loader error.
	LoadErrPins map[string]error
	// DecideErrPins maps pin -> injected reducer error.
	DecideErrPins map[string]error
}

// EngineInvalidationFixture binds one shared memory.Engine and scoped
// invalidation plane for P08-P10 so multi-view isolation, scoped observer
// registration/unsubscribe, and detach cleanup share the same backing state.
type EngineInvalidationFixture struct {
	// Engine is the shared backing memory.Engine for all views and observers. Required.
	Engine memory.Engine
	// View is the primary attached view bound to defaultScope. Required.
	View InvalidationView
	// Revoke triggers a scoped revocation on the shared Engine and invalidation plane. Required.
	Revoke func(memory.Revocation) error
	// AttachView creates and attaches an additional view on the SAME shared
	// backing Engine and invalidation plane for scope. Required.
	AttachView func(t *testing.T, scope memory.Audience, hooks ProjectionInvalidationHooks) InvalidationView
	// SubscribeObserver registers a raw scoped invalidation observer on the
	// SAME shared invalidation plane, returning a lock-free epoch reader
	// (optional) and an idempotent unsubscribe callback. Required.
	SubscribeObserver func(scope memory.Audience, onInvalidate func()) (epoch func() uint64, unsubscribe func())
	// AttachedCount returns the exact live count of attached views and raw
	// observers on the shared invalidation plane. Required (never optional).
	AttachedCount func() int
}

// ProjectionInvalidationHarness constructs standalone views (P05-P07) and
// shared engine-backed invalidation fixtures (P08-P10).
type ProjectionInvalidationHarness struct {
	// NewView constructs a standalone InvalidationView honoring hooks. Required (P05-P07).
	NewView func(t *testing.T, hooks ProjectionInvalidationHooks) InvalidationView
	// NewEngineFixture constructs one shared backing Engine + scoped invalidation
	// plane + primary view bound to defaultScope. Required (P08-P10).
	NewEngineFixture func(t *testing.T, defaultScope memory.Audience, hooks ProjectionInvalidationHooks) EngineInvalidationFixture
}

// ProjectionInvalidation runs the 6 additive projection lifecycle, scoping,
// detach, and in-flight invalidation conformance checks (P05-P10) without
// modifying any of the 53 existing conformance checks.
//
// All synchronization uses deterministic channels and barriers (zero time.Sleep).
func ProjectionInvalidation(t *testing.T, h ProjectionInvalidationHarness) {
	t.Helper()
	if h.NewView == nil {
		t.Fatal("contracttest.ProjectionInvalidation: ProjectionInvalidationHarness.NewView is required")
	}
	if h.NewEngineFixture == nil {
		t.Fatal("contracttest.ProjectionInvalidation: ProjectionInvalidationHarness.NewEngineFixture is required")
	}

	const waitLimit = 5 * time.Second
	baseLimits := mater.Limits{
		MaxItems:     16,
		MaxBytes:     4096,
		PassTimeout:  2 * time.Second,
		Reconcile:    time.Hour,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	startView := func(ctx context.Context, v mater.Ada) (<-chan error, context.CancelFunc) {
		runCtx, cancel := context.WithCancel(ctx)
		ch := make(chan error, 1)
		go func() { ch <- v.Run(runCtx) }()
		return ch, cancel
	}
	awaitChan := func(t *testing.T, label string, ch <-chan struct{}, runErr <-chan error) {
		t.Helper()
		select {
		case <-ch:
		case err := <-runErr:
			t.Fatalf("%s: Run exited early: %v", label, err)
		case <-time.After(waitLimit):
			t.Fatalf("%s: timed out waiting for barrier", label)
		}
	}
	awaitPublish := func(t *testing.T, label string, pubCh <-chan PublishEvent, runErr <-chan error) PublishEvent {
		t.Helper()
		select {
		case ev := <-pubCh:
			return ev
		case err := <-runErr:
			t.Fatalf("%s: Run exited before publish: %v", label, err)
		case <-time.After(waitLimit):
			t.Fatalf("%s: timed out waiting for OnPublish", label)
		}
		return PublishEvent{}
	}
	drainView := func(t *testing.T, label string, v mater.Ada, runErr <-chan error, cancel context.CancelFunc) {
		t.Helper()
		defer cancel()
		if err := v.Drain(t.Context()); err != nil {
			t.Fatalf("%s: Drain failed: %v", label, err)
		}
		select {
		case err := <-runErr:
			if err != nil {
				t.Fatalf("%s: Run returned error: %v", label, err)
			}
		case <-time.After(waitLimit):
			t.Fatalf("%s: timed out joining Run after Drain", label)
		}
	}
	validateFixture := func(t *testing.T, label string, fix EngineInvalidationFixture) {
		t.Helper()
		if fix.Engine == nil || fix.View == nil || fix.Revoke == nil || fix.AttachView == nil || fix.SubscribeObserver == nil || fix.AttachedCount == nil {
			t.Fatalf("%s: EngineInvalidationFixture requires non-nil Engine, View, Revoke, AttachView, SubscribeObserver, and AttachedCount", label)
		}
	}

	primaryEntry := memory.SourceEntry{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal",
		Role: memory.RolePrimary, Writer: "writer-alpha", Required: true,
	}
	sourceKey := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
	makeManifest := func(tenant, subject, policy string) memory.SourceManifest {
		return memory.SourceManifest{
			ManifestID: "manifest-" + policy, Tenant: tenant, Subject: subject,
			PolicyRevision: policy, CreatedAt: baseTime, Sources: []memory.SourceEntry{primaryEntry},
		}
	}
	makeRec := func(rk, lid string, seq uint64, principal, conv, purpose, body string, labels ...string) memory.SourceRecord {
		return memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: rk, LogicalID: lid, Version: 1, Seq: seq, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: principal, Conversation: conv, Purpose: purpose,
			Author: "editor", Attribution: memory.AttributionSelf, Body: body, AccessLabels: labels,
			EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
		}
	}

	// P05: Lock-free loader, ABA (A -> B -> A) revision fencing, and per-pass guard/publish callbacks.
	t.Run("P05", func(t *testing.T) {
		ready, unblock := make(chan struct{}, 1), make(chan struct{})
		pubCh := make(chan PublishEvent, 8)
		var mu sync.Mutex
		var guards []PassGuardEvent
		var loadCalls atomic.Int32

		view := h.NewView(t, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{
				Limits:    baseLimits,
				ValidPins: map[string]string{"pin-a": "fallback-a", "pin-b": "answer-b"},
			},
			BlockLoadCall: 1,
			LoadOnceReady: ready,
			BlockLoadOnce: unblock,
			OnLoad: func(_ string, _ int) {
				loadCalls.Add(1)
			},
			OnPassGuard: func(ev PassGuardEvent) {
				mu.Lock()
				guards = append(guards, ev)
				mu.Unlock()
			},
			OnPublish: func(ev PublishEvent) {
				pubCh <- ev
			},
			DynamicPinValue: func(pin string, call int) (string, bool) {
				if pin == "pin-a" {
					if call == 1 {
						return "a-rev1", true
					}
					return "a-rev2", true
				}
				return "", false
			},
		})
		view.Approve("pin-a")
		runErr, cancel := startView(t.Context(), view)
		defer cancel()

		awaitChan(t, "P05 load 1", ready, runErr)

		// Lock-free ABA transition while pass 1 loader is blocked.
		view.Approve("pin-b")
		view.Approve("pin-a")
		if _, _, _, ok := view.Current(); ok {
			t.Fatal("P05: Current() must be false during blocked ABA reload")
		}

		close(unblock)
		pub := awaitPublish(t, "P05 publish", pubCh, runErr)
		if pub.Pin != "pin-a" || pub.Value != "a-rev2" || pub.Unavailable {
			t.Fatalf("P05: published = %+v, want pin-a/a-rev2/available", pub)
		}
		select {
		case extra := <-pubCh:
			t.Fatalf("P05: unexpected extra/stale publication: %+v", extra)
		default:
		}
		if pin, val, unavail, ok := view.Current(); !ok || pin != "pin-a" || val != "a-rev2" || unavail {
			t.Fatalf("P05: Current() = (%q, %q, %v, %v), want (pin-a, a-rev2, false, true)", pin, val, unavail, ok)
		}
		if got := loadCalls.Load(); got != 2 {
			t.Fatalf("P05: loadCalls = %d, want 2", got)
		}

		drainView(t, "P05", view, runErr, cancel)
		if view.State() != mater.StateStopped {
			t.Fatalf("P05: State = %v, want StateStopped", view.State())
		}
		if _, _, _, ok := view.Current(); ok {
			t.Fatal("P05: Current() after Drain must be false")
		}
		mu.Lock()
		gotGuards := slices.Clone(guards)
		mu.Unlock()
		if len(gotGuards) < 2 || gotGuards[0].Guard.Revision >= gotGuards[len(gotGuards)-1].Guard.Revision {
			t.Fatalf("P05: expected strictly advancing per-pass guard revisions, got %+v", gotGuards)
		}
		lastGuard := gotGuards[len(gotGuards)-1].Guard
		if pub.Guard.Revision != lastGuard.Revision || pub.Guard.Owner != lastGuard.Owner {
			t.Fatalf("P05: published guard %+v does not match winning pass guard %+v", pub.Guard, lastGuard)
		}
	})

	// P06: Oversize/negative bytes and load/decide errors fail closed with synchronous invalidation.
	t.Run("P06", func(t *testing.T) {
		errInjectedLoad := errors.New("p06: injected loader error")
		errInjectedDecide := errors.New("p06: injected reducer error")

		cases := []struct {
			name    string
			badPin  string
			hooks   ProjectionInvalidationHooks
			wantErr error
		}{
			{
				name:   "oversize",
				badPin: "pin-over",
				hooks: ProjectionInvalidationHooks{
					OversizePins: map[string]int{"pin-over": baseLimits.MaxBytes + 1},
				},
			},
			{
				name:   "negative",
				badPin: "pin-neg",
				hooks: ProjectionInvalidationHooks{
					OversizePins: map[string]int{"pin-neg": -1},
				},
			},
			{
				name:   "load_error",
				badPin: "pin-load-err",
				hooks: ProjectionInvalidationHooks{
					LoadErrPins: map[string]error{"pin-load-err": errInjectedLoad},
				},
				wantErr: errInjectedLoad,
			},
			{
				name:   "decide_error",
				badPin: "pin-decide-err",
				hooks: ProjectionInvalidationHooks{
					DecideErrPins: map[string]error{"pin-decide-err": errInjectedDecide},
				},
				wantErr: errInjectedDecide,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				pubCh := make(chan PublishEvent, 4)
				hooks := tc.hooks
				hooks.Limits = baseLimits
				hooks.ValidPins = map[string]string{"pin-good": "good-val", tc.badPin: "bad-val"}
				hooks.OnPublish = func(ev PublishEvent) { pubCh <- ev }

				view := h.NewView(t, hooks)
				view.Approve("pin-good")
				runErr, cancel := startView(t.Context(), view)
				defer cancel()

				pub := awaitPublish(t, "P06/"+tc.name+" good", pubCh, runErr)
				if pub.Pin != "pin-good" || pub.Value != "good-val" {
					t.Fatalf("P06/%s: initial publish = %+v", tc.name, pub)
				}

				view.Approve(tc.badPin)
				if _, _, _, ok := view.Current(); ok {
					t.Fatalf("P06/%s: Approve(%s) did not synchronously clear Current()", tc.name, tc.badPin)
				}

				var gotErr error
				select {
				case gotErr = <-runErr:
				case <-time.After(waitLimit):
					t.Fatalf("P06/%s: Run did not terminate on %s", tc.name, tc.badPin)
				}
				if gotErr == nil {
					t.Fatalf("P06/%s: Run returned nil error on %s", tc.name, tc.badPin)
				}
				if tc.wantErr != nil && !errors.Is(gotErr, tc.wantErr) {
					t.Fatalf("P06/%s: Run error = %v, want wrapping %v", tc.name, gotErr, tc.wantErr)
				}
				if _, _, _, ok := view.Current(); ok {
					t.Fatalf("P06/%s: Current() after failure must be false", tc.name)
				}
				if view.State() != mater.StateStopped {
					t.Fatalf("P06/%s: State = %v, want StateStopped", tc.name, view.State())
				}
				if err := view.Run(t.Context()); err == nil {
					t.Fatalf("P06/%s: second Run succeeded, want fail-closed error", tc.name)
				}

				// Fresh view recovers cleanly on pin-good.
				recPub := make(chan PublishEvent, 2)
				rec := h.NewView(t, ProjectionInvalidationHooks{
					ProjectionHooks: ProjectionHooks{Limits: baseLimits, ValidPins: map[string]string{"pin-good": "good-val"}},
					OnPublish:       func(ev PublishEvent) { recPub <- ev },
				})
				rec.Approve("pin-good")
				recErr, recCancel := startView(t.Context(), rec)
				defer recCancel()
				if p := awaitPublish(t, "P06/"+tc.name+" recover", recPub, recErr); p.Pin != "pin-good" || p.Value != "good-val" {
					t.Fatalf("P06/%s: recovery publish = %+v", tc.name, p)
				}
				drainView(t, "P06/"+tc.name+" recover", rec, recErr, recCancel)
			})
		}
	})

	// P07: Ordered transitions, pre-Run Drain, blocked-Drain timeout, Release clearing, and unstarted Close.
	t.Run("P07", func(t *testing.T) {
		ready, unblock := make(chan struct{}, 1), make(chan struct{})
		pubCh := make(chan PublishEvent, 4)
		var trMu sync.Mutex
		var transitions []mater.LifecycleState

		view := h.NewView(t, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{
				Limits:    baseLimits,
				ValidPins: map[string]string{"pin-a": "val-a", "pin-b": "val-b"},
			},
			BlockLoadCall: 2,
			LoadOnceReady: ready,
			BlockLoadOnce: unblock,
			OnPublish:     func(ev PublishEvent) { pubCh <- ev },
			OnTransition: func(s mater.LifecycleState) {
				trMu.Lock()
				transitions = append(transitions, s)
				trMu.Unlock()
			},
		})
		if view.State() != mater.StateIdle {
			t.Fatalf("P07: initial State = %v, want StateIdle", view.State())
		}
		if err := view.Drain(t.Context()); err == nil {
			t.Fatal("P07: pre-Run Drain succeeded, want error")
		}

		view.Approve("pin-a")
		runErr, cancel := startView(t.Context(), view)
		defer cancel()

		awaitPublish(t, "P07 pin-a", pubCh, runErr)
		view.Approve("pin-b")
		awaitChan(t, "P07 load 2 blocked", ready, runErr)

		expiredCtx, expCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Millisecond))
		defer expCancel()
		if err := view.Drain(expiredCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("P07: blocked Drain(expired) = %v, want context.DeadlineExceeded", err)
		}
		if view.State() != mater.StateDraining {
			t.Fatalf("P07: State after blocked Drain = %v, want StateDraining", view.State())
		}
		if _, _, _, ok := view.Current(); ok {
			t.Fatal("P07: Current() during blocked Drain must be false")
		}

		close(unblock)
		drainView(t, "P07 final", view, runErr, cancel)
		if view.State() != mater.StateStopped {
			t.Fatalf("P07: final State = %v, want StateStopped", view.State())
		}
		if _, _, _, ok := view.Current(); ok {
			t.Fatal("P07: Current() after Release/Stop must be false")
		}
		trMu.Lock()
		gotTransitions := slices.Clone(transitions)
		trMu.Unlock()
		wantTransitions := []mater.LifecycleState{mater.StateRecovering, mater.StateReady, mater.StateDraining, mater.StateStopped}
		if !slices.Equal(gotTransitions, wantTransitions) {
			t.Fatalf("P07: OnTransition = %v, want %v", gotTransitions, wantTransitions)
		}
		if err := view.Run(t.Context()); err == nil {
			t.Fatal("P07: second Run after Stop succeeded, want error")
		}

		// Steady-state published view clears Current on Drain, and unstarted view Close is idempotent.
		steadyPub := make(chan PublishEvent, 2)
		steady := h.NewView(t, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits, ValidPins: map[string]string{"pin-a": "val-a"}},
			OnPublish:       func(ev PublishEvent) { steadyPub <- ev },
		})
		steady.Approve("pin-a")
		sErr, sCancel := startView(t.Context(), steady)
		defer sCancel()
		awaitPublish(t, "P07 steady", steadyPub, sErr)
		drainView(t, "P07 steady", steady, sErr, sCancel)
		if _, _, _, ok := steady.Current(); ok {
			t.Fatal("P07: steady published Current() not cleared on Drain")
		}

		unstarted := h.NewView(t, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits, ValidPins: map[string]string{"pin-a": "val-a"}},
		})
		if err := unstarted.Close(); err != nil {
			t.Fatalf("P07: unstarted Close #1: %v", err)
		}
		if err := unstarted.Close(); err != nil {
			t.Fatalf("P07: unstarted Close #2: %v", err)
		}
		unstarted.Approve("pin-a")
		if _, _, _, ok := unstarted.Current(); ok {
			t.Fatal("P07: post-Close Approve made Current() true")
		}
	})

	// P08: Engine-coupled synchronous revocation, lock-free scoped observer re-entrancy, and recovery.
	t.Run("P08", func(t *testing.T) {
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		pubCh := make(chan PublishEvent, 4)
		fix := h.NewEngineFixture(t, aud, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits},
			OnPublish:       func(ev PublishEvent) { pubCh <- ev },
		})
		validateFixture(t, "P08", fix)

		recSec := makeRec("rk-sec", "log-sec", 1, "operator", "release", "inspect", "secret", "restricted")
		g1, err := fix.Engine.BuildGeneration(t.Context(), makeManifest("demo", "observer", "pol-1"), map[string]memory.PagedSource{
			sourceKey: memory.NewStaticSource(recSec),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("P08 build g1: %v", err)
		}
		if err := fix.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1"}); err != nil {
			t.Fatalf("P08 ledger: %v", err)
		}
		if err := fix.Engine.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-sec", Audience: aud, GenerationID: g1.ID, Pin: g1.Pin,
			Summary: "secret summary", RecordKeys: []string{"rk-sec"}, AccessLabels: []string{"restricted"},
		}); err != nil {
			t.Fatalf("P08 PutDerivedSummary: %v", err)
		}

		// Register raw scoped observer whose callback re-enters Engine and AttachedCount
		// to prove callbacks never run under store/hub locks.
		var obsCalls atomic.Int32
		obsEpoch, unsub := fix.SubscribeObserver(aud, func() {
			_ = fix.Engine.Revocations()
			_ = fix.AttachedCount()
			obsCalls.Add(1)
		})
		if got := fix.AttachedCount(); got != 2 {
			t.Fatalf("P08: AttachedCount = %d, want 2 (view + raw observer)", got)
		}
		var epochBefore uint64
		if obsEpoch != nil {
			epochBefore = obsEpoch()
		}

		fix.View.Approve(g1.Pin)
		runErr, cancel := startView(t.Context(), fix.View)
		defer cancel()

		pub1 := awaitPublish(t, "P08 g1", pubCh, runErr)
		if pub1.Pin != g1.Pin {
			t.Fatalf("P08: published pin = %q, want %q", pub1.Pin, g1.Pin)
		}

		if err := fix.Revoke(memory.Revocation{ID: "rev-p08", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}); err != nil {
			t.Fatalf("P08 Revoke: %v", err)
		}
		// Immediately (before any reconcile tick): view cleared, observer fired, still attached.
		if _, _, _, ok := fix.View.Current(); ok {
			t.Fatal("P08: Current() must be false immediately after Revoke")
		}
		if got := obsCalls.Load(); got != 1 {
			t.Fatalf("P08: scoped observer calls = %d, want 1", got)
		}
		if obsEpoch != nil && obsEpoch() <= epochBefore {
			t.Fatalf("P08: observer epoch did not advance (%d -> %d)", epochBefore, obsEpoch())
		}
		if got := fix.AttachedCount(); got != 2 {
			t.Fatalf("P08: invalidation detached subscribers (count=%d, want 2)", got)
		}
		evs, err := fix.Engine.QueryEvidence(aud, g1.Pin)
		if err != nil || len(evs) != 0 {
			t.Fatalf("P08: QueryEvidence after revoke = (%d, %v), want (0, nil)", len(evs), err)
		}
		if _, sumOk, err := fix.Engine.GetDerivedSummary(aud, "sum-sec", g1.Pin); err != nil || sumOk {
			t.Fatalf("P08: GetDerivedSummary after revoke = (%v, %v), want (false, nil)", sumOk, err)
		}

		// Recover on clean g2.
		recPub := makeRec("rk-pub", "log-pub", 2, "operator", "release", "inspect", "public", "public")
		g2, err := fix.Engine.BuildGeneration(t.Context(), makeManifest("demo", "observer", "pol-2"), map[string]memory.PagedSource{
			sourceKey: memory.NewStaticSource(recPub),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("P08 build g2: %v", err)
		}
		fix.View.Approve(g2.Pin)
		pub2 := awaitPublish(t, "P08 g2", pubCh, runErr)
		if pub2.Pin != g2.Pin || pub2.Unavailable {
			t.Fatalf("P08: g2 publish = %+v, want pin %q available", pub2, g2.Pin)
		}

		drainView(t, "P08", fix.View, runErr, cancel)
		if got := fix.AttachedCount(); got != 1 {
			t.Fatalf("P08: AttachedCount after view Drain = %d, want 1", got)
		}
		unsub()
		unsub()
		if got := fix.AttachedCount(); got != 0 {
			t.Fatalf("P08: AttachedCount after observer double unsubscribe = %d, want 0", got)
		}
		if err := fix.Revoke(memory.Revocation{ID: "rev-p08-post-unsub", Tenant: "demo", Subject: "observer", AccessLabel: "public"}); err != nil {
			t.Fatalf("P08 post-unsubscribe Revoke: %v", err)
		}
		if got := obsCalls.Load(); got != 1 {
			t.Fatalf("P08: unsubscribed observer fired again (calls=%d, want 1)", got)
		}
		if got := fix.AttachedCount(); got != 0 {
			t.Fatalf("P08: AttachedCount after post-unsubscribe Revoke = %d, want 0", got)
		}
	})

	// P09: Deterministic revocation during blocked in-flight refresh (both after-read fence and before-read live-Run survival).
	t.Run("P09", func(t *testing.T) {
		t.Run("after_read_fence", func(t *testing.T) {
			aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
			ready, unblock := make(chan struct{}, 1), make(chan struct{})
			pubCh := make(chan PublishEvent, 4)
			var guardCount atomic.Int32

			fix := h.NewEngineFixture(t, aud, ProjectionInvalidationHooks{
				ProjectionHooks: ProjectionHooks{Limits: baseLimits},
				BlockLoadCall:   1,
				BlockBeforeRead: false,
				LoadOnceReady:   ready,
				BlockLoadOnce:   unblock,
				OnPassGuard:     func(_ PassGuardEvent) { guardCount.Add(1) },
				OnPublish:       func(ev PublishEvent) { pubCh <- ev },
			})
			validateFixture(t, "P09/after_read_fence", fix)

			recSec := makeRec("rk-sec", "log-sec", 1, "operator", "release", "inspect", "secret", "restricted")
			g1, err := fix.Engine.BuildGeneration(t.Context(), makeManifest("demo", "observer", "pol-1"), map[string]memory.PagedSource{
				sourceKey: memory.NewStaticSource(recSec),
			}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
			if err != nil {
				t.Fatalf("P09/after_read build: %v", err)
			}
			if err := fix.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1"}); err != nil {
				t.Fatalf("P09/after_read ledger: %v", err)
			}

			fix.View.Approve(g1.Pin)
			runErr, cancel := startView(t.Context(), fix.View)
			defer cancel()

			awaitChan(t, "P09/after_read load captured", ready, runErr)

			if err := fix.Revoke(memory.Revocation{ID: "rev-p09-after", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}); err != nil {
				t.Fatalf("P09/after_read Revoke: %v", err)
			}
			if _, _, _, ok := fix.View.Current(); ok {
				t.Fatal("P09/after_read: Current() must be false after Revoke")
			}

			close(unblock)
			drainView(t, "P09/after_read", fix.View, runErr, cancel)

			select {
			case stale := <-pubCh:
				t.Fatalf("P09/after_read: stale publication occurred: %+v", stale)
			default:
			}
			select {
			case <-fix.View.Published():
				t.Fatal("P09/after_read: Published() signaled despite revocation fence")
			default:
			}
			if got := guardCount.Load(); got < 1 {
				t.Fatalf("P09/after_read: expected OnPassGuard >= 1, got %d", got)
			}
			if _, _, _, ok := fix.View.Current(); ok {
				t.Fatal("P09/after_read: Current() must stay false after unblock+Drain")
			}
			if got := fix.AttachedCount(); got != 0 {
				t.Fatalf("P09/after_read: AttachedCount = %d, want 0", got)
			}
			if evs, err := fix.Engine.QueryEvidence(aud, g1.Pin); err != nil || len(evs) != 0 {
				t.Fatalf("P09/after_read: QueryEvidence = (%d, %v), want (0, nil)", len(evs), err)
			}
		})

		t.Run("before_read_live_run", func(t *testing.T) {
			aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
			ready, unblock := make(chan struct{}, 1), make(chan struct{})
			pubCh := make(chan PublishEvent, 4)

			fix := h.NewEngineFixture(t, aud, ProjectionInvalidationHooks{
				ProjectionHooks: ProjectionHooks{Limits: baseLimits},
				BlockLoadCall:   1,
				BlockBeforeRead: true,
				LoadOnceReady:   ready,
				BlockLoadOnce:   unblock,
				OnPublish:       func(ev PublishEvent) { pubCh <- ev },
			})
			validateFixture(t, "P09/before_read_live_run", fix)

			recSec := makeRec("rk-sec", "log-sec", 1, "operator", "release", "inspect", "secret", "restricted")
			g1, err := fix.Engine.BuildGeneration(t.Context(), makeManifest("demo", "observer", "pol-1"), map[string]memory.PagedSource{
				sourceKey: memory.NewStaticSource(recSec),
			}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
			if err != nil {
				t.Fatalf("P09/before_read build: %v", err)
			}
			if err := fix.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1"}); err != nil {
				t.Fatalf("P09/before_read ledger: %v", err)
			}

			fix.View.Approve(g1.Pin)
			runErr, cancel := startView(t.Context(), fix.View)
			defer cancel()

			awaitChan(t, "P09/before_read blocked pre-read", ready, runErr)

			// Broad audience revocation causes FirstWake to return ErrRevoked when unblocked.
			if err := fix.Revoke(memory.Revocation{ID: "rev-p09-aud", Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release"}); err != nil {
				t.Fatalf("P09/before_read Revoke: %v", err)
			}
			close(unblock)

			// Stale mid-load ErrRevoked must be discarded so Drain+Run exit cleanly with nil error.
			drainView(t, "P09/before_read", fix.View, runErr, cancel)
			select {
			case stale := <-pubCh:
				t.Fatalf("P09/before_read: unexpected publication: %+v", stale)
			default:
			}
			if _, _, _, ok := fix.View.Current(); ok {
				t.Fatal("P09/before_read: Current() must be false")
			}
			if got := fix.AttachedCount(); got != 0 {
				t.Fatalf("P09/before_read: AttachedCount = %d, want 0", got)
			}
		})
	})

	// P10: Shared backing state scoped isolation, empty-purpose soundness, multi-view fan-out, and required AttachedCount detach.
	t.Run("P10", func(t *testing.T) {
		audAliceRel := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "release"}
		audAliceAudit := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "audit"}
		audBobRel := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "bob", Conversation: "release", Purpose: "release"}
		audWildcard := memory.Audience{Tenant: "demo", Subject: "observer"}

		pubAliceRel := make(chan PublishEvent, 4)
		pubAliceAudit := make(chan PublishEvent, 4)
		pubBob := make(chan PublishEvent, 4)

		fix := h.NewEngineFixture(t, audAliceRel, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits},
			OnPublish:       func(ev PublishEvent) { pubAliceRel <- ev },
		})
		validateFixture(t, "P10", fix)

		// Seed ONE shared backing generation with Alice (release + empty-purpose) and Bob (disjoint principal).
		g1, err := fix.Engine.BuildGeneration(t.Context(), makeManifest("demo", "observer", "pol-1"), map[string]memory.PagedSource{
			sourceKey: memory.NewStaticSource(
				makeRec("rk-alice-rel", "log-alice-rel", 1, "alice", "release", "release", "alice release", "restricted"),
				makeRec("rk-alice-any", "log-alice-any", 2, "alice", "release", "", "alice empty purpose"),
				makeRec("rk-bob-rel", "log-bob-rel", 3, "bob", "release", "release", "bob release", "public"),
			),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("P10 build g1: %v", err)
		}
		if err := fix.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-shared"}); err != nil {
			t.Fatalf("P10 ledger: %v", err)
		}

		vAliceRel := fix.View
		vAliceAudit := fix.AttachView(t, audAliceAudit, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits},
			OnPublish:       func(ev PublishEvent) { pubAliceAudit <- ev },
		})
		vBob := fix.AttachView(t, audBobRel, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits},
			OnPublish:       func(ev PublishEvent) { pubBob <- ev },
		})
		vUnstarted := fix.AttachView(t, audBobRel, ProjectionInvalidationHooks{
			ProjectionHooks: ProjectionHooks{Limits: baseLimits},
		})
		var wildcardCalls atomic.Int32
		_, unsubWildcard := fix.SubscribeObserver(audWildcard, func() {
			wildcardCalls.Add(1)
		})

		if got := fix.AttachedCount(); got != 5 {
			t.Fatalf("P10: initial AttachedCount = %d, want 5", got)
		}

		// Idempotent double-Close detaches unstarted view cleanly.
		if err := vUnstarted.Close(); err != nil {
			t.Fatalf("P10: unstarted Close #1: %v", err)
		}
		if err := vUnstarted.Close(); err != nil {
			t.Fatalf("P10: unstarted Close #2: %v", err)
		}
		if got := fix.AttachedCount(); got != 4 {
			t.Fatalf("P10: AttachedCount after unstarted Close = %d, want 4", got)
		}

		// Start and publish all three active views on the shared backing generation.
		vAliceRel.Approve(g1.Pin)
		errAR, cancelAR := startView(t.Context(), vAliceRel)
		defer cancelAR()
		awaitPublish(t, "P10 alice/release", pubAliceRel, errAR)

		vAliceAudit.Approve(g1.Pin)
		errAA, cancelAA := startView(t.Context(), vAliceAudit)
		defer cancelAA()
		awaitPublish(t, "P10 alice/audit", pubAliceAudit, errAA)

		vBob.Approve(g1.Pin)
		errB, cancelB := startView(t.Context(), vBob)
		defer cancelB()
		awaitPublish(t, "P10 bob/release", pubBob, errB)

		// Drain vAliceRel before revocation: count drops 4 -> 3.
		drainView(t, "P10 alice/release drain", vAliceRel, errAR, cancelAR)
		if got := fix.AttachedCount(); got != 3 {
			t.Fatalf("P10: AttachedCount after draining vAliceRel = %d, want 3", got)
		}

		// Revoke Alice's release purpose on the shared Engine:
		// - Stopped vAliceRel does not panic/hang.
		// - vAliceAudit MUST invalidate synchronously (empty-purpose records are purged across purposes).
		// - Partial-scope wildcard observer MUST fire.
		// - vBob (disjoint principal on the SAME shared backing state) MUST remain published.
		if err := fix.Revoke(memory.Revocation{
			ID: "rev-alice-purpose", Tenant: "demo", Subject: "observer",
			Principal: "alice", Conversation: "release", Purpose: "release",
		}); err != nil {
			t.Fatalf("P10 Revoke alice/release: %v", err)
		}
		if _, _, _, ok := vAliceRel.Current(); ok {
			t.Fatal("P10: drained vAliceRel Current() must stay false")
		}
		if _, _, _, ok := vAliceAudit.Current(); ok {
			t.Fatal("P10: vAliceAudit Current() must be false after Alice purpose revoke (empty-purpose soundness)")
		}
		if got := wildcardCalls.Load(); got != 1 {
			t.Fatalf("P10: wildcard observer calls = %d, want 1", got)
		}
		if pin, _, _, ok := vBob.Current(); !ok || pin != g1.Pin {
			t.Fatalf("P10: disjoint principal vBob was erroneously invalidated (pin=%q, ok=%v)", pin, ok)
		}
		if got := fix.AttachedCount(); got != 3 {
			t.Fatalf("P10: invalidation must not detach live subscribers (count=%d, want 3)", got)
		}

		// Revoking Bob on the SAME shared Engine synchronously invalidates vBob and notifies wildcard again.
		if err := fix.Revoke(memory.Revocation{
			ID: "rev-bob-purpose", Tenant: "demo", Subject: "observer",
			Principal: "bob", Conversation: "release", Purpose: "release",
		}); err != nil {
			t.Fatalf("P10 Revoke bob/release: %v", err)
		}
		if _, _, _, ok := vBob.Current(); ok {
			t.Fatal("P10: vBob Current() must be false after Bob revoke")
		}
		if got := wildcardCalls.Load(); got != 2 {
			t.Fatalf("P10: wildcard observer calls after Bob revoke = %d, want 2", got)
		}
		if got := fix.AttachedCount(); got != 3 {
			t.Fatalf("P10: AttachedCount after Bob revoke = %d, want 3", got)
		}

		// Drain remaining views and double-unsubscribe raw observer -> exact count 0.
		drainView(t, "P10 alice/audit drain", vAliceAudit, errAA, cancelAA)
		if got := fix.AttachedCount(); got != 2 {
			t.Fatalf("P10: AttachedCount after draining vAliceAudit = %d, want 2", got)
		}
		drainView(t, "P10 bob drain", vBob, errB, cancelB)
		if got := fix.AttachedCount(); got != 1 {
			t.Fatalf("P10: AttachedCount after draining vBob = %d, want 1", got)
		}
		unsubWildcard()
		unsubWildcard()
		if got := fix.AttachedCount(); got != 0 {
			t.Fatalf("P10: final AttachedCount = %d, want 0", got)
		}
		// Post-unsubscribe revocation must not notify the detached wildcard observer.
		if err := fix.Revoke(memory.Revocation{ID: "rev-p10-post-unsub", Tenant: "demo", Subject: "observer", AccessLabel: "public"}); err != nil {
			t.Fatalf("P10 post-unsubscribe Revoke: %v", err)
		}
		if got := wildcardCalls.Load(); got != 2 {
			t.Fatalf("P10: detached wildcard observer fired again (calls=%d, want 2)", got)
		}
		if got := fix.AttachedCount(); got != 0 {
			t.Fatalf("P10: AttachedCount after post-unsubscribe Revoke = %d, want 0", got)
		}
	})
}
