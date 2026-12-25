package memory_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/mater/projection"
)

// Compile-time check: *memory.Store satisfies optional RevocationObservable.
var _ memory.RevocationObservable = (*memory.Store)(nil)

// minimalEngineStub verifies that custom Engine implementations do NOT need to
// implement RevocationObservable to satisfy memory.Engine.
type minimalEngineStub struct {
	memory.Engine
}

var _ memory.Engine = minimalEngineStub{}

// TestEngineInterfacePreserved20Methods guards against accidental widening of
// the core 20-method memory.Engine interface.
func TestEngineInterfacePreserved20Methods(t *testing.T) {
	engType := reflect.TypeOf((*memory.Engine)(nil)).Elem()
	wantMethods := []string{
		"ActivateGeneration",
		"ActiveGeneration",
		"BuildGeneration",
		"CurrentPin",
		"FirstWake",
		"Forecasts",
		"GenerationByID",
		"GetDerivedSummary",
		"Identity",
		"Ledger",
		"PolicyRevision",
		"PutDerivedSummary",
		"QueryEpisodes",
		"QueryEvidence",
		"QueryRelationships",
		"RecordForecast",
		"Revocations",
		"Revoke",
		"RollbackGeneration",
		"UpdateLedger",
	}
	if got := engType.NumMethod(); got != len(wantMethods) {
		t.Fatalf("memory.Engine method count = %d, want %d", got, len(wantMethods))
	}
	gotMethods := make([]string, engType.NumMethod())
	for i := range engType.NumMethod() {
		gotMethods[i] = engType.Method(i).Name
	}
	slices.Sort(gotMethods)
	if !slices.Equal(gotMethods, wantMethods) {
		t.Fatalf("memory.Engine methods = %v, want %v", gotMethods, wantMethods)
	}

	// Verify optional RevocationObservable exposes exactly 2 methods.
	obsType := reflect.TypeOf((*memory.RevocationObservable)(nil)).Elem()
	if got := obsType.NumMethod(); got != 2 {
		t.Fatalf("memory.RevocationObservable method count = %d, want 2", got)
	}
}

func TestStoreRevocationEpochIdempotencyAndInvalidControl(t *testing.T) {
	st, err := memory.NewStore("demo", "observer")
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if got := st.RevocationEpoch(); got != 0 {
		t.Fatalf("initial RevocationEpoch() = %d, want 0", got)
	}

	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect"}
	var cbCalls atomic.Int32
	subEpoch, detach := st.SubscribeRevocation(aud, func() { cbCalls.Add(1) })
	defer detach()
	if subEpoch() != 0 || st.RevocationSubscriberCount() != 1 {
		t.Fatalf("initial subEpoch=%d count=%d, want 0/1", subEpoch(), st.RevocationSubscriberCount())
	}

	// Invalid revocations must not mutate epoch, revocations list, or trigger callbacks.
	for _, bad := range []memory.Revocation{
		{},
		{Tenant: "demo", Subject: "observer"},
		{Tenant: "other", Subject: "observer", AccessLabel: "restricted"},
		{Tenant: "demo", Subject: "other", AccessLabel: "restricted"},
	} {
		if err := st.Revoke(bad); err == nil {
			t.Fatalf("Revoke(%+v) = nil, want validation error", bad)
		}
	}
	if st.RevocationEpoch() != 0 || subEpoch() != 0 || cbCalls.Load() != 0 || len(st.Revocations()) != 0 {
		t.Fatalf("invalid revokes mutated state: epoch=%d subEpoch=%d cb=%d revs=%d",
			st.RevocationEpoch(), subEpoch(), cbCalls.Load(), len(st.Revocations()))
	}

	// Valid revocation advances epoch once and fires callback once.
	rev1 := memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}
	if err := st.Revoke(rev1); err != nil {
		t.Fatalf("Revoke(rev1): %v", err)
	}
	if st.RevocationEpoch() != 1 || subEpoch() != 1 || cbCalls.Load() != 1 || len(st.Revocations()) != 1 {
		t.Fatalf("after rev1: epoch=%d subEpoch=%d cb=%d revs=%d",
			st.RevocationEpoch(), subEpoch(), cbCalls.Load(), len(st.Revocations()))
	}

	// Idempotent retry with identical non-empty ID: single logical epoch bump, zero duplicate entry/callback.
	if err := st.Revoke(rev1); err != nil {
		t.Fatalf("idempotent retry Revoke(rev1): %v", err)
	}
	if st.RevocationEpoch() != 1 || subEpoch() != 1 || cbCalls.Load() != 1 || len(st.Revocations()) != 1 {
		t.Fatalf("after idempotent retry: epoch=%d subEpoch=%d cb=%d revs=%d, want 1/1/1/1",
			st.RevocationEpoch(), subEpoch(), cbCalls.Load(), len(st.Revocations()))
	}

	// Conflicting reuse of existing ID with different selector must fail closed.
	conflict := memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "different"}
	if err := st.Revoke(conflict); !errors.Is(err, memory.ErrAudienceMismatch) {
		t.Fatalf("conflicting Revoke(rev-1) = %v, want ErrAudienceMismatch", err)
	}
	if st.RevocationEpoch() != 1 || subEpoch() != 1 || cbCalls.Load() != 1 || len(st.Revocations()) != 1 {
		t.Fatalf("after conflict: epoch=%d subEpoch=%d cb=%d revs=%d",
			st.RevocationEpoch(), subEpoch(), cbCalls.Load(), len(st.Revocations()))
	}

	// Distinct named ID and anonymous ID each advance epoch monotonically.
	if err := st.Revoke(memory.Revocation{ID: "rev-2", Tenant: "demo", Subject: "observer", AccessLabel: "secret-2"}); err != nil {
		t.Fatalf("Revoke(rev2): %v", err)
	}
	if err := st.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", SourceID: "src-anon"}); err != nil {
		t.Fatalf("Revoke(anon): %v", err)
	}
	if st.RevocationEpoch() != 3 || subEpoch() != 3 || cbCalls.Load() != 3 || len(st.Revocations()) != 3 {
		t.Fatalf("after 3 distinct revokes: epoch=%d subEpoch=%d cb=%d revs=%d, want 3/3/3/3",
			st.RevocationEpoch(), subEpoch(), cbCalls.Load(), len(st.Revocations()))
	}

	// Idempotent double detach advances subEpoch and drops count to 0.
	detach()
	detach()
	if st.RevocationSubscriberCount() != 0 || subEpoch() != 4 {
		t.Fatalf("after double detach: count=%d subEpoch=%d, want 0/4", st.RevocationSubscriberCount(), subEpoch())
	}
	// Nil store safety.
	var nilStore *memory.Store
	nilEp, nilDetach := nilStore.SubscribeRevocation(aud, nil)
	nilDetach()
	if nilStore.RevocationEpoch() != 0 || nilStore.RevocationSubscriberCount() != 0 || nilEp() != 0 {
		t.Fatal("nil Store methods must return zero cleanly")
	}
}

func makeEpochTestFixture(t *testing.T) (*memory.Store, memory.SourceManifest, string, time.Time) {
	t.Helper()
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	st, err := memory.NewStore("demo", "observer")
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	entry := memory.SourceEntry{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal",
		Role: memory.RolePrimary, Writer: "writer-alpha", Required: true,
	}
	man := memory.SourceManifest{
		ManifestID: "manifest-1", Tenant: "demo", Subject: "observer",
		PolicyRevision: "pol-1", CreatedAt: baseTime, Sources: []memory.SourceEntry{entry},
	}
	return st, man, memory.SourceKey(entry.SourceID, entry.Placement), baseTime
}

func newStoreBoundView(t *testing.T, eng memory.Engine, aud memory.Audience) *projection.FencedView[string, string] {
	t.Helper()
	limits := mater.Limits{
		MaxItems: 16, MaxBytes: 4096, PassTimeout: 2 * time.Second,
		Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 2,
	}
	scope := mater.Scope{
		Tenant: aud.Tenant, Application: "mem-epoch-test",
		Subject: aud.Subject + ":" + aud.Principal + ":" + aud.Conversation + ":" + aud.Purpose,
		Kind:    mater.Projection,
	}
	v, err := projection.NewFenced(scope, limits, func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		wake, err := eng.FirstWake(aud, pin, memory.FirstWakeOptions{})
		if err != nil {
			return "", 0, err
		}
		val := wake.Checkpoint
		if wake.Claim != "" {
			val = wake.Claim
		}
		return val, len(pin) + len(val), nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatalf("projection.NewFenced: %v", err)
	}
	if obs, ok := eng.(memory.RevocationObservable); ok {
		ep, detach := obs.SubscribeRevocation(aud, v.Revoke)
		v.AttachInvalidation(ep, detach)
	}
	return v
}

func startAndPublishStoreView(t *testing.T, v *projection.FencedView[string, string], pin string) func() {
	t.Helper()
	runCtx, cancel := context.WithCancel(t.Context())
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- v.Run(runCtx) }()
	v.Approve(pin)
	select {
	case <-v.Published():
	case err := <-runErrCh:
		cancel()
		t.Fatalf("Run exited before publish: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Published()")
	}
	if _, ok := v.Current(); !ok {
		cancel()
		<-runErrCh
		t.Fatal("expected Current() == true after Published()")
	}
	return func() {
		t.Helper()
		defer cancel()
		if err := v.Drain(t.Context()); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		if err := <-runErrCh; err != nil {
			t.Fatalf("Run: %v", err)
		}
	}
}

// R2: Direct Engine().Revoke AND host-wrapped Revoke synchronously invalidate
// both host-created and standalone views before return (Reconcile: time.Hour).
func TestStoreDirectAndHostRevokeSynchronousInvalidation(t *testing.T) {
	st, man, srcKey, baseTime := makeEpochTestFixture(t)
	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect"}

	rec := memory.SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
		RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect",
		Author: "editor", Attribution: memory.AttributionSelf, Body: "secret claim", AccessLabels: []string{"restricted"},
		EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
	}
	g1, err := st.BuildGeneration(t.Context(), man, map[string]memory.PagedSource{
		srcKey: memory.NewStaticSource(rec),
	}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
	if err != nil {
		t.Fatalf("BuildGeneration g1: %v", err)
	}
	if err := st.UpdateLedger(memory.Ledger{Checkpoint: "cp-1"}); err != nil {
		t.Fatalf("UpdateLedger: %v", err)
	}

	// Simulate host exposing raw Engine() + standalone view bound directly to Engine.
	type hostWrapper struct{ engine memory.Engine }
	host := hostWrapper{engine: st}
	vHost := newStoreBoundView(t, host.engine, aud)
	vStandalone := newStoreBoundView(t, host.engine, aud)

	stopHost := startAndPublishStoreView(t, vHost, g1.Pin)
	stopStandalone := startAndPublishStoreView(t, vStandalone, g1.Pin)
	if st.RevocationSubscriberCount() != 2 {
		t.Fatalf("RevocationSubscriberCount = %d, want 2", st.RevocationSubscriberCount())
	}

	// Invalid direct Engine().Revoke control leaves epoch 0 and both views published.
	if err := host.engine.Revoke(memory.Revocation{}); err == nil {
		t.Fatal("invalid Revoke succeeded, want error")
	}
	if st.RevocationEpoch() != 0 {
		t.Fatalf("RevocationEpoch after invalid Revoke = %d, want 0", st.RevocationEpoch())
	}
	if _, ok := vHost.Current(); !ok {
		t.Fatal("vHost invalidated by invalid Revoke")
	}
	if _, ok := vStandalone.Current(); !ok {
		t.Fatal("vStandalone invalidated by invalid Revoke")
	}

	// Direct Engine().Revoke synchronously invalidates BOTH views before return.
	if err := host.engine.Revoke(memory.Revocation{ID: "rev-direct", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}); err != nil {
		t.Fatalf("direct Engine.Revoke: %v", err)
	}
	if st.RevocationEpoch() != 1 {
		t.Fatalf("RevocationEpoch = %d, want 1", st.RevocationEpoch())
	}
	if _, ok := vHost.Current(); ok {
		t.Fatal("vHost.Current() still true after direct Engine.Revoke")
	}
	if _, ok := vStandalone.Current(); ok {
		t.Fatal("vStandalone.Current() still true after direct Engine.Revoke")
	}
	if st.RevocationSubscriberCount() != 2 {
		t.Fatalf("invalidation must not detach subscribers: count=%d, want 2", st.RevocationSubscriberCount())
	}

	// Build clean g2, re-publish both views, then revoke through host.
	rec2 := rec
	rec2.RecordKey, rec2.LogicalID, rec2.Seq, rec2.Body, rec2.AccessLabels = "rk-2", "log-2", 2, "public claim", []string{"public"}
	man2 := man
	man2.ManifestID, man2.PolicyRevision = "manifest-2", "pol-2"
	g2, err := st.BuildGeneration(t.Context(), man2, map[string]memory.PagedSource{
		srcKey: memory.NewStaticSource(rec2),
	}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)})
	if err != nil {
		t.Fatalf("BuildGeneration g2: %v", err)
	}
	vHost.Approve(g2.Pin)
	vStandalone.Approve(g2.Pin)
	<-vHost.Published()
	<-vStandalone.Published()
	if err := host.engine.Revoke(memory.Revocation{ID: "rev-host", Tenant: "demo", Subject: "observer", AccessLabel: "public"}); err != nil {
		t.Fatalf("host Revoke: %v", err)
	}
	if st.RevocationEpoch() != 2 {
		t.Fatalf("RevocationEpoch = %d, want 2", st.RevocationEpoch())
	}
	if _, ok := vHost.Current(); ok {
		t.Fatal("vHost.Current() still true after second Revoke")
	}
	if _, ok := vStandalone.Current(); ok {
		t.Fatal("vStandalone.Current() still true after second Revoke")
	}

	stopHost()
	stopStandalone()
	if got := st.RevocationSubscriberCount(); got != 0 {
		t.Fatalf("RevocationSubscriberCount after Drain = %d, want 0", got)
	}
}

// Verify callbacks run with ZERO Store.mu or hub locks held (full write/read/subscribe/nested-revoke
// re-entrancy) and that sibling subscriber epochs + view Current() are ALREADY fenced before callbacks run.
func TestStoreRevocationCallbacksRunLockFreeAndPostMutationVisible(t *testing.T) {
	st, man, srcKey, baseTime := makeEpochTestFixture(t)
	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect"}

	rec := memory.SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
		RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect",
		Author: "editor", Attribution: memory.AttributionSelf, Body: "secret", AccessLabels: []string{"restricted"},
		EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
	}
	g1, err := st.BuildGeneration(t.Context(), man, map[string]memory.PagedSource{
		srcKey: memory.NewStaticSource(rec),
	}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
	if err != nil {
		t.Fatalf("BuildGeneration: %v", err)
	}
	if err := st.UpdateLedger(memory.Ledger{Checkpoint: "cp-1"}); err != nil {
		t.Fatalf("UpdateLedger: %v", err)
	}

	v2 := newStoreBoundView(t, st, aud)
	stopV2 := startAndPublishStoreView(t, v2, g1.Pin)
	defer stopV2()

	// Also bind an epoch-only view (nil callback) to prove atomic sub.epoch fences
	// Current() at the mutation boundary even without any onInvalidate callback.
	vEpochOnly, err := projection.NewFenced(
		mater.Scope{Tenant: "demo", Application: "mem-epoch-only", Subject: "view", Kind: mater.Projection},
		mater.Limits{MaxItems: 16, MaxBytes: 4096, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1},
		func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
			wake, err := st.FirstWake(aud, pin, memory.FirstWakeOptions{})
			if err != nil {
				return "", 0, err
			}
			return wake.Claim, len(pin) + len(wake.Claim), nil
		},
		func(in string) (string, error) { return in, nil },
	)
	if err != nil {
		t.Fatalf("NewFenced vEpochOnly: %v", err)
	}
	epOnly, detOnly := st.SubscribeRevocation(aud, nil)
	vEpochOnly.AttachInvalidation(epOnly, detOnly)
	stopEpochOnly := startAndPublishStoreView(t, vEpochOnly, g1.Pin)
	defer stopEpochOnly()

	var obs2Calls atomic.Int32
	obs2Epoch, detach2 := st.SubscribeRevocation(aud, func() { obs2Calls.Add(1) })
	defer detach2()

	var nestedDone atomic.Bool
	var cbErr error
	var detach1 func()
	_, detach1 = st.SubscribeRevocation(aud, func() {
		if nestedDone.Swap(true) {
			return // skip on nested revoke
		}
		// Mutation boundary assertions: epoch, revocations, evidence purge, and sibling
		// subscriber epoch + v2/vEpochOnly Current() MUST ALREADY be fenced before callbacks finish.
		if ep := st.RevocationEpoch(); ep != 1 {
			cbErr = fmt.Errorf("callback saw RevocationEpoch=%d, want 1", ep)
			return
		}
		if len(st.Revocations()) != 1 {
			cbErr = fmt.Errorf("callback saw len(Revocations)=%d, want 1", len(st.Revocations()))
			return
		}
		if evs, err := st.QueryEvidence(aud, g1.Pin); err != nil || len(evs) != 0 {
			cbErr = fmt.Errorf("callback saw QueryEvidence=(%d,%v), want (0,nil)", len(evs), err)
			return
		}
		if obs2Epoch() < 1 {
			cbErr = fmt.Errorf("callback saw sibling obs2Epoch=%d, want >=1", obs2Epoch())
			return
		}
		if _, ok := v2.Current(); ok {
			cbErr = errors.New("callback saw v2.Current()==true; epoch fence failed before dispatch")
			return
		}
		if _, ok := vEpochOnly.Current(); ok {
			cbErr = errors.New("callback saw vEpochOnly.Current()==true; atomic epoch fence failed")
			return
		}
		// Write-lock re-entrancy on Store.mu: UpdateLedger must not deadlock.
		if err := st.UpdateLedger(memory.Ledger{Checkpoint: "cp-from-callback"}); err != nil {
			cbErr = fmt.Errorf("UpdateLedger in callback: %w", err)
			return
		}
		// Hub-lock re-entrancy: Subscribe + Detach + Count must not deadlock.
		_, tmpDetach := st.SubscribeRevocation(memory.Audience{}, nil)
		_ = st.RevocationSubscriberCount()
		tmpDetach()
		// Nested Revoke inside callback must not deadlock.
		if err := st.Revoke(memory.Revocation{ID: "rev-nested", Tenant: "demo", Subject: "observer", AccessLabel: "nested"}); err != nil {
			cbErr = fmt.Errorf("nested Revoke in callback: %w", err)
			return
		}
	})
	defer detach1()

	if err := st.Revoke(memory.Revocation{ID: "rev-outer", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}); err != nil {
		t.Fatalf("outer Revoke: %v", err)
	}
	if cbErr != nil {
		t.Fatalf("callback invariant failed: %v", cbErr)
	}
	if st.RevocationEpoch() != 2 {
		t.Fatalf("RevocationEpoch after outer+nested = %d, want 2", st.RevocationEpoch())
	}
	if obs2Calls.Load() != 2 {
		t.Fatalf("obs2Calls = %d, want 2 (outer + nested)", obs2Calls.Load())
	}
	if l, ok := st.Ledger(); !ok || l.Checkpoint != "cp-from-callback" {
		t.Fatalf("Ledger = (%+v, %v), want cp-from-callback", l, ok)
	}
}

// R3 & H5: Scoped isolation, partial/full wildcards, and empty-purpose soundness.
func TestStoreScopedMatchingWildcardsAndEmptyPurposeSoundness(t *testing.T) {
	st, err := memory.NewStore("demo", "observer")
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	type subRec struct {
		name  string
		scope memory.Audience
		calls atomic.Int32
		epoch func() uint64
		det   func()
	}
	subs := []*subRec{
		{name: "alice_rel", scope: memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "release"}},
		{name: "alice_audit", scope: memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "audit"}},
		{name: "alice_other_conv", scope: memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "other", Purpose: "release"}},
		{name: "bob_rel", scope: memory.Audience{Tenant: "demo", Subject: "observer", Principal: "bob", Conversation: "release", Purpose: "release"}},
		{name: "partial_wildcard", scope: memory.Audience{Tenant: "demo", Subject: "observer"}},
		{name: "full_wildcard", scope: memory.Audience{}},
		{name: "other_tenant", scope: memory.Audience{Tenant: "other", Subject: "observer"}},
	}
	for _, s := range subs {
		rec := s
		rec.epoch, rec.det = st.SubscribeRevocation(rec.scope, func() { rec.calls.Add(1) })
	}
	if st.RevocationSubscriberCount() != len(subs) {
		t.Fatalf("count = %d, want %d", st.RevocationSubscriberCount(), len(subs))
	}

	// Revoke Alice's release purpose: must hit alice_rel, alice_audit (H5!), partial_wildcard, full_wildcard;
	// must NOT hit alice_other_conv, bob_rel, or other_tenant.
	if err := st.Revoke(memory.Revocation{
		ID: "rev-alice-rel", Tenant: "demo", Subject: "observer",
		Principal: "alice", Conversation: "release", Purpose: "release",
	}); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	want := map[string]int32{
		"alice_rel":        1,
		"alice_audit":      1,
		"alice_other_conv": 0,
		"bob_rel":          0,
		"partial_wildcard": 1,
		"full_wildcard":    1,
		"other_tenant":     0,
	}
	for _, s := range subs {
		if got := s.calls.Load(); got != want[s.name] {
			t.Errorf("sub %s calls = %d, want %d", s.name, got, want[s.name])
		}
		if got := s.epoch(); got != uint64(want[s.name]) {
			t.Errorf("sub %s epoch = %d, want %d", s.name, got, want[s.name])
		}
	}

	// Detach all idempotently -> exact count 0.
	for _, s := range subs {
		s.det()
		s.det()
	}
	if st.RevocationSubscriberCount() != 0 {
		t.Fatalf("final count = %d, want 0", st.RevocationSubscriberCount())
	}
}

// End-to-end contracttest.ProjectionInvalidation (P05-P10) wired directly to
// *memory.Store's native RevocationObservable (no external wrapper hub).
type storeContractVal struct {
	pin         string
	value       string
	unavailable bool
}

type storeContractAdapter struct {
	*projection.FencedView[storeContractVal, storeContractVal]
}

func (a *storeContractAdapter) Current() (string, string, bool, bool) {
	v, ok := a.FencedView.Current()
	return v.pin, v.value, v.unavailable, ok
}

func TestStoreContractProjectionInvalidationSuite(t *testing.T) {
	newStandalone := func(t *testing.T, hooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
		t.Helper()
		scope := mater.Scope{Tenant: "conformance", Application: "mem-epoch-standalone", Subject: "view", Kind: mater.Projection}
		blockCall := hooks.BlockLoadCall
		if blockCall <= 0 && hooks.BlockLoadOnce != nil {
			blockCall = 1
		}
		var loadCalls, guardCalls, passCount atomic.Int32
		load := func(ctx context.Context, pin string, _ mater.Limits) (storeContractVal, int, error) {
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
					return storeContractVal{}, 0, err
				}
			}
			if err := hooks.LoadErrPins[pin]; err != nil {
				return storeContractVal{}, 0, err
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
					return storeContractVal{}, 0, err
				}
			}
			return storeContractVal{pin: pin, value: val, unavailable: damaged || !ok}, size, nil
		}
		decide := func(in storeContractVal) (storeContractVal, error) {
			p := int(passCount.Add(1))
			if hooks.OnCompute != nil {
				hooks.OnCompute(in.pin, p)
			}
			if err := hooks.DecideErrPins[in.pin]; err != nil {
				return storeContractVal{}, err
			}
			if in.unavailable {
				return storeContractVal{pin: in.pin, unavailable: true}, nil
			}
			return in, nil
		}
		fopts := projection.FencedOptions[storeContractVal]{
			Mater: mater.Options{Clock: hooks.Clock, OnTransition: hooks.OnTransition},
		}
		if hooks.OnPassGuard != nil {
			fopts.OnGuard = func(g mater.Guard) {
				hooks.OnPassGuard(contracttest.PassGuardEvent{Pin: g.Version, Call: int(guardCalls.Add(1)), Guard: g})
			}
		}
		if hooks.OnPublish != nil {
			fopts.OnPublish = func(g mater.Guard, out storeContractVal) {
				hooks.OnPublish(contracttest.PublishEvent{Pin: out.pin, Value: out.value, Unavailable: out.unavailable, Guard: g})
			}
		}
		v, err := projection.NewFencedWithHooks(scope, hooks.Limits, fopts, load, decide)
		if err != nil {
			t.Fatalf("NewFencedWithHooks: %v", err)
		}
		return &storeContractAdapter{FencedView: v}
	}

	newEngineFixture := func(t *testing.T, defaultScope memory.Audience, hooks contracttest.ProjectionInvalidationHooks) contracttest.EngineInvalidationFixture {
		t.Helper()
		st, err := memory.NewStore(defaultScope.Tenant, defaultScope.Subject)
		if err != nil {
			t.Fatalf("memory.NewStore: %v", err)
		}
		attach := func(t *testing.T, aud memory.Audience, vhooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
			t.Helper()
			scope := mater.Scope{
				Tenant: aud.Tenant, Application: "mem-epoch-engine",
				Subject: aud.Subject + ":" + aud.Principal + ":" + aud.Purpose, Kind: mater.Projection,
			}
			blockCall := vhooks.BlockLoadCall
			if blockCall <= 0 && vhooks.BlockLoadOnce != nil {
				blockCall = 1
			}
			var loadCalls, guardCalls, passCount atomic.Int32
			load := func(ctx context.Context, pin string, _ mater.Limits) (storeContractVal, int, error) {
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
						return storeContractVal{}, 0, err
					}
				}
				wake, err := st.FirstWake(aud, pin, memory.FirstWakeOptions{})
				if err != nil {
					return storeContractVal{}, 0, err
				}
				if !vhooks.BlockBeforeRead {
					if err := pause(); err != nil {
						return storeContractVal{}, 0, err
					}
				}
				val := wake.Checkpoint
				if wake.Claim != "" {
					val = wake.Claim
				}
				return storeContractVal{pin: pin, value: val}, len(pin) + len(val), nil
			}
			decide := func(in storeContractVal) (storeContractVal, error) {
				p := int(passCount.Add(1))
				if vhooks.OnCompute != nil {
					vhooks.OnCompute(in.pin, p)
				}
				if err := vhooks.DecideErrPins[in.pin]; err != nil {
					return storeContractVal{}, err
				}
				return in, nil
			}
			fopts := projection.FencedOptions[storeContractVal]{
				Mater: mater.Options{Clock: vhooks.Clock, OnTransition: vhooks.OnTransition},
			}
			if vhooks.OnPassGuard != nil {
				fopts.OnGuard = func(g mater.Guard) {
					vhooks.OnPassGuard(contracttest.PassGuardEvent{Pin: g.Version, Call: int(guardCalls.Add(1)), Guard: g})
				}
			}
			if vhooks.OnPublish != nil {
				fopts.OnPublish = func(g mater.Guard, out storeContractVal) {
					vhooks.OnPublish(contracttest.PublishEvent{Pin: out.pin, Value: out.value, Unavailable: out.unavailable, Guard: g})
				}
			}
			v, err := projection.NewFencedWithHooks(scope, vhooks.Limits, fopts, load, decide)
			if err != nil {
				t.Fatalf("NewFencedWithHooks: %v", err)
			}
			// Wire directly to *memory.Store's native RevocationObservable!
			ep, detach := st.SubscribeRevocation(aud, v.Revoke)
			v.AttachInvalidation(ep, detach)
			return &storeContractAdapter{FencedView: v}
		}

		return contracttest.EngineInvalidationFixture{
			Engine:            st,
			View:              attach(t, defaultScope, hooks),
			Revoke:            st.Revoke, // Direct Store.Revoke — zero wrapper hub!
			AttachView:        attach,
			SubscribeObserver: st.SubscribeRevocation,
			AttachedCount:     st.RevocationSubscriberCount,
		}
	}

	contracttest.ProjectionInvalidation(t, contracttest.ProjectionInvalidationHarness{
		NewView:          newStandalone,
		NewEngineFixture: newEngineFixture,
	})
}

func TestStoreConcurrentRevokeSubscribeDetachBuildRace(t *testing.T) {
	st, man, srcKey, baseTime := makeEpochTestFixture(t)
	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect"}

	rec := memory.SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
		RecordKey: "rk-keep", LogicalID: "log-keep", Version: 1, Seq: 1, Status: memory.RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "inspect",
		Author: "editor", Attribution: memory.AttributionSelf, Body: "keep", AccessLabels: []string{"public"},
		EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
	}
	g0, err := st.BuildGeneration(t.Context(), man, map[string]memory.PagedSource{
		srcKey: memory.NewStaticSource(rec),
	}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
	if err != nil {
		t.Fatalf("initial build: %v", err)
	}
	if err := st.UpdateLedger(memory.Ledger{Checkpoint: "cp-0"}); err != nil {
		t.Fatalf("UpdateLedger: %v", err)
	}

	startCh := make(chan struct{})
	errCh := make(chan error, 128)
	var wg sync.WaitGroup

	// Concurrent subscribe/epoch/detach workers.
	for i := range 6 {
		idx := i
		wg.Go(func() {
			<-startCh
			var prevEp uint64
			for j := range 40 {
				ep, det := st.SubscribeRevocation(aud, func() {
					_ = st.RevocationEpoch()
					_ = st.RevocationSubscriberCount()
				})
				_ = ep()
				cur := st.RevocationEpoch()
				if cur < prevEp {
					errCh <- fmt.Errorf("worker %d iter %d: non-monotonic RevocationEpoch %d < %d", idx, j, cur, prevEp)
					det()
					return
				}
				prevEp = cur
				det()
				det()
			}
		})
	}

	// Concurrent revokers (distinct IDs + idempotent retries + invalid controls).
	for i := range 4 {
		idx := i
		wg.Go(func() {
			<-startCh
			for j := range 10 {
				rev := memory.Revocation{
					ID: fmt.Sprintf("race-rev-%d-%d", idx, j), Tenant: "demo", Subject: "observer",
					AccessLabel: fmt.Sprintf("nonexistent-%d-%d", idx, j),
				}
				if err := st.Revoke(rev); err != nil {
					errCh <- fmt.Errorf("revoker %d/%d: %w", idx, j, err)
					return
				}
				if err := st.Revoke(rev); err != nil {
					errCh <- fmt.Errorf("idempotent retry %d/%d: %w", idx, j, err)
					return
				}
				_ = st.Revoke(memory.Revocation{}) // invalid control
			}
		})
	}

	// Concurrent readers & builders.
	for range 3 {
		wg.Go(func() {
			<-startCh
			for range 20 {
				_, _ = st.QueryEvidence(aud, g0.Pin)
				_, _ = st.FirstWake(aud, g0.Pin, memory.FirstWakeOptions{})
				_ = st.Revocations()
			}
		})
	}
	wg.Go(func() {
		<-startCh
		for i := range 5 {
			m := man
			m.ManifestID = fmt.Sprintf("manifest-race-%d", i)
			_, _ = st.BuildGeneration(t.Context(), m, map[string]memory.PagedSource{
				srcKey: memory.NewStaticSource(rec),
			}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Duration(i+1) * time.Second)})
		}
	})

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent race error: %v", err)
	}
	if got := st.RevocationSubscriberCount(); got != 0 {
		t.Fatalf("RevocationSubscriberCount after stress = %d, want 0", got)
	}
	const wantRevs = 40 // 4 revokers x 10 distinct IDs (each retried once idempotently)
	if got := len(st.Revocations()); got != wantRevs {
		t.Fatalf("len(Revocations) = %d, want %d", got, wantRevs)
	}
	if got := st.RevocationEpoch(); got != wantRevs {
		t.Fatalf("RevocationEpoch = %d, want %d", got, wantRevs)
	}
}
