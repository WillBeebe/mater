package kernel_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// Compile-time assertion that (*kernel.Program) directly satisfies mater.Reducer.
var _ mater.Reducer[kernel.Prepared, kernel.Proposal] = (*kernel.Program)(nil)

func TestDecidePreparedValidation(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	plan := loadTwoReviewPlan(t)
	var calls atomic.Int64
	bs := twoReviewBindings()
	for i := range bs {
		orig := bs[i].Fn
		bs[i].Fn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			calls.Add(1)
			return orig(in)
		}
	}
	progA, err := kernel.Bind(plan, prof, bs)
	if err != nil {
		t.Fatal(err)
	}
	progB, err := kernel.Bind(plan, prof, bs)
	if err != nil {
		t.Fatal(err)
	}
	prepA, err := progA.Prepare(kernel.Input{
		Trigger:              "t1",
		TriggerBindingDigest: "b1",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-alpha", []byte("0")),
			validSource("beta", 1, "lin-beta", []byte("0")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Zero-value Prepared rejected without calling any reducer.
	prop, err := progA.Decide(kernel.Prepared{})
	assertKernelError(t, err, kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
	if !prop.IsEmpty() || prop.Version() != "" {
		t.Fatalf("expected zero Proposal on zero Prepared, got %+v", prop)
	}

	// Foreign Prepared from progA rejected by progB without calling any reducer.
	prop, err = progB.Decide(prepA)
	assertKernelError(t, err, kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
	if !prop.IsEmpty() || prop.Version() != "" {
		t.Fatalf("expected zero Proposal on foreign Prepared, got %+v", prop)
	}

	// Nil Program rejected cleanly.
	var nilProg *kernel.Program
	prop, err = nilProg.Decide(prepA)
	assertKernelError(t, err, kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
	if !prop.IsEmpty() || prop.Version() != "" {
		t.Fatalf("expected zero Proposal on nil Program, got %+v", prop)
	}

	if calls.Load() != 0 {
		t.Fatalf("expected 0 reducer calls on invalid Prepared, got %d", calls.Load())
	}
}

func twoBranchDistinctSpec() graph.Spec {
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "alpha_view", Kind: graph.KindView, Output: "count_v1", Reducer: "norm_av", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}},
			{ID: "alpha_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "norm_ar", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha_view", Schema: "count_v1"}}},
			{ID: "alpha_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "alpha_ready", Schema: "count_v1"}}, Slots: []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
			{ID: "beta_view", Kind: graph.KindView, Output: "count_v1", Reducer: "norm_bv", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}},
			{ID: "beta_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "norm_br", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "beta_view", Schema: "count_v1"}}},
			{ID: "beta_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "beta_ready", Schema: "count_v1"}}, Slots: []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
		},
	}
}

func TestDecideIdleAndTwoBranchIsolation(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := graph.Compile(twoBranchDistinctSpec(), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	counts := map[string]int{}
	var order []string
	reset := func() {
		mu.Lock()
		defer mu.Unlock()
		counts = map[string]int{}
		order = nil
	}
	record := func(name string) {
		mu.Lock()
		counts[name]++
		order = append(order, name)
		mu.Unlock()
	}

	mkNorm := func(name string) kernel.Binding {
		return kernel.Binding{
			Reducer: name,
			Policy:  policyB,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				record(name)
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "normalized", Value: in[0].Value()}, nil
			},
		}
	}
	mkCheck := func(name, slotName string) kernel.Binding {
		return kernel.Binding{
			Reducer: name,
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   []graph.Slot{{Name: slotName, Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}},
			Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				record(name)
				b := in[0].Value().Bytes()
				out := kernel.ReducerOutput{
					Outcome: kernel.OutcomeValue,
					Reason:  "keep",
					Value:   kernel.NewDataValue("result_v1", b),
				}
				if string(b) == "1" {
					out.Reason = "required"
					out.Slots = []kernel.SlotProposal{{
						Name:    slotName,
						Payload: kernel.NewDataValue("request_v1", b),
						Cost:    1,
					}}
				}
				return out, nil
			},
		}
	}

	prog, err := kernel.Bind(plan, prof, []kernel.Binding{
		mkNorm("norm_av"), mkNorm("norm_ar"), mkCheck("check_alpha", "review_alpha"),
		mkNorm("norm_bv"), mkNorm("norm_br"), mkCheck("check_beta", "review_beta"),
	})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		alpha     string
		beta      string
		priorA    string
		priorB    string
		revA      uint64
		revB      uint64
		reqSrc    string
		changed   []string
		rebuild   bool
		wantOrder []string
		wantSlots []string
	}{
		{
			name:      "initial_both_zero",
			alpha:     "0",
			beta:      "0",
			revA:      1,
			revB:      1,
			reqSrc:    "alpha",
			changed:   []string{"alpha", "beta"},
			wantOrder: []string{"norm_av", "norm_ar", "check_alpha", "norm_bv", "norm_br", "check_beta"},
			wantSlots: nil,
		},
		{
			name:      "alpha_only_changed_to_one",
			alpha:     "1",
			beta:      "0",
			priorA:    "0",
			priorB:    "0",
			revA:      2,
			revB:      1,
			reqSrc:    "alpha",
			changed:   []string{"alpha"},
			wantOrder: []string{"norm_av", "norm_ar", "check_alpha"},
			wantSlots: []string{"review_alpha"},
		},
		{
			name:      "beta_only_changed_to_one",
			alpha:     "0",
			beta:      "1",
			priorA:    "0",
			priorB:    "0",
			revA:      1,
			revB:      2,
			reqSrc:    "beta",
			changed:   []string{"beta"},
			wantOrder: []string{"norm_bv", "norm_br", "check_beta"},
			wantSlots: []string{"review_beta"},
		},
		{
			name:      "both_one",
			alpha:     "1",
			beta:      "1",
			revA:      1,
			revB:      1,
			reqSrc:    "alpha",
			changed:   []string{"alpha", "beta"},
			wantOrder: []string{"norm_av", "norm_ar", "check_alpha", "norm_bv", "norm_br", "check_beta"},
			wantSlots: []string{"review_alpha", "review_beta"},
		},
		{
			name:      "readonly_rebuild_suppresses_slots",
			alpha:     "1",
			beta:      "1",
			revA:      1,
			revB:      1,
			changed:   []string{"alpha", "beta"},
			rebuild:   true,
			wantOrder: []string{"norm_av", "norm_ar", "check_alpha", "norm_bv", "norm_br", "check_beta"},
			wantSlots: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reset()
			var prior []kernel.SourceEntry
			if tc.priorA != "" {
				prior = []kernel.SourceEntry{
					validSource("alpha", 1, "lin-alpha", []byte(tc.priorA)),
					validSource("beta", 1, "lin-beta", []byte(tc.priorB)),
				}
			}
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              tc.name,
				TriggerBindingDigest: "bind-" + tc.name,
				RequestSource:        tc.reqSrc,
				PriorSources:         prior,
				Sources: []kernel.SourceEntry{
					validSource("alpha", tc.revA, "lin-alpha", []byte(tc.alpha)),
					validSource("beta", tc.revB, "lin-beta", []byte(tc.beta)),
				},
				Changed:         tc.changed,
				ReadOnlyRebuild: tc.rebuild,
			})
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			prop, err := prog.Decide(prep)
			if err != nil {
				t.Fatalf("Decide: %v", err)
			}
			if prop.Version() != prep.Version() {
				t.Fatalf("Proposal.Version() = %s, want %s", prop.Version(), prep.Version())
			}
			if len(tc.wantOrder) == 0 && !prop.IsEmpty() {
				t.Fatalf("expected empty proposal on idle pass, got %+v", prop)
			}
			mu.Lock()
			gotOrder := slices.Clone(order)
			mu.Unlock()
			if !slices.Equal(gotOrder, tc.wantOrder) {
				t.Fatalf("call order = %v, want %v", gotOrder, tc.wantOrder)
			}
			var gotSlots []string
			for _, s := range prop.Slots() {
				gotSlots = append(gotSlots, s.Name)
			}
			if !slices.Equal(gotSlots, tc.wantSlots) {
				t.Fatalf("slots = %v, want %v", gotSlots, tc.wantSlots)
			}
			if tc.rebuild {
				if !prop.IsReadOnlyRebuild() {
					t.Fatal("expected IsReadOnlyRebuild() == true")
				}
				suppressedCount := 0
				for _, tr := range prop.Trace() {
					if tr.SlotsSuppressed {
						suppressedCount++
					}
				}
				if suppressedCount != 2 {
					t.Fatalf("expected 2 suppressed trace entries, got %d", suppressedCount)
				}
			}
		})
	}
}

func TestP14PropagationDenyPrecedenceAndCacheReuse(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	dPlan := diamondPlan(t, false)
	var alphaOut, betaOut kernel.ReducerOutput
	var calls map[string]int
	reset := func() {
		calls = map[string]int{}
		alphaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("0"))}
		betaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("1"))}
	}
	// Separate reducers per view so we can inject independent outcomes.
	spec := dPlan.Spec()
	for i := range spec.Nodes {
		if spec.Nodes[i].ID == "alpha_view" {
			spec.Nodes[i].Reducer = "norm_a"
		}
		if spec.Nodes[i].ID == "beta_view" {
			spec.Nodes[i].Reducer = "norm_b"
		}
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	prog, err := kernel.Bind(plan, prof, []kernel.Binding{
		{
			Reducer: "norm_a",
			Policy:  policyB,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				calls["alpha_view"]++
				return alphaOut, nil
			},
		},
		{
			Reducer: "norm_b",
			Policy:  policyB,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				calls["beta_view"]++
				return betaOut, nil
			},
		},
		{
			Reducer: "join_check",
			Policy:  policyA,
			Inputs: []kernel.PortSpec{
				{Name: "left", Schema: "count_v1"},
				{Name: "right", Schema: "count_v1"},
			},
			Output: "result_v1",
			Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				calls["join_dec"]++
				combined := append(in[0].Value().Bytes(), in[1].Value().Bytes()...)
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "joined", Value: kernel.NewDataValue("result_v1", combined)}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unavailable input propagates missing_evidence without calling view or decision.
	reset()
	prepMissing, err := prog.Prepare(kernel.Input{
		Trigger:              "miss",
		TriggerBindingDigest: "b-miss",
		RequestSource:        "beta",
		Sources: []kernel.SourceEntry{
			{ID: "alpha", Revision: 1, LineageDigest: "lin-a", Schema: "count_v1", Status: kernel.SourceMissing},
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}
	propMissing, err := prog.Decide(prepMissing)
	if err != nil {
		t.Fatal(err)
	}
	if calls["alpha_view"] != 0 || calls["join_dec"] != 0 || calls["beta_view"] != 1 {
		t.Fatalf("unexpected calls on missing alpha: %v", calls)
	}
	dec := propMissing.Decisions()[0]
	if dec.Outcome != kernel.OutcomeAbstain || dec.Reason != kernel.ReasonMissingEvidence {
		t.Fatalf("decision = %+v, want abstain/missing_evidence", dec)
	}

	// 2. Deny takes precedence over abstain/missing (both orders).
	for _, tc := range []struct {
		name      string
		alphaDeny bool
	}{
		{"alpha_missing_beta_deny", false},
		{"alpha_deny_beta_revoked", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset()
			var srcs []kernel.SourceEntry
			var reqSrc string
			if tc.alphaDeny {
				alphaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: "policy_block"}
				reqSrc = "alpha"
				srcs = []kernel.SourceEntry{
					validSource("alpha", 1, "lin-a", []byte("0")),
					{ID: "beta", Revision: 1, LineageDigest: "lin-b", Schema: "count_v1", Status: kernel.SourceRevoked},
				}
			} else {
				betaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: "policy_block"}
				reqSrc = "beta"
				srcs = []kernel.SourceEntry{
					{ID: "alpha", Revision: 1, LineageDigest: "lin-a", Schema: "count_v1", Status: kernel.SourceMissing},
					validSource("beta", 1, "lin-b", []byte("1")),
				}
			}
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              tc.name,
				TriggerBindingDigest: "b-" + tc.name,
				RequestSource:        reqSrc,
				Sources:              srcs,
				Changed:              []string{"alpha", "beta"},
			})
			if err != nil {
				t.Fatal(err)
			}
			prop, err := prog.Decide(prep)
			if err != nil {
				t.Fatal(err)
			}
			if calls["join_dec"] != 0 {
				t.Fatalf("expected join_dec skipped, got %d calls", calls["join_dec"])
			}
			d := prop.Decisions()[0]
			if d.Outcome != kernel.OutcomeDeny || d.Reason != kernel.ReasonUpstreamDenied {
				t.Fatalf("decision = %+v, want deny/upstream_denied", d)
			}
		})
	}

	// 3. Cached ViewDelta reuse from pass 1 avoids recomputing beta_view in pass 2.
	reset()
	prep1, err := prog.Prepare(kernel.Input{
		Trigger:              "p1",
		TriggerBindingDigest: "b-p1",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}
	prop1, err := prog.Decide(prep1)
	if err != nil {
		t.Fatal(err)
	}
	var betaCache kernel.CachedValue
	for _, vd := range prop1.Views() {
		if vd.NodeID == "beta_view" {
			betaCache = vd.CachedValue()
		}
	}

	reset()
	alphaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("9"))}
	prep2, err := prog.Prepare(kernel.Input{
		Trigger:              "p2",
		TriggerBindingDigest: "b-p2",
		RequestSource:        "alpha",
		PriorSources:         prep1.Sources(),
		Sources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-a", []byte("9")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed:      []string{"alpha"},
		CachedValues: []kernel.CachedValue{betaCache},
	})
	if err != nil {
		t.Fatal(err)
	}
	prop2, err := prog.Decide(prep2)
	if err != nil {
		t.Fatal(err)
	}
	if calls["beta_view"] != 0 || calls["alpha_view"] != 1 || calls["join_dec"] != 1 {
		t.Fatalf("unexpected cache-reuse calls: %v", calls)
	}
	if string(prop2.Decisions()[0].Value.Bytes()) != "91" {
		t.Fatalf("joined value = %q, want %q", prop2.Decisions()[0].Value.Bytes(), "91")
	}

	// 4. Cached deny parent propagates upstream_denied without invoking parent or child.
	reset()
	betaOut = kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: "blocked"}
	prepDeny, err := prog.Prepare(kernel.Input{
		Trigger:              "pd",
		TriggerBindingDigest: "b-pd",
		RequestSource:        "beta",
		PriorSources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			validSource("beta", 1, "lin-b", []byte("0")),
		},
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			validSource("beta", 2, "lin-b", []byte("1")),
		},
		Changed: []string{"beta"},
		CachedValues: []kernel.CachedValue{{
			NodeID:         "alpha_view",
			Schema:         "count_v1",
			Outcome:        kernel.OutcomeValue,
			Reason:         "ok",
			Value:          kernel.NewDataValue("count_v1", []byte("0")),
			ContentDigest:  kernel.ContentDigest([]byte("0")),
			ProducerPolicy: policyB,
			PlanDigest:     plan.Digest(),
			ProfileDigest:  prof.Digest(),
			Support:        []kernel.SourceSupport{{ID: "alpha", Revision: 1, LineageDigest: "lin-a", Status: kernel.SourceValid, ContentDigest: kernel.ContentDigest([]byte("0"))}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	propDeny, err := prog.Decide(prepDeny)
	if err != nil {
		t.Fatal(err)
	}
	betaDenyCache := propDeny.Views()[0].CachedValue()
	reset()
	prepUseDeny, err := prog.Prepare(kernel.Input{
		Trigger:              "pd2",
		TriggerBindingDigest: "b-pd2",
		RequestSource:        "alpha",
		PriorSources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			validSource("beta", 2, "lin-b", []byte("1")),
		},
		Sources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-a", []byte("7")),
			validSource("beta", 2, "lin-b", []byte("1")),
		},
		Changed:      []string{"alpha"},
		CachedValues: []kernel.CachedValue{betaDenyCache},
	})
	if err != nil {
		t.Fatal(err)
	}
	propUseDeny, err := prog.Decide(prepUseDeny)
	if err != nil {
		t.Fatal(err)
	}
	if calls["beta_view"] != 0 || calls["join_dec"] != 0 || propUseDeny.Decisions()[0].Outcome != kernel.OutcomeDeny || propUseDeny.Decisions()[0].Reason != kernel.ReasonUpstreamDenied {
		t.Fatalf("cached deny did not propagate: calls=%v dec=%+v", calls, propUseDeny.Decisions()[0])
	}
}

func TestP14ReducerFaultsPanicAndSlotContractValidation(t *testing.T) {
	// Graph with one view (succeeds first) feeding a decision with two ordered slots [slot_a, slot_b].
	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "v", Kind: graph.KindView, Output: "count_v1", Reducer: "view_fn", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}},
			{
				ID:      "d",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "dec_fn",
				Policy:  policyA,
				Inputs:  []graph.Port{{Name: "value", From: "v", Schema: "count_v1"}},
				Slots: []graph.Slot{
					{Name: "slot_a", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 2},
					{Name: "slot_b", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 2},
				},
			},
		},
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	pSpec := testProfileSpec(mater.Obligation)
	pSpec.PassLimits.MaxPayloadBytes = 8
	pSpec.PassLimits.MaxTransientBytes = 10
	pSpec.PassLimits.MaxProposedSlots = 2
	pSpec.PassLimits.MaxSlotCost = 4
	prof, err := kernel.NewProfile(pSpec)
	if err != nil {
		t.Fatal(err)
	}

	okView := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("1234"))}, nil
	}
	okVal := kernel.NewDataValue("result_v1", []byte("1"))
	okSlotPayload := kernel.NewDataValue("request_v1", []byte("x"))

	faultCases := []struct {
		name         string
		viewFn       kernel.Reducer
		decFn        kernel.Reducer
		wantSentinel error
		wantCode     kernel.ErrorCode
		forbidSubstr string
	}{
		{
			name:   "reducer_error",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{}, errors.New("secret-err-payload")
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeReducerError,
			forbidSubstr: "secret-err-payload",
		},
		{
			name:   "reducer_panic_string",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				panic("secret-panic-payload")
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeReducerPanic,
			forbidSubstr: "secret-panic-payload",
		},
		{
			name:   "reducer_panic_nil",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				panic(nil)
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeReducerPanic,
		},
		{
			name:   "mutated_input_slice",
			viewFn: okView,
			decFn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				in[0] = kernel.NewNamedValue("hijack", okVal)
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInputAliased,
		},
		{
			name:   "unknown_outcome",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: "bogus", Reason: "ok"}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidOutcome,
		},
		{
			name:   "empty_reason",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "", Value: okVal}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidReason,
		},
		{
			name:   "invalid_reason_with_secret",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "SECRET_REASON_TEXT", Value: okVal}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidReason,
			forbidSubstr: "SECRET_REASON_TEXT",
		},
		{
			name:   "overlong_reason",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: strings.Repeat("a", 65), Value: okVal}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidReason,
		},
		{
			name:   "deny_with_value",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: "no", Value: okVal}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidValue,
		},
		{
			name:   "abstain_with_slot",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeAbstain, Reason: "skip", Slots: []kernel.SlotProposal{{Name: "slot_a", Payload: okSlotPayload, Cost: 1}}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeSlotForbidden,
		},
		{
			name:   "wrong_output_schema",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("1"))}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidValue,
		},
		{
			name:   "unset_output_value",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok"}, nil
			},
			wantSentinel: kernel.ErrReducer,
			wantCode:     kernel.CodeInvalidValue,
		},
		{
			name:   "oversized_output_value",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("123456789"))}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeCeilingExceeded,
		},
		{
			name: "view_emits_slot",
			viewFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("1")), Slots: []kernel.SlotProposal{{Name: "slot_a", Payload: okSlotPayload, Cost: 1}}}, nil
			},
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeSlotForbidden,
		},
		{
			name:   "undeclared_slot",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{{Name: "ghost", Payload: okSlotPayload, Cost: 1}}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeInvalidSlot,
		},
		{
			name:   "duplicate_slot",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{
					{Name: "slot_a", Payload: okSlotPayload, Cost: 1},
					{Name: "slot_a", Payload: okSlotPayload, Cost: 1},
				}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeDuplicateSlot,
		},
		{
			name:   "reordered_slot",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{
					{Name: "slot_b", Payload: okSlotPayload, Cost: 1},
					{Name: "slot_a", Payload: okSlotPayload, Cost: 1},
				}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeSlotOrder,
		},
		{
			name:   "slot_cost_zero",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{{Name: "slot_a", Payload: okSlotPayload, Cost: 0}}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeSlotCostInvalid,
		},
		{
			name:   "slot_cost_over_ceiling",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{{Name: "slot_a", Payload: okSlotPayload, Cost: 3}}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeSlotCostInvalid,
		},
		{
			name:   "slot_wrong_schema",
			viewFn: okView,
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{{Name: "slot_a", Payload: kernel.NewDataValue("count_v1", []byte("1")), Cost: 1}}}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeInvalidSlot,
		},
		{
			name:   "transient_bytes_exhausted_on_last_node",
			viewFn: okView, // 4 bytes
			decFn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				// 4 + 7 = 11 > MaxTransientBytes (10), though 7 <= MaxPayloadBytes (8).
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("1234567"))}, nil
			},
			wantSentinel: kernel.ErrProposal,
			wantCode:     kernel.CodeTransientLimit,
		},
	}

	for _, tc := range faultCases {
		t.Run(tc.name, func(t *testing.T) {
			prog, err := kernel.Bind(plan, prof, []kernel.Binding{
				{Reducer: "view_fn", Policy: policyB, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: tc.viewFn},
				{
					Reducer: "dec_fn",
					Policy:  policyA,
					Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
					Output:  "result_v1",
					Slots:   spec.Nodes[2].Slots,
					Fn:      tc.decFn,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              "t",
				TriggerBindingDigest: "b",
				RequestSource:        "alpha",
				Sources:              []kernel.SourceEntry{validSource("alpha", 1, "lin-a", []byte("1"))},
				Changed:              []string{"alpha"},
			})
			if err != nil {
				t.Fatal(err)
			}
			prop, err := prog.Decide(prep)
			ke := assertKernelError(t, err, tc.wantSentinel, tc.wantCode)
			if !prop.IsEmpty() || prop.Version() != "" || len(prop.Views()) != 0 {
				t.Fatalf("fault %s leaked partial proposal: %+v", tc.name, prop)
			}
			if tc.forbidSubstr != "" && strings.Contains(ke.Error(), tc.forbidSubstr) {
				t.Fatalf("fault %s leaked forbidden text %q in error: %s", tc.name, tc.forbidSubstr, ke.Error())
			}
		})
	}

	// Valid ordered subset [slot_b] succeeds.
	progOK, err := kernel.Bind(plan, prof, []kernel.Binding{
		{Reducer: "view_fn", Policy: policyB, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: okView},
		{
			Reducer: "dec_fn",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   spec.Nodes[2].Slots,
			Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: okVal, Slots: []kernel.SlotProposal{{Name: "slot_b", Payload: okSlotPayload, Cost: 1}}}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	prepOK, _ := progOK.Prepare(kernel.Input{
		Trigger:              "t",
		TriggerBindingDigest: "b",
		RequestSource:        "alpha",
		Sources:              []kernel.SourceEntry{validSource("alpha", 1, "lin-a", []byte("1"))},
		Changed:              []string{"alpha"},
	})
	propOK, err := progOK.Decide(prepOK)
	if err != nil || len(propOK.Slots()) != 1 || propOK.Slots()[0].Name != "slot_b" {
		t.Fatalf("ordered subset [slot_b] failed: prop=%+v err=%v", propOK, err)
	}

	// Projection scope decision returning a slot fails closed with CodeSlotForbidden.
	projProf, _ := kernel.NewProfile(testProfileSpec(mater.Projection))
	projPlan := diamondPlan(t, false)
	projBS := diamondBindings(false)
	projBS[1].Fn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeValue,
			Reason:  "ok",
			Value:   okVal,
			Slots:   []kernel.SlotProposal{{Name: "anything", Payload: okSlotPayload, Cost: 1}},
		}, nil
	}
	projProg, err := kernel.Bind(projPlan, projProf, projBS)
	if err != nil {
		t.Fatal(err)
	}
	projPrep, _ := projProg.Prepare(kernel.Input{
		Trigger:              "tp",
		TriggerBindingDigest: "bp",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("1")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha", "beta"},
	})
	_, err = projProg.Decide(projPrep)
	assertKernelError(t, err, kernel.ErrProposal, kernel.CodeSlotForbidden)
}

func TestP17ProposalImmutabilityAndConcurrency(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	plan := loadTwoReviewPlan(t)
	prog, err := kernel.Bind(plan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}
	prep, err := prog.Prepare(kernel.Input{
		Trigger:              "conc",
		TriggerBindingDigest: "b-conc",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("1")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}

	baseProp, err := prog.Decide(prep)
	if err != nil {
		t.Fatal(err)
	}

	// Mutate every returned slice/buffer on baseProp and confirm isolation.
	vs := baseProp.Views()
	vs[0].Support[0].Revision = 999
	ds := baseProp.Decisions()
	ds[0].SlotNames[0] = "tampered"
	ss := baseProp.Slots()
	ss[0].Payload.Bytes()[0] = 'X'
	aff := baseProp.Affected()
	aff[0] = "tampered"
	tr := baseProp.Trace()
	tr[0].Inputs[0].Digest = "tampered"

	if baseProp.Views()[0].Support[0].Revision != 1 ||
		baseProp.Decisions()[0].SlotNames[0] != "review_alpha" ||
		string(baseProp.Slots()[0].Payload.Bytes()) != "1" ||
		baseProp.Affected()[0] != "alpha_view" ||
		baseProp.Trace()[0].Inputs[0].Digest != kernel.ContentDigest([]byte("1")) {
		t.Fatal("mutating Proposal getter outputs leaked into Proposal")
	}

	// Concurrent Decide calls against one shared *Program produce identical deterministic traces.
	const workers = 16
	results := make([]kernel.Proposal, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p, err := prog.Decide(prep)
			if err != nil {
				t.Errorf("worker %d Decide: %v", i, err)
				return
			}
			results[i] = p
		}(i)
	}
	wg.Wait()

	wantTrace := baseProp.Trace()
	for i, r := range results {
		if r.Version() != baseProp.Version() || !reflect.DeepEqual(r.Trace(), wantTrace) {
			t.Fatalf("worker %d trace/version diverged", i)
		}
	}

	// Concurrent Decide calls with distinct isolated Prepared inputs on one shared *Program
	// produce their own exact version, trace, and slots with zero cross-contamination.
	combos := []struct {
		name      string
		alpha     string
		beta      string
		wantSlots []string
	}{
		{"a0_b0", "0", "0", nil},
		{"a1_b0", "1", "0", []string{"review_alpha"}},
		{"a0_b1", "0", "1", []string{"review_beta"}},
		{"a1_b1", "1", "1", []string{"review_alpha", "review_beta"}},
	}
	preps := make([]kernel.Prepared, len(combos))
	expected := make([]kernel.Proposal, len(combos))
	for i, c := range combos {
		p, err := prog.Prepare(kernel.Input{
			Trigger:              "iso-" + c.name,
			TriggerBindingDigest: "bind-iso-" + c.name,
			RequestSource:        "alpha",
			Sources: []kernel.SourceEntry{
				validSource("alpha", 1, "lin-a", []byte(c.alpha)),
				validSource("beta", 1, "lin-b", []byte(c.beta)),
			},
			Changed: []string{"alpha", "beta"},
		})
		if err != nil {
			t.Fatalf("Prepare(%s): %v", c.name, err)
		}
		preps[i] = p
		prop, err := prog.Decide(p)
		if err != nil {
			t.Fatalf("Decide baseline(%s): %v", c.name, err)
		}
		expected[i] = prop
	}

	var isoWG sync.WaitGroup
	for i := range workers {
		idx := i % len(combos)
		isoWG.Add(1)
		go func(worker, idx int) {
			defer isoWG.Done()
			got, err := prog.Decide(preps[idx])
			if err != nil {
				t.Errorf("isolated worker %d (%s) Decide: %v", worker, combos[idx].name, err)
				return
			}
			if got.Version() != expected[idx].Version() || !reflect.DeepEqual(got.Trace(), expected[idx].Trace()) {
				t.Errorf("isolated worker %d (%s) trace/version cross-contaminated", worker, combos[idx].name)
				return
			}
			var gotSlots []string
			for _, s := range got.Slots() {
				gotSlots = append(gotSlots, s.Name)
			}
			if !slices.Equal(gotSlots, combos[idx].wantSlots) {
				t.Errorf("isolated worker %d (%s) slots=%v, want %v", worker, combos[idx].name, gotSlots, combos[idx].wantSlots)
			}
		}(i, idx)
	}
	isoWG.Wait()
}

type fakeClock struct {
	mu     sync.Mutex
	timers map[time.Duration]chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{timers: make(map[time.Duration]chan time.Time)}
}

func (c *fakeClock) Now() time.Time { return time.Now() }

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.timers[d] = ch
	return ch
}

func (c *fakeClock) fire(t *testing.T, d time.Duration) {
	t.Helper()
	c.mu.Lock()
	ch := c.timers[d]
	delete(c.timers, d)
	c.mu.Unlock()
	if ch == nil {
		t.Fatalf("no timer armed for %v", d)
	}
	ch <- time.Now()
	synctest.Wait()
}

type runnerTestHost struct {
	mu        sync.Mutex
	prog      *kernel.Program
	owner     mater.Owner
	active    bool
	revision  uint64
	cursor    int
	inbox     []kernel.Input
	published []kernel.Proposal
	attempts  int
	staleOnce bool
	ambiguous error
	onCommit  func(mater.Guard, kernel.Proposal, mater.Result)
}

func (h *runnerTestHost) Recover(_ context.Context, s mater.Scope) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.active {
		return 0, errors.New("busy")
	}
	h.active = true
	h.owner = mater.Owner{Scope: s, Epoch: h.owner.Epoch + 1}
	return h.owner.Epoch, nil
}

func (h *runnerTestHost) Release(_ context.Context, o mater.Owner) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if o != h.owner {
		return errors.New("owner mismatch")
	}
	h.active = false
	return nil
}

func (h *runnerTestHost) Next(_ context.Context, o mater.Owner, limits mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
	h.mu.Lock()
	if h.cursor >= len(h.inbox) {
		h.mu.Unlock()
		return mater.Snapshot[kernel.Prepared]{}, false, nil
	}
	in := h.inbox[h.cursor]
	rev := h.revision
	step := uint64(h.cursor + 1)
	h.mu.Unlock()

	prep, err := h.prog.Prepare(in)
	if err != nil {
		return mater.Snapshot[kernel.Prepared]{}, false, err
	}
	items := max(1, len(prep.Dirty()))
	if items > limits.MaxItems || prep.ByteSize() > limits.MaxBytes {
		return mater.Snapshot[kernel.Prepared]{}, false, errors.New("oversize snapshot")
	}
	return mater.Snapshot[kernel.Prepared]{
		Guard: mater.Guard{
			Owner:    o,
			Revision: rev,
			Trigger:  prep.Trigger(),
			Version:  prep.Version(),
			Step:     step,
		},
		Items: items,
		Bytes: prep.ByteSize(),
		Input: prep,
	}, true, nil
}

func (h *runnerTestHost) Commit(_ context.Context, g mater.Guard, p kernel.Proposal) (mater.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.attempts++
	if h.ambiguous != nil {
		err := h.ambiguous
		h.ambiguous = nil
		return mater.Result{}, err
	}
	if h.staleOnce || g.Owner != h.owner || !h.active || g.Revision != h.revision {
		h.staleOnce = false
		return mater.Result{Status: mater.Stale}, nil
	}
	h.published = append(h.published, p)
	h.cursor++
	h.revision++
	res := mater.Result{Status: mater.Applied, More: h.cursor < len(h.inbox)}
	if h.onCommit != nil {
		h.onCommit(g, p, res)
	}
	return res, nil
}

func TestP16RunnerIntegrationWithMaterNewWithReducer(t *testing.T) {
	limits := testMaterLimits()
	scope := testScope(mater.Obligation)
	pSpec := testProfileSpec(mater.Obligation)
	pSpec.PassLimits.MaxPayloadBytes = 4
	pSpec.PassLimits.MaxTransientBytes = 6
	prof, err := kernel.NewProfile(pSpec)
	if err != nil {
		t.Fatal(err)
	}
	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "v", Kind: graph.KindView, Output: "count_v1", Reducer: "copy_v", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}},
			{ID: "d", Kind: graph.KindDecision, Output: "result_v1", Reducer: "emit_d", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "v", Schema: "count_v1"}}},
		},
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	makeProg := func(onDecide func()) *kernel.Program {
		t.Helper()
		prog, err := kernel.Bind(plan, prof, []kernel.Binding{
			{
				Reducer: "copy_v",
				Policy:  policyB,
				Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
				Output:  "count_v1",
				Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: in[0].Value()}, nil
				},
			},
			{
				Reducer: "emit_d",
				Policy:  policyA,
				Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
				Output:  "result_v1",
				Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					if onDecide != nil {
						onDecide()
					}
					return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", in[0].Value().Bytes())}, nil
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return prog
	}

	mkInput := func(trig string, rev uint64, val string) kernel.Input {
		return kernel.Input{
			Trigger:              trig,
			TriggerBindingDigest: "bind-" + trig,
			RequestSource:        "alpha",
			Sources:              []kernel.SourceEntry{validSource("alpha", rev, "lin-a", []byte(val))},
			Changed:              []string{"alpha"},
		}
	}

	// (a) Stale guard causes bounded retry without publishing partial state.
	t.Run("stale_guard_retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			prog := makeProg(nil)
			clk := newFakeClock()
			h := &runnerTestHost{prog: prog, inbox: []kernel.Input{mkInput("r1", 1, "1")}, staleOnce: true}
			ada, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{Clock: clk})
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = ada.Run(t.Context()) }()
			synctest.Wait()
			if h.attempts != 1 || len(h.published) != 0 {
				t.Fatalf("after stale attempt: attempts=%d published=%d", h.attempts, len(h.published))
			}
			clk.fire(t, limits.Yield)
			if h.attempts != 2 || len(h.published) != 1 || h.cursor != 1 {
				t.Fatalf("after retry: attempts=%d published=%d cursor=%d", h.attempts, len(h.published), h.cursor)
			}
			if err := ada.Drain(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	})

	// (b) Cancellation before commit does not publish partial state.
	t.Run("cancel_before_commit", func(t *testing.T) {
		entered := make(chan struct{})
		proceed := make(chan struct{})
		var once sync.Once
		prog := makeProg(func() {
			once.Do(func() {
				close(entered)
				<-proceed
			})
		})
		h := &runnerTestHost{prog: prog, inbox: []kernel.Input{mkInput("r1", 1, "1")}}
		ada, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- ada.Run(ctx) }()
		<-entered
		cancel()
		close(proceed)
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
		if h.attempts != 0 || len(h.published) != 0 || h.cursor != 0 {
			t.Fatalf("cancel leaked commit: attempts=%d published=%d cursor=%d", h.attempts, len(h.published), h.cursor)
		}
	})

	// (c) Late result loses guard check when revision advances during Decide.
	t.Run("late_result_loses_guard", func(t *testing.T) {
		entered := make(chan struct{})
		proceed := make(chan struct{})
		var once sync.Once
		prog := makeProg(func() {
			once.Do(func() {
				close(entered)
				<-proceed
			})
		})
		committed := make(chan struct{}, 1)
		h := &runnerTestHost{
			prog:  prog,
			inbox: []kernel.Input{mkInput("r1", 1, "1")},
			onCommit: func(mater.Guard, kernel.Proposal, mater.Result) {
				committed <- struct{}{}
			},
		}
		ada, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = ada.Run(t.Context()) }()
		<-entered
		h.mu.Lock()
		h.revision = 99 // concurrent writer advanced revision before Commit
		h.mu.Unlock()
		close(proceed)
		<-committed
		if err := ada.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if h.attempts != 2 || len(h.published) != 1 || h.revision != 100 {
			t.Fatalf("late result check: attempts=%d published=%d revision=%d", h.attempts, len(h.published), h.revision)
		}
	})

	// (d) Ambiguous commit stops invocation without retrying as stale; fresh Ada recovers epoch 2.
	t.Run("ambiguous_commit_stops_invocation", func(t *testing.T) {
		errAmbig := errors.New("ambiguous ack")
		prog := makeProg(nil)
		h := &runnerTestHost{prog: prog, inbox: []kernel.Input{mkInput("r1", 1, "1")}, ambiguous: errAmbig}
		ada1, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := ada1.Run(t.Context()); !errors.Is(err, errAmbig) {
			t.Fatalf("Run err = %v, want errAmbig", err)
		}
		if h.attempts != 1 || len(h.published) != 0 || h.active {
			t.Fatalf("ambiguous commit misbehaved: attempts=%d published=%d active=%v", h.attempts, len(h.published), h.active)
		}
		// Fresh Ada recovers under epoch 2 and finishes cleanly.
		committed := make(chan struct{}, 1)
		h.onCommit = func(mater.Guard, kernel.Proposal, mater.Result) { committed <- struct{}{} }
		ada2, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = ada2.Run(t.Context()) }()
		<-committed
		if err := ada2.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if h.owner.Epoch != 2 || len(h.published) != 1 {
			t.Fatalf("recovery state: epoch=%d published=%d", h.owner.Epoch, len(h.published))
		}
	})

	// (e) Last-node transient byte limit failure leaves cursor unchanged; next passes drain backlog with More=true.
	t.Run("transient_limit_and_queued_backlog", func(t *testing.T) {
		prog := makeProg(nil)
		// "1234" -> v emits 4 bytes, d emits 4 bytes -> 8 > MaxTransientBytes (6).
		h := &runnerTestHost{
			prog:  prog,
			inbox: []kernel.Input{mkInput("poison", 1, "1234")},
		}
		ada1, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		err = ada1.Run(t.Context())
		if !errors.Is(err, kernel.ErrProposal) {
			t.Fatalf("Run err = %v, want ErrProposal", err)
		}
		if h.attempts != 0 || len(h.published) != 0 || h.cursor != 0 || h.active {
			t.Fatalf("failed pass mutated host: attempts=%d published=%d cursor=%d active=%v", h.attempts, len(h.published), h.cursor, h.active)
		}

		// Replace poisoned trigger with two bounded triggers and verify More=true on the first.
		synctest.Test(t, func(t *testing.T) {
			clk := newFakeClock()
			var moreFlags []bool
			h.inbox = []kernel.Input{mkInput("ok1", 1, "12"), mkInput("ok2", 2, "34")}
			h.onCommit = func(_ mater.Guard, _ kernel.Proposal, r mater.Result) {
				moreFlags = append(moreFlags, r.More)
			}
			ada2, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, prog, limits, mater.Options{Clock: clk})
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = ada2.Run(t.Context()) }()
			synctest.Wait()
			if len(moreFlags) != 1 || !moreFlags[0] || h.cursor != 1 {
				t.Fatalf("after first bounded trigger: more=%v cursor=%d", moreFlags, h.cursor)
			}
			clk.fire(t, limits.Yield)
			if len(moreFlags) != 2 || moreFlags[1] || h.cursor != 2 {
				t.Fatalf("after second bounded trigger: more=%v cursor=%d", moreFlags, h.cursor)
			}
			if err := ada2.Drain(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	})

	// (f) Last-node slot payload exhausts MaxTransientBytes across two decisions:
	// first branch succeeds (3 bytes + 1-byte slot = 4 bytes), second branch emits
	// 3 bytes + 1-byte slot on the last node exceeding MaxTransientBytes (7),
	// discarding the entire candidate with zero views, decisions, or slots published.
	t.Run("last_node_slot_payload_exhausts_transient_limit", func(t *testing.T) {
		twoPlan := loadTwoReviewPlan(t)
		tightSpec := testProfileSpec(mater.Obligation)
		tightSpec.PassLimits.MaxPayloadBytes = 4
		tightSpec.PassLimits.MaxTransientBytes = 7 // alpha(1+1+1+slot1=4) + beta(1+1+1=3) = 7, beta slot (+1) = 8 > 7!
		tightProf, err := kernel.NewProfile(tightSpec)
		if err != nil {
			t.Fatal(err)
		}
		tightProg, err := kernel.Bind(twoPlan, tightProf, twoReviewBindings())
		if err != nil {
			t.Fatal(err)
		}
		h := &runnerTestHost{
			prog: tightProg,
			inbox: []kernel.Input{{
				Trigger:              "both-slot-overflow",
				TriggerBindingDigest: "bind-both-slot-overflow",
				RequestSource:        "alpha",
				Sources: []kernel.SourceEntry{
					validSource("alpha", 1, "lin-alpha", []byte("1")),
					validSource("beta", 1, "lin-beta", []byte("1")),
				},
				Changed: []string{"alpha", "beta"},
			}},
		}
		ada, err := mater.NewWithReducer[kernel.Prepared, kernel.Proposal](scope, h, tightProg, limits, mater.Options{})
		if err != nil {
			t.Fatal(err)
		}
		err = ada.Run(t.Context())
		assertKernelError(t, err, kernel.ErrProposal, kernel.CodeTransientLimit)
		if h.attempts != 0 || len(h.published) != 0 || h.cursor != 0 || h.active {
			t.Fatalf("last-node slot overflow leaked partial state: attempts=%d published=%d cursor=%d active=%v", h.attempts, len(h.published), h.cursor, h.active)
		}
	})
}
