package graph_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/internal/f02fixtures"
	"github.com/WillBeebe/mater/internal/f02fixtures/matergraph"
)

func f02NativeGoldenOneDecision(reversed bool) graph.Spec {
	alpha := graph.Node{
		ID:      "alpha",
		Kind:    graph.KindInput,
		Output:  "count_v1",
		Reducer: "",
		Policy:  "",
		Inputs:  []graph.Port{},
		Slots:   []graph.Slot{},
	}
	review := graph.Node{
		ID:      "review",
		Kind:    graph.KindDecision,
		Output:  "result_v1",
		Reducer: "check",
		Policy:  f02fixtures.PolicyA,
		Inputs:  []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}},
		Slots: []graph.Slot{{
			Name:       "reviewer",
			Capability: "review",
			Purpose:    "check",
			Schema:     "request_v1",
			Ceiling:    1,
		}},
	}
	nodes := []graph.Node{alpha, review}
	if reversed {
		nodes = []graph.Node{review, alpha}
	}
	return graph.Spec{Schema: graph.SchemaV1, Nodes: nodes}
}

func f02NativeTwoReview(normPin, checkPin string, reversed bool) graph.Spec {
	nodes := []graph.Node{
		{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
		{ID: "alpha_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "alpha_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "alpha_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{
			ID: "alpha_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: checkPin,
			Inputs: []graph.Port{{Name: "value", From: "alpha_ready", Schema: "count_v1"}},
			Slots:  []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}},
		},
		{ID: "beta", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
		{ID: "beta_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "beta_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "beta_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{
			ID: "beta_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: checkPin,
			Inputs: []graph.Port{{Name: "value", From: "beta_ready", Schema: "count_v1"}},
			Slots:  []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}},
		},
	}
	if reversed {
		slices.Reverse(nodes)
	}
	return graph.Spec{Schema: graph.SchemaV1, Nodes: nodes}
}

func f02NativeTwoSlotsMultiPort() graph.Spec {
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "in_a", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: "in_z", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{
				ID: "review", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: f02fixtures.PolicyA,
				Inputs: []graph.Port{
					{Name: "z_in", From: "in_z", Schema: "count_v1"},
					{Name: "a_in", From: "in_a", Schema: "count_v1"},
				},
				Slots: []graph.Slot{
					{Name: "second_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 2},
					{Name: "first_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1},
				},
			},
		},
	}
}

func independentSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func compareCompiledPlanParity(nativePlan, genPlan *graph.Plan, seedSets [][]string) error {
	if nativePlan == nil || genPlan == nil {
		return fmt.Errorf("nil plan: native=%v gen=%v", nativePlan != nil, genPlan != nil)
	}
	if !bytes.Equal(nativePlan.Canonical(), genPlan.Canonical()) {
		return fmt.Errorf("canonical bytes mismatch:\nnative: %s\ngen:    %s", nativePlan.Canonical(), genPlan.Canonical())
	}
	indNative := independentSHA256(nativePlan.Canonical())
	indGen := independentSHA256(genPlan.Canonical())
	if nativePlan.Digest() != indNative {
		return fmt.Errorf("native digest %s != independent sha256 %s", nativePlan.Digest(), indNative)
	}
	if genPlan.Digest() != indGen {
		return fmt.Errorf("generated digest %s != independent sha256 %s", genPlan.Digest(), indGen)
	}
	if nativePlan.Digest() != genPlan.Digest() {
		return fmt.Errorf("digest mismatch: native=%s gen=%s", nativePlan.Digest(), genPlan.Digest())
	}
	if !slices.Equal(nativePlan.Order(), genPlan.Order()) {
		return fmt.Errorf("order mismatch: native=%v gen=%v", nativePlan.Order(), genPlan.Order())
	}
	if !reflect.DeepEqual(nativePlan.Spec(), genPlan.Spec()) {
		return fmt.Errorf("spec mismatch: native=%+v gen=%+v", nativePlan.Spec(), genPlan.Spec())
	}
	for _, seeds := range seedSets {
		nAff, nErr := nativePlan.Affected(seeds)
		gAff, gErr := genPlan.Affected(seeds)
		if (nErr != nil) != (gErr != nil) {
			return fmt.Errorf("Affected(%v) error presence mismatch: native=%v gen=%v", seeds, nErr, gErr)
		}
		if nErr != nil {
			var nge, gge *graph.Error
			if !errors.As(nErr, &nge) || !errors.As(gErr, &gge) || *nge != *gge {
				return fmt.Errorf("Affected(%v) error mismatch: native=%v gen=%v", seeds, nErr, gErr)
			}
			continue
		}
		if !slices.Equal(nAff, gAff) {
			return fmt.Errorf("Affected(%v) mismatch: native=%v gen=%v", seeds, nAff, gAff)
		}
	}
	return nil
}

func TestF02GraphGoldenAndDeclarationOrderParity(t *testing.T) {
	fx := loadGoldenFixture(t)
	lim := graph.DefaultLimits()

	nativePlan, err := graph.Compile(f02NativeGoldenOneDecision(false), lim)
	if err != nil {
		t.Fatalf("Compile native golden: %v", err)
	}
	genDecl, err := matergraph.TryGoldenOneDecision()
	if err != nil {
		t.Fatalf("TryGoldenOneDecision: %v", err)
	}
	genPlan, err := graph.Compile(f02fixtures.ToGraphSpec(genDecl), lim)
	if err != nil {
		t.Fatalf("Compile F01 golden: %v", err)
	}
	if err := compareCompiledPlanParity(nativePlan, genPlan, [][]string{nil, {"alpha"}, {"alpha", "alpha"}}); err != nil {
		t.Fatalf("golden parity failed: %v", err)
	}
	if string(genPlan.Canonical()) != fx.ContractGoldenCanonical {
		t.Fatalf("F01 golden canonical != fixture:\ngot:  %s\nwant: %s", genPlan.Canonical(), fx.ContractGoldenCanonical)
	}
	if genPlan.Digest() != fx.ContractGoldenDigest || genPlan.Digest() != f02fixtures.ContractGoldenDigest {
		t.Fatalf("F01 golden digest = %s, want %s", genPlan.Digest(), fx.ContractGoldenDigest)
	}

	// Changing input declaration order (reversed nodes) must preserve canonical bytes, digest, order, and affected.
	nativeRevPlan, err := graph.Compile(f02NativeGoldenOneDecision(true), lim)
	if err != nil {
		t.Fatalf("Compile native reversed: %v", err)
	}
	genRevDecl, err := matergraph.TryGoldenOneDecisionReversed()
	if err != nil {
		t.Fatalf("TryGoldenOneDecisionReversed: %v", err)
	}
	genRevPlan, err := graph.Compile(f02fixtures.ToGraphSpec(genRevDecl), lim)
	if err != nil {
		t.Fatalf("Compile F01 reversed: %v", err)
	}
	if err := compareCompiledPlanParity(nativeRevPlan, genRevPlan, [][]string{nil, {"alpha"}}); err != nil {
		t.Fatalf("reversed golden parity failed: %v", err)
	}
	if err := compareCompiledPlanParity(nativePlan, genRevPlan, [][]string{nil, {"alpha"}}); err != nil {
		t.Fatalf("declaration order changed golden result: %v", err)
	}
}

func TestF02GraphTwoReviewAndMultiPortParity(t *testing.T) {
	fx := loadGoldenFixture(t)
	lim := graph.DefaultLimits()
	seedSets := [][]string{nil, {"alpha"}, {"beta"}, {"alpha", "beta"}, {"alpha", "alpha"}, {"unknown"}, {"alpha_view"}}

	nativeTwo, err := graph.Compile(f02NativeTwoReview(f02fixtures.PolicyB, f02fixtures.PolicyA, false), lim)
	if err != nil {
		t.Fatalf("Compile native two-review: %v", err)
	}
	nativeTwoRev, err := graph.Compile(f02NativeTwoReview(f02fixtures.PolicyB, f02fixtures.PolicyA, true), lim)
	if err != nil {
		t.Fatalf("Compile native two-review reversed: %v", err)
	}
	genTwo, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoReview()), lim)
	if err != nil {
		t.Fatalf("Compile F01 two-review: %v", err)
	}
	if err := compareCompiledPlanParity(nativeTwo, genTwo, seedSets); err != nil {
		t.Fatalf("two-review parity failed: %v", err)
	}
	if err := compareCompiledPlanParity(nativeTwoRev, genTwo, seedSets); err != nil {
		t.Fatalf("two-review reversed declaration order parity failed: %v", err)
	}
	if string(genTwo.Canonical()) != fx.TwoReviewCanonical {
		t.Fatalf("two-review canonical != fixture:\ngot:  %s\nwant: %s", genTwo.Canonical(), fx.TwoReviewCanonical)
	}

	// Pinned two-review variant using external policy pins from F01 reducer artifact.
	nativePinned, err := graph.Compile(f02NativeTwoReview(f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256, false), lim)
	if err != nil {
		t.Fatalf("Compile native pinned two-review: %v", err)
	}
	genPinnedDecl, err := matergraph.TryTwoReviewWithPins(f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256)
	if err != nil {
		t.Fatalf("TryTwoReviewWithPins: %v", err)
	}
	genPinned, err := graph.Compile(f02fixtures.ToGraphSpec(genPinnedDecl), lim)
	if err != nil {
		t.Fatalf("Compile F01 pinned two-review: %v", err)
	}
	if err := compareCompiledPlanParity(nativePinned, genPinned, seedSets); err != nil {
		t.Fatalf("pinned two-review parity failed: %v", err)
	}
	if genPinned.Digest() == genTwo.Digest() {
		t.Fatal("changing policy pins did not change compiled plan digest")
	}

	// Invalid pin length traps with F5-BOUND in F01 generated declaration helper.
	if _, err := matergraph.TryTwoReviewWithPins("short", f02fixtures.ReducersGoSHA256); err == nil {
		t.Fatal("expected F5-BOUND trap for short pin")
	} else {
		var te matergraph.F5TrapError
		if !errors.As(err, &te) || te.Code != "F5-BOUND" {
			t.Fatalf("expected F5TrapError(F5-BOUND), got %T (%v)", err, err)
		}
	}

	// Multi-port ASCII sorting + explicit slot declaration order preservation.
	nativeSlots, err := graph.Compile(f02NativeTwoSlotsMultiPort(), lim)
	if err != nil {
		t.Fatalf("Compile native two-slots: %v", err)
	}
	genSlots, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoSlotsMultiPort()), lim)
	if err != nil {
		t.Fatalf("Compile F01 two-slots: %v", err)
	}
	if err := compareCompiledPlanParity(nativeSlots, genSlots, [][]string{nil, {"in_a"}, {"in_z"}, {"in_a", "in_z"}}); err != nil {
		t.Fatalf("two-slots multi-port parity failed: %v", err)
	}
	revNode := genSlots.Spec().Nodes[2]
	if revNode.Inputs[0].Name != "a_in" || revNode.Inputs[1].Name != "z_in" {
		t.Fatalf("expected ASCII-sorted ports [a_in, z_in], got %+v", revNode.Inputs)
	}
	if revNode.Slots[0].Name != "second_slot" || revNode.Slots[1].Name != "first_slot" {
		t.Fatalf("expected preserved slot order [second_slot, first_slot], got %+v", revNode.Slots)
	}
}

func TestF02GraphValidationClassParity(t *testing.T) {
	lim := graph.DefaultLimits()
	cases := []struct {
		name      string
		native    graph.Spec
		gen       matergraph.GraphDecl
		wantClass graph.ErrorClass
		wantCode  graph.ErrorCode
		wantNode  string
		wantPort  string
		wantSlot  int
	}{
		{
			name: "cycle",
			native: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
					{ID: "loop_a", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: f02fixtures.PolicyB, Inputs: []graph.Port{{Name: "seed", From: "alpha", Schema: "count_v1"}, {Name: "back", From: "loop_b", Schema: "count_v1"}}, Slots: []graph.Slot{}},
					{ID: "loop_b", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: f02fixtures.PolicyB, Inputs: []graph.Port{{Name: "value", From: "loop_a", Schema: "count_v1"}}, Slots: []graph.Slot{}},
					{ID: "review", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: f02fixtures.PolicyA, Inputs: []graph.Port{{Name: "value", From: "loop_b", Schema: "count_v1"}}, Slots: []graph.Slot{{Name: "reviewer", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
				},
			},
			gen:       matergraph.InvalidCycle(),
			wantClass: graph.ClassCycle,
			wantCode:  graph.CodeCycle,
			wantNode:  "loop_a",
			wantSlot:  -1,
		},
		{
			name: "duplicate_slot",
			native: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
					{ID: "review_one", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: f02fixtures.PolicyA, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}, Slots: []graph.Slot{{Name: "dup_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
					{ID: "review_two", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: f02fixtures.PolicyA, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}, Slots: []graph.Slot{{Name: "dup_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
				},
			},
			gen:       matergraph.InvalidDuplicateSlot(),
			wantClass: graph.ClassName,
			wantCode:  graph.CodeDuplicateSlot,
			wantNode:  "review_two",
			wantSlot:  0,
		},
		{
			name: "incompatible_port",
			native: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
					{ID: "review", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: f02fixtures.PolicyA, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "other_v1"}}, Slots: []graph.Slot{{Name: "reviewer", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}},
				},
			},
			gen:       matergraph.InvalidIncompatiblePort(),
			wantClass: graph.ClassType,
			wantCode:  graph.CodeSchemaMismatch,
			wantNode:  "review",
			wantPort:  "value",
			wantSlot:  -1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, nErr := graph.Compile(tc.native, lim)
			_, gErr := graph.Compile(f02fixtures.ToGraphSpec(tc.gen), lim)
			nge := assertGraphError(t, nErr, tc.wantClass, tc.wantCode, tc.wantNode, tc.wantPort, tc.wantSlot)
			gge := assertGraphError(t, gErr, tc.wantClass, tc.wantCode, tc.wantNode, tc.wantPort, tc.wantSlot)
			if *nge != *gge {
				t.Fatalf("validation error parity mismatch:\nnative: %+v\ngen:    %+v", *nge, *gge)
			}
		})
	}
}

func TestF02GraphParityComparatorNegativeControl(t *testing.T) {
	lim := graph.DefaultLimits()
	nativeTwo, err := graph.Compile(f02NativeTwoReview(f02fixtures.PolicyB, f02fixtures.PolicyA, false), lim)
	if err != nil {
		t.Fatal(err)
	}
	// Disposable generated test double with a single policy pin mutated.
	mutDecl := matergraph.TwoReview()
	mutDecl.Nodes[3].Policy = strings.Repeat("c", 64)
	mutPlan, err := graph.Compile(f02fixtures.ToGraphSpec(mutDecl), lim)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareCompiledPlanParity(nativeTwo, mutPlan, [][]string{{"alpha"}}); err == nil {
		t.Fatal("expected graph parity comparator to reject mutated generated test double")
	}
}
