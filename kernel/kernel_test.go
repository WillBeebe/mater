package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

const (
	policyA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	policyB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	policyC = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

func testScope(kind mater.Kind) mater.Scope {
	return mater.Scope{
		Tenant:      "demo",
		Application: "demo",
		Subject:     "reviewer",
		Kind:        kind,
	}
}

func testMaterLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     4096,
		PassTimeout:  5 * time.Second,
		Reconcile:    time.Minute,
		Yield:        time.Millisecond,
		StaleRetries: 1,
	}
}

func testPassLimits() kernel.PassLimits {
	return kernel.PassLimits{
		MaxEvaluations:    16,
		MaxPayloadBytes:   1024,
		MaxTransientBytes: 8192,
		MaxTraceEntries:   16,
		MaxProposedSlots:  4,
		MaxSlotCost:       10,
	}
}

func testProfileSpec(kind mater.Kind) kernel.ProfileSpec {
	var rights []string
	var purposes []string
	if kind == mater.Obligation {
		rights = []string{"review"}
		purposes = []string{"check"}
	}
	return kernel.ProfileSpec{
		Manifest: mater.ProfileManifest{
			Scope:             testScope(kind),
			ProfileVersion:    "v1",
			InputSchema:       "count_v1",
			OutputSchema:      "result_v1",
			Limits:            testMaterLimits(),
			PermittedEvidence: []string{"count_v1"},
			PermittedOutputs:  []string{"result_v1"},
			AllowedRights:     rights,
		},
		GraphLimits:     graph.DefaultLimits(),
		PassLimits:      testPassLimits(),
		CostUnit:        "unit",
		AllowedPurposes: purposes,
		Codecs: []kernel.CodecSpec{
			{
				Schema:  "count_v1",
				Version: "1",
				Digest:  "codec-count-v1",
				Validate: func(b []byte) error {
					if len(b) == 0 {
						return errors.New("empty count payload")
					}
					return nil
				},
			},
			{Schema: "result_v1", Version: "1", Digest: "codec-result-v1"},
			{Schema: "request_v1", Version: "1", Digest: "codec-request-v1"},
		},
	}
}

func loadTwoReviewPlan(t *testing.T) *graph.Plan {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "testdata", "kernel", "v1", "graph_golden.json"))
	if err != nil {
		t.Fatalf("read graph_golden.json: %v", err)
	}
	var fx struct {
		TwoReviewCanonical string `json:"two_review_canonical"`
	}
	if err := json.Unmarshal(b, &fx); err != nil {
		t.Fatalf("unmarshal graph_golden.json: %v", err)
	}
	plan, err := graph.Decode([]byte(fx.TwoReviewCanonical), graph.DefaultLimits())
	if err != nil {
		t.Fatalf("decode two_review_canonical: %v", err)
	}
	return plan
}

func twoReviewBindings() []kernel.Binding {
	noopView := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeValue,
			Reason:  "normalized",
			Value:   in[0].Value(),
		}, nil
	}
	checkFn := func(slotName string) kernel.Reducer {
		return func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			v := in[0].Value()
			out := kernel.ReducerOutput{
				Outcome: kernel.OutcomeValue,
				Reason:  "keep",
				Value:   kernel.NewDataValue("result_v1", v.Bytes()),
			}
			if slices.Equal(v.Bytes(), []byte("1")) {
				out.Reason = "required"
				out.Slots = []kernel.SlotProposal{{
					Name:    slotName,
					Payload: kernel.NewDataValue("request_v1", v.Bytes()),
					Cost:    1,
				}}
			}
			return out, nil
		}
	}
	return []kernel.Binding{
		{
			Reducer: "normalize",
			Policy:  policyB,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn:      noopView,
		},
		{
			Reducer: "check_alpha",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots: []graph.Slot{{
				Name:       "review_alpha",
				Capability: "review",
				Purpose:    "check",
				Schema:     "request_v1",
				Ceiling:    1,
			}},
			Fn: checkFn("review_alpha"),
		},
		{
			Reducer: "check_beta",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots: []graph.Slot{{
				Name:       "review_beta",
				Capability: "review",
				Purpose:    "check",
				Schema:     "request_v1",
				Ceiling:    1,
			}},
			Fn: checkFn("review_beta"),
		},
	}
}

func diamondPlan(t *testing.T, withSlot bool) *graph.Plan {
	t.Helper()
	var slots []graph.Slot
	if withSlot {
		slots = []graph.Slot{{
			Name:       "review_join",
			Capability: "review",
			Purpose:    "check",
			Schema:     "request_v1",
			Ceiling:    1,
		}}
	}
	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID:      "alpha_view",
				Kind:    graph.KindView,
				Output:  "count_v1",
				Reducer: "normalize",
				Policy:  policyB,
				Inputs:  []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}},
			},
			{
				ID:      "beta_view",
				Kind:    graph.KindView,
				Output:  "count_v1",
				Reducer: "normalize",
				Policy:  policyB,
				Inputs:  []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}},
			},
			{
				ID:      "join_dec",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "join_check",
				Policy:  policyA,
				Inputs: []graph.Port{
					{Name: "left", From: "alpha_view", Schema: "count_v1"},
					{Name: "right", From: "beta_view", Schema: "count_v1"},
				},
				Slots: slots,
			},
		},
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatalf("compile diamond: %v", err)
	}
	return plan
}

func diamondBindings(withSlot bool) []kernel.Binding {
	var slots []graph.Slot
	if withSlot {
		slots = []graph.Slot{{
			Name:       "review_join",
			Capability: "review",
			Purpose:    "check",
			Schema:     "request_v1",
			Ceiling:    1,
		}}
	}
	noop := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: in[0].Value()}, nil
	}
	return []kernel.Binding{
		{
			Reducer: "normalize",
			Policy:  policyB,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn:      noop,
		},
		{
			Reducer: "join_check",
			Policy:  policyA,
			Inputs: []kernel.PortSpec{
				{Name: "left", Schema: "count_v1"},
				{Name: "right", Schema: "count_v1"},
			},
			Output: "result_v1",
			Slots:  slots,
			Fn:     noop,
		},
	}
}

func validSource(id string, rev uint64, lineage string, payload []byte) kernel.SourceEntry {
	return kernel.SourceEntry{
		ID:            id,
		Revision:      rev,
		LineageDigest: lineage,
		Schema:        "count_v1",
		Status:        kernel.SourceValid,
		ContentDigest: kernel.ContentDigest(payload),
		Bytes:         slices.Clone(payload),
	}
}

func assertKernelError(t *testing.T, err error, wantSentinel error, wantCode kernel.ErrorCode) *kernel.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (sentinel=%v, code=%s), got nil", wantSentinel, wantCode)
	}
	if wantSentinel != nil && !errors.Is(err, wantSentinel) {
		t.Fatalf("error = %v, want sentinel %v", err, wantSentinel)
	}
	var ke *kernel.Error
	if !errors.As(err, &ke) {
		t.Fatalf("expected *kernel.Error, got %T (%v)", err, err)
	}
	if wantCode != "" && ke.Code != wantCode {
		t.Fatalf("error code = %q, want %q (err=%v)", ke.Code, wantCode, ke)
	}
	return ke
}

func TestProfileValidationDigestAndImmutability(t *testing.T) {
	base := testProfileSpec(mater.Obligation)
	digest, err := kernel.ComputeProfileDigest(base)
	if err != nil {
		t.Fatalf("ComputeProfileDigest: %v", err)
	}
	if len(digest) != 64 {
		t.Fatalf("digest len = %d, want 64", len(digest))
	}

	// Supplied ProfileDigest matching computed digest succeeds.
	withDigest := base
	withDigest.ProfileDigest = digest
	prof, err := kernel.NewProfile(withDigest)
	if err != nil {
		t.Fatalf("NewProfile with verified digest: %v", err)
	}
	if prof.Digest() != digest {
		t.Fatalf("prof.Digest() = %s, want %s", prof.Digest(), digest)
	}

	// Mutating caller slices or getter slices cannot mutate Profile.
	withDigest.Manifest.AllowedRights[0] = "tampered"
	withDigest.AllowedPurposes[0] = "tampered"
	gotManifest := prof.Manifest()
	gotManifest.AllowedRights[0] = "mutated"
	if prof.Manifest().AllowedRights[0] != "review" {
		t.Fatalf("Profile manifest mutated via caller slice: %v", prof.Manifest().AllowedRights)
	}
	gotPurposes := prof.AllowedPurposes()
	gotPurposes[0] = "mutated"
	if prof.AllowedPurposes()[0] != "check" {
		t.Fatalf("Profile purposes mutated via getter: %v", prof.AllowedPurposes())
	}

	// Shuffled sets produce identical ProfileDigest.
	shuffled := testProfileSpec(mater.Obligation)
	shuffled.Manifest.PermittedEvidence = []string{"count_v1", "extra_ev"}
	shuffled.Manifest.AllowedRights = []string{"review", "notify"}
	shuffled.AllowedPurposes = []string{"check", "audit"}
	shuffled.Codecs = []kernel.CodecSpec{
		{Schema: "request_v1", Version: "1", Digest: "codec-request-v1"},
		{Schema: "count_v1", Version: "1", Digest: "codec-count-v1"},
		{Schema: "result_v1", Version: "1", Digest: "codec-result-v1"},
	}
	dShuf1, err := kernel.ComputeProfileDigest(shuffled)
	if err != nil {
		t.Fatal(err)
	}
	shuffled.Manifest.PermittedEvidence = []string{"extra_ev", "count_v1"}
	shuffled.Manifest.AllowedRights = []string{"notify", "review"}
	shuffled.AllowedPurposes = []string{"audit", "check"}
	slices.Reverse(shuffled.Codecs)
	dShuf2, err := kernel.ComputeProfileDigest(shuffled)
	if err != nil {
		t.Fatal(err)
	}
	if dShuf1 != dShuf2 {
		t.Fatalf("shuffled profile sets diverged: %s != %s", dShuf1, dShuf2)
	}

	// Tampered ProfileDigest fails closed.
	badDigest := base
	badDigest.ProfileDigest = strings.Repeat("0", 64)
	_, err = kernel.NewProfile(badDigest)
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeProfileDigest)

	// Zero-value Profile fails closed.
	var zeroProf kernel.Profile
	if err := zeroProf.Validate(); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("zero Profile Validate = %v, want ErrInvalidProfile", err)
	}

	// Projection profile with 0 slots and MaxProposedSlots=0, MaxSlotCost=0 succeeds.
	projZeroSlots := testProfileSpec(mater.Projection)
	projZeroSlots.PassLimits.MaxProposedSlots = 0
	projZeroSlots.PassLimits.MaxSlotCost = 0
	if _, err := kernel.NewProfile(projZeroSlots); err != nil {
		t.Fatalf("Projection profile with zero slot ceilings failed: %v", err)
	}

	// Invalid profile configurations must be refused.
	badCases := map[string]func(*kernel.ProfileSpec){
		"bad_scope":          func(s *kernel.ProfileSpec) { s.Manifest.Scope.Subject = "" },
		"bad_manifest_limit": func(s *kernel.ProfileSpec) { s.Manifest.Limits.MaxItems = 0 },
		"empty_evidence":     func(s *kernel.ProfileSpec) { s.Manifest.PermittedEvidence = nil },
		"bad_graph_limits":   func(s *kernel.ProfileSpec) { s.GraphLimits.MaxNodes = 0 },
		"zero_max_eval":      func(s *kernel.ProfileSpec) { s.PassLimits.MaxEvaluations = 0 },
		"zero_max_payload":   func(s *kernel.ProfileSpec) { s.PassLimits.MaxPayloadBytes = 0 },
		"transient_lt_pay":   func(s *kernel.ProfileSpec) { s.PassLimits.MaxTransientBytes = s.PassLimits.MaxPayloadBytes - 1 },
		"zero_max_trace":     func(s *kernel.ProfileSpec) { s.PassLimits.MaxTraceEntries = 0 },
		"neg_slots":          func(s *kernel.ProfileSpec) { s.PassLimits.MaxProposedSlots = -1 },
		"neg_slot_cost":      func(s *kernel.ProfileSpec) { s.PassLimits.MaxSlotCost = -1 },
		"pos_slots_0_cost":   func(s *kernel.ProfileSpec) { s.PassLimits.MaxProposedSlots = 1; s.PassLimits.MaxSlotCost = 0 },
		"empty_cost_unit":    func(s *kernel.ProfileSpec) { s.CostUnit = "" },
		"ws_cost_unit":       func(s *kernel.ProfileSpec) { s.CostUnit = " unit " },
		"empty_codecs":       func(s *kernel.ProfileSpec) { s.Codecs = nil },
		"dup_codec":          func(s *kernel.ProfileSpec) { s.Codecs = append(s.Codecs, s.Codecs[0]) },
		"bad_purpose":        func(s *kernel.ProfileSpec) { s.AllowedPurposes = []string{"INVALID"} },
		"bad_policy_pin": func(s *kernel.ProfileSpec) {
			s.ApprovedPolicies = []kernel.PolicyApproval{{Reducer: "normalize", Policy: "short"}}
		},
		"dup_approved_policy": func(s *kernel.ProfileSpec) {
			s.ApprovedPolicies = []kernel.PolicyApproval{
				{Reducer: "normalize", Policy: policyB},
				{Reducer: "normalize", Policy: policyB},
			}
		},
	}
	for name, mutate := range badCases {
		t.Run(name, func(t *testing.T) {
			s := testProfileSpec(mater.Obligation)
			mutate(&s)
			if _, err := kernel.NewProfile(s); !errors.Is(err, kernel.ErrInvalidProfile) {
				t.Fatalf("NewProfile(%s) = %v, want ErrInvalidProfile", name, err)
			}
		})
	}
}

func TestP11BindValidationCeilingsAndOverflow(t *testing.T) {
	twoPlan := loadTwoReviewPlan(t)
	oblProf, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}

	// Happy path: two-review plan binds cleanly with 3 bindings (normalize reused 4x).
	prog, err := kernel.Bind(twoPlan, oblProf, twoReviewBindings())
	if err != nil {
		t.Fatalf("Bind(twoReview): %v", err)
	}
	if prog.Plan().Digest() != twoPlan.Digest() || prog.Profile().Digest() != oblProf.Digest() {
		t.Fatal("Program plan or profile digest mismatch")
	}

	// Nil / zero plan & zero profile refused.
	if _, err := kernel.Bind(nil, oblProf, twoReviewBindings()); !errors.Is(err, kernel.ErrBinding) {
		t.Fatalf("Bind(nil plan) = %v", err)
	}
	if _, err := kernel.Bind(&graph.Plan{}, oblProf, twoReviewBindings()); !errors.Is(err, kernel.ErrBinding) {
		t.Fatalf("Bind(zero plan) = %v", err)
	}
	if _, err := kernel.Bind(twoPlan, kernel.Profile{}, twoReviewBindings()); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("Bind(zero profile) = %v", err)
	}

	// Projection scope with slots refused before work.
	projProf, err := kernel.NewProfile(testProfileSpec(mater.Projection))
	if err != nil {
		t.Fatal(err)
	}
	_, err = kernel.Bind(twoPlan, projProf, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeProjectionSlots)

	// Projection scope without slots succeeds; even unused slotful binding is refused.
	noSlotDiamond := diamondPlan(t, false)
	if _, err := kernel.Bind(noSlotDiamond, projProf, diamondBindings(false)); err != nil {
		t.Fatalf("Projection Bind without slots failed: %v", err)
	}
	_, err = kernel.Bind(noSlotDiamond, projProf, diamondBindings(true))
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeProjectionSlots)

	// Missing binding and doubled binding.
	bindings := twoReviewBindings()
	_, err = kernel.Bind(twoPlan, oblProf, bindings[:2])
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeMissingBinding)

	doubled := append(slices.Clone(bindings), bindings[0])
	_, err = kernel.Bind(twoPlan, oblProf, doubled)
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDuplicateBinding)

	// Nil Fn refused.
	nilFn := twoReviewBindings()
	nilFn[0].Fn = nil
	_, err = kernel.Bind(twoPlan, oblProf, nilFn)
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeInvalidBinding)

	// Mismatched signature variants: policy pin, output schema, port name/schema/order, slot fields/order.
	sigMutations := map[string]func([]kernel.Binding){
		"policy_mismatch": func(bs []kernel.Binding) { bs[0].Policy = policyC },
		"output_mismatch": func(bs []kernel.Binding) { bs[0].Output = "result_v1" },
		"port_name":       func(bs []kernel.Binding) { bs[0].Inputs[0].Name = "other" },
		"port_schema":     func(bs []kernel.Binding) { bs[0].Inputs[0].Schema = "result_v1" },
		"port_count":      func(bs []kernel.Binding) { bs[0].Inputs = nil },
		"slot_name":       func(bs []kernel.Binding) { bs[1].Slots[0].Name = "wrong_slot" },
		"slot_ceiling":    func(bs []kernel.Binding) { bs[1].Slots[0].Ceiling = 2 },
		"slot_purpose":    func(bs []kernel.Binding) { bs[1].Slots[0].Purpose = "audit" },
		"slot_count":      func(bs []kernel.Binding) { bs[1].Slots = nil },
	}
	for name, mutate := range sigMutations {
		t.Run(name, func(t *testing.T) {
			bs := twoReviewBindings()
			mutate(bs)
			// Ensure profile allows "audit" if testing slot_purpose mismatch vs profile purpose refusal.
			_, err := kernel.Bind(twoPlan, oblProf, bs)
			if !errors.Is(err, kernel.ErrBinding) {
				t.Fatalf("Bind(%s) = %v, want ErrBinding", name, err)
			}
		})
	}

	// Unsorted binding input ports on multi-port node refused.
	unsortedDiamond := diamondBindings(false)
	unsortedDiamond[1].Inputs[0], unsortedDiamond[1].Inputs[1] = unsortedDiamond[1].Inputs[1], unsortedDiamond[1].Inputs[0]
	_, err = kernel.Bind(noSlotDiamond, oblProf, unsortedDiamond)
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeSignatureMismatch)

	// Disallowed right, purpose, schema, output, and unapproved policy.
	specNoRight := testProfileSpec(mater.Obligation)
	specNoRight.Manifest.AllowedRights = nil
	profNoRight, _ := kernel.NewProfile(specNoRight)
	_, err = kernel.Bind(twoPlan, profNoRight, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedRight)

	specNoPurpose := testProfileSpec(mater.Obligation)
	specNoPurpose.AllowedPurposes = nil
	profNoPurpose, _ := kernel.NewProfile(specNoPurpose)
	_, err = kernel.Bind(twoPlan, profNoPurpose, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedPurpose)

	specWrongOut := testProfileSpec(mater.Obligation)
	specWrongOut.Manifest.OutputSchema = "count_v1"
	specWrongOut.Manifest.PermittedOutputs = []string{"count_v1"}
	profWrongOut, _ := kernel.NewProfile(specWrongOut)
	_, err = kernel.Bind(twoPlan, profWrongOut, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedSchema)

	specApproved := testProfileSpec(mater.Obligation)
	specApproved.ApprovedPolicies = []kernel.PolicyApproval{
		{Reducer: "normalize", Policy: policyB},
		{Reducer: "check_alpha", Policy: policyC}, // mismatches graph's policyA
		{Reducer: "check_beta", Policy: policyA},
	}
	profApproved, _ := kernel.NewProfile(specApproved)
	_, err = kernel.Bind(twoPlan, profApproved, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedPolicy)

	// Ceiling exact boundaries for two-review plan (6 compute nodes, 2 slots, summed slot cost 2).
	exactSpec := testProfileSpec(mater.Obligation)
	exactSpec.PassLimits = kernel.PassLimits{
		MaxEvaluations:    6,
		MaxPayloadBytes:   1,
		MaxTransientBytes: 6,
		MaxTraceEntries:   6,
		MaxProposedSlots:  2,
		MaxSlotCost:       2,
	}
	exactProf, err := kernel.NewProfile(exactSpec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kernel.Bind(twoPlan, exactProf, twoReviewBindings()); err != nil {
		t.Fatalf("Bind at exact ceilings failed: %v", err)
	}

	for name, mutate := range map[string]func(*kernel.ProfileSpec){
		"eval_below_compute":     func(s *kernel.ProfileSpec) { s.PassLimits.MaxEvaluations = 5 },
		"trace_below_compute":    func(s *kernel.ProfileSpec) { s.PassLimits.MaxTraceEntries = 5 },
		"slots_below_declared":   func(s *kernel.ProfileSpec) { s.PassLimits.MaxProposedSlots = 1 },
		"slot_cost_below_sum":    func(s *kernel.ProfileSpec) { s.PassLimits.MaxSlotCost = 1 },
		"graph_nodes_too_strict": func(s *kernel.ProfileSpec) { s.GraphLimits.MaxNodes = 7 },
		"graph_slots_too_strict": func(s *kernel.ProfileSpec) { s.GraphLimits.MaxSlots = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			s := exactSpec
			mutate(&s)
			p, err := kernel.NewProfile(s)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := kernel.Bind(twoPlan, p, twoReviewBindings()); err == nil {
				t.Fatalf("expected Bind(%s) to refuse plan", name)
			}
		})
	}

	// Int64 overflow check when summing slot ceilings across two decisions.
	halfPlus := int64(math.MaxInt64/2 + 1)
	overflowSpec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID:      "dec_a",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "check_a",
				Policy:  policyA,
				Inputs:  []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}},
				Slots:   []graph.Slot{{Name: "slot_a", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: halfPlus}},
			},
			{
				ID:      "dec_b",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "check_b",
				Policy:  policyA,
				Inputs:  []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}},
				Slots:   []graph.Slot{{Name: "slot_b", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: halfPlus}},
			},
		},
	}
	overflowPlan, err := graph.Compile(overflowSpec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	maxCostSpec := testProfileSpec(mater.Obligation)
	maxCostSpec.PassLimits.MaxSlotCost = math.MaxInt64
	maxCostProf, err := kernel.NewProfile(maxCostSpec)
	if err != nil {
		t.Fatal(err)
	}
	noop := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: in[0].Value()}, nil
	}
	overflowBindings := []kernel.Binding{
		{
			Reducer: "check_a",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   []graph.Slot{{Name: "slot_a", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: halfPlus}},
			Fn:      noop,
		},
		{
			Reducer: "check_b",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   []graph.Slot{{Name: "slot_b", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: halfPlus}},
			Fn:      noop,
		},
	}
	_, err = kernel.Bind(overflowPlan, maxCostProf, overflowBindings)
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeCeilingOverflow)
}

func TestSupportAndP12VectorComparisonAndUnavailableSources(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	twoPlan := loadTwoReviewPlan(t)
	prog, err := kernel.Bind(twoPlan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	// Verify exact transitive source support per node.
	for node, want := range map[string][]string{
		"alpha":       {"alpha"},
		"alpha_view":  {"alpha"},
		"alpha_ready": {"alpha"},
		"alpha_check": {"alpha"},
		"beta":        {"beta"},
		"beta_view":   {"beta"},
		"beta_ready":  {"beta"},
		"beta_check":  {"beta"},
	} {
		got, ok := prog.Support(node)
		if !ok || !slices.Equal(got, want) {
			t.Fatalf("Support(%s) = (%v, %v), want (%v, true)", node, got, ok, want)
		}
	}
	if _, ok := prog.Support("missing"); ok {
		t.Fatal("expected unknown node Support lookup to fail")
	}

	dProg, err := kernel.Bind(diamondPlan(t, true), prof, diamondBindings(true))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := dProg.Support("join_dec"); !ok || !slices.Equal(got, []string{"alpha", "beta"}) {
		t.Fatalf("diamond join_dec Support = (%v, %v), want [alpha beta]", got, ok)
	}

	// First use: both inputs valid at rev 1.
	rev1Sources := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha", []byte("0")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	prep1, err := prog.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-initial",
		RequestSource:        "alpha",
		Sources:              rev1Sources,
		Changed:              []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatalf("Prepare initial: %v", err)
	}
	wantDirty := []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"}
	if !slices.Equal(prep1.Dirty(), wantDirty) {
		t.Fatalf("Dirty() = %v, want %v", prep1.Dirty(), wantDirty)
	}

	// Unavailable statuses (missing, expired, revoked, contested) succeed when carrying nil bytes and empty digest.
	for _, st := range []kernel.SourceStatus{
		kernel.SourceMissing,
		kernel.SourceExpired,
		kernel.SourceRevoked,
		kernel.SourceContested,
	} {
		t.Run("unavailable_"+string(st), func(t *testing.T) {
			srcs := []kernel.SourceEntry{
				{
					ID:            "alpha",
					Revision:      2,
					LineageDigest: "lin-alpha",
					Schema:        "count_v1",
					Status:        st,
				},
				validSource("beta", 1, "lin-beta", []byte("0")),
			}
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              "unavail",
				TriggerBindingDigest: "bind-unavail",
				FollowUp:             true,
				PriorSources:         rev1Sources,
				Sources:              srcs,
				Changed:              []string{"alpha"},
			})
			if err != nil {
				t.Fatalf("Prepare unavailable(%s) failed: %v", st, err)
			}
			if got, ok := prep.Source("alpha"); !ok || got.Status != st || got.Bytes != nil || got.ContentDigest != "" {
				t.Fatalf("stored unavailable source bad: %+v ok=%v", got, ok)
			}

			// Unavailable source with bytes or digest MUST fail closed as malformed.
			withBytes := slices.Clone(srcs)
			withBytes[0].Bytes = []byte("stale")
			if _, err := prog.Prepare(kernel.Input{
				Trigger:              "bad-unavail",
				TriggerBindingDigest: "bind-bad",
				RequestSource:        "beta",
				Sources:              withBytes,
				Changed:              []string{"alpha", "beta"},
			}); !errors.Is(err, kernel.ErrInvalidInput) {
				t.Fatalf("unavailable(%s) with bytes accepted: %v", st, err)
			}

			withDigest := slices.Clone(srcs)
			withDigest[0].ContentDigest = kernel.ContentDigest([]byte("0"))
			if _, err := prog.Prepare(kernel.Input{
				Trigger:              "bad-unavail-digest",
				TriggerBindingDigest: "bind-bad",
				RequestSource:        "beta",
				Sources:              withDigest,
				Changed:              []string{"alpha", "beta"},
			}); !errors.Is(err, kernel.ErrInvalidInput) {
				t.Fatalf("unavailable(%s) with digest accepted: %v", st, err)
			}
		})
	}

	// P12: omitted changed source, same revision with different bytes, reversed revision.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "omitted",
		TriggerBindingDigest: "bind-2",
		FollowUp:             true,
		PriorSources:         rev1Sources,
		Sources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-alpha", []byte("1")),
			validSource("beta", 1, "lin-beta", []byte("0")),
		},
		Changed: nil, // omitted alpha!
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeOmittedChange)

	_, err = prog.Prepare(kernel.Input{
		Trigger:              "same-rev-diff-bytes",
		TriggerBindingDigest: "bind-2",
		RequestSource:        "alpha",
		PriorSources:         rev1Sources,
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-alpha", []byte("1")),
			validSource("beta", 1, "lin-beta", []byte("0")),
		},
		Changed: []string{"alpha"},
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeSameRevisionMutated)

	_, err = prog.Prepare(kernel.Input{
		Trigger:              "rev-rollback",
		TriggerBindingDigest: "bind-2",
		RequestSource:        "alpha",
		PriorSources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-alpha", []byte("1")),
			validSource("beta", 1, "lin-beta", []byte("0")),
		},
		Sources: rev1Sources,
		Changed: []string{"alpha"},
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeRevisionRollback)

	// P12: Revoked source returning to original bytes at rev 3 changes Version() and requires Changed.
	rev2Revoked := []kernel.SourceEntry{
		{ID: "alpha", Revision: 2, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceRevoked},
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	rev3Returned := []kernel.SourceEntry{
		validSource("alpha", 3, "lin-alpha", []byte("0")), // same bytes as rev 1!
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	prep3, err := prog.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-initial",
		RequestSource:        "alpha",
		PriorSources:         rev2Revoked,
		Sources:              rev3Returned,
		Changed:              []string{"alpha"},
	})
	if err != nil {
		t.Fatalf("Prepare rev3 return failed: %v", err)
	}
	if prep3.Version() == prep1.Version() {
		t.Fatal("rev3 returning to original bytes produced identical Version() as rev1")
	}

	// Switching lineage at rev 1 succeeds when listed in Changed, fails if omitted.
	switchedLineage := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha-v2", []byte("0")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	if _, err := prog.Prepare(kernel.Input{
		Trigger:              "lineage-omit",
		TriggerBindingDigest: "bind-lin",
		FollowUp:             true,
		PriorSources:         rev1Sources,
		Sources:              switchedLineage,
		Changed:              nil,
	}); !errors.Is(err, kernel.ErrSourceConflict) {
		t.Fatalf("omitted lineage switch accepted: %v", err)
	}
	if _, err := prog.Prepare(kernel.Input{
		Trigger:              "lineage-ok",
		TriggerBindingDigest: "bind-lin",
		RequestSource:        "alpha",
		PriorSources:         rev1Sources,
		Sources:              switchedLineage,
		Changed:              []string{"alpha"},
	}); err != nil {
		t.Fatalf("valid lineage switch rejected: %v", err)
	}

	// Malformed inputs: missing bytes on consumed valid source, bad digest, codec failure, bad seeds.
	badInputs := map[string]struct {
		mutate func(*kernel.Input)
		code   kernel.ErrorCode
	}{
		"empty_trigger": {
			mutate: func(in *kernel.Input) { in.Trigger = "  " },
			code:   kernel.CodeInvalidInput,
		},
		"empty_binding_digest": {
			mutate: func(in *kernel.Input) { in.TriggerBindingDigest = "" },
			code:   kernel.CodeInvalidInput,
		},
		"missing_source": {
			mutate: func(in *kernel.Input) { in.Sources = in.Sources[:1] },
			code:   kernel.CodeMissingSource,
		},
		"zero_revision": {
			mutate: func(in *kernel.Input) { in.Sources[0].Revision = 0 },
			code:   kernel.CodeInvalidRevision,
		},
		"empty_lineage": {
			mutate: func(in *kernel.Input) { in.Sources[0].LineageDigest = "" },
			code:   kernel.CodeInvalidInput,
		},
		"wrong_schema": {
			mutate: func(in *kernel.Input) { in.Sources[0].Schema = "result_v1" },
			code:   kernel.CodeDisallowedSchema,
		},
		"digest_mismatch": {
			mutate: func(in *kernel.Input) {
				in.Sources[0].Bytes = []byte("secret-payload")
				in.Sources[0].ContentDigest = strings.Repeat("f", 64)
			},
			code: kernel.CodeDigestMismatch,
		},
		"codec_failure": {
			mutate: func(in *kernel.Input) {
				in.Sources[0].Bytes = []byte{}
				in.Sources[0].ContentDigest = kernel.ContentDigest([]byte{})
			},
			code: kernel.CodeDisallowedSchema,
		},
		"payload_too_large": {
			mutate: func(in *kernel.Input) {
				big := slices.Repeat([]byte("a"), 1025)
				in.Sources[0].Bytes = big
				in.Sources[0].ContentDigest = kernel.ContentDigest(big)
			},
			code: kernel.CodeCeilingExceeded,
		},
		"missing_consumed_bytes": {
			mutate: func(in *kernel.Input) { in.Sources[0].Bytes = nil },
			code:   kernel.CodeMissingSourceBytes,
		},
		"computed_changed_seed": {
			mutate: func(in *kernel.Input) { in.Changed = []string{"alpha_view"} },
			code:   kernel.CodeInvalidInput,
		},
	}
	for name, tc := range badInputs {
		t.Run(name, func(t *testing.T) {
			in := kernel.Input{
				Trigger:              "t1",
				TriggerBindingDigest: "b1",
				RequestSource:        "alpha",
				Sources: []kernel.SourceEntry{
					validSource("alpha", 1, "lin-alpha", []byte("0")),
					validSource("beta", 1, "lin-beta", []byte("0")),
				},
				Changed: []string{"alpha", "beta"},
			}
			tc.mutate(&in)
			_, err := prog.Prepare(in)
			ke := assertKernelError(t, err, kernel.ErrInvalidInput, tc.code)
			if strings.Contains(ke.Error(), "secret-payload") {
				t.Fatal("diagnostic leaked raw payload")
			}
		})
	}
}

func TestP13CleanBoundaryParentCacheAndRebuild(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	dPlan := diamondPlan(t, true)
	prog, err := kernel.Bind(dPlan, prof, diamondBindings(true))
	if err != nil {
		t.Fatal(err)
	}

	betaVal := kernel.NewDataValue("count_v1", []byte("0"))
	priorSources := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha", []byte("0")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	// Notice clean beta omits raw Bytes because only cached beta_view is read!
	currSources := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-alpha", []byte("1")),
		{
			ID:            "beta",
			Revision:      1,
			LineageDigest: "lin-beta",
			Schema:        "count_v1",
			Status:        kernel.SourceValid,
			ContentDigest: kernel.ContentDigest([]byte("0")),
			Bytes:         nil,
		},
	}
	validBetaCache := kernel.CachedValue{
		NodeID:         "beta_view",
		Schema:         "count_v1",
		Outcome:        kernel.OutcomeValue,
		Reason:         "ok",
		Value:          betaVal,
		ContentDigest:  betaVal.Digest(),
		ProducerPolicy: policyB,
		PlanDigest:     dPlan.Digest(),
		ProfileDigest:  prof.Digest(),
		Support: []kernel.SourceSupport{{
			ID:            "beta",
			Revision:      1,
			LineageDigest: "lin-beta",
			Status:        kernel.SourceValid,
			ContentDigest: kernel.ContentDigest([]byte("0")),
		}},
	}

	// Exact match reuses clean parent without recomputing beta_view.
	prep, err := prog.Prepare(kernel.Input{
		Trigger:              "corrected",
		TriggerBindingDigest: "bind-corrected",
		RequestSource:        "alpha",
		PriorSources:         priorSources,
		Sources:              currSources,
		Changed:              []string{"alpha"},
		CachedValues:         []kernel.CachedValue{validBetaCache},
	})
	if err != nil {
		t.Fatalf("Prepare with valid clean parent cache failed: %v", err)
	}
	if !slices.Equal(prep.Dirty(), []string{"alpha_view", "join_dec"}) {
		t.Fatalf("Dirty() = %v, want [alpha_view join_dec]", prep.Dirty())
	}
	gotParent, ok := prep.CachedParent("beta_view")
	if !ok || !slices.Equal(gotParent.Value.Bytes(), []byte("0")) {
		t.Fatalf("CachedParent(beta_view) = (%+v, %v)", gotParent, ok)
	}

	// Absent clean parent blocks pass and requests read-only rebuild.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "corrected",
		TriggerBindingDigest: "bind-corrected",
		RequestSource:        "alpha",
		PriorSources:         priorSources,
		Sources:              currSources,
		Changed:              []string{"alpha"},
		CachedValues:         nil,
	})
	assertKernelError(t, err, kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)

	// Any corruption or support mismatch on clean boundary parent blocks and requests rebuild.
	corruptCases := map[string]func(*kernel.CachedValue){
		"corrupt_digest":        func(c *kernel.CachedValue) { c.ContentDigest = strings.Repeat("1", 64) },
		"corrupt_value":         func(c *kernel.CachedValue) { c.Value = kernel.NewDataValue("count_v1", []byte("9")) },
		"wrong_schema":          func(c *kernel.CachedValue) { c.Schema = "result_v1" },
		"wrong_policy":          func(c *kernel.CachedValue) { c.ProducerPolicy = policyA },
		"wrong_plan_digest":     func(c *kernel.CachedValue) { c.PlanDigest = strings.Repeat("2", 64) },
		"wrong_profile_digest":  func(c *kernel.CachedValue) { c.ProfileDigest = strings.Repeat("3", 64) },
		"support_wrong_rev":     func(c *kernel.CachedValue) { c.Support[0].Revision = 99 },
		"support_wrong_lineage": func(c *kernel.CachedValue) { c.Support[0].LineageDigest = "lin-other" },
		"support_wrong_status":  func(c *kernel.CachedValue) { c.Support[0].Status = kernel.SourceRevoked },
		"support_wrong_digest":  func(c *kernel.CachedValue) { c.Support[0].ContentDigest = strings.Repeat("4", 64) },
		"support_missing_entry": func(c *kernel.CachedValue) { c.Support = nil },
		"support_extra_entry": func(c *kernel.CachedValue) {
			c.Support = append(c.Support, kernel.SourceSupport{ID: "alpha", Revision: 2, LineageDigest: "lin-alpha", Status: kernel.SourceValid})
		},
	}
	for name, mutate := range corruptCases {
		t.Run(name, func(t *testing.T) {
			cv := validBetaCache
			cv.Support = slices.Clone(validBetaCache.Support)
			mutate(&cv)
			_, err := prog.Prepare(kernel.Input{
				Trigger:              "corrected",
				TriggerBindingDigest: "bind-corrected",
				RequestSource:        "alpha",
				PriorSources:         priorSources,
				Sources:              currSources,
				Changed:              []string{"alpha"},
				CachedValues:         []kernel.CachedValue{cv},
			})
			assertKernelError(t, err, kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
		})
	}

	// Read-only rebuild succeeds with zero cached values when full verified source bytes exist.
	rebuildSources := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-alpha", []byte("1")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	rebuildPrep, err := prog.Prepare(kernel.Input{
		Trigger:              "corrected",
		TriggerBindingDigest: "bind-corrected",
		PriorSources:         priorSources,
		Sources:              rebuildSources,
		Changed:              []string{"alpha"},
		ReadOnlyRebuild:      true,
	})
	if err != nil {
		t.Fatalf("Prepare ReadOnlyRebuild failed: %v", err)
	}
	if !rebuildPrep.IsReadOnlyRebuild() {
		t.Fatal("expected IsReadOnlyRebuild() == true")
	}
	if !slices.Equal(rebuildPrep.Dirty(), []string{"alpha_view", "beta_view", "join_dec"}) {
		t.Fatalf("ReadOnlyRebuild Dirty() = %v, want full graph compute order", rebuildPrep.Dirty())
	}

	// Cached abstain parent with matching support is valid for boundary reuse.
	abstainCache := validBetaCache
	abstainCache.Support = slices.Clone(validBetaCache.Support)
	abstainCache.Outcome = kernel.OutcomeAbstain
	abstainCache.Reason = "missing_evidence"
	abstainCache.Value = kernel.DataValue{}
	abstainCache.ContentDigest = ""
	abstainCache.Support[0].Revision = 2
	abstainCache.Support[0].Status = kernel.SourceMissing
	abstainCache.Support[0].ContentDigest = ""
	missingBetaSources := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-alpha", []byte("1")),
		{ID: "beta", Revision: 2, LineageDigest: "lin-beta", Schema: "count_v1", Status: kernel.SourceMissing},
	}
	priorMissingBeta := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha", []byte("0")),
		{ID: "beta", Revision: 2, LineageDigest: "lin-beta", Schema: "count_v1", Status: kernel.SourceMissing},
	}
	if _, err := prog.Prepare(kernel.Input{
		Trigger:              "corrected",
		TriggerBindingDigest: "bind-corrected",
		RequestSource:        "alpha",
		PriorSources:         priorMissingBeta,
		Sources:              missingBetaSources,
		Changed:              []string{"alpha"},
		CachedValues:         []kernel.CachedValue{abstainCache},
	}); err != nil {
		t.Fatalf("Prepare with valid cached abstain parent failed: %v", err)
	}

	// Duplicate or unknown/decision CachedValues must fail closed as invalid input.
	if _, err := prog.Prepare(kernel.Input{
		Trigger:              "dup-cache",
		TriggerBindingDigest: "bind-dup",
		RequestSource:        "alpha",
		PriorSources:         priorSources,
		Sources:              rebuildSources,
		Changed:              []string{"alpha"},
		CachedValues:         []kernel.CachedValue{validBetaCache, validBetaCache},
	}); !errors.Is(err, kernel.ErrInvalidInput) {
		t.Fatalf("duplicate CachedValues accepted: %v", err)
	}
	badNodeCache := validBetaCache
	badNodeCache.NodeID = "join_dec"
	if _, err := prog.Prepare(kernel.Input{
		Trigger:              "decision-cache",
		TriggerBindingDigest: "bind-dec",
		RequestSource:        "alpha",
		PriorSources:         priorSources,
		Sources:              rebuildSources,
		Changed:              []string{"alpha"},
		CachedValues:         []kernel.CachedValue{badNodeCache},
	}); !errors.Is(err, kernel.ErrInvalidInput) {
		t.Fatalf("decision CachedValue accepted: %v", err)
	}
}

func TestP15VersionDerivationIsolationAndImmutability(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	twoPlan := loadTwoReviewPlan(t)
	progA, err := kernel.Bind(twoPlan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}
	// Second distinct Program with identical Plan, Profile, Bindings.
	progB, err := kernel.Bind(twoPlan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	// Shuffled declaration order produces identical Plan digest & Version().
	shuffledSpec := twoPlan.Spec()
	slices.Reverse(shuffledSpec.Nodes)
	shuffledPlan, err := graph.Compile(shuffledSpec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	progShuffled, err := kernel.Bind(shuffledPlan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	srcAlpha := validSource("alpha", 1, "lin-alpha", []byte("0"))
	srcBeta := validSource("beta", 1, "lin-beta", []byte("1"))

	prepA, err := progA.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-initial",
		RequestSource:        "alpha",
		Sources:              []kernel.SourceEntry{srcAlpha, srcBeta},
		Changed:              []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Exact contract v1 formula verification: TupleDigest("mater.graph.guard/v1", ...)
	wantVersion := mater.TupleDigest(
		"mater.graph.guard/v1",
		twoPlan.Digest(),
		prof.Digest(),
		"bind-initial",
		"alpha", "lin-alpha", "1", "valid", srcAlpha.ContentDigest,
		"beta", "lin-beta", "1", "valid", srcBeta.ContentDigest,
	)
	if prepA.Version() != wantVersion {
		t.Fatalf("Prepared.Version() = %s, want %s", prepA.Version(), wantVersion)
	}

	// Shuffled sources & shuffled plan match Version() exactly.
	prepShuffled, err := progShuffled.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-initial",
		RequestSource:        "alpha",
		Sources:              []kernel.SourceEntry{srcBeta, srcAlpha},
		Changed:              []string{"beta", "alpha"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if prepShuffled.Version() != prepA.Version() {
		t.Fatalf("shuffled Version() = %s, want %s", prepShuffled.Version(), prepA.Version())
	}

	// P15: Changing trigger binding, policy, profile, or evidence changes Version().
	prepDiffTrig, err := progA.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-other",
		RequestSource:        "alpha",
		Sources:              []kernel.SourceEntry{srcAlpha, srcBeta},
		Changed:              []string{"alpha", "beta"},
	})
	if err != nil || prepDiffTrig.Version() == prepA.Version() {
		t.Fatalf("trigger binding change did not alter Version() (err=%v)", err)
	}

	prof2Spec := testProfileSpec(mater.Obligation)
	prof2Spec.Manifest.ProfileVersion = "v2"
	prof2, _ := kernel.NewProfile(prof2Spec)
	progUpgrade, err := kernel.Bind(twoPlan, prof2, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}
	prepUpgrade, err := progUpgrade.Prepare(kernel.Input{
		Trigger:              "initial",
		TriggerBindingDigest: "bind-initial",
		RequestSource:        "alpha",
		Sources:              []kernel.SourceEntry{srcAlpha, srcBeta},
		Changed:              []string{"alpha", "beta"},
	})
	if err != nil || prepUpgrade.Version() == prepA.Version() {
		t.Fatalf("profile upgrade did not alter Version() (err=%v)", err)
	}

	// Zero-value and foreign-program Prepared must be rejected.
	var zeroPrep kernel.Prepared
	if zeroPrep.Version() != "" || !zeroPrep.IsZero() {
		t.Fatal("zero Prepared should report empty version and IsZero=true")
	}
	assertKernelError(t, progA.ValidatePrepared(zeroPrep), kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
	assertKernelError(t, progB.ValidatePrepared(prepA), kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
	if err := progA.ValidatePrepared(prepA); err != nil {
		t.Fatalf("ValidatePrepared(own) failed: %v", err)
	}

	// Mutating caller buffers and returned slices cannot leak into Prepared.
	mutBytes := []byte("0")
	mutSupport := []kernel.SourceSupport{{
		ID:            "beta",
		Revision:      1,
		LineageDigest: "lin-beta",
		Status:        kernel.SourceValid,
		ContentDigest: kernel.ContentDigest([]byte("1")),
	}}
	dPlan := diamondPlan(t, false)
	dProg, err := kernel.Bind(dPlan, prof, diamondBindings(false))
	if err != nil {
		t.Fatal(err)
	}
	bVal := kernel.NewDataValue("count_v1", []byte("1"))
	mutInput := kernel.Input{
		Trigger:              "t-mut",
		TriggerBindingDigest: "bind-mut",
		RequestSource:        "alpha",
		PriorSources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-alpha", []byte("9")),
			validSource("beta", 1, "lin-beta", []byte("1")),
		},
		Sources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-alpha", mutBytes),
			validSource("beta", 1, "lin-beta", []byte("1")),
		},
		Changed: []string{"alpha"},
		CachedValues: []kernel.CachedValue{{
			NodeID:         "beta_view",
			Schema:         "count_v1",
			Outcome:        kernel.OutcomeValue,
			Reason:         "ok",
			Value:          bVal,
			ContentDigest:  bVal.Digest(),
			ProducerPolicy: policyB,
			PlanDigest:     dPlan.Digest(),
			ProfileDigest:  prof.Digest(),
			Support:        mutSupport,
		}},
	}
	prepMut, err := dProg.Prepare(mutInput)
	if err != nil {
		t.Fatal(err)
	}
	mutBytes[0] = 'X'
	mutInput.Changed[0] = "beta"
	mutSupport[0].Revision = 999
	gotSrc, _ := prepMut.Source("alpha")
	gotSrc.Bytes[0] = 'Y'
	gotParent, _ := prepMut.CachedParent("beta_view")
	gotParent.Support[0].Revision = 888
	gotParentBytes := gotParent.Value.Bytes()
	gotParentBytes[0] = 'Z'

	afterSrc, _ := prepMut.Source("alpha")
	afterParent, _ := prepMut.CachedParent("beta_view")
	if string(afterSrc.Bytes) != "0" || prepMut.Changed()[0] != "alpha" || afterParent.Support[0].Revision != 1 || string(afterParent.Value.Bytes()) != "1" {
		t.Fatalf("caller mutation leaked into Prepared: src=%q changed=%v parent=%+v", afterSrc.Bytes, prepMut.Changed(), afterParent)
	}

	// Concurrent Prepare calls under -race must be deterministic and race-free.
	var wg sync.WaitGroup
	versions := make([]string, 8)
	for i := range versions {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p, err := progA.Prepare(kernel.Input{
				Trigger:              "initial",
				TriggerBindingDigest: "bind-initial",
				RequestSource:        "alpha",
				Sources:              []kernel.SourceEntry{srcAlpha, srcBeta},
				Changed:              []string{"alpha", "beta"},
			})
			if err != nil {
				t.Errorf("goroutine %d Prepare: %v", i, err)
				return
			}
			versions[i] = p.Version()
		}(i)
	}
	wg.Wait()
	for i, v := range versions {
		if v != prepA.Version() {
			t.Fatalf("goroutine %d version = %s, want %s", i, v, prepA.Version())
		}
	}
}

type exampleKernelHost struct {
	prog     *kernel.Program
	step     uint64
	revision uint64
	pending  *kernel.Input
}

func (h *exampleKernelHost) Next(_ context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
	if h.pending == nil {
		return mater.Snapshot[kernel.Prepared]{}, false, nil
	}
	prep, err := h.prog.Prepare(*h.pending)
	if err != nil {
		return mater.Snapshot[kernel.Prepared]{}, false, err
	}
	items := max(1, len(prep.Dirty()))
	if items > limits.MaxItems || prep.ByteSize() > limits.MaxBytes {
		return mater.Snapshot[kernel.Prepared]{}, false, errors.New("snapshot exceeds limits")
	}
	return mater.Snapshot[kernel.Prepared]{
		Guard: mater.Guard{
			Owner:    owner,
			Revision: h.revision,
			Trigger:  prep.Trigger(),
			Version:  prep.Version(),
			Step:     h.step,
		},
		Items: items,
		Bytes: prep.ByteSize(),
		Input: prep,
	}, true, nil
}

func TestExampleHostNextReturnsVersionedSnapshot(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	prog, err := kernel.Bind(loadTwoReviewPlan(t), prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	reqKey := mater.RequestKey{Scope: prof.Scope(), AuthSource: "observer", RequestID: "initial"}
	reqBind := mater.RequestBinding{
		Destination:  "room-alpha",
		Conversation: "conv-1",
		Purpose:      "check",
		BodyDigest:   kernel.ContentDigest([]byte("0")),
	}
	if err := reqKey.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := reqBind.Validate(); err != nil {
		t.Fatal(err)
	}

	h := &exampleKernelHost{
		prog:     prog,
		step:     1,
		revision: 10,
		pending: &kernel.Input{
			Trigger:              reqKey.RequestID,
			TriggerBindingDigest: reqBind.Digest(),
			RequestSource:        "alpha",
			Sources: []kernel.SourceEntry{
				validSource("alpha", 1, "lin-alpha", []byte("0")),
				validSource("beta", 1, "lin-beta", []byte("0")),
			},
			Changed: []string{"alpha", "beta"},
		},
	}

	// P15: Transient owner epoch changes preserve Prepared.Version(), DecisionKey, and OperationID.
	snap1, ready, err := h.Next(t.Context(), mater.Owner{Scope: prof.Scope(), Epoch: 1}, prof.Manifest().Limits)
	if err != nil || !ready {
		t.Fatalf("Next(epoch=1): ready=%v err=%v", ready, err)
	}
	if err := prog.ValidatePrepared(snap1.Input); err != nil {
		t.Fatalf("ValidatePrepared: %v", err)
	}
	if snap1.Guard.Version != snap1.Input.Version() {
		t.Fatalf("Guard.Version = %s, want %s", snap1.Guard.Version, snap1.Input.Version())
	}

	snap2, ready, err := h.Next(t.Context(), mater.Owner{Scope: prof.Scope(), Epoch: 42}, prof.Manifest().Limits)
	if err != nil || !ready {
		t.Fatalf("Next(epoch=42): ready=%v err=%v", ready, err)
	}
	if snap2.Guard.Version != snap1.Guard.Version {
		t.Fatalf("epoch change altered Guard.Version: %s != %s", snap2.Guard.Version, snap1.Guard.Version)
	}
	dk1 := mater.DecisionKeyFromGuard(snap1.Guard)
	dk2 := mater.DecisionKeyFromGuard(snap2.Guard)
	if dk1.Digest() != dk2.Digest() {
		t.Fatal("transient epoch change altered DecisionKey.Digest")
	}
	op1 := mater.OperationID(dk1.Digest(), "review_alpha")
	op2 := mater.OperationID(dk2.Digest(), "review_alpha")
	if op1 == "" || op1 != op2 {
		t.Fatalf("OperationID altered across owner epochs: %s vs %s", op1, op2)
	}

	// Idle host (no pending trigger) returns ready=false.
	h.pending = nil
	_, ready, err = h.Next(t.Context(), mater.Owner{Scope: prof.Scope(), Epoch: 1}, prof.Manifest().Limits)
	if err != nil || ready {
		t.Fatalf("idle Next: ready=%v err=%v, want (false, nil)", ready, err)
	}

	// Keep strconv used if we verify decimal revision formatting in version pin.
	if snap1.Input.Sources()[0].Revision != 1 || strconv.FormatUint(snap1.Input.Sources()[0].Revision, 10) != "1" {
		t.Fatal("unexpected source revision formatting")
	}
}

func TestProfileAllowedSlotPairsAndCrossPairRefusal(t *testing.T) {
	baseSpec := testProfileSpec(mater.Obligation)
	baseSpec.Manifest.AllowedRights = []string{"review", "notify"}
	baseSpec.AllowedPurposes = []string{"check", "alert"}
	baseSpec.AllowedSlotPairs = []kernel.CapabilityPurpose{
		{Capability: "notify", Purpose: "alert"},
		{Capability: "review", Purpose: "check"},
	}

	prof, err := kernel.NewProfile(baseSpec)
	if err != nil {
		t.Fatalf("NewProfile with AllowedSlotPairs failed: %v", err)
	}

	// Getter returns sorted defensive copy; caller mutations cannot leak.
	baseSpec.AllowedSlotPairs[0].Purpose = "tampered"
	gotPairs := prof.AllowedSlotPairs()
	if len(gotPairs) != 2 || gotPairs[0] != (kernel.CapabilityPurpose{Capability: "notify", Purpose: "alert"}) || gotPairs[1] != (kernel.CapabilityPurpose{Capability: "review", Purpose: "check"}) {
		t.Fatalf("AllowedSlotPairs = %+v", gotPairs)
	}
	gotPairs[0].Capability = "mutated"
	if prof.AllowedSlotPairs()[0].Capability != "notify" {
		t.Fatal("mutating AllowedSlotPairs getter leaked into Profile")
	}

	// Reordered pairs produce identical ProfileDigest; adding/changing a pair alters ProfileDigest.
	reordered := testProfileSpec(mater.Obligation)
	reordered.Manifest.AllowedRights = []string{"notify", "review"}
	reordered.AllowedPurposes = []string{"alert", "check"}
	reordered.AllowedSlotPairs = []kernel.CapabilityPurpose{
		{Capability: "review", Purpose: "check"},
		{Capability: "notify", Purpose: "alert"},
		{Capability: "review", Purpose: "check"}, // duplicate ignored canonically
	}
	dReordered, err := kernel.ComputeProfileDigest(reordered)
	if err != nil {
		t.Fatalf("ComputeProfileDigest(reordered): %v", err)
	}
	if dReordered != prof.Digest() {
		t.Fatalf("reordered AllowedSlotPairs diverged: %s != %s", dReordered, prof.Digest())
	}

	unpaired := testProfileSpec(mater.Obligation)
	unpaired.Manifest.AllowedRights = []string{"review", "notify"}
	unpaired.AllowedPurposes = []string{"check", "alert"}
	dUnpaired, err := kernel.ComputeProfileDigest(unpaired)
	if err != nil {
		t.Fatal(err)
	}
	if dUnpaired == prof.Digest() {
		t.Fatal("expected AllowedSlotPairs to produce a distinct ProfileDigest from unrestricted Cartesian rights/purposes")
	}

	// Authorized pair (review, check) binds cleanly.
	twoPlan := loadTwoReviewPlan(t)
	if _, err := kernel.Bind(twoPlan, prof, twoReviewBindings()); err != nil {
		t.Fatalf("Bind authorized pair (review, check) failed: %v", err)
	}

	// Unauthorized cross-pair (review, alert): both capability and purpose are individually
	// listed, yet the pair is NOT authorized and MUST fail closed at Bind.
	crossSpec := twoPlan.Spec()
	for i := range crossSpec.Nodes {
		if crossSpec.Nodes[i].ID == "alpha_check" {
			crossSpec.Nodes[i].Slots[0].Purpose = "alert"
		}
	}
	crossPlan, err := graph.Compile(crossSpec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	crossBindings := twoReviewBindings()
	crossBindings[1].Slots[0].Purpose = "alert"
	_, err = kernel.Bind(crossPlan, prof, crossBindings)
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedPurpose)

	// Plan-side check also rejects unauthorized cross-pair when binding is otherwise authorized.
	_, err = kernel.Bind(crossPlan, prof, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedPurpose)

	// AllowedSlotPairs alone (without duplicating AllowedPurposes) authorizes only listed pairs.
	pairsOnly := testProfileSpec(mater.Obligation)
	pairsOnly.Manifest.AllowedRights = []string{"review", "notify"}
	pairsOnly.AllowedPurposes = nil
	pairsOnly.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}}
	profPairsOnly, err := kernel.NewProfile(pairsOnly)
	if err != nil {
		t.Fatalf("NewProfile pairs-only failed: %v", err)
	}
	if _, err := kernel.Bind(twoPlan, profPairsOnly, twoReviewBindings()); err != nil {
		t.Fatalf("Bind pairs-only authorized slot failed: %v", err)
	}
	_, err = kernel.Bind(crossPlan, profPairsOnly, crossBindings)
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedPurpose)

	// Rights expansion refusal: pair capability outside Manifest.AllowedRights fails closed.
	expandRight := testProfileSpec(mater.Obligation)
	expandRight.Manifest.AllowedRights = []string{"review"}
	expandRight.AllowedPurposes = []string{"check", "alert"}
	expandRight.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: "notify", Purpose: "alert"}}
	_, err = kernel.NewProfile(expandRight)
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedRight)

	// Purpose outside non-empty AllowedPurposes fails closed.
	badPurpose := testProfileSpec(mater.Obligation)
	badPurpose.Manifest.AllowedRights = []string{"review"}
	badPurpose.AllowedPurposes = []string{"check"}
	badPurpose.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: "review", Purpose: "alert"}}
	_, err = kernel.NewProfile(badPurpose)
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedPurpose)

	// Explicitly empty non-nil AllowedPurposes with non-empty AllowedSlotPairs fails closed
	// (clearing AllowedPurposes cannot be bypassed by AllowedSlotPairs).
	emptyPurposesWithPairs := testProfileSpec(mater.Obligation)
	emptyPurposesWithPairs.Manifest.AllowedRights = []string{"review"}
	emptyPurposesWithPairs.AllowedPurposes = []string{}
	emptyPurposesWithPairs.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}}
	_, err = kernel.NewProfile(emptyPurposesWithPairs)
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedPurpose)

	// nil vs explicitly empty AllowedSlotPairs:
	// - nil preserves legacy AllowedRights + AllowedPurposes semantics and exact legacy ProfileDigest.
	// - non-nil empty []CapabilityPurpose{} denies all slots (clearing an explicit allowlist
	//   cannot silently widen permissions) and has a distinct ProfileDigest from nil.
	legacySpec := testProfileSpec(mater.Obligation)
	legacySpec.AllowedSlotPairs = nil
	legacyProf, err := kernel.NewProfile(legacySpec)
	if err != nil {
		t.Fatalf("NewProfile legacy nil pairs: %v", err)
	}
	if legacyProf.AllowedSlotPairs() != nil {
		t.Fatalf("legacy nil AllowedSlotPairs getter returned non-nil: %#v", legacyProf.AllowedSlotPairs())
	}

	// Pin exact legacy 7-element mater.kernel.profile/v1 digest formula when AllowedSlotPairs == nil.
	m := legacySpec.Manifest
	gl := legacySpec.GraphLimits
	pl := legacySpec.PassLimits
	wantLegacyManifest := mater.TupleDigest(
		"mater.kernel.manifest/v1",
		m.Scope.Tenant, m.Scope.Application, m.Scope.Subject, m.Scope.Kind.String(),
		m.ProfileVersion, m.InputSchema, m.OutputSchema,
		strconv.Itoa(m.Limits.MaxItems), strconv.Itoa(m.Limits.MaxBytes),
		strconv.FormatInt(int64(m.Limits.PassTimeout), 10),
		strconv.FormatInt(int64(m.Limits.Reconcile), 10),
		strconv.FormatInt(int64(m.Limits.Yield), 10),
		strconv.Itoa(m.Limits.StaleRetries),
		mater.TupleDigest("mater.kernel.evidence/v1", "count_v1"),
		mater.TupleDigest("mater.kernel.outputs/v1", "result_v1"),
		mater.TupleDigest("mater.kernel.rights/v1", "review"),
		mater.TupleDigest("mater.kernel.specialists/v1"),
	)
	wantLegacyLimits := mater.TupleDigest(
		"mater.kernel.limits/v1",
		strconv.Itoa(gl.MaxSpecBytes), strconv.Itoa(gl.MaxNodes), strconv.Itoa(gl.MaxEdges),
		strconv.Itoa(gl.MaxFanOut), strconv.Itoa(gl.MaxSlots),
		strconv.Itoa(pl.MaxEvaluations), strconv.Itoa(pl.MaxPayloadBytes), strconv.Itoa(pl.MaxTransientBytes),
		strconv.Itoa(pl.MaxTraceEntries), strconv.Itoa(pl.MaxProposedSlots), strconv.FormatInt(pl.MaxSlotCost, 10),
	)
	wantLegacyDigest := mater.TupleDigest(
		"mater.kernel.profile/v1",
		wantLegacyManifest,
		wantLegacyLimits,
		legacySpec.CostUnit,
		mater.TupleDigest("mater.kernel.purposes/v1", "check"),
		mater.TupleDigest("mater.kernel.codecs/v1",
			"count_v1", "1", "codec-count-v1",
			"request_v1", "1", "codec-request-v1",
			"result_v1", "1", "codec-result-v1",
		),
		mater.TupleDigest("mater.kernel.policies/v1"),
	)
	if legacyProf.Digest() != wantLegacyDigest {
		t.Fatalf("legacy nil AllowedSlotPairs digest drifted:\ngot:  %s\nwant: %s", legacyProf.Digest(), wantLegacyDigest)
	}

	clearedSpec := testProfileSpec(mater.Obligation)
	clearedSpec.AllowedSlotPairs = []kernel.CapabilityPurpose{} // explicitly cleared allowlist!
	clearedProf, err := kernel.NewProfile(clearedSpec)
	if err != nil {
		t.Fatalf("NewProfile cleared empty pairs: %v", err)
	}
	if clearedProf.AllowedSlotPairs() == nil || len(clearedProf.AllowedSlotPairs()) != 0 {
		t.Fatalf("cleared AllowedSlotPairs getter = %#v, want non-nil empty", clearedProf.AllowedSlotPairs())
	}
	if clearedProf.Digest() == legacyProf.Digest() {
		t.Fatal("explicit empty AllowedSlotPairs collided with legacy nil ProfileDigest")
	}
	// Negative control: clearing an explicit allowlist MUST refuse previously-allowed slots,
	// never widening back to AllowedRights x AllowedPurposes.
	_, err = kernel.Bind(twoPlan, clearedProf, twoReviewBindings())
	assertKernelError(t, err, kernel.ErrBinding, kernel.CodeDisallowedPurpose)
	// Plan-side check also refuses slots when bindings have no slots.
	_, err = kernel.Bind(twoPlan, clearedProf, []kernel.Binding{twoReviewBindings()[0]})
	assertKernelError(t, err, kernel.ErrInvalidProfile, kernel.CodeDisallowedPurpose)
}

func TestP12StatusOnlyChangeAndSameRevStatusConflict(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	prog, err := kernel.Bind(loadTwoReviewPlan(t), prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	rev1Valid := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha", []byte("0")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	rev1Revoked := []kernel.SourceEntry{
		{ID: "alpha", Revision: 1, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceRevoked},
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	// Status change without advancing revision fails closed as conflict.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "same-rev-status",
		TriggerBindingDigest: "bind-same-rev-status",
		FollowUp:             true,
		PriorSources:         rev1Valid,
		Sources:              rev1Revoked,
		Changed:              []string{"alpha"},
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeSameRevisionMutated)

	// Status-only change between two unavailable states (missing rev 1 -> revoked rev 2):
	// omitting from Changed fails closed; listing in Changed succeeds and alters Version().
	rev1Missing := []kernel.SourceEntry{
		{ID: "alpha", Revision: 1, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceMissing},
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	rev2Revoked := []kernel.SourceEntry{
		{ID: "alpha", Revision: 2, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceRevoked},
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "status-only-omit",
		TriggerBindingDigest: "bind-status-only",
		FollowUp:             true,
		PriorSources:         rev1Missing,
		Sources:              rev2Revoked,
		Changed:              nil,
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeOmittedChange)

	prepBase, err := prog.Prepare(kernel.Input{
		Trigger:              "status-only",
		TriggerBindingDigest: "bind-status-only",
		RequestSource:        "beta",
		Sources:              rev1Missing,
		Changed:              []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatalf("Prepare baseline missing alpha: %v", err)
	}
	prepNext, err := prog.Prepare(kernel.Input{
		Trigger:              "status-only",
		TriggerBindingDigest: "bind-status-only",
		FollowUp:             true,
		PriorSources:         rev1Missing,
		Sources:              rev2Revoked,
		Changed:              []string{"alpha"},
	})
	if err != nil {
		t.Fatalf("Prepare status-only missing->revoked: %v", err)
	}
	if prepNext.Version() == prepBase.Version() {
		t.Fatal("status-only transition missing->revoked did not change Prepared.Version()")
	}
}
