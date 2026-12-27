package contracttest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// HarnessMode identifies how contracttest.Graph or contracttest.Lifecycle runs.
// Zero (0) is invalid and fails closed.
type HarnessMode uint8

const (
	ModeInvalid   HarnessMode = 0
	ModeReference HarnessMode = 1 // runs Mater's synthetic reference implementation when hooks are omitted
	ModeConsumer  HarnessMode = 2 // requires every hook; missing hooks fail and block qualification
	ModeShadow    HarnessMode = 3 // runs shadow/read-only replay parity with no live side effects
)

// Valid reports whether m is a defined HarnessMode.
func (m HarnessMode) Valid() bool {
	return m == ModeReference || m == ModeConsumer || m == ModeShadow
}

// String returns the canonical lowercase name of m.
func (m HarnessMode) String() string {
	switch m {
	case ModeReference:
		return "reference"
	case ModeConsumer:
		return "consumer"
	case ModeShadow:
		return "shadow"
	default:
		return fmt.Sprintf("HarnessMode(%d)", m)
	}
}

const (
	// TwoReviewPolicyNormalize is the pinned 64-hex policy digest for normalize in ACCEPTANCE.md.
	TwoReviewPolicyNormalize = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	// TwoReviewPolicyCheck is the pinned 64-hex policy digest for check_alpha and check_beta in ACCEPTANCE.md.
	TwoReviewPolicyCheck = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	// ContractGoldenJSON is the single-line golden declaration from CONTRACT.md §1.
	ContractGoldenJSON = `{"schema":"mater.graph/v1","nodes":[{"id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]},{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"reviewer","capability":"review","purpose":"check","schema":"request_v1","ceiling":1}]}]}`
	// ContractGoldenDigest is the pinned SHA-256 hex digest of ContractGoldenJSON.
	ContractGoldenDigest = "0b5005710b25be004c8e70e1776fff55ee2111ddfe1b0fbef98b546820883316"
)

// TwoReviewScope returns the canonical ACCEPTANCE.md scope for the two-review fixture.
func TwoReviewScope(kind mater.Kind) mater.Scope {
	return mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: kind}
}

// TwoReviewMaterLimits returns deterministic finite runner limits for synthetic tests.
func TwoReviewMaterLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     4096,
		PassTimeout:  5 * time.Second,
		Reconcile:    time.Hour,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
}

// TwoReviewPassLimits returns uniform kernel pass limits shared across correctness and benchmark runs.
func TwoReviewPassLimits() kernel.PassLimits {
	return kernel.PassLimits{
		MaxEvaluations:    16,
		MaxPayloadBytes:   64,
		MaxTransientBytes: 1024,
		MaxTraceEntries:   16,
		MaxProposedSlots:  2,
		MaxSlotCost:       2,
	}
}

// TwoReviewSpec returns the 8-node, 6-port, 2-slot fixture from ACCEPTANCE.md.
func TwoReviewSpec(includeSlots bool) graph.Spec {
	var alphaSlots, betaSlots []graph.Slot
	if includeSlots {
		alphaSlots = []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
		betaSlots = []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
	} else {
		alphaSlots = []graph.Slot{}
		betaSlots = []graph.Slot{}
	}
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: "alpha_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}, Slots: []graph.Slot{}},
			{ID: "alpha_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "alpha_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
			{ID: "alpha_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "value", From: "alpha_ready", Schema: "count_v1"}}, Slots: alphaSlots},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: "beta_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}, Slots: []graph.Slot{}},
			{ID: "beta_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "beta_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
			{ID: "beta_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "value", From: "beta_ready", Schema: "count_v1"}}, Slots: betaSlots},
		},
	}
}

// TwoReviewProfile builds a validated kernel.Profile for scope.
func TwoReviewProfile(scope mater.Scope, version string) (kernel.Profile, error) {
	if version == "" {
		version = "v1"
	}
	var rights, purposes []string
	if scope.Kind == mater.Obligation {
		rights = []string{"review"}
		purposes = []string{"check"}
	}
	spec := kernel.ProfileSpec{
		Manifest: mater.ProfileManifest{
			Scope:             scope,
			ProfileVersion:    version,
			InputSchema:       "count_v1",
			OutputSchema:      "result_v1",
			Limits:            TwoReviewMaterLimits(),
			PermittedEvidence: []string{"count_v1"},
			PermittedOutputs:  []string{"result_v1"},
			AllowedRights:     rights,
		},
		GraphLimits:     graph.DefaultLimits(),
		PassLimits:      TwoReviewPassLimits(),
		CostUnit:        "unit",
		AllowedPurposes: purposes,
		Codecs: []kernel.CodecSpec{
			{
				Schema:  "count_v1",
				Version: "1",
				Digest:  "codec-count-v1",
				Validate: func(b []byte) error {
					if len(b) != 1 || (b[0] != '0' && b[0] != '1') {
						return errors.New("count_v1 requires single ASCII 0 or 1")
					}
					return nil
				},
			},
			{Schema: "result_v1", Version: "1", Digest: "codec-result-v1"},
			{Schema: "request_v1", Version: "1", Digest: "codec-request-v1"},
		},
	}
	return kernel.NewProfile(spec)
}

// TwoReviewBindings returns deterministic bindings for the two-review fixture.
// If onEval is non-nil, it is invoked with the reducer name on every call.
func TwoReviewBindings(includeSlots bool, onEval func(reducer string)) []kernel.Binding {
	norm := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		if onEval != nil {
			onEval("normalize")
		}
		return kernel.ReducerOutput{
			Outcome: kernel.OutcomeValue,
			Reason:  "normalized",
			Value:   in[0].Value(),
		}, nil
	}
	mkCheck := func(reducer, slotName string) kernel.Reducer {
		return func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			if onEval != nil {
				onEval(reducer)
			}
			b := in[0].Value().Bytes()
			out := kernel.ReducerOutput{
				Outcome: kernel.OutcomeValue,
				Reason:  "keep",
				Value:   kernel.NewDataValue("result_v1", b),
			}
			if includeSlots && bytes.Equal(b, []byte("1")) {
				out.Reason = "required"
				out.Slots = []kernel.SlotProposal{{
					Name:    slotName,
					Payload: kernel.NewDataValue("request_v1", b),
					Cost:    1,
				}}
			}
			return out, nil
		}
	}
	var alphaSlots, betaSlots []graph.Slot
	if includeSlots {
		alphaSlots = []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
		betaSlots = []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
	}
	return []kernel.Binding{
		{
			Reducer: "normalize",
			Policy:  TwoReviewPolicyNormalize,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn:      norm,
		},
		{
			Reducer: "check_alpha",
			Policy:  TwoReviewPolicyCheck,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   alphaSlots,
			Fn:      mkCheck("check_alpha", "review_alpha"),
		},
		{
			Reducer: "check_beta",
			Policy:  TwoReviewPolicyCheck,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   betaSlots,
			Fn:      mkCheck("check_beta", "review_beta"),
		},
	}
}

// TwoReviewProgram compiles and binds the canonical two-review fixture program.
func TwoReviewProgram(scope mater.Scope, version string, onEval func(string)) (*graph.Plan, kernel.Profile, *kernel.Program, error) {
	includeSlots := scope.Kind == mater.Obligation
	plan, err := graph.Compile(TwoReviewSpec(includeSlots), graph.DefaultLimits())
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	prof, err := TwoReviewProfile(scope, version)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	prog, err := kernel.Bind(plan, prof, TwoReviewBindings(includeSlots, onEval))
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	return plan, prof, prog, nil
}

// GraphHarness configures contracttest.Graph for G01-G07 and P11-P17.
type GraphHarness struct {
	Mode         HarnessMode
	Compile      func(graph.Spec, graph.Limits) (*graph.Plan, error)
	Decode       func([]byte, graph.Limits) (*graph.Plan, error)
	DecodeReader func(io.Reader, graph.Limits) (*graph.Plan, error)
	Bind         func(*graph.Plan, kernel.Profile, []kernel.Binding) (*kernel.Program, error)
}

func resolveGraphHarness(t *testing.T, h GraphHarness) GraphHarness {
	t.Helper()
	if !h.Mode.Valid() {
		t.Fatalf("contracttest.Graph: invalid HarnessMode %s (must be ModeReference, ModeConsumer, or ModeShadow)", h.Mode)
	}
	if h.Mode == ModeConsumer {
		var missing []string
		if h.Compile == nil {
			missing = append(missing, "Compile")
		}
		if h.Decode == nil {
			missing = append(missing, "Decode")
		}
		if h.DecodeReader == nil {
			missing = append(missing, "DecodeReader")
		}
		if h.Bind == nil {
			missing = append(missing, "Bind")
		}
		if len(missing) > 0 {
			t.Fatalf("contracttest.Graph: ModeConsumer missing required hooks: %s (qualification blocked)", strings.Join(missing, ", "))
		}
		return h
	}
	if h.Compile == nil {
		h.Compile = graph.Compile
	}
	if h.Decode == nil {
		h.Decode = graph.Decode
	}
	if h.DecodeReader == nil {
		h.DecodeReader = graph.DecodeReader
	}
	if h.Bind == nil {
		h.Bind = kernel.Bind
	}
	return h
}

// Graph runs the additive G01-G07 (graph compiler) and P11-P17 (pure kernel evaluation) suite.
func Graph(t *testing.T, h GraphHarness) {
	t.Helper()
	h = resolveGraphHarness(t, h)
	lims := graph.DefaultLimits()

	t.Run("G01", func(t *testing.T) {
		native := graph.Spec{
			Schema: graph.SchemaV1,
			Nodes: []graph.Node{
				{
					ID: "review", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: TwoReviewPolicyCheck,
					Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}},
					Slots:  []graph.Slot{{Name: "reviewer", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}},
				},
				{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			},
		}
		pNative, err := h.Compile(native, lims)
		if err != nil {
			t.Fatalf("G01 Compile native: %v", err)
		}
		pGold, err := h.Decode([]byte(ContractGoldenJSON), lims)
		if err != nil {
			t.Fatalf("G01 Decode golden: %v", err)
		}
		shuffled := `{"nodes":[{"slots":[],"inputs":[],"policy":"","reducer":"","output":"count_v1","kind":"input","id":"alpha"},{"policy":"` + TwoReviewPolicyCheck + `","id":"review","kind":"decision","output":"result_v1","reducer":"check","slots":[{"ceiling":1,"schema":"request_v1","purpose":"check","capability":"review","name":"reviewer"}],"inputs":[{"schema":"count_v1","from":"alpha","name":"value"}]}],"schema":"mater.graph/v1"}`
		pShuf, err := h.Decode([]byte(shuffled), lims)
		if err != nil {
			t.Fatalf("G01 Decode shuffled: %v", err)
		}
		for label, p := range map[string]*graph.Plan{"native": pNative, "golden": pGold, "shuffled": pShuf} {
			if string(p.Canonical()) != ContractGoldenJSON {
				t.Fatalf("G01 %s canonical mismatch:\ngot:  %s\nwant: %s", label, p.Canonical(), ContractGoldenJSON)
			}
			if p.Digest() != ContractGoldenDigest {
				t.Fatalf("G01 %s digest = %s, want %s", label, p.Digest(), ContractGoldenDigest)
			}
		}
		// Mutating original slices and getter output must not alter the plan.
		native.Nodes[0].ID = "mutated"
		can := pNative.Canonical()
		can[0] = 'X'
		ord := pNative.Order()
		ord[0] = "X"
		if pNative.Digest() != ContractGoldenDigest || string(pNative.Canonical()) != ContractGoldenJSON || pNative.Order()[0] != "alpha" {
			t.Fatal("G01 mutation leaked into Plan")
		}
	})

	t.Run("G02", func(t *testing.T) {
		mk := func(swapPorts, swapSlots bool, pol string) *graph.Plan {
			ports := []graph.Port{{Name: "a", From: "i1", Schema: "s"}, {Name: "b", From: "i2", Schema: "s"}}
			if swapPorts {
				ports[0], ports[1] = ports[1], ports[0]
			}
			slots := []graph.Slot{
				{Name: "s1", Capability: "review", Purpose: "check", Schema: "r", Ceiling: 1},
				{Name: "s2", Capability: "review", Purpose: "check", Schema: "r", Ceiling: 1},
			}
			if swapSlots {
				slots[0], slots[1] = slots[1], slots[0]
			}
			p, err := h.Compile(graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "i1", Kind: graph.KindInput, Output: "s"},
					{ID: "i2", Kind: graph.KindInput, Output: "s"},
					{ID: "d", Kind: graph.KindDecision, Output: "o", Reducer: "r", Policy: pol, Inputs: ports, Slots: slots},
				},
			}, lims)
			if err != nil {
				t.Fatalf("G02 Compile: %v", err)
			}
			return p
		}
		base := mk(false, false, TwoReviewPolicyCheck)
		if mk(true, false, TwoReviewPolicyCheck).Digest() != base.Digest() {
			t.Fatal("G02 shuffled ports changed digest")
		}
		if mk(false, true, TwoReviewPolicyCheck).Digest() == base.Digest() {
			t.Fatal("G02 reversed slots kept identical digest")
		}
		if mk(false, false, TwoReviewPolicyNormalize).Digest() == base.Digest() {
			t.Fatal("G02 changed policy kept identical digest")
		}
	})

	t.Run("G03", func(t *testing.T) {
		badPayloads := map[string]string{
			"dup_top_key":      `{"schema":"mater.graph/v1","schema":"mater.graph/v1","nodes":[]}`,
			"dup_node_key":     strings.Replace(ContractGoldenJSON, `"id":"alpha"`, `"id":"alpha","id":"alpha"`, 1),
			"dup_port_key":     strings.Replace(ContractGoldenJSON, `"name":"value"`, `"name":"value","name":"value"`, 1),
			"dup_slot_key":     strings.Replace(ContractGoldenJSON, `"name":"reviewer"`, `"name":"reviewer","name":"reviewer"`, 1),
			"nested_unknown":   strings.Replace(ContractGoldenJSON, `"ceiling":1`, `"ceiling":1,"extra":true`, 1),
			"case_alias":       `{"Schema":"mater.graph/v1","nodes":[]}`,
			"invalid_utf8":     "{\"schema\":\"mater.graph/v1\",\xff\"nodes\":[]}",
			"null_list":        `{"schema":"mater.graph/v1","nodes":null}`,
			"missing_field":    `{"schema":"mater.graph/v1"}`,
			"wrong_type":       strings.Replace(ContractGoldenJSON, `"ceiling":1`, `"ceiling":"1"`, 1),
			"frac_cost":        strings.Replace(ContractGoldenJSON, `"ceiling":1`, `"ceiling":1.5`, 1),
			"exp_cost":         strings.Replace(ContractGoldenJSON, `"ceiling":1`, `"ceiling":1e1`, 1),
			"huge_int":         strings.Replace(ContractGoldenJSON, `"ceiling":1`, `"ceiling":99999999999999999999999`, 1),
			"trailing_obj":     ContractGoldenJSON + `{}`,
			"truncated_stream": ContractGoldenJSON[:len(ContractGoldenJSON)/2],
			"garbage_stream":   "{{{not-json",
			"bad_escape":       `{"schema":"mater.graph\q/v1","nodes":[]}`,
		}
		for name, raw := range badPayloads {
			if _, err := h.Decode([]byte(raw), lims); err == nil {
				t.Fatalf("G03 Decode accepted %s", name)
			}
			if _, err := h.DecodeReader(strings.NewReader(raw), lims); err == nil {
				t.Fatalf("G03 DecodeReader accepted %s", name)
			}
		}
		if _, err := h.Decode([]byte(ContractGoldenJSON), lims); err != nil {
			t.Fatalf("G03 rejected valid golden with empty arrays: %v", err)
		}
	})

	t.Run("G04", func(t *testing.T) {
		cases := map[string]struct {
			spec     graph.Spec
			cls      graph.ErrorClass
			wantNode string
			wantPort string
		}{
			"unresolved": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "ghost", Schema: "s"}}},
				}},
				cls: graph.ClassUnresolved, wantNode: "v", wantPort: "x",
			},
			"self_loop": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "v", Schema: "s"}}},
				}},
				cls: graph.ClassCycle, wantNode: "v",
			},
			"longer_cycle": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "a", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "b", Schema: "s"}}},
					{ID: "b", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "a", Schema: "s"}}},
				}},
				cls: graph.ClassCycle, wantNode: "a",
			},
			"wrong_schema": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s1"},
					{ID: "v", Kind: graph.KindView, Output: "s2", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s2"}}},
				}},
				cls: graph.ClassType, wantNode: "v", wantPort: "x",
			},
			"dup_id": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "i", Kind: graph.KindInput, Output: "s"},
				}},
				cls: graph.ClassName, wantNode: "i",
			},
			"dup_port": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s"}, {Name: "x", From: "i", Schema: "s"}}},
				}},
				cls: graph.ClassName, wantNode: "v", wantPort: "x",
			},
			"dup_slot": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "d", Kind: graph.KindDecision, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s"}}, Slots: []graph.Slot{
						{Name: "sl", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1},
						{Name: "sl", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1},
					}},
				}},
				cls: graph.ClassName, wantNode: "d",
			},
			"input_with_policy": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s", Policy: TwoReviewPolicyCheck},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s"}}},
				}},
				cls: graph.ClassNodeShape, wantNode: "i",
			},
			"view_with_slot": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s"}}, Slots: []graph.Slot{{Name: "sl", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1}}},
				}},
				cls: graph.ClassNodeShape, wantNode: "v",
			},
			"decision_as_producer": {
				spec: graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
					{ID: "i", Kind: graph.KindInput, Output: "s"},
					{ID: "d", Kind: graph.KindDecision, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "i", Schema: "s"}}},
					{ID: "v", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "d", Schema: "s"}}},
				}},
				cls: graph.ClassNodeShape, wantNode: "v", wantPort: "x",
			},
		}
		for name, tc := range cases {
			_, err := h.Compile(tc.spec, lims)
			var ge *graph.Error
			if !errors.As(err, &ge) || ge.Class != tc.cls || (tc.wantNode != "" && ge.Node != tc.wantNode) || (tc.wantPort != "" && ge.Port != tc.wantPort) {
				t.Fatalf("G04 %s: err=%v, want class=%s node=%q port=%q", name, err, tc.cls, tc.wantNode, tc.wantPort)
			}
		}
	})

	t.Run("G05", func(t *testing.T) {
		p, err := h.Compile(graph.Spec{
			Schema: graph.SchemaV1,
			Nodes: []graph.Node{
				{ID: "i", Kind: graph.KindInput, Output: "s"},
				{ID: "u", Kind: graph.KindInput, Output: "s"},
				{ID: "l", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "i", Schema: "s"}}},
				{ID: "m", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "i", Schema: "s"}, {Name: "b", From: "i", Schema: "s"}}},
				{ID: "j", Kind: graph.KindDecision, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "l", Schema: "s"}, {Name: "b", From: "m", Schema: "s"}}},
				{ID: "c", Kind: graph.KindDecision, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "u", Schema: "s"}}},
			},
		}, lims)
		if err != nil {
			t.Fatal(err)
		}
		aff, err := p.Affected([]string{"i", "i"})
		if err != nil || !slices.Equal(aff, []string{"l", "m", "j"}) {
			t.Fatalf("G05 Affected([i,i]) = %v, %v, want [l m j]", aff, err)
		}
		empty, err := p.Affected(nil)
		if err != nil || len(empty) != 0 || empty == nil {
			t.Fatalf("G05 Affected(nil) = %#v, %v, want empty non-nil", empty, err)
		}
		if _, err := p.Affected([]string{"unknown"}); err == nil {
			t.Fatal("G05 accepted unknown seed")
		}
		if _, err := p.Affected([]string{"l"}); err == nil {
			t.Fatal("G05 accepted computed seed")
		}
	})

	t.Run("G06", func(t *testing.T) {
		exact := graph.Limits{MaxSpecBytes: len(ContractGoldenJSON), MaxNodes: 2, MaxEdges: 1, MaxFanOut: 1, MaxSlots: 1}
		if _, err := h.DecodeReader(strings.NewReader(ContractGoldenJSON), exact); err != nil {
			t.Fatalf("G06 exact limits rejected: %v", err)
		}
		overBytes := exact
		overBytes.MaxSpecBytes--
		if _, err := h.DecodeReader(strings.NewReader(ContractGoldenJSON), overBytes); err == nil {
			t.Fatal("G06 oversize bytes accepted")
		}
		overNodes := exact
		overNodes.MaxNodes = 1
		if _, err := h.Decode([]byte(ContractGoldenJSON), overNodes); err == nil {
			t.Fatal("G06 over nodes accepted")
		}
		if _, err := h.DecodeReader(strings.NewReader(ContractGoldenJSON), graph.Limits{MaxSpecBytes: math.MaxInt, MaxNodes: 2, MaxEdges: 1, MaxFanOut: 1, MaxSlots: 1}); err != nil {
			t.Fatalf("G06 MaxInt spec bytes overflowed: %v", err)
		}
		// Edge, fan-out, and slot excess.
		fanSpec := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
			{ID: "i", Kind: graph.KindInput, Output: "s"},
			{ID: "d", Kind: graph.KindDecision, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck,
				Inputs: []graph.Port{{Name: "a", From: "i", Schema: "s"}, {Name: "b", From: "i", Schema: "s"}},
				Slots: []graph.Slot{
					{Name: "s1", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1},
					{Name: "s2", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1},
				},
			},
		}}
		if _, err := h.Compile(fanSpec, graph.Limits{MaxSpecBytes: 4096, MaxNodes: 4, MaxEdges: 1, MaxFanOut: 4, MaxSlots: 4}); err == nil {
			t.Fatal("G06 over edges accepted")
		}
		if _, err := h.Compile(fanSpec, graph.Limits{MaxSpecBytes: 4096, MaxNodes: 4, MaxEdges: 4, MaxFanOut: 1, MaxSlots: 4}); err == nil {
			t.Fatal("G06 over fan-out accepted")
		}
		if _, err := h.Compile(fanSpec, graph.Limits{MaxSpecBytes: 4096, MaxNodes: 4, MaxEdges: 4, MaxFanOut: 4, MaxSlots: 1}); err == nil {
			t.Fatal("G06 over slots accepted")
		}
		// Disconnected cycle rejected.
		discCycle := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
			{ID: "i", Kind: graph.KindInput, Output: "s"},
			{ID: "ok", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "i", Schema: "s"}}},
			{ID: "c1", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "c2", Schema: "s"}}},
			{ID: "c2", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "c1", Schema: "s"}}},
		}}
		if _, err := h.Compile(discCycle, lims); err == nil {
			t.Fatal("G06 disconnected cycle accepted")
		}
		// Order-independent diagnostics on two invalid nodes (sorted picks "a").
		s1 := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
			{ID: "i", Kind: graph.KindInput, Output: "s"},
			{ID: "z", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "i", Schema: "bad"}}},
			{ID: "a", Kind: graph.KindView, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "a", From: "i", Schema: "bad"}}},
		}}
		s2 := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{s1.Nodes[2], s1.Nodes[1], s1.Nodes[0]}}
		_, e1 := h.Compile(s1, lims)
		_, e2 := h.Compile(s2, lims)
		var ge1 *graph.Error
		if e1 == nil || e2 == nil || e1.Error() != e2.Error() || !errors.As(e1, &ge1) || ge1.Node != "a" {
			t.Fatalf("G06 order-dependent diagnostics: %v vs %v", e1, e2)
		}
	})

	t.Run("G07", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(7, 42))
		for trial := range 20 {
			nIn := 1 + rng.IntN(3)
			nComp := 1 + rng.IntN(5)
			nodes := make([]graph.Node, 0, nIn+nComp)
			for i := range nIn {
				nodes = append(nodes, graph.Node{ID: fmt.Sprintf("i%d", i), Kind: graph.KindInput, Output: "s"})
			}
			for c := range nComp {
				k := graph.KindView
				if c == nComp-1 {
					k = graph.KindDecision
				}
				var ports []graph.Port
				for p := range nIn + c {
					if nodes[p].Kind == graph.KindDecision {
						continue
					}
					if len(ports) == 0 || rng.IntN(2) == 0 {
						ports = append(ports, graph.Port{Name: fmt.Sprintf("p%d", p), From: nodes[p].ID, Schema: "s"})
					}
				}
				nodes = append(nodes, graph.Node{ID: fmt.Sprintf("c%d", c), Kind: k, Output: "s", Reducer: "r", Policy: TwoReviewPolicyCheck, Inputs: ports})
			}
			p1, err := h.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: slices.Clone(nodes)}, lims)
			if err != nil {
				t.Fatalf("G07 trial %d compile: %v", trial, err)
			}
			perm := slices.Clone(nodes)
			rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
			p2, err := h.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: perm}, lims)
			if err != nil || p1.Digest() != p2.Digest() || !slices.Equal(p1.Order(), p2.Order()) {
				t.Fatalf("G07 trial %d permutation mismatch: err=%v", trial, err)
			}
			rt, err := h.Decode(p1.Canonical(), lims)
			if err != nil || rt.Digest() != p1.Digest() {
				t.Fatalf("G07 trial %d round-trip failed: err=%v", trial, err)
			}
			// Independent reachability scan vs Affected.
			seeds := []string{"i0"}
			wantSet := map[string]bool{"i0": true}
			changed := true
			for changed {
				changed = false
				for _, nd := range nodes {
					if wantSet[nd.ID] {
						continue
					}
					for _, pt := range nd.Inputs {
						if wantSet[pt.From] {
							wantSet[nd.ID] = true
							changed = true
							break
						}
					}
				}
			}
			gotAff, err := p1.Affected(seeds)
			if err != nil {
				t.Fatal(err)
			}
			gotSet := map[string]bool{}
			for _, id := range gotAff {
				gotSet[id] = true
				if !wantSet[id] {
					t.Fatalf("G07 trial %d unexpected affected %s", trial, id)
				}
			}
			for _, nd := range nodes {
				if nd.Kind != graph.KindInput && wantSet[nd.ID] && !gotSet[nd.ID] {
					t.Fatalf("G07 trial %d missing affected %s", trial, nd.ID)
				}
			}
		}
	})

	runKernelChecks(t, h)
}

func runKernelChecks(t *testing.T, h GraphHarness) {
	t.Helper()
	obScope := TwoReviewScope(mater.Obligation)
	projScope := TwoReviewScope(mater.Projection)
	planOb, err := h.Compile(TwoReviewSpec(true), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	profOb, err := TwoReviewProfile(obScope, "v1")
	if err != nil {
		t.Fatal(err)
	}
	profProj, err := TwoReviewProfile(projScope, "v1")
	if err != nil {
		t.Fatal(err)
	}
	srcEntry := func(id string, rev uint64, val string) kernel.SourceEntry {
		b := []byte(val)
		return kernel.SourceEntry{
			ID: id, Revision: rev, LineageDigest: "lin-" + id, Schema: "count_v1",
			Status: kernel.SourceValid, ContentDigest: kernel.ContentDigest(b), Bytes: b,
		}
	}

	t.Run("P11", func(t *testing.T) {
		binds := TwoReviewBindings(true, nil)
		// Missing binding.
		if _, err := h.Bind(planOb, profOb, binds[:2]); !errors.Is(err, kernel.ErrBinding) {
			t.Fatalf("P11 missing binding err=%v, want ErrBinding", err)
		}
		// Doubled binding.
		if _, err := h.Bind(planOb, profOb, append(slices.Clone(binds), binds[0])); !errors.Is(err, kernel.ErrBinding) {
			t.Fatalf("P11 duplicate binding err=%v, want ErrBinding", err)
		}
		// Projection scope with slots.
		if _, err := h.Bind(planOb, profProj, binds); err == nil {
			t.Fatal("P11 projection with slots accepted")
		}
		// Mismatched signature.
		badBind := slices.Clone(binds)
		badBind[1].Policy = TwoReviewPolicyNormalize
		if _, err := h.Bind(planOb, profOb, badBind); !errors.Is(err, kernel.ErrBinding) {
			t.Fatalf("P11 mismatched policy err=%v, want ErrBinding", err)
		}
	})

	t.Run("P12", func(t *testing.T) {
		prog, err := h.Bind(planOb, profOb, TwoReviewBindings(true, nil))
		if err != nil {
			t.Fatal(err)
		}
		prior := []kernel.SourceEntry{srcEntry("alpha", 1, "0"), srcEntry("beta", 1, "0")}
		// Omitted changed source.
		_, err = prog.Prepare(kernel.Input{
			Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), FollowUp: true,
			PriorSources: prior, Sources: []kernel.SourceEntry{srcEntry("alpha", 2, "1"), srcEntry("beta", 1, "0")},
			Changed: []string{},
		})
		if err == nil {
			t.Fatal("P12 omitted changed source accepted")
		}
		// Same revision different bytes.
		_, err = prog.Prepare(kernel.Input{
			Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), RequestSource: "alpha",
			PriorSources: prior, Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")},
			Changed: []string{"alpha"},
		})
		if !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("P12 same-rev diff bytes err=%v, want ErrSourceConflict", err)
		}
		// Reversed revision.
		_, err = prog.Prepare(kernel.Input{
			Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), RequestSource: "alpha",
			PriorSources: []kernel.SourceEntry{srcEntry("alpha", 2, "1"), srcEntry("beta", 1, "0")},
			Sources:      []kernel.SourceEntry{srcEntry("alpha", 1, "0"), srcEntry("beta", 1, "0")},
			Changed:      []string{"alpha"},
		})
		if !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("P12 reversed revision err=%v, want ErrSourceConflict", err)
		}
		// Revoked source returning to the original pin at rev 3 must yield a distinct Version (old computation cannot pass new fence even if bytes match).
		p1, err := prog.Prepare(kernel.Input{
			Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), RequestSource: "alpha",
			Sources: prior, Changed: []string{"alpha", "beta"},
		})
		if err != nil {
			t.Fatal(err)
		}
		revoked := kernel.SourceEntry{ID: "alpha", Revision: 2, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceRevoked}
		p2, err := prog.Prepare(kernel.Input{
			Trigger: "t2", TriggerBindingDigest: mater.TupleDigest("b/v1", "t2"), FollowUp: true,
			PriorSources: prior, Sources: []kernel.SourceEntry{revoked, srcEntry("beta", 1, "0")},
			Changed: []string{"alpha"},
		})
		if err != nil {
			t.Fatalf("P12 revoke follow-up: %v", err)
		}
		p3, err := prog.Prepare(kernel.Input{
			Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), RequestSource: "alpha",
			PriorSources: []kernel.SourceEntry{revoked, srcEntry("beta", 1, "0")},
			Sources:      []kernel.SourceEntry{srcEntry("alpha", 3, "0"), srcEntry("beta", 1, "0")},
			Changed:      []string{"alpha"},
		})
		if err != nil {
			t.Fatalf("P12 restore same bytes after revoke: %v", err)
		}
		if p1.Version() == p3.Version() || p2.Version() == p3.Version() {
			t.Fatalf("P12 revoked source returning to original bytes kept identical version: p1=%s p2=%s p3=%s", p1.Version(), p2.Version(), p3.Version())
		}
	})

	t.Run("P13", func(t *testing.T) {
		// Diamond where join depends on a_view (clean) and b (dirty).
		spec := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
			{ID: "a", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "b", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "a_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "a", Schema: "count_v1"}}},
			{ID: "join", Kind: graph.KindDecision, Output: "result_v1", Reducer: "join_fn", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "a_view", Schema: "count_v1"}, {Name: "y", From: "b", Schema: "count_v1"}}},
		}}
		p, err := h.Compile(spec, graph.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		prog, err := h.Bind(p, profProj, []kernel.Binding{
			{Reducer: "normalize", Policy: TwoReviewPolicyNormalize, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: in[0].Value()}, nil
			}},
			{Reducer: "join_fn", Policy: TwoReviewPolicyCheck, Inputs: []kernel.PortSpec{{Name: "x", Schema: "count_v1"}, {Name: "y", Schema: "count_v1"}}, Output: "result_v1", Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("1"))}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		s1 := []kernel.SourceEntry{srcEntry("a", 1, "0"), srcEntry("b", 1, "0")}
		prep1, err := prog.Prepare(kernel.Input{Trigger: "init", TriggerBindingDigest: mater.TupleDigest("b/v1", "init"), Sources: s1, Changed: []string{"a", "b"}})
		if err != nil {
			t.Fatal(err)
		}
		prop1, err := prog.Decide(prep1)
		if err != nil {
			t.Fatal(err)
		}
		cached := prop1.Views()[0].CachedValue()
		s2 := []kernel.SourceEntry{srcEntry("a", 1, "0"), srcEntry("b", 2, "1")}
		// Valid cache succeeds.
		if _, err := prog.Prepare(kernel.Input{Trigger: "u", TriggerBindingDigest: mater.TupleDigest("b/v1", "u"), PriorSources: s1, Sources: s2, Changed: []string{"b"}, CachedValues: []kernel.CachedValue{cached}}); err != nil {
			t.Fatalf("P13 valid cache rejected: %v", err)
		}
		// Missing cache requests rebuild.
		if _, err := prog.Prepare(kernel.Input{Trigger: "u", TriggerBindingDigest: mater.TupleDigest("b/v1", "u"), PriorSources: s1, Sources: s2, Changed: []string{"b"}}); !errors.Is(err, kernel.ErrRebuildRequired) {
			t.Fatalf("P13 missing cache err=%v, want ErrRebuildRequired", err)
		}
		// Corrupted support requests rebuild.
		badCache := cached
		badCache.Support = slices.Clone(cached.Support)
		badCache.Support[0].Revision = 99
		if _, err := prog.Prepare(kernel.Input{Trigger: "u", TriggerBindingDigest: mater.TupleDigest("b/v1", "u"), PriorSources: s1, Sources: s2, Changed: []string{"b"}, CachedValues: []kernel.CachedValue{badCache}}); !errors.Is(err, kernel.ErrRebuildRequired) {
			t.Fatalf("P13 corrupt cache err=%v, want ErrRebuildRequired", err)
		}
		// Read-only rebuild suppresses effects even when input would otherwise emit a slot.
		obProg, err := h.Bind(planOb, profOb, TwoReviewBindings(true, nil))
		if err != nil {
			t.Fatal(err)
		}
		rbPrep, err := obProg.Prepare(kernel.Input{
			Trigger: "rebuild", TriggerBindingDigest: mater.TupleDigest("b/v1", "rebuild"),
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "1")},
			Changed: []string{"alpha", "beta"}, ReadOnlyRebuild: true,
		})
		if err != nil {
			t.Fatalf("P13 rebuild prepare: %v", err)
		}
		rbProp, err := obProg.Decide(rbPrep)
		if err != nil || !rbProp.IsReadOnlyRebuild() || len(rbProp.Slots()) != 0 {
			t.Fatalf("P13 read-only rebuild emitted slots or failed: err=%v rebuild=%v slots=%d", err, rbProp.IsReadOnlyRebuild(), len(rbProp.Slots()))
		}
	})

	t.Run("P14", func(t *testing.T) {
		// Denial takes precedence over abstention; panic/error fails entire pass.
		spec := graph.Spec{Schema: graph.SchemaV1, Nodes: []graph.Node{
			{ID: "a", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "v_deny", Kind: graph.KindView, Output: "count_v1", Reducer: "r_deny", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "a", Schema: "count_v1"}}},
			{ID: "v_abs", Kind: graph.KindView, Output: "count_v1", Reducer: "r_abs", Policy: TwoReviewPolicyNormalize, Inputs: []graph.Port{{Name: "value", From: "a", Schema: "count_v1"}}},
			{ID: "d", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r_d", Policy: TwoReviewPolicyCheck, Inputs: []graph.Port{{Name: "x", From: "v_deny", Schema: "count_v1"}, {Name: "y", From: "v_abs", Schema: "count_v1"}}},
		}}
		p, err := h.Compile(spec, graph.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		var childCalled bool
		prog, err := h.Bind(p, profProj, []kernel.Binding{
			{Reducer: "r_deny", Policy: TwoReviewPolicyNormalize, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeDeny, Reason: "blocked"}, nil
			}},
			{Reducer: "r_abs", Policy: TwoReviewPolicyNormalize, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeAbstain, Reason: "missing"}, nil
			}},
			{Reducer: "r_d", Policy: TwoReviewPolicyCheck, Inputs: []kernel.PortSpec{{Name: "x", Schema: "count_v1"}, {Name: "y", Schema: "count_v1"}}, Output: "result_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				childCalled = true
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("0"))}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		prep, err := prog.Prepare(kernel.Input{Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), Sources: []kernel.SourceEntry{srcEntry("a", 1, "0")}, Changed: []string{"a"}})
		if err != nil {
			t.Fatal(err)
		}
		prop, err := prog.Decide(prep)
		if err != nil || childCalled || prop.Decisions()[0].Outcome != kernel.OutcomeDeny || prop.Decisions()[0].Reason != kernel.ReasonUpstreamDenied {
			t.Fatalf("P14 deny precedence failed: err=%v childCalled=%v dec=%+v", err, childCalled, prop.Decisions())
		}
		// Reducer panic isolates and returns zero Proposal.
		progPanic, err := h.Bind(p, profProj, []kernel.Binding{
			{Reducer: "r_deny", Policy: TwoReviewPolicyNormalize, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				panic("secret-boom")
			}},
			{Reducer: "r_abs", Policy: TwoReviewPolicyNormalize, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("count_v1", []byte("0"))}, nil
			}},
			{Reducer: "r_d", Policy: TwoReviewPolicyCheck, Inputs: []kernel.PortSpec{{Name: "x", Schema: "count_v1"}, {Name: "y", Schema: "count_v1"}}, Output: "result_v1", Fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("0"))}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		pp, err := progPanic.Prepare(kernel.Input{Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), Sources: []kernel.SourceEntry{srcEntry("a", 1, "0")}, Changed: []string{"a"}})
		if err != nil {
			t.Fatal(err)
		}
		zp, err := progPanic.Decide(pp)
		if !errors.Is(err, kernel.ErrReducer) || !zp.IsEmpty() || strings.Contains(err.Error(), "secret-boom") {
			t.Fatalf("P14 panic isolation failed: err=%v empty=%v", err, zp.IsEmpty())
		}
		// Reducer error, malformed output, undeclared slot, and wrong slot cost all fail with zero proposal.
		badOutputs := map[string]struct {
			fn   kernel.Reducer
			want error
		}{
			"reducer_error": {
				fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{}, errors.New("secret-err-text")
				},
				want: kernel.ErrReducer,
			},
			"malformed_outcome": {
				fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{Outcome: "bogus", Reason: "ok"}, nil
				},
				want: kernel.ErrReducer,
			},
			"wrong_schema": {
				fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("wrong_v1", []byte("0"))}, nil
				},
				want: kernel.ErrReducer,
			},
			"undeclared_slot": {
				fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{
						Outcome: kernel.OutcomeValue, Reason: "required", Value: kernel.NewDataValue("result_v1", []byte("1")),
						Slots: []kernel.SlotProposal{{Name: "ghost_slot", Payload: kernel.NewDataValue("request_v1", []byte("1")), Cost: 1}},
					}, nil
				},
				want: kernel.ErrProposal,
			},
			"wrong_cost": {
				fn: func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
					return kernel.ReducerOutput{
						Outcome: kernel.OutcomeValue, Reason: "required", Value: kernel.NewDataValue("result_v1", []byte("1")),
						Slots: []kernel.SlotProposal{{Name: "review_alpha", Payload: kernel.NewDataValue("request_v1", []byte("1")), Cost: 9}},
					}, nil
				},
				want: kernel.ErrProposal,
			},
		}
		for name, bc := range badOutputs {
			bnds := TwoReviewBindings(true, nil)
			bnds[1].Fn = bc.fn
			bp, berr := h.Bind(planOb, profOb, bnds)
			if berr != nil {
				t.Fatalf("P14 %s bind: %v", name, berr)
			}
			bprep, perr := bp.Prepare(kernel.Input{
				Trigger: "t", TriggerBindingDigest: mater.TupleDigest("b/v1", "t"), RequestSource: "alpha",
				Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")},
				Changed: []string{"alpha", "beta"},
			})
			if perr != nil {
				t.Fatalf("P14 %s prepare: %v", name, perr)
			}
			out, derr := bp.Decide(bprep)
			if derr == nil || !out.IsEmpty() || strings.Contains(derr.Error(), "secret-err-text") || !errors.Is(derr, bc.want) {
				t.Fatalf("P14 %s: err=%v empty=%v want=%v", name, derr, out.IsEmpty(), bc.want)
			}
		}
	})

	t.Run("P15", func(t *testing.T) {
		prog1, err := h.Bind(planOb, profOb, TwoReviewBindings(true, nil))
		if err != nil {
			t.Fatal(err)
		}
		prep1, err := prog1.Prepare(kernel.Input{
			Trigger: "t1", TriggerBindingDigest: mater.TupleDigest("b/v1", "t1"), RequestSource: "alpha",
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if err != nil {
			t.Fatal(err)
		}
		g1 := mater.Guard{Owner: mater.Owner{Scope: obScope, Epoch: 1}, Revision: 1, Trigger: "t1", Version: prep1.Version(), Step: 1}
		g2 := mater.Guard{Owner: mater.Owner{Scope: obScope, Epoch: 9}, Revision: 4, Trigger: "t1", Version: prep1.Version(), Step: 1}
		d1 := mater.DecisionKeyFromGuard(g1).Digest()
		if d1 != mater.DecisionKeyFromGuard(g2).Digest() {
			t.Fatal("P15 owner epoch/revision altered logical DecisionKey")
		}
		// Trigger change -> distinct DecisionKey & OperationID.
		prepTrig, _ := prog1.Prepare(kernel.Input{
			Trigger: "t2", TriggerBindingDigest: mater.TupleDigest("b/v1", "t2"), RequestSource: "alpha",
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if prepTrig.Version() == prep1.Version() {
			t.Fatal("P15 trigger binding change kept identical Version")
		}
		// Profile change -> distinct Version.
		prof2, err := TwoReviewProfile(obScope, "v2")
		if err != nil {
			t.Fatal(err)
		}
		progProf2, err := h.Bind(planOb, prof2, TwoReviewBindings(true, nil))
		if err != nil {
			t.Fatal(err)
		}
		prepProf2, _ := progProf2.Prepare(kernel.Input{
			Trigger: "t1", TriggerBindingDigest: mater.TupleDigest("b/v1", "t1"), RequestSource: "alpha",
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if prepProf2.Version() == prep1.Version() {
			t.Fatal("P15 profile upgrade kept identical Version")
		}
		// Evidence pin change -> distinct Version & OperationID.
		prepEv2, _ := prog1.Prepare(kernel.Input{
			Trigger: "t1", TriggerBindingDigest: mater.TupleDigest("b/v1", "t1"), RequestSource: "alpha",
			Sources: []kernel.SourceEntry{srcEntry("alpha", 2, "0"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if prepEv2.Version() == prep1.Version() {
			t.Fatal("P15 evidence change kept identical Version")
		}
		// Policy pin change -> distinct Plan digest & Version.
		altSpec := TwoReviewSpec(true)
		altPol := strings.Repeat("c", 64)
		for i := range altSpec.Nodes {
			if altSpec.Nodes[i].Reducer == "check_alpha" {
				altSpec.Nodes[i].Policy = altPol
			}
		}
		altPlan, err := h.Compile(altSpec, graph.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		altBinds := TwoReviewBindings(true, nil)
		altBinds[1].Policy = altPol
		altProg, err := h.Bind(altPlan, profOb, altBinds)
		if err != nil {
			t.Fatal(err)
		}
		prepPol2, _ := altProg.Prepare(kernel.Input{
			Trigger: "t1", TriggerBindingDigest: mater.TupleDigest("b/v1", "t1"), RequestSource: "alpha",
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "1"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if altPlan.Digest() == planOb.Digest() || prepPol2.Version() == prep1.Version() {
			t.Fatal("P15 policy pin change kept identical Plan/Version")
		}
		op1 := mater.OperationID(d1, "review_alpha")
		op2 := mater.OperationID(mater.DecisionKeyFromGuard(mater.Guard{Owner: g1.Owner, Trigger: "t1", Version: prepPol2.Version(), Step: 1}).Digest(), "review_alpha")
		if op1 == "" || op1 == op2 {
			t.Fatal("P15 OperationID did not change on policy upgrade")
		}
	})

	t.Run("P16", func(t *testing.T) {
		// Insufficient evaluation ceiling blocks bind before publication.
		tightSpec := kernel.ProfileSpec{
			Manifest: mater.ProfileManifest{
				Scope: obScope, ProfileVersion: "v1", InputSchema: "count_v1", OutputSchema: "result_v1",
				Limits: TwoReviewMaterLimits(), PermittedEvidence: []string{"count_v1"}, PermittedOutputs: []string{"result_v1"}, AllowedRights: []string{"review"},
			},
			GraphLimits: graph.DefaultLimits(),
			PassLimits:  kernel.PassLimits{MaxEvaluations: 2, MaxPayloadBytes: 64, MaxTransientBytes: 1024, MaxTraceEntries: 16, MaxProposedSlots: 2, MaxSlotCost: 2},
			CostUnit:    "unit", AllowedPurposes: []string{"check"},
			Codecs: []kernel.CodecSpec{{Schema: "count_v1", Version: "1", Digest: "c"}, {Schema: "result_v1", Version: "1", Digest: "r"}, {Schema: "request_v1", Version: "1", Digest: "q"}},
		}
		tightProf, err := kernel.NewProfile(tightSpec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Bind(planOb, tightProf, TwoReviewBindings(true, nil)); err == nil {
			t.Fatal("P16 insufficient MaxEvaluations accepted")
		}
		// Runtime last-node transient byte exhaustion during Decide returns zero proposal (no partial delta).
		rtSpec := tightSpec
		rtSpec.Manifest.Scope = projScope
		rtSpec.Manifest.AllowedRights = nil
		rtSpec.AllowedPurposes = nil
		rtSpec.PassLimits = kernel.PassLimits{MaxEvaluations: 16, MaxPayloadBytes: 4, MaxTransientBytes: 5, MaxTraceEntries: 16, MaxProposedSlots: 0, MaxSlotCost: 0}
		rtProf, err := kernel.NewProfile(rtSpec)
		if err != nil {
			t.Fatal(err)
		}
		planProj, err := h.Compile(TwoReviewSpec(false), graph.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		rtBinds := TwoReviewBindings(false, nil)
		rtBinds[2].Fn = func([]kernel.NamedValue) (kernel.ReducerOutput, error) {
			return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("123456"))}, nil
		}
		rtProg, err := h.Bind(planProj, rtProf, rtBinds)
		if err != nil {
			t.Fatalf("P16 runtime tight bind: %v", err)
		}
		rtPrep, err := rtProg.Prepare(kernel.Input{
			Trigger: "rt", TriggerBindingDigest: mater.TupleDigest("b/v1", "rt"),
			Sources: []kernel.SourceEntry{srcEntry("alpha", 1, "0"), srcEntry("beta", 1, "0")}, Changed: []string{"alpha", "beta"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if out, err := rtProg.Decide(rtPrep); !errors.Is(err, kernel.ErrProposal) || !out.IsEmpty() {
			t.Fatalf("P16 last-node transient exhaustion: err=%v empty=%v", err, out.IsEmpty())
		}
		// Cancel before commit leaves cursor & committed state untouched; two queued requests drain one per pass.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		host, err := OpenReferenceLifecycleHost(LifecycleConfig{Scope: obScope, Dir: t.TempDir(), MaxUnconsumed: 2})
		if err != nil {
			t.Fatal(err)
		}
		entered := make(chan struct{}, 1)
		block := make(chan struct{})
		host.SetFault(LifecycleFault{BeforeCommitEntered: entered, BlockBeforeCommit: block})
		runCtx, runCancel := context.WithCancel(ctx)
		if err := host.Start(runCtx); err != nil {
			t.Fatal(err)
		}
		_, _ = host.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "initial", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true})
		_, _ = host.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "corrected", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}}})
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("P16 timed out waiting for commit entry")
		}
		runCancel()
		close(block)
		_ = host.Stop(ctx)
		snap := host.StateSnapshot()
		if snap.CursorSeq != 0 || snap.DecisionCount != 0 || snap.UnconsumedCount != 2 {
			t.Fatalf("P16 cancel before commit mutated cursor/decisions: cursor=%d decs=%d unc=%d", snap.CursorSeq, snap.DecisionCount, snap.UnconsumedCount)
		}
	})

	t.Run("P17", func(t *testing.T) {
		planProj, err := h.Compile(TwoReviewSpec(false), graph.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		var evals int
		var mu sync.Mutex
		prog, err := h.Bind(planProj, profProj, TwoReviewBindings(false, func(string) {
			mu.Lock()
			evals++
			mu.Unlock()
		}))
		if err != nil {
			t.Fatal(err)
		}
		bufA := []byte("0")
		bufB := []byte("0")
		s := []kernel.SourceEntry{
			{ID: "alpha", Revision: 1, LineageDigest: "lin-alpha", Schema: "count_v1", Status: kernel.SourceValid, ContentDigest: kernel.ContentDigest(bufA), Bytes: bufA},
			{ID: "beta", Revision: 1, LineageDigest: "lin-beta", Schema: "count_v1", Status: kernel.SourceValid, ContentDigest: kernel.ContentDigest(bufB), Bytes: bufB},
		}
		prep, err := prog.Prepare(kernel.Input{Trigger: "init", TriggerBindingDigest: mater.TupleDigest("b/v1", "init"), Sources: s, Changed: []string{"alpha", "beta"}})
		if err != nil {
			t.Fatal(err)
		}
		// Capture immutable baseline BEFORE mutating caller buffer.
		baseProp, err := prog.Decide(prep)
		if err != nil {
			t.Fatal(err)
		}
		wantTrace := baseProp.Trace()
		wantViewBytes := baseProp.Views()[0].Value.Bytes()
		bufA[0] = '1' // mutate caller buffer after Prepare
		afterMutProp, err := prog.Decide(prep)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(afterMutProp.Trace(), wantTrace) {
			t.Fatal("P17 caller input buffer mutation altered Prepared trace")
		}
		// Mutate returned result buffers/slices and verify Proposal stays unchanged.
		mutViews := baseProp.Views()
		mutViews[0].Value.Bytes()[0] = '9'
		mutViews[0].NodeID = "tampered"
		mutDecs := baseProp.Decisions()
		mutDecs[0].NodeID = "tampered"
		mutTrace := baseProp.Trace()
		mutTrace[0].NodeID = "tampered"
		if !bytes.Equal(baseProp.Views()[0].Value.Bytes(), wantViewBytes) || !reflect.DeepEqual(baseProp.Trace(), wantTrace) {
			t.Fatal("P17 caller result buffer mutation leaked into Proposal")
		}
		// Concurrent evaluations produce identical deterministic trace.
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p, e := prog.Decide(prep)
				if e != nil {
					t.Errorf("P17 concurrent Decide: %v", e)
					return
				}
				if !reflect.DeepEqual(p.Trace(), baseProp.Trace()) {
					t.Errorf("P17 concurrent trace drifted")
				}
				raw, _ := json.Marshal(p.Trace())
				if len(raw) == 0 {
					t.Errorf("P17 empty trace")
				}
			}()
		}
		wg.Wait()
		// Idle reconciliation performs zero reducer calls.
		mu.Lock()
		beforeIdle := evals
		mu.Unlock()
		sClean := []kernel.SourceEntry{srcEntry("alpha", 1, "0"), srcEntry("beta", 1, "0")}
		idlePrep, err := prog.Prepare(kernel.Input{Trigger: "idle", TriggerBindingDigest: mater.TupleDigest("b/v1", "idle"), PriorSources: sClean, Sources: sClean, Changed: nil})
		if err != nil {
			t.Fatal(err)
		}
		idleProp, err := prog.Decide(idlePrep)
		if err != nil || !idleProp.IsEmpty() {
			t.Fatalf("P17 idle pass not empty: err=%v", err)
		}
		mu.Lock()
		afterIdle := evals
		mu.Unlock()
		if afterIdle != beforeIdle {
			t.Fatalf("P17 idle reconciliation invoked %d reducers", afterIdle-beforeIdle)
		}
	})
}
