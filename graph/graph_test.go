package graph_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/mater/graph"
)

const (
	policyA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	policyB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type goldenFixture struct {
	ContractGoldenCanonical string `json:"contract_golden_canonical"`
	ContractGoldenDigest    string `json:"contract_golden_digest"`
	TwoReviewCanonical      string `json:"two_review_canonical"`
}

func loadGoldenFixture(t *testing.T) goldenFixture {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "testdata", "kernel", "v1", "graph_golden.json"))
	if err != nil {
		t.Fatalf("read graph_golden.json: %v", err)
	}
	var fx goldenFixture
	if err := json.Unmarshal(b, &fx); err != nil {
		t.Fatalf("unmarshal graph_golden.json: %v", err)
	}
	return fx
}

func goldenNativeSpec() graph.Spec {
	return graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{
				ID:      "alpha",
				Kind:    graph.KindInput,
				Output:  "count_v1",
				Reducer: "",
				Policy:  "",
				Inputs:  nil,
				Slots:   nil,
			},
			{
				ID:      "review",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "check",
				Policy:  policyA,
				Inputs: []graph.Port{
					{Name: "value", From: "alpha", Schema: "count_v1"},
				},
				Slots: []graph.Slot{
					{
						Name:       "reviewer",
						Capability: "review",
						Purpose:    "check",
						Schema:     "request_v1",
						Ceiling:    1,
					},
				},
			},
		},
	}
}

func assertGraphError(t *testing.T, err error, wantClass graph.ErrorClass, wantCode graph.ErrorCode, wantNode, wantPort string, wantSlot int) *graph.Error {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (%s/%s), got nil", wantClass, wantCode)
	}
	var ge *graph.Error
	if !errors.As(err, &ge) {
		t.Fatalf("expected *graph.Error, got %T (%v)", err, err)
	}
	if ge.Class != wantClass {
		t.Fatalf("error class = %q, want %q (code=%q, err=%v)", ge.Class, wantClass, ge.Code, ge)
	}
	if ge.Code != wantCode {
		t.Fatalf("error code = %q, want %q (err=%v)", ge.Code, wantCode, ge)
	}
	if wantNode != "" && ge.Node != wantNode {
		t.Fatalf("error node = %q, want %q (err=%v)", ge.Node, wantNode, ge)
	}
	if wantPort != "" && ge.Port != wantPort {
		t.Fatalf("error port = %q, want %q (err=%v)", ge.Port, wantPort, ge)
	}
	if wantSlot >= -1 && ge.Slot != wantSlot {
		t.Fatalf("error slot = %d, want %d (err=%v)", ge.Slot, wantSlot, ge)
	}
	return ge
}

func TestG01GoldenCanonicalDigestAndImmutability(t *testing.T) {
	fx := loadGoldenFixture(t)
	limits := graph.DefaultLimits()

	nativeSpec := goldenNativeSpec()
	planNative, err := graph.Compile(nativeSpec, limits)
	if err != nil {
		t.Fatalf("Compile(goldenNativeSpec): %v", err)
	}
	if got := string(planNative.Canonical()); got != fx.ContractGoldenCanonical {
		t.Fatalf("native canonical mismatch:\ngot:  %s\nwant: %s", got, fx.ContractGoldenCanonical)
	}
	if got := planNative.Digest(); got != fx.ContractGoldenDigest {
		t.Fatalf("native digest = %s, want %s", got, fx.ContractGoldenDigest)
	}

	// Verify pinned SHA-256 directly from bytes.
	sum := sha256.Sum256(planNative.Canonical())
	if hex.EncodeToString(sum[:]) != fx.ContractGoldenDigest {
		t.Fatalf("sha256(canonical) = %x, want %s", sum, fx.ContractGoldenDigest)
	}

	// Decode exact canonical JSON.
	planCanon, err := graph.Decode([]byte(fx.ContractGoldenCanonical), limits)
	if err != nil {
		t.Fatalf("Decode(canonical): %v", err)
	}
	if planCanon.Digest() != fx.ContractGoldenDigest {
		t.Fatalf("canonical decode digest = %s, want %s", planCanon.Digest(), fx.ContractGoldenDigest)
	}

	// Shuffled keys, whitespace, reversed node order, escaped ASCII string.
	shuffledJSON := `{
		"nodes": [
			{
				"slots": [{"ceiling": 1, "schema": "request_v1", "purpose": "check", "capability": "review", "name": "reviewer"}],
				"inputs": [{"schema": "count_v1", "from": "alpha", "name": "value"}],
				"policy": "` + policyA + `",
				"reducer": "check",
				"output": "result_v1",
				"kind": "decision",
				"id": "review"
			},
			{
				"slots": [],
				"inputs": [],
				"policy": "",
				"reducer": "",
				"output": "count_v1",
				"kind": "input",
				"id": "\u0061lpha"
			}
		],
		"schema": "mater.graph/v1"
	}`
	planShuffled, err := graph.Decode([]byte(shuffledJSON), limits)
	if err != nil {
		t.Fatalf("Decode(shuffled): %v", err)
	}
	if !bytes.Equal(planShuffled.Canonical(), planNative.Canonical()) {
		t.Fatalf("shuffled canonical mismatch:\ngot:  %s\nwant: %s", planShuffled.Canonical(), planNative.Canonical())
	}
	if planShuffled.Digest() != fx.ContractGoldenDigest {
		t.Fatalf("shuffled digest = %s, want %s", planShuffled.Digest(), fx.ContractGoldenDigest)
	}

	// Mutate original input slices after Compile.
	nativeSpec.Nodes[0].ID = "mutated"
	nativeSpec.Nodes[1].Inputs[0].Name = "mutated_port"
	nativeSpec.Nodes[1].Slots[0].Name = "mutated_slot"
	if got := string(planNative.Canonical()); got != fx.ContractGoldenCanonical {
		t.Fatalf("mutating caller input altered Plan canonical: %s", got)
	}

	// Mutate all returned slices from getters.
	canonCopy := planNative.Canonical()
	canonCopy[0] = 'X'
	orderCopy := planNative.Order()
	orderCopy[0] = "tampered"
	specCopy := planNative.Spec()
	specCopy.Nodes[0].ID = "tampered"
	specCopy.Nodes[1].Inputs[0].Name = "tampered"
	specCopy.Nodes[1].Slots[0].Ceiling = 999
	affCopy, err := planNative.Affected([]string{"alpha"})
	if err != nil {
		t.Fatalf("Affected: %v", err)
	}
	affCopy[0] = "tampered"

	if string(planNative.Canonical()) != fx.ContractGoldenCanonical {
		t.Fatal("mutating Canonical() return altered Plan")
	}
	if !slices.Equal(planNative.Order(), []string{"alpha", "review"}) {
		t.Fatalf("mutating Order() altered Plan: %v", planNative.Order())
	}
	if s := planNative.Spec(); s.Nodes[0].ID != "alpha" || s.Nodes[1].Inputs[0].Name != "value" || s.Nodes[1].Slots[0].Ceiling != 1 {
		t.Fatalf("mutating Spec() altered Plan: %+v", s)
	}
	if aff2, err := planNative.Affected([]string{"alpha"}); err != nil || !slices.Equal(aff2, []string{"review"}) {
		t.Fatalf("mutating Affected() altered Plan: %v, %v", aff2, err)
	}

	// Verify nil slices in Spec() output are normalized to non-nil empty slices.
	if s := planNative.Spec(); s.Nodes[0].Inputs == nil || s.Nodes[0].Slots == nil {
		t.Fatalf("Spec() returned nil slice on input node: %+v", s.Nodes[0])
	}
}

func TestG02PortsNormalizedSlotsPreservedAndPolicyChange(t *testing.T) {
	limits := graph.DefaultLimits()
	base := func(ports []graph.Port, slots []graph.Slot, policy string) graph.Spec {
		return graph.Spec{
			Schema: graph.SchemaV1,
			Nodes: []graph.Node{
				{ID: "in_a", Kind: graph.KindInput, Output: "count_v1"},
				{ID: "in_b", Kind: graph.KindInput, Output: "count_v1"},
				{
					ID:      "dec",
					Kind:    graph.KindDecision,
					Output:  "result_v1",
					Reducer: "merge",
					Policy:  policy,
					Inputs:  ports,
					Slots:   slots,
				},
			},
		}
	}

	ports1 := []graph.Port{
		{Name: "p_a", From: "in_a", Schema: "count_v1"},
		{Name: "p_b", From: "in_b", Schema: "count_v1"},
	}
	ports2 := []graph.Port{
		{Name: "p_b", From: "in_b", Schema: "count_v1"},
		{Name: "p_a", From: "in_a", Schema: "count_v1"},
	}
	slots1 := []graph.Slot{
		{Name: "slot_first", Capability: "cap_a", Purpose: "check", Schema: "req_v1", Ceiling: 1},
		{Name: "slot_second", Capability: "cap_b", Purpose: "check", Schema: "req_v1", Ceiling: 2},
	}
	slotsRev := []graph.Slot{slots1[1], slots1[0]}

	p1, err := graph.Compile(base(ports1, slots1, policyA), limits)
	if err != nil {
		t.Fatalf("compile p1: %v", err)
	}
	p2, err := graph.Compile(base(ports2, slots1, policyA), limits)
	if err != nil {
		t.Fatalf("compile p2: %v", err)
	}
	if !bytes.Equal(p1.Canonical(), p2.Canonical()) || p1.Digest() != p2.Digest() {
		t.Fatalf("shuffled ports did not canonicalize identically")
	}

	pSlotsRev, err := graph.Compile(base(ports1, slotsRev, policyA), limits)
	if err != nil {
		t.Fatalf("compile pSlotsRev: %v", err)
	}
	if bytes.Equal(p1.Canonical(), pSlotsRev.Canonical()) || p1.Digest() == pSlotsRev.Digest() {
		t.Fatalf("reversing slot order must change canonical bytes and digest")
	}
	// Verify preserved slot order in Spec().
	gotSlots := pSlotsRev.Spec().Nodes[0].Slots
	if gotSlots[0].Name != "slot_second" || gotSlots[1].Name != "slot_first" {
		t.Fatalf("slot order was not preserved: %+v", gotSlots)
	}

	pPolicyB, err := graph.Compile(base(ports1, slots1, policyB), limits)
	if err != nil {
		t.Fatalf("compile pPolicyB: %v", err)
	}
	if bytes.Equal(p1.Canonical(), pPolicyB.Canonical()) || p1.Digest() == pPolicyB.Digest() {
		t.Fatalf("changing policy digest must change canonical bytes and plan digest")
	}
}

func TestG03StrictJSONDecodeRejections(t *testing.T) {
	limits := graph.DefaultLimits()
	validSingleNodeInput := `{"id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]}`
	validSingleDecision := `{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"reviewer","capability":"review","purpose":"check","schema":"request_v1","ceiling":1}]}`

	cases := []struct {
		name      string
		raw       []byte
		wantCode  graph.ErrorCode
		wantClass graph.ErrorClass
	}{
		// Duplicate keys at every level.
		{
			name:      "dup_spec_key",
			raw:       []byte(`{"schema":"mater.graph/v1","schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,` + validSingleDecision + `]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeDuplicateField,
		},
		{
			name:      "dup_node_key",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"id":"alpha","id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeDuplicateField,
		},
		{
			name:      "dup_node_key_unicode_escape",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"id":"alpha","\u0069d":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeDuplicateField,
		},
		{
			name:      "dup_port_key",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","name":"value","from":"alpha","schema":"count_v1"}],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeDuplicateField,
		},
		{
			name:      "dup_slot_key",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":1,"ceiling":2}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeDuplicateField,
		},
		// Case-aliased and unknown keys at every level.
		{
			name:      "case_alias_spec",
			raw:       []byte(`{"Schema":"mater.graph/v1","nodes":[]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeUnknownField,
		},
		{
			name:      "case_alias_node",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"ID":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeUnknownField,
		},
		{
			name:      "case_alias_port",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"Name":"value","from":"alpha","schema":"count_v1"}],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeUnknownField,
		},
		{
			name:      "case_alias_slot",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","Ceiling":1}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeUnknownField,
		},
		// Invalid UTF-8.
		{
			name:      "invalid_utf8_raw",
			raw:       []byte("{\"schema\":\"mater.graph/v1\",\"nodes\":[]}\xff"),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidUTF8,
		},
		{
			name:      "invalid_utf8_unpaired_high_surrogate",
			raw:       []byte(`{"schema":"\ud800","nodes":[]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidUTF8,
		},
		{
			name:      "invalid_utf8_unpaired_low_surrogate",
			raw:       []byte(`{"schema":"\udc00","nodes":[]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidUTF8,
		},
		// Nulls.
		{
			name:      "null_top_level",
			raw:       []byte(`null`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_nodes_list",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":null}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_node_element",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[null]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_inputs_list",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":null,"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_slots_list",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":null}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_string",
			raw:       []byte(`{"schema":null,"nodes":[]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		{
			name:      "null_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":null}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeNullValue,
		},
		// Missing fields.
		{
			name:      "missing_spec_nodes",
			raw:       []byte(`{"schema":"mater.graph/v1"}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeMissingField,
		},
		{
			name:      "missing_node_policy",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[{"id":"alpha","kind":"input","output":"count_v1","reducer":"","inputs":[],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeMissingField,
		},
		{
			name:      "missing_port_schema",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha"}],"slots":[]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeMissingField,
		},
		{
			name:      "missing_slot_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x"}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeMissingField,
		},
		// Wrong types, excess nesting, invalid numbers.
		{
			name:      "wrong_type_top_array",
			raw:       []byte(`[]`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeWrongType,
		},
		{
			name:      "excess_nesting_nodes",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[[[]]]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeWrongType,
		},
		{
			name:      "wrong_type_string_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":"1"}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeWrongType,
		},
		{
			name:      "fractional_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":1.5}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidNumber,
		},
		{
			name:      "exponent_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":1e2}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidNumber,
		},
		{
			name:      "huge_int_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":9223372036854775808}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidNumber,
		},
		{
			name:      "leading_zero_ceiling",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"s","capability":"c","purpose":"p","schema":"x","ceiling":01}]}]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidNumber,
		},
		{
			name:      "trailing_object",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,` + validSingleDecision + `]}{}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeTrailingData,
		},
		{
			name:      "trailing_comma_nodes",
			raw:       []byte(`{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeMalformedJSON,
		},
		{
			name:      "invalid_schema",
			raw:       []byte(`{"schema":"mater.graph/v2","nodes":[` + validSingleNodeInput + `,` + validSingleDecision + `]}`),
			wantClass: graph.ClassDecode,
			wantCode:  graph.CodeInvalidSchema,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := graph.Decode(tc.raw, limits)
			ge := assertGraphError(t, err, tc.wantClass, tc.wantCode, "", "", -2)
			if ge.Offset < 0 && tc.wantCode != graph.CodeInvalidSchema {
				t.Fatalf("expected non-negative decode byte offset, got %d (%v)", ge.Offset, ge)
			}
		})
	}

	// Empty slots array on decision is valid where allowed.
	noSlotsJSON := `{"schema":"mater.graph/v1","nodes":[` + validSingleNodeInput + `,{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"` + policyA + `","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[]}]}`
	if _, err := graph.Decode([]byte(noSlotsJSON), limits); err != nil {
		t.Fatalf("expected valid decision with empty slots array, got %v", err)
	}
}

func TestG04StructuralAndSemanticErrors(t *testing.T) {
	limits := graph.DefaultLimits()
	validInput := graph.Node{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"}
	validDecision := func(from, schema string) graph.Node {
		return graph.Node{
			ID: "dec", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: policyA,
			Inputs: []graph.Port{{Name: "p", From: from, Schema: schema}},
		}
	}

	cases := []struct {
		name      string
		spec      graph.Spec
		wantClass graph.ErrorClass
		wantCode  graph.ErrorCode
		wantNode  string
		wantPort  string
		wantSlot  int
	}{
		{
			name: "invalid_name_uppercase",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes:  []graph.Node{{ID: "Alpha", Kind: graph.KindInput, Output: "count_v1"}, validDecision("alpha", "count_v1")},
			},
			wantClass: graph.ClassName, wantCode: graph.CodeInvalidName, wantSlot: -1,
		},
		{
			name: "invalid_policy_uppercase",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{ID: "dec", Kind: graph.KindDecision, Output: "res_v1", Reducer: "r", Policy: strings.ToUpper(policyA), Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}}},
				},
			},
			wantClass: graph.ClassName, wantCode: graph.CodeInvalidPolicy, wantNode: "dec", wantSlot: -1,
		},
		{
			name: "duplicate_node_id",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes:  []graph.Node{validInput, validInput},
			},
			wantClass: graph.ClassName, wantCode: graph.CodeDuplicateNode, wantNode: "alpha", wantSlot: -1,
		},
		{
			name: "duplicate_port_name",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "dec", Kind: graph.KindDecision, Output: "res_v1", Reducer: "r", Policy: policyA,
						Inputs: []graph.Port{{Name: "dup", From: "alpha", Schema: "count_v1"}, {Name: "dup", From: "alpha", Schema: "count_v1"}},
					},
				},
			},
			wantClass: graph.ClassName, wantCode: graph.CodeDuplicatePort, wantNode: "dec", wantPort: "dup", wantSlot: -1,
		},
		{
			name: "duplicate_slot_name_across_decisions",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "dec_a", Kind: graph.KindDecision, Output: "res_v1", Reducer: "r", Policy: policyA,
						Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}},
						Slots:  []graph.Slot{{Name: "shared_slot", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1}},
					},
					{
						ID: "dec_b", Kind: graph.KindDecision, Output: "res_v1", Reducer: "r", Policy: policyA,
						Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}},
						Slots:  []graph.Slot{{Name: "shared_slot", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1}},
					},
				},
			},
			wantClass: graph.ClassName, wantCode: graph.CodeDuplicateSlot, wantNode: "dec_b", wantSlot: 0,
		},
		{
			name: "input_with_policy",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Policy: policyA},
					validDecision("alpha", "count_v1"),
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeInputHasPolicy, wantNode: "alpha", wantSlot: -1,
		},
		{
			name: "input_with_reducer",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Reducer: "r"},
					validDecision("alpha", "count_v1"),
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeInputHasReducer, wantNode: "alpha", wantSlot: -1,
		},
		{
			name: "input_with_ports",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}}},
					validDecision("alpha", "count_v1"),
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeInputHasPorts, wantNode: "alpha", wantPort: "p", wantSlot: -1,
		},
		{
			name: "input_with_slots",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Slots: []graph.Slot{{Name: "s", Capability: "c", Purpose: "p", Schema: "x", Ceiling: 1}}},
					validDecision("alpha", "count_v1"),
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeInputHasSlots, wantNode: "alpha", wantSlot: 0,
		},
		{
			name: "view_with_slot",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "v", Kind: graph.KindView, Output: "count_v1", Reducer: "norm", Policy: policyB,
						Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}},
						Slots:  []graph.Slot{{Name: "s", Capability: "c", Purpose: "p", Schema: "x", Ceiling: 1}},
					},
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeViewHasSlots, wantNode: "v", wantSlot: 0,
		},
		{
			name: "decision_as_producer",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					validDecision("alpha", "count_v1"),
					{
						ID: "z_next", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: policyA,
						Inputs: []graph.Port{{Name: "p", From: "dec", Schema: "result_v1"}},
					},
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeDecisionAsProducer, wantNode: "z_next", wantPort: "p", wantSlot: -1,
		},
		{
			name: "non_positive_ceiling",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "dec", Kind: graph.KindDecision, Output: "res_v1", Reducer: "r", Policy: policyA,
						Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}},
						Slots: []graph.Slot{
							{Name: "s0", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 1},
							{Name: "s1", Capability: "c", Purpose: "p", Schema: "s", Ceiling: 0},
						},
					},
				},
			},
			wantClass: graph.ClassNodeShape, wantCode: graph.CodeInvalidCeiling, wantNode: "dec", wantSlot: 1,
		},
		{
			name: "unresolved_edge",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes:  []graph.Node{validInput, validDecision("missing_node", "count_v1")},
			},
			wantClass: graph.ClassUnresolved, wantCode: graph.CodeUnresolvedEdge, wantNode: "dec", wantPort: "p", wantSlot: -1,
		},
		{
			name: "wrong_schema",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes:  []graph.Node{validInput, validDecision("alpha", "other_v1")},
			},
			wantClass: graph.ClassType, wantCode: graph.CodeSchemaMismatch, wantNode: "dec", wantPort: "p", wantSlot: -1,
		},
		{
			name: "self_loop",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "v_loop", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB,
						Inputs: []graph.Port{{Name: "self", From: "v_loop", Schema: "count_v1"}},
					},
				},
			},
			wantClass: graph.ClassCycle, wantCode: graph.CodeSelfEdge, wantNode: "v_loop", wantPort: "self", wantSlot: -1,
		},
		{
			name: "longer_cycle",
			spec: graph.Spec{
				Schema: graph.SchemaV1,
				Nodes: []graph.Node{
					validInput,
					{
						ID: "v_a", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB,
						Inputs: []graph.Port{{Name: "in", From: "alpha", Schema: "count_v1"}, {Name: "back", From: "v_c", Schema: "count_v1"}},
					},
					{
						ID: "v_b", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB,
						Inputs: []graph.Port{{Name: "in", From: "v_a", Schema: "count_v1"}},
					},
					{
						ID: "v_c", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB,
						Inputs: []graph.Port{{Name: "in", From: "v_b", Schema: "count_v1"}},
					},
				},
			},
			wantClass: graph.ClassCycle, wantCode: graph.CodeCycle, wantNode: "v_a", wantSlot: -1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := graph.Compile(tc.spec, limits)
			assertGraphError(t, err, tc.wantClass, tc.wantCode, tc.wantNode, tc.wantPort, tc.wantSlot)
		})
	}
}

func TestG05DiamondMultiPortOrderAndAffected(t *testing.T) {
	limits := graph.DefaultLimits()
	// Diamond from in_a -> (v_left, v_right) -> dec_join; separate branch in_clean -> dec_clean.
	// Also test producer connected via TWO ports on dec_join (multi-port edge).
	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "in_clean", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "in_a", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID: "v_right", Kind: graph.KindView, Output: "count_v1", Reducer: "norm", Policy: policyB,
				Inputs: []graph.Port{{Name: "src", From: "in_a", Schema: "count_v1"}},
			},
			{
				ID: "v_left", Kind: graph.KindView, Output: "count_v1", Reducer: "norm", Policy: policyB,
				Inputs: []graph.Port{{Name: "src", From: "in_a", Schema: "count_v1"}},
			},
			{
				ID: "dec_join", Kind: graph.KindDecision, Output: "result_v1", Reducer: "join", Policy: policyA,
				Inputs: []graph.Port{
					{Name: "left_a", From: "v_left", Schema: "count_v1"},
					{Name: "left_b", From: "v_left", Schema: "count_v1"}, // multi-port from same producer
					{Name: "right", From: "v_right", Schema: "count_v1"},
				},
			},
			{
				ID: "dec_clean", Kind: graph.KindDecision, Output: "result_v1", Reducer: "clean", Policy: policyA,
				Inputs: []graph.Port{{Name: "in", From: "in_clean", Schema: "count_v1"}},
			},
		},
	}

	plan, err := graph.Compile(spec, limits)
	if err != nil {
		t.Fatalf("Compile diamond: %v", err)
	}

	// Verify exact min-lex Kahn order:
	// Ready initially: {in_a, in_clean} -> pop in_a -> ready: {in_clean, v_left, v_right} -> pop in_clean
	// -> ready: {dec_clean, v_left, v_right} -> pop dec_clean -> pop v_left -> pop v_right -> pop dec_join.
	wantOrder := []string{"in_a", "in_clean", "dec_clean", "v_left", "v_right", "dec_join"}
	if got := plan.Order(); !slices.Equal(got, wantOrder) {
		t.Fatalf("Order = %v, want %v", got, wantOrder)
	}

	// Multi-port decrements both incoming edges (if Kahn only decremented once per unique producer, dec_join would leak or break).
	// Verify empty change returns empty non-nil slice.
	emptyAff, err := plan.Affected(nil)
	if err != nil {
		t.Fatalf("Affected(nil): %v", err)
	}
	if emptyAff == nil || len(emptyAff) != 0 {
		t.Fatalf("Affected(nil) = %#v, want non-nil empty slice", emptyAff)
	}

	// Repeated valid input IDs deduplicated, diamond target once, unrelated branch untouched.
	affA, err := plan.Affected([]string{"in_a", "in_a"})
	if err != nil {
		t.Fatalf("Affected([in_a, in_a]): %v", err)
	}
	wantAffA := []string{"v_left", "v_right", "dec_join"}
	if !slices.Equal(affA, wantAffA) {
		t.Fatalf("Affected(in_a) = %v, want %v", affA, wantAffA)
	}

	// Computed seed rejected with ClassNodeShape/CodeNonInputSeed.
	_, err = plan.Affected([]string{"v_left"})
	assertGraphError(t, err, graph.ClassNodeShape, graph.CodeNonInputSeed, "v_left", "", -1)

	// Unknown seed rejected with ClassUnresolved/CodeUnknownInput.
	_, err = plan.Affected([]string{"no_such_input"})
	assertGraphError(t, err, graph.ClassUnresolved, graph.CodeUnknownInput, "no_such_input", "", -1)

	// Check two-review graph fixture from ACCEPTANCE.md.
	fx := loadGoldenFixture(t)
	twoReviewPlan, err := graph.Decode([]byte(fx.TwoReviewCanonical), limits)
	if err != nil {
		t.Fatalf("Decode(TwoReviewCanonical): %v", err)
	}
	if got := string(twoReviewPlan.Canonical()); got != fx.TwoReviewCanonical {
		t.Fatalf("TwoReviewCanonical mismatch:\ngot:  %s\nwant: %s", got, fx.TwoReviewCanonical)
	}
	alphaOnly, err := twoReviewPlan.Affected([]string{"alpha"})
	if err != nil {
		t.Fatalf("Affected(alpha): %v", err)
	}
	if !slices.Equal(alphaOnly, []string{"alpha_view", "alpha_ready", "alpha_check"}) {
		t.Fatalf("Affected(alpha) = %v", alphaOnly)
	}
}

func TestG06LimitsOverflowDisconnectedCycleAndOrderIndependence(t *testing.T) {
	// 1. Exact vs +1 beyond every limit (MaxSpecBytes, MaxNodes, MaxEdges, MaxFanOut, MaxSlots).
	baseSpec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID: "dec", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r", Policy: policyA,
				Inputs: []graph.Port{
					{Name: "p1", From: "alpha", Schema: "count_v1"},
					{Name: "p2", From: "alpha", Schema: "count_v1"},
				},
				Slots: []graph.Slot{
					{Name: "s1", Capability: "c", Purpose: "p", Schema: "req_v1", Ceiling: 1},
					{Name: "s2", Capability: "c", Purpose: "p", Schema: "req_v1", Ceiling: 2},
				},
			},
		},
	}
	fullPlan, err := graph.Compile(baseSpec, graph.DefaultLimits())
	if err != nil {
		t.Fatalf("compile baseSpec: %v", err)
	}
	exactBytes := len(fullPlan.Canonical())
	exactLimits := graph.Limits{
		MaxSpecBytes: exactBytes,
		MaxNodes:     2,
		MaxEdges:     2,
		MaxFanOut:    2,
		MaxSlots:     2,
	}
	if _, err := graph.Compile(baseSpec, exactLimits); err != nil {
		t.Fatalf("exact limits failed: %v", err)
	}
	if _, err := graph.DecodeReader(bytes.NewReader(fullPlan.Canonical()), exactLimits); err != nil {
		t.Fatalf("DecodeReader at exact MaxSpecBytes failed: %v", err)
	}

	// One beyond each limit.
	lBytes := exactLimits
	lBytes.MaxSpecBytes--
	_, err = graph.Compile(baseSpec, lBytes)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeSpecTooLarge, "", "", -1)
	_, err = graph.DecodeReader(bytes.NewReader(fullPlan.Canonical()), lBytes)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeSpecTooLarge, "", "", -1)

	lNodes := exactLimits
	lNodes.MaxNodes = 1
	_, err = graph.Compile(baseSpec, lNodes)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManyNodes, "", "", -1)
	_, err = graph.Decode(fullPlan.Canonical(), lNodes)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManyNodes, "", "", -1)

	lEdges := exactLimits
	lEdges.MaxEdges = 1
	_, err = graph.Compile(baseSpec, lEdges)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManyEdges, "", "", -1)
	_, err = graph.Decode(fullPlan.Canonical(), lEdges)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManyEdges, "", "", -1)

	lFanOut := exactLimits
	lFanOut.MaxFanOut = 1
	_, err = graph.Compile(baseSpec, lFanOut)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeFanOutExceeded, "alpha", "", -1)

	lSlots := exactLimits
	lSlots.MaxSlots = 1
	_, err = graph.Compile(baseSpec, lSlots)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManySlots, "", "", -1)
	_, err = graph.Decode(fullPlan.Canonical(), lSlots)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeTooManySlots, "", "", -1)

	// DecodeReader oversize probe when MaxSpecBytes == math.MaxInt (must not overflow int).
	maxIntLimits := graph.DefaultLimits()
	maxIntLimits.MaxSpecBytes = math.MaxInt
	if _, err := graph.DecodeReader(bytes.NewReader(fullPlan.Canonical()), maxIntLimits); err != nil {
		t.Fatalf("DecodeReader with MaxSpecBytes=MaxInt failed: %v", err)
	}

	// Verify zero/negative limit fields rejected cleanly.
	badLimits := graph.DefaultLimits()
	badLimits.MaxNodes = 0
	_, err = graph.Compile(baseSpec, badLimits)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeInvalidLimits, "", "", -1)

	// Verify DecodeReader reads at most MaxSpecBytes+1 bytes (stops before consuming huge trailing stream).
	var tracking trackingReader
	tracking.data = append(slices.Clone(fullPlan.Canonical()), bytes.Repeat([]byte(" "), 1024)...)
	_, err = graph.DecodeReader(&tracking, exactLimits)
	assertGraphError(t, err, graph.ClassLimit, graph.CodeSpecTooLarge, "", "", -1)
	if tracking.bytesRead > exactLimits.MaxSpecBytes+1 {
		t.Fatalf("DecodeReader read %d bytes, want <= %d", tracking.bytesRead, exactLimits.MaxSpecBytes+1)
	}

	// 2. Disconnected cycle alongside valid component.
	disconnCycle := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "dec", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r", Policy: policyA, Inputs: []graph.Port{{Name: "p", From: "alpha", Schema: "count_v1"}}},
			{ID: "cyc_b", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "cyc_a", Schema: "count_v1"}}},
			{ID: "cyc_a", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "cyc_b", Schema: "count_v1"}}},
		},
	}
	_, err = graph.Compile(disconnCycle, graph.DefaultLimits())
	assertGraphError(t, err, graph.ClassCycle, graph.CodeCycle, "cyc_a", "", -1)

	// 3. Two invalid nodes in reverse order must yield identical order-independent diagnostics.
	twoInvalidFwd := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "a_node", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "missing_a", Schema: "count_v1"}}},
			{ID: "z_node", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "missing_z", Schema: "count_v1"}}},
		},
	}
	twoInvalidRev := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes:  []graph.Node{twoInvalidFwd.Nodes[2], twoInvalidFwd.Nodes[1], twoInvalidFwd.Nodes[0]},
	}
	_, errFwd := graph.Compile(twoInvalidFwd, graph.DefaultLimits())
	_, errRev := graph.Compile(twoInvalidRev, graph.DefaultLimits())
	geFwd := assertGraphError(t, errFwd, graph.ClassUnresolved, graph.CodeUnresolvedEdge, "a_node", "p", -1)
	geRev := assertGraphError(t, errRev, graph.ClassUnresolved, graph.CodeUnresolvedEdge, "a_node", "p", -1)
	if !reflect.DeepEqual(geFwd, geRev) {
		t.Fatalf("order-dependent error: fwd=%+v rev=%+v", geFwd, geRev)
	}

	// Verify class precedence: name > node_shape > unresolved > type > cycle even if nodes appear later in input slice.
	mixedPrecedence := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "a_cycle", Kind: graph.KindView, Output: "count_v1", Reducer: "r", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "a_cycle", Schema: "count_v1"}}},
			{ID: "b_type", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r", Policy: policyA, Inputs: []graph.Port{{Name: "p", From: "z_in", Schema: "wrong_v1"}}},
			{ID: "c_unres", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r", Policy: policyA, Inputs: []graph.Port{{Name: "p", From: "no_node", Schema: "count_v1"}}},
			{ID: "d_shape", Kind: graph.KindView, Output: "count_v1", Reducer: "", Policy: policyB, Inputs: []graph.Port{{Name: "p", From: "z_in", Schema: "count_v1"}}},
			{ID: "e_name", Kind: graph.KindDecision, Output: "result_v1", Reducer: "r", Policy: "short", Inputs: []graph.Port{{Name: "p", From: "z_in", Schema: "count_v1"}}},
			{ID: "z_in", Kind: graph.KindInput, Output: "count_v1"},
		},
	}
	_, err = graph.Compile(mixedPrecedence, graph.DefaultLimits())
	assertGraphError(t, err, graph.ClassName, graph.CodeInvalidPolicy, "e_name", "", -1)
}

type trackingReader struct {
	data      []byte
	pos       int
	bytesRead int
}

func (r *trackingReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	r.bytesRead += n
	return n, nil
}

// independentReachability performs a naive repeated fixed-point reachability
// scan over Spec without relying on Plan.Affected internals.
func independentReachability(spec graph.Spec, seeds []string) []string {
	reach := make(map[string]bool, len(seeds))
	isInput := make(map[string]bool, len(spec.Nodes))
	for _, n := range spec.Nodes {
		if n.Kind == graph.KindInput {
			isInput[n.ID] = true
		}
	}
	for _, s := range seeds {
		reach[s] = true
	}
	changed := true
	for changed {
		changed = false
		for _, n := range spec.Nodes {
			if reach[n.ID] {
				continue
			}
			for _, port := range n.Inputs {
				if reach[port.From] {
					reach[n.ID] = true
					changed = true
					break
				}
			}
		}
	}
	var out []string
	for id := range reach {
		if !isInput[id] {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

func TestG07RandomDAGPermutationsAndReferenceOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	limits := graph.DefaultLimits()

	for trial := 0; trial < 30; trial++ {
		numInputs := 2 + rng.Intn(4)
		numViews := 1 + rng.Intn(6)
		numDecs := 1 + rng.Intn(3)

		var nodes []graph.Node
		var producers []string
		for i := 0; i < numInputs; i++ {
			id := fmt.Sprintf("in_%02d", i)
			nodes = append(nodes, graph.Node{ID: id, Kind: graph.KindInput, Output: "count_v1"})
			producers = append(producers, id)
		}
		for i := 0; i < numViews; i++ {
			id := fmt.Sprintf("vw_%02d", i)
			k := 1 + rng.Intn(min(3, len(producers)))
			var ports []graph.Port
			for p := 0; p < k; p++ {
				from := producers[rng.Intn(len(producers))]
				ports = append(ports, graph.Port{Name: fmt.Sprintf("p_%02d", p), From: from, Schema: "count_v1"})
			}
			nodes = append(nodes, graph.Node{
				ID: id, Kind: graph.KindView, Output: "count_v1", Reducer: "norm", Policy: policyB, Inputs: ports,
			})
			producers = append(producers, id)
		}
		for i := 0; i < numDecs; i++ {
			id := fmt.Sprintf("dec_%02d", i)
			k := 1 + rng.Intn(min(3, len(producers)))
			var ports []graph.Port
			for p := 0; p < k; p++ {
				from := producers[rng.Intn(len(producers))]
				ports = append(ports, graph.Port{Name: fmt.Sprintf("p_%02d", p), From: from, Schema: "count_v1"})
			}
			nodes = append(nodes, graph.Node{
				ID: id, Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: policyA, Inputs: ports,
				Slots: []graph.Slot{{Name: fmt.Sprintf("slot_%02d_%02d", trial, i), Capability: "review", Purpose: "check", Schema: "req_v1", Ceiling: 1}},
			})
		}

		// Permute nodes and ports randomly.
		permNodes := slices.Clone(nodes)
		rng.Shuffle(len(permNodes), func(i, j int) { permNodes[i], permNodes[j] = permNodes[j], permNodes[i] })
		for i := range permNodes {
			permNodes[i].Inputs = slices.Clone(permNodes[i].Inputs)
			rng.Shuffle(len(permNodes[i].Inputs), func(a, b int) {
				permNodes[i].Inputs[a], permNodes[i].Inputs[b] = permNodes[i].Inputs[b], permNodes[i].Inputs[a]
			})
		}

		p1, err := graph.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: nodes}, limits)
		if err != nil {
			t.Fatalf("trial %d Compile: %v", trial, err)
		}
		p2, err := graph.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: permNodes}, limits)
		if err != nil {
			t.Fatalf("trial %d Compile(permuted): %v", trial, err)
		}
		if !bytes.Equal(p1.Canonical(), p2.Canonical()) || p1.Digest() != p2.Digest() || !slices.Equal(p1.Order(), p2.Order()) {
			t.Fatalf("trial %d permutation invariance failed", trial)
		}

		// Round-trip canonical bytes through Decode.
		pRound, err := graph.Decode(p1.Canonical(), limits)
		if err != nil {
			t.Fatalf("trial %d Decode(Canonical): %v", trial, err)
		}
		if !bytes.Equal(p1.Canonical(), pRound.Canonical()) || p1.Digest() != pRound.Digest() {
			t.Fatalf("trial %d canonical round-trip mismatch", trial)
		}

		// Compare Affected against independent fixed-point reachability scan and verify plan order.
		var seeds []string
		for i := 0; i < numInputs; i++ {
			if rng.Intn(2) == 0 {
				seeds = append(seeds, fmt.Sprintf("in_%02d", i))
			}
		}
		gotAff, err := p1.Affected(seeds)
		if err != nil {
			t.Fatalf("trial %d Affected(%v): %v", trial, seeds, err)
		}
		gotSorted := slices.Clone(gotAff)
		slices.Sort(gotSorted)
		wantSorted := independentReachability(p1.Spec(), seeds)
		if !slices.Equal(gotSorted, wantSorted) {
			t.Fatalf("trial %d Affected mismatch:\ngot:  %v\nwant: %v", trial, gotSorted, wantSorted)
		}

		// Verify Affected subsequence preserves Plan.Order() relative positions.
		posInOrder := make(map[string]int)
		for idx, id := range p1.Order() {
			posInOrder[id] = idx
		}
		for i := 1; i < len(gotAff); i++ {
			if posInOrder[gotAff[i-1]] >= posInOrder[gotAff[i]] {
				t.Fatalf("trial %d Affected not in plan Order: %v", trial, gotAff)
			}
		}
	}
}

func FuzzDecode(f *testing.F) {
	fx := loadGoldenFixture(&testing.T{})
	f.Add([]byte(fx.ContractGoldenCanonical))
	f.Add([]byte(fx.TwoReviewCanonical))
	f.Add([]byte(`{"schema":"mater.graph/v1","nodes":[]}`))
	f.Add([]byte(`{"Schema":"mater.graph/v1","nodes":null}`))
	f.Add([]byte{0xff, 0xfe, '{', '}'})

	limits := graph.DefaultLimits()
	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := graph.Decode(data, limits)
		if err != nil {
			var ge *graph.Error
			if !errors.As(err, &ge) {
				t.Fatalf("expected *graph.Error, got %T", err)
			}
			return
		}
		// Successful decode must round-trip cleanly.
		p2, err := graph.Decode(p.Canonical(), limits)
		if err != nil {
			t.Fatalf("round-trip Decode(Canonical) failed: %v", err)
		}
		if !bytes.Equal(p.Canonical(), p2.Canonical()) || p.Digest() != p2.Digest() {
			t.Fatalf("round-trip digest mismatch: %s vs %s", p.Digest(), p2.Digest())
		}
	})
}

func FuzzPermutationInvariance(f *testing.F) {
	f.Add(uint64(1))
	f.Add(uint64(42))
	f.Add(uint64(9999))

	limits := graph.DefaultLimits()
	f.Fuzz(func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewSource(int64(seed)))
		numInputs := 1 + rng.Intn(4)
		numViews := 1 + rng.Intn(5)
		var nodes []graph.Node
		var producers []string
		for i := 0; i < numInputs; i++ {
			id := fmt.Sprintf("in_%02d", i)
			nodes = append(nodes, graph.Node{ID: id, Kind: graph.KindInput, Output: "count_v1"})
			producers = append(producers, id)
		}
		for i := 0; i < numViews; i++ {
			id := fmt.Sprintf("vw_%02d", i)
			from := producers[rng.Intn(len(producers))]
			nodes = append(nodes, graph.Node{
				ID: id, Kind: graph.KindView, Output: "count_v1", Reducer: "norm", Policy: policyB,
				Inputs: []graph.Port{{Name: "p_0", From: from, Schema: "count_v1"}},
			})
			producers = append(producers, id)
		}
		nodes = append(nodes, graph.Node{
			ID: "dec_0", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: policyA,
			Inputs: []graph.Port{{Name: "p_0", From: producers[len(producers)-1], Schema: "count_v1"}},
		})

		perm := slices.Clone(nodes)
		rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })

		p1, err := graph.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: nodes}, limits)
		if err != nil {
			t.Fatalf("Compile base failed: %v", err)
		}
		p2, err := graph.Compile(graph.Spec{Schema: graph.SchemaV1, Nodes: perm}, limits)
		if err != nil {
			t.Fatalf("Compile perm failed: %v", err)
		}
		if !bytes.Equal(p1.Canonical(), p2.Canonical()) || p1.Digest() != p2.Digest() || !slices.Equal(p1.Order(), p2.Order()) {
			t.Fatalf("permutation invariance failed for seed %d", seed)
		}
	})
}
