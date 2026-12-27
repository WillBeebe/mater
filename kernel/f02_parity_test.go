package kernel_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/internal/f02fixtures"
	"github.com/WillBeebe/mater/internal/f02fixtures/matergraph"
	"github.com/WillBeebe/mater/internal/f02fixtures/materreducers"
	"github.com/WillBeebe/mater/kernel"
)

// f02SlotReq and f02RedOutcome are neutral test-only structures for comparing
// independently written Go fixture reducers directly against F01 materreducers.
type f02SlotReq struct {
	Name    string
	Payload string
	Cost    int64
}

type f02RedOutcome struct {
	Disposition  string
	Reason       string
	OutputSchema string
	Output       string
	Slots        []f02SlotReq
}

func fromFariOutcome(o materreducers.ReducerOutcome) f02RedOutcome {
	slots := make([]f02SlotReq, len(o.Slots))
	for i, s := range o.Slots {
		slots[i] = f02SlotReq{Name: s.Name, Payload: s.Payload, Cost: s.Cost}
	}
	return f02RedOutcome{
		Disposition:  o.Disposition,
		Reason:       o.Reason,
		OutputSchema: o.OutputSchema,
		Output:       o.Output,
		Slots:        slots,
	}
}

// Independently written Go fixture reducers (outside production kernel package).
func f02ValidateUTF8Range(s string, minLen, maxLen int) error {
	if !utf8.ValidString(s) {
		return errors.New("F5-BOUND: invalid UTF-8 string")
	}
	if len(s) < minLen || len(s) > maxLen {
		return fmt.Errorf("F5-BOUND: utf8 length %d out of bounds [%d,%d]", len(s), minLen, maxLen)
	}
	return nil
}

func f02NativeNormalize(value string) (f02RedOutcome, error) {
	if err := f02ValidateUTF8Range(value, 1, 64); err != nil {
		return f02RedOutcome{}, err
	}
	if value == "0" || value == "1" {
		return f02RedOutcome{
			Disposition:  "value",
			Reason:       "normalized",
			OutputSchema: "count_v1",
			Output:       value,
			Slots:        []f02SlotReq{},
		}, nil
	}
	return f02RedOutcome{
		Disposition:  "abstain",
		Reason:       "invalid_count",
		OutputSchema: "count_v1",
		Output:       "",
		Slots:        []f02SlotReq{},
	}, nil
}

func f02NativeCheckReview(slotName, value string, sourceValid, denied bool, cost, ceiling int64) (f02RedOutcome, error) {
	if err := f02ValidateUTF8Range(slotName, 1, 64); err != nil {
		return f02RedOutcome{}, err
	}
	if err := f02ValidateUTF8Range(value, 1, 64); err != nil {
		return f02RedOutcome{}, err
	}
	if denied {
		return f02RedOutcome{Disposition: "deny", Reason: "policy_denied", OutputSchema: "result_v1", Slots: []f02SlotReq{}}, nil
	}
	if !sourceValid {
		return f02RedOutcome{Disposition: "abstain", Reason: "missing_evidence", OutputSchema: "result_v1", Slots: []f02SlotReq{}}, nil
	}
	if value == "0" {
		return f02RedOutcome{Disposition: "value", Reason: "keep", OutputSchema: "result_v1", Output: "0", Slots: []f02SlotReq{}}, nil
	}
	if value == "1" {
		if cost <= 0 || cost > ceiling {
			return f02RedOutcome{Disposition: "abstain", Reason: "cost_exceeds_ceiling", OutputSchema: "result_v1", Slots: []f02SlotReq{}}, nil
		}
		return f02RedOutcome{
			Disposition:  "value",
			Reason:       "required",
			OutputSchema: "result_v1",
			Output:       "1",
			Slots:        []f02SlotReq{{Name: slotName, Payload: "1", Cost: cost}},
		}, nil
	}
	return f02RedOutcome{Disposition: "abstain", Reason: "invalid_count", OutputSchema: "result_v1", Slots: []f02SlotReq{}}, nil
}

func f02NativeCheckedCostAdd(base, delta int64) (int64, error) {
	if (delta > 0 && base > math.MaxInt64-delta) || (delta < 0 && base < math.MinInt64-delta) {
		return 0, errors.New("F5-BOUND: signed integer add overflow")
	}
	return base + delta, nil
}

type f02ReducerFuncs struct {
	normalize      func(string) (f02RedOutcome, error)
	checkReview    func(string, string, bool, bool, int64, int64) (f02RedOutcome, error)
	check          func(string, bool, bool, int64, int64) (f02RedOutcome, error)
	checkAlpha     func(string, bool, bool, int64, int64) (f02RedOutcome, error)
	checkBeta      func(string, bool, bool, int64, int64) (f02RedOutcome, error)
	checkedCostAdd func(int64, int64) (int64, error)
}

func f02NativeReducerFuncs() f02ReducerFuncs {
	return f02ReducerFuncs{
		normalize:   f02NativeNormalize,
		checkReview: f02NativeCheckReview,
		check: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return f02NativeCheckReview("reviewer", v, sv, d, c, ceil)
		},
		checkAlpha: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return f02NativeCheckReview("review_alpha", v, sv, d, c, ceil)
		},
		checkBeta: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return f02NativeCheckReview("review_beta", v, sv, d, c, ceil)
		},
		checkedCostAdd: f02NativeCheckedCostAdd,
	}
}

func f02FariReducerFuncs() f02ReducerFuncs {
	wrap := func(fn func() (materreducers.ReducerOutcome, error)) (f02RedOutcome, error) {
		out, err := fn()
		if err != nil {
			return f02RedOutcome{}, err
		}
		return fromFariOutcome(out), nil
	}
	return f02ReducerFuncs{
		normalize: func(v string) (f02RedOutcome, error) {
			return wrap(func() (materreducers.ReducerOutcome, error) { return materreducers.TryNormalize(v) })
		},
		checkReview: func(sn, v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return wrap(func() (materreducers.ReducerOutcome, error) {
				return materreducers.TryCheckReview(sn, v, sv, d, c, ceil)
			})
		},
		check: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return wrap(func() (materreducers.ReducerOutcome, error) { return materreducers.TryCheck(v, sv, d, c, ceil) })
		},
		checkAlpha: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return wrap(func() (materreducers.ReducerOutcome, error) { return materreducers.TryCheckAlpha(v, sv, d, c, ceil) })
		},
		checkBeta: func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			return wrap(func() (materreducers.ReducerOutcome, error) { return materreducers.TryCheckBeta(v, sv, d, c, ceil) })
		},
		checkedCostAdd: materreducers.TryCheckedCostAdd,
	}
}

func compareReducerParity(native, fari f02ReducerFuncs) error {
	for _, v := range []string{"0", "1", "2", "invalid", "", strings.Repeat("x", 65), "\xff"} {
		no, ne := native.normalize(v)
		fo, fe := fari.normalize(v)
		if (ne != nil) != (fe != nil) {
			return fmt.Errorf("normalize(%q) trap mismatch: native=%v fari=%v", v, ne, fe)
		}
		if ne != nil {
			if !strings.HasPrefix(fe.Error(), "F5-BOUND:") {
				return fmt.Errorf("normalize(%q) fari error lacked F5-BOUND prefix: %v", v, fe)
			}
			continue
		}
		if !reflect.DeepEqual(no, fo) {
			return fmt.Errorf("normalize(%q) outcome mismatch:\nnative: %+v\nfari:   %+v", v, no, fo)
		}
	}

	type checkCase struct {
		name        string
		value       string
		sourceValid bool
		denied      bool
		cost        int64
		ceiling     int64
	}
	cases := []checkCase{
		{"keep", "0", true, false, 1, 1},
		{"required", "1", true, false, 1, 1},
		{"denied_valid", "1", true, true, 1, 1},
		{"denied_ahead_of_missing", "1", false, true, 1, 1},
		{"missing_source", "1", false, false, 1, 1},
		{"cost_zero", "1", true, false, 0, 1},
		{"cost_negative", "1", true, false, -1, 1},
		{"cost_exceeds_ceiling", "1", true, false, 2, 1},
		{"invalid_count", "2", true, false, 1, 1},
		{"trap_empty", "", true, false, 1, 1},
		{"trap_overlong", strings.Repeat("z", 65), true, false, 1, 1},
		{"trap_invalid_utf8", "\xff", true, false, 1, 1},
	}

	checkFns := []struct {
		name   string
		native func(string, bool, bool, int64, int64) (f02RedOutcome, error)
		fari   func(string, bool, bool, int64, int64) (f02RedOutcome, error)
	}{
		{"check", native.check, fari.check},
		{"check_alpha", native.checkAlpha, fari.checkAlpha},
		{"check_beta", native.checkBeta, fari.checkBeta},
	}
	for _, fn := range checkFns {
		for _, tc := range cases {
			no, ne := fn.native(tc.value, tc.sourceValid, tc.denied, tc.cost, tc.ceiling)
			fo, fe := fn.fari(tc.value, tc.sourceValid, tc.denied, tc.cost, tc.ceiling)
			if (ne != nil) != (fe != nil) {
				return fmt.Errorf("%s/%s trap mismatch: native=%v fari=%v", fn.name, tc.name, ne, fe)
			}
			if ne != nil {
				if !strings.HasPrefix(fe.Error(), "F5-BOUND:") {
					return fmt.Errorf("%s/%s fari error lacked F5-BOUND prefix: %v", fn.name, tc.name, fe)
				}
				continue
			}
			if !reflect.DeepEqual(no, fo) {
				return fmt.Errorf("%s/%s outcome mismatch:\nnative: %+v\nfari:   %+v", fn.name, tc.name, no, fo)
			}
		}
	}

	// Slot-name bound trap on CheckReview.
	for _, badSlot := range []string{"", strings.Repeat("s", 65), "\xff"} {
		if _, err := native.checkReview(badSlot, "0", true, false, 1, 1); err == nil {
			return fmt.Errorf("native checkReview(%q) unexpectedly succeeded", badSlot)
		}
		if _, err := fari.checkReview(badSlot, "0", true, false, 1, 1); err == nil {
			return fmt.Errorf("fari checkReview(%q) unexpectedly succeeded", badSlot)
		} else {
			var te materreducers.F5TrapError
			if !errors.As(err, &te) || te.Code != "F5-BOUND" {
				return fmt.Errorf("fari checkReview(%q) expected F5TrapError(F5-BOUND), got %T (%v)", badSlot, err, err)
			}
		}
	}

	// CheckedCostAdd parity and typed overflow trap.
	nSum, nErr := native.checkedCostAdd(1, 2)
	fSum, fErr := fari.checkedCostAdd(1, 2)
	if nErr != nil || fErr != nil || nSum != 3 || fSum != 3 {
		return fmt.Errorf("checkedCostAdd(1,2) mismatch: native=(%d,%v) fari=(%d,%v)", nSum, nErr, fSum, fErr)
	}
	for _, pair := range [][2]int64{{math.MaxInt64, 1}, {math.MinInt64, -1}} {
		_, ne := native.checkedCostAdd(pair[0], pair[1])
		_, fe := fari.checkedCostAdd(pair[0], pair[1])
		if ne == nil || fe == nil {
			return fmt.Errorf("checkedCostAdd(%d,%d) expected trap: native=%v fari=%v", pair[0], pair[1], ne, fe)
		}
		var te materreducers.F5TrapError
		if !errors.As(fe, &te) || te.Code != "F5-BOUND" {
			return fmt.Errorf("checkedCostAdd(%d,%d) expected F5TrapError(F5-BOUND), got %T (%v)", pair[0], pair[1], fe, fe)
		}
	}
	return nil
}

func TestF02ReducerParityAndTypedTraps(t *testing.T) {
	if err := compareReducerParity(f02NativeReducerFuncs(), f02FariReducerFuncs()); err != nil {
		t.Fatalf("reducer parity failed: %v", err)
	}

	// Un-Try functions must panic with typed materreducers.F5TrapError{Code: "F5-BOUND"}.
	assertPanicsF5Bound := func(name string, fn func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("%s did not panic", name)
			}
			te, ok := r.(materreducers.F5TrapError)
			if !ok || te.Code != "F5-BOUND" {
				t.Fatalf("%s panicked with %T (%v), want F5TrapError{Code:F5-BOUND}", name, r, r)
			}
		}()
		fn()
	}
	assertPanicsF5Bound("Normalize empty", func() { _ = materreducers.Normalize("") })
	assertPanicsF5Bound("Normalize overlong", func() { _ = materreducers.Normalize(strings.Repeat("a", 65)) })
	assertPanicsF5Bound("Normalize invalid UTF-8", func() { _ = materreducers.Normalize("\xff") })
	assertPanicsF5Bound("CheckAlpha empty", func() { _ = materreducers.CheckAlpha("", true, false, 1, 1) })
	assertPanicsF5Bound("CheckedCostAdd overflow", func() { _ = materreducers.CheckedCostAdd(math.MaxInt64, 1) })
}

type f02BranchControls struct {
	SourceValid bool
	Denied      bool
	Cost        int64
	Ceiling     int64
}

func toKernelReducerOutput(out f02RedOutcome) kernel.ReducerOutput {
	ko := kernel.ReducerOutput{
		Outcome: kernel.Outcome(out.Disposition),
		Reason:  out.Reason,
	}
	if ko.Outcome == kernel.OutcomeValue {
		ko.Value = kernel.NewDataValue(out.OutputSchema, []byte(out.Output))
		if len(out.Slots) > 0 {
			ko.Slots = make([]kernel.SlotProposal, len(out.Slots))
			for i, s := range out.Slots {
				ko.Slots[i] = kernel.SlotProposal{
					Name:    s.Name,
					Payload: kernel.NewDataValue("request_v1", []byte(s.Payload)),
					Cost:    s.Cost,
				}
			}
		}
	}
	return ko
}

func f02BuildTwoReviewSpecNative(normPin, checkPin string, includeSlots, reversed bool) graph.Spec {
	var alphaSlots, betaSlots []graph.Slot
	if includeSlots {
		alphaSlots = []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
		betaSlots = []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
	} else {
		alphaSlots = []graph.Slot{}
		betaSlots = []graph.Slot{}
	}
	nodes := []graph.Node{
		{ID: "alpha", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
		{ID: "alpha_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "alpha_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "alpha_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "alpha_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: checkPin, Inputs: []graph.Port{{Name: "value", From: "alpha_ready", Schema: "count_v1"}}, Slots: alphaSlots},
		{ID: "beta", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
		{ID: "beta_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "beta_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: normPin, Inputs: []graph.Port{{Name: "value", From: "beta_view", Schema: "count_v1"}}, Slots: []graph.Slot{}},
		{ID: "beta_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: checkPin, Inputs: []graph.Port{{Name: "value", From: "beta_ready", Schema: "count_v1"}}, Slots: betaSlots},
	}
	if reversed {
		slices.Reverse(nodes)
	}
	return graph.Spec{Schema: graph.SchemaV1, Nodes: nodes}
}

func f02BuildTwoReviewBindings(fns f02ReducerFuncs, normPin, checkPin string, includeSlots bool, ctrlFn func(reducer string) f02BranchControls, onEval func(reducer string)) []kernel.Binding {
	var alphaSlots, betaSlots []graph.Slot
	if includeSlots {
		alphaSlots = []graph.Slot{{Name: "review_alpha", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
		betaSlots = []graph.Slot{{Name: "review_beta", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1}}
	}
	mkCheck := func(reducer string, fn func(string, bool, bool, int64, int64) (f02RedOutcome, error)) kernel.Reducer {
		return func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			if onEval != nil {
				onEval(reducer)
			}
			ctrl := f02BranchControls{SourceValid: true, Denied: false, Cost: 1, Ceiling: 1}
			if ctrlFn != nil {
				ctrl = ctrlFn(reducer)
			}
			out, err := fn(string(in[0].Value().Bytes()), ctrl.SourceValid, ctrl.Denied, ctrl.Cost, ctrl.Ceiling)
			if err != nil {
				return kernel.ReducerOutput{}, err
			}
			if !includeSlots {
				out.Slots = nil
			}
			return toKernelReducerOutput(out), nil
		}
	}
	return []kernel.Binding{
		{
			Reducer: "normalize",
			Policy:  normPin,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "count_v1",
			Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				if onEval != nil {
					onEval("normalize")
				}
				out, err := fns.normalize(string(in[0].Value().Bytes()))
				if err != nil {
					return kernel.ReducerOutput{}, err
				}
				return toKernelReducerOutput(out), nil
			},
		},
		{
			Reducer: "check_alpha",
			Policy:  checkPin,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   alphaSlots,
			Fn:      mkCheck("check_alpha", fns.checkAlpha),
		},
		{
			Reducer: "check_beta",
			Policy:  checkPin,
			Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   betaSlots,
			Fn:      mkCheck("check_beta", fns.checkBeta),
		},
	}
}

func f02TwoReviewProfileSpec(scope mater.Scope, version string, slotPairs []kernel.CapabilityPurpose) kernel.ProfileSpec {
	var rights, purposes []string
	if scope.Kind == mater.Obligation {
		rights = []string{"review"}
		purposes = []string{"check"}
	}
	return kernel.ProfileSpec{
		Manifest: mater.ProfileManifest{
			Scope:             scope,
			ProfileVersion:    version,
			InputSchema:       "count_v1",
			OutputSchema:      "result_v1",
			Limits:            testMaterLimits(),
			PermittedEvidence: []string{"count_v1"},
			PermittedOutputs:  []string{"result_v1"},
			AllowedRights:     rights,
		},
		GraphLimits: graph.DefaultLimits(),
		PassLimits: kernel.PassLimits{
			MaxEvaluations:    16,
			MaxPayloadBytes:   64,
			MaxTransientBytes: 1024,
			MaxTraceEntries:   16,
			MaxProposedSlots:  2,
			MaxSlotCost:       2,
		},
		CostUnit:         "unit",
		AllowedPurposes:  purposes,
		AllowedSlotPairs: slotPairs,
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
}

func compareProposalParity(a, b kernel.Proposal) error {
	if a.Version() != b.Version() {
		return fmt.Errorf("proposal version mismatch: %s vs %s", a.Version(), b.Version())
	}
	if a.IsReadOnlyRebuild() != b.IsReadOnlyRebuild() {
		return fmt.Errorf("readOnlyRebuild mismatch: %v vs %v", a.IsReadOnlyRebuild(), b.IsReadOnlyRebuild())
	}
	if !slices.Equal(a.Affected(), b.Affected()) {
		return fmt.Errorf("affected mismatch: %v vs %v", a.Affected(), b.Affected())
	}
	av, bv := a.Views(), b.Views()
	if len(av) != len(bv) {
		return fmt.Errorf("views count mismatch: %d vs %d", len(av), len(bv))
	}
	for i := range av {
		if av[i].NodeID != bv[i].NodeID || av[i].Schema != bv[i].Schema ||
			av[i].Outcome != bv[i].Outcome || av[i].Reason != bv[i].Reason ||
			av[i].Value.Schema() != bv[i].Value.Schema() ||
			!slices.Equal(av[i].Value.Bytes(), bv[i].Value.Bytes()) ||
			av[i].ContentDigest != bv[i].ContentDigest ||
			av[i].ProducerPolicy != bv[i].ProducerPolicy ||
			av[i].PlanDigest != bv[i].PlanDigest ||
			av[i].ProfileDigest != bv[i].ProfileDigest ||
			!slices.Equal(av[i].Support, bv[i].Support) {
			return fmt.Errorf("view[%d] mismatch:\nA: %+v\nB: %+v", i, av[i], bv[i])
		}
	}
	ad, bd := a.Decisions(), b.Decisions()
	if len(ad) != len(bd) {
		return fmt.Errorf("decisions count mismatch: %d vs %d", len(ad), len(bd))
	}
	for i := range ad {
		if ad[i].NodeID != bd[i].NodeID || ad[i].Schema != bd[i].Schema ||
			ad[i].Outcome != bd[i].Outcome || ad[i].Reason != bd[i].Reason ||
			ad[i].Value.Schema() != bd[i].Value.Schema() ||
			!slices.Equal(ad[i].Value.Bytes(), bd[i].Value.Bytes()) ||
			ad[i].ContentDigest != bd[i].ContentDigest ||
			ad[i].ProducerPolicy != bd[i].ProducerPolicy ||
			!slices.Equal(ad[i].SlotNames, bd[i].SlotNames) {
			return fmt.Errorf("decision[%d] mismatch:\nA: %+v\nB: %+v", i, ad[i], bd[i])
		}
	}
	as, bs := a.Slots(), b.Slots()
	if len(as) != len(bs) {
		return fmt.Errorf("slots count mismatch: %d vs %d", len(as), len(bs))
	}
	for i := range as {
		if as[i].NodeID != bs[i].NodeID || as[i].Name != bs[i].Name ||
			as[i].Capability != bs[i].Capability || as[i].Purpose != bs[i].Purpose ||
			as[i].Schema != bs[i].Schema || as[i].Cost != bs[i].Cost || as[i].Ceiling != bs[i].Ceiling ||
			as[i].Payload.Schema() != bs[i].Payload.Schema() ||
			!slices.Equal(as[i].Payload.Bytes(), bs[i].Payload.Bytes()) {
			return fmt.Errorf("slot[%d] mismatch:\nA: %+v\nB: %+v", i, as[i], bs[i])
		}
	}
	at, bt := a.Trace(), b.Trace()
	if len(at) != len(bt) {
		return fmt.Errorf("trace len mismatch: %d vs %d", len(at), len(bt))
	}
	for i := range at {
		if at[i].NodeID != bt[i].NodeID || at[i].Kind != bt[i].Kind ||
			at[i].Policy != bt[i].Policy || !slices.Equal(at[i].Inputs, bt[i].Inputs) ||
			at[i].Outcome != bt[i].Outcome || at[i].Reason != bt[i].Reason ||
			at[i].OutputDigest != bt[i].OutputDigest || at[i].Propagated != bt[i].Propagated ||
			!slices.Equal(at[i].Slots, bt[i].Slots) || at[i].SlotsSuppressed != bt[i].SlotsSuppressed {
			return fmt.Errorf("trace[%d] mismatch:\nA: %+v\nB: %+v", i, at[i], bt[i])
		}
	}
	return nil
}

func TestF02KernelPassParityDenialMissingSourceCostBoundAndPairs(t *testing.T) {
	scope := testScope(mater.Obligation)
	pairs := []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}}
	prof, err := kernel.NewProfile(f02TwoReviewProfileSpec(scope, "v1", pairs))
	if err != nil {
		t.Fatalf("NewProfile(AllowedSlotPairs): %v", err)
	}

	nativePlan, err := graph.Compile(f02BuildTwoReviewSpecNative(policyB, policyA, true, false), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	nativeRevPlan, err := graph.Compile(f02BuildTwoReviewSpecNative(policyB, policyA, true, true), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	fariPlan, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoReview()), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	var ctrlMu sync.Mutex
	curCtrl := map[string]f02BranchControls{}
	setCtrl := func(reducer string, c f02BranchControls) {
		ctrlMu.Lock()
		defer ctrlMu.Unlock()
		curCtrl[reducer] = c
	}
	getCtrl := func(reducer string) f02BranchControls {
		ctrlMu.Lock()
		defer ctrlMu.Unlock()
		if c, ok := curCtrl[reducer]; ok {
			return c
		}
		return f02BranchControls{SourceValid: true, Denied: false, Cost: 1, Ceiling: 1}
	}

	nativeProg, err := kernel.Bind(nativePlan, prof, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), policyB, policyA, true, getCtrl, nil))
	if err != nil {
		t.Fatalf("Bind native: %v", err)
	}
	nativeRevProg, err := kernel.Bind(nativeRevPlan, prof, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), policyB, policyA, true, getCtrl, nil))
	if err != nil {
		t.Fatalf("Bind native reversed: %v", err)
	}
	fariProg, err := kernel.Bind(fariPlan, prof, f02BuildTwoReviewBindings(f02FariReducerFuncs(), policyB, policyA, true, getCtrl, nil))
	if err != nil {
		t.Fatalf("Bind F01: %v", err)
	}

	// Verify AllowedSlotPairs rejects empty allowlist and mismatched capability/purpose pair identically.
	for _, badPairs := range [][]kernel.CapabilityPurpose{
		{},
		{{Capability: "review", Purpose: "other"}},
	} {
		ps := f02TwoReviewProfileSpec(scope, "v1", badPairs)
		if badPairs != nil && len(badPairs) > 0 {
			ps.AllowedPurposes = []string{"check", "other"}
		}
		badProf, perr := kernel.NewProfile(ps)
		if perr != nil {
			t.Fatal(perr)
		}
		_, nErr := kernel.Bind(nativePlan, badProf, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), policyB, policyA, true, nil, nil))
		_, fErr := kernel.Bind(fariPlan, badProf, f02BuildTwoReviewBindings(f02FariReducerFuncs(), policyB, policyA, true, nil, nil))
		nke := assertKernelError(t, nErr, kernel.ErrBinding, kernel.CodeDisallowedPurpose)
		fke := assertKernelError(t, fErr, kernel.ErrBinding, kernel.CodeDisallowedPurpose)
		if nke.Node != fke.Node || nke.Slot != fke.Slot {
			t.Fatalf("AllowedSlotPairs error mismatch: native=%+v fari=%+v", nke, fke)
		}
	}

	// Cost bound at Bind time: MaxSlotCost=1 refuses two-review graph with total ceiling 2.
	tightSpec := f02TwoReviewProfileSpec(scope, "v1", pairs)
	tightSpec.PassLimits.MaxSlotCost = 1
	tightProf, err := kernel.NewProfile(tightSpec)
	if err != nil {
		t.Fatal(err)
	}
	_, nBindCostErr := kernel.Bind(nativePlan, tightProf, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), policyB, policyA, true, nil, nil))
	_, fBindCostErr := kernel.Bind(fariPlan, tightProf, f02BuildTwoReviewBindings(f02FariReducerFuncs(), policyB, policyA, true, nil, nil))
	assertKernelError(t, nBindCostErr, kernel.ErrInvalidProfile, kernel.CodeCeilingExceeded)
	assertKernelError(t, fBindCostErr, kernel.ErrInvalidProfile, kernel.CodeCeilingExceeded)

	runParityPass := func(name string, in kernel.Input) kernel.Proposal {
		t.Helper()
		np, err := nativeProg.Prepare(in)
		if err != nil {
			t.Fatalf("%s native Prepare: %v", name, err)
		}
		nrp, err := nativeRevProg.Prepare(in)
		if err != nil {
			t.Fatalf("%s nativeRev Prepare: %v", name, err)
		}
		fp, err := fariProg.Prepare(in)
		if err != nil {
			t.Fatalf("%s fari Prepare: %v", name, err)
		}
		nProp, err := nativeProg.Decide(np)
		if err != nil {
			t.Fatalf("%s native Decide: %v", name, err)
		}
		nrProp, err := nativeRevProg.Decide(nrp)
		if err != nil {
			t.Fatalf("%s nativeRev Decide: %v", name, err)
		}
		fProp, err := fariProg.Decide(fp)
		if err != nil {
			t.Fatalf("%s fari Decide: %v", name, err)
		}
		if err := compareProposalParity(nProp, fProp); err != nil {
			t.Fatalf("%s native vs fari proposal mismatch: %v", name, err)
		}
		if err := compareProposalParity(nProp, nrProp); err != nil {
			t.Fatalf("%s native vs reversed declaration proposal mismatch: %v", name, err)
		}
		return fProp
	}

	// 1. Both zero -> keep, 0 slots.
	pKeep := runParityPass("both_zero", kernel.Input{
		Trigger: "t-keep", TriggerBindingDigest: "b-keep", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("0")), validSource("beta", 1, "lin-beta", []byte("0"))},
		Changed: []string{"alpha", "beta"},
	})
	if len(pKeep.Slots()) != 0 || pKeep.Decisions()[0].Reason != "keep" || pKeep.Decisions()[1].Reason != "keep" {
		t.Fatalf("unexpected both_zero proposal: %+v", pKeep)
	}

	// 2. Both one -> 2 slots in plan order (review_alpha, review_beta).
	pBoth := runParityPass("both_one", kernel.Input{
		Trigger: "t-both", TriggerBindingDigest: "b-both", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("1")), validSource("beta", 1, "lin-beta", []byte("1"))},
		Changed: []string{"alpha", "beta"},
	})
	if len(pBoth.Slots()) != 2 || pBoth.Slots()[0].Name != "review_alpha" || pBoth.Slots()[1].Name != "review_beta" {
		t.Fatalf("unexpected both_one slots: %+v", pBoth.Slots())
	}

	// 3. Denial on check_alpha while beta is required.
	setCtrl("check_alpha", f02BranchControls{SourceValid: true, Denied: true, Cost: 1, Ceiling: 1})
	pDeny := runParityPass("alpha_denied", kernel.Input{
		Trigger: "t-deny", TriggerBindingDigest: "b-deny", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("1")), validSource("beta", 1, "lin-beta", []byte("1"))},
		Changed: []string{"alpha", "beta"},
	})
	if pDeny.Decisions()[0].Outcome != kernel.OutcomeDeny || pDeny.Decisions()[0].Reason != "policy_denied" {
		t.Fatalf("expected alpha_check deny/policy_denied, got %+v", pDeny.Decisions()[0])
	}
	if len(pDeny.Slots()) != 1 || pDeny.Slots()[0].Name != "review_beta" {
		t.Fatalf("expected only review_beta slot, got %+v", pDeny.Slots())
	}
	setCtrl("check_alpha", f02BranchControls{SourceValid: true, Denied: false, Cost: 1, Ceiling: 1})

	// 4. Cost bound exceeded at reducer level -> abstain/cost_exceeds_ceiling, 0 slots on alpha.
	setCtrl("check_alpha", f02BranchControls{SourceValid: true, Denied: false, Cost: 2, Ceiling: 1})
	pCost := runParityPass("alpha_cost_exceeded", kernel.Input{
		Trigger: "t-cost", TriggerBindingDigest: "b-cost", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("1")), validSource("beta", 1, "lin-beta", []byte("0"))},
		Changed: []string{"alpha", "beta"},
	})
	if pCost.Decisions()[0].Outcome != kernel.OutcomeAbstain || pCost.Decisions()[0].Reason != "cost_exceeds_ceiling" || len(pCost.Slots()) != 0 {
		t.Fatalf("expected alpha cost_exceeds_ceiling abstention, got dec=%+v slots=%+v", pCost.Decisions()[0], pCost.Slots())
	}
	setCtrl("check_alpha", f02BranchControls{SourceValid: true, Denied: false, Cost: 1, Ceiling: 1})

	// 5. Missing/unavailable source across all unavailable statuses -> alpha abstains missing_evidence, beta produces slot.
	for _, st := range []kernel.SourceStatus{kernel.SourceMissing, kernel.SourceExpired, kernel.SourceRevoked, kernel.SourceContested} {
		pMiss := runParityPass("alpha_"+string(st), kernel.Input{
			Trigger: "t-" + string(st), TriggerBindingDigest: "b-" + string(st), RequestSource: "beta",
			Sources: []kernel.SourceEntry{
				{ID: "alpha", Revision: 1, LineageDigest: "lin-alpha", Schema: "count_v1", Status: st},
				validSource("beta", 1, "lin-beta", []byte("1")),
			},
			Changed: []string{"alpha", "beta"},
		})
		if pMiss.Decisions()[0].Outcome != kernel.OutcomeAbstain || pMiss.Decisions()[0].Reason != kernel.ReasonMissingEvidence {
			t.Fatalf("%s expected alpha_check abstain/missing_evidence, got %+v", st, pMiss.Decisions()[0])
		}
		if len(pMiss.Slots()) != 1 || pMiss.Slots()[0].Name != "review_beta" {
			t.Fatalf("%s expected only review_beta slot, got %+v", st, pMiss.Slots())
		}
	}

	// 6. Multi-slot order preservation parity using matergraph.TwoSlotsMultiPort().
	multiNative := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "in_a", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{ID: "in_z", Kind: graph.KindInput, Output: "count_v1", Inputs: []graph.Port{}, Slots: []graph.Slot{}},
			{
				ID: "review", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check", Policy: policyA,
				Inputs: []graph.Port{{Name: "z_in", From: "in_z", Schema: "count_v1"}, {Name: "a_in", From: "in_a", Schema: "count_v1"}},
				Slots: []graph.Slot{
					{Name: "second_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 2},
					{Name: "first_slot", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1},
				},
			},
		},
	}
	multiSpec := f02TwoReviewProfileSpec(scope, "v1", pairs)
	multiSpec.PassLimits.MaxSlotCost = 4
	multiProf, err := kernel.NewProfile(multiSpec)
	if err != nil {
		t.Fatal(err)
	}
	mNativePlan, err := graph.Compile(multiNative, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	mFariPlan, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoSlotsMultiPort()), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	mkMultiBindings := func(fns f02ReducerFuncs) []kernel.Binding {
		return []kernel.Binding{{
			Reducer: "check",
			Policy:  policyA,
			Inputs:  []kernel.PortSpec{{Name: "a_in", Schema: "count_v1"}, {Name: "z_in", Schema: "count_v1"}},
			Output:  "result_v1",
			Slots:   multiNative.Nodes[2].Slots,
			Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
				o1, err := fns.checkReview("second_slot", string(in[0].Value().Bytes()), true, false, 2, 2)
				if err != nil {
					return kernel.ReducerOutput{}, err
				}
				o2, err := fns.checkReview("first_slot", string(in[1].Value().Bytes()), true, false, 1, 1)
				if err != nil {
					return kernel.ReducerOutput{}, err
				}
				return kernel.ReducerOutput{
					Outcome: kernel.OutcomeValue,
					Reason:  "required",
					Value:   kernel.NewDataValue("result_v1", []byte("1")),
					Slots: []kernel.SlotProposal{
						{Name: o1.Slots[0].Name, Payload: kernel.NewDataValue("request_v1", []byte(o1.Slots[0].Payload)), Cost: o1.Slots[0].Cost},
						{Name: o2.Slots[0].Name, Payload: kernel.NewDataValue("request_v1", []byte(o2.Slots[0].Payload)), Cost: o2.Slots[0].Cost},
					},
				}, nil
			},
		}}
	}
	mnProg, err := kernel.Bind(mNativePlan, multiProf, mkMultiBindings(f02NativeReducerFuncs()))
	if err != nil {
		t.Fatal(err)
	}
	mfProg, err := kernel.Bind(mFariPlan, multiProf, mkMultiBindings(f02FariReducerFuncs()))
	if err != nil {
		t.Fatal(err)
	}
	mIn := kernel.Input{
		Trigger: "t-multi", TriggerBindingDigest: "b-multi", RequestSource: "in_a",
		Sources: []kernel.SourceEntry{validSource("in_a", 1, "lin-a", []byte("1")), validSource("in_z", 1, "lin-z", []byte("1"))},
		Changed: []string{"in_a", "in_z"},
	}
	mnp, err := mnProg.Prepare(mIn)
	if err != nil {
		t.Fatal(err)
	}
	mfp, err := mfProg.Prepare(mIn)
	if err != nil {
		t.Fatal(err)
	}
	mnProp, err := mnProg.Decide(mnp)
	if err != nil {
		t.Fatal(err)
	}
	mfProp, err := mfProg.Decide(mfp)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareProposalParity(mnProp, mfProp); err != nil {
		t.Fatalf("multi-slot proposal mismatch: %v", err)
	}
	if len(mfProp.Slots()) != 2 || mfProp.Slots()[0].Name != "second_slot" || mfProp.Slots()[1].Name != "first_slot" {
		t.Fatalf("slot order not preserved: %+v", mfProp.Slots())
	}

	// 7. Diamond upstream denial ahead of missing evidence (both Native and F01 reducers).
	dPlan := diamondPlan(t, true)
	var joinSlots []graph.Slot
	for _, n := range dPlan.Spec().Nodes {
		if n.ID == "join_dec" {
			joinSlots = n.Slots
			break
		}
	}
	mkDiamondBindings := func(fns f02ReducerFuncs) []kernel.Binding {
		return []kernel.Binding{
			{
				Reducer: "normalize",
				Policy:  policyB,
				Inputs:  []kernel.PortSpec{{Name: "value", Schema: "count_v1"}},
				Output:  "count_v1",
				Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					v := string(in[0].Value().Bytes())
					if v == "0" {
						// Use checkReview's denied path to inject deterministic upstream deny.
						out, err := fns.checkReview("unused", "0", true, true, 1, 1)
						if err != nil {
							return kernel.ReducerOutput{}, err
						}
						return toKernelReducerOutput(out), nil
					}
					out, err := fns.normalize(v)
					if err != nil {
						return kernel.ReducerOutput{}, err
					}
					return toKernelReducerOutput(out), nil
				},
			},
			{
				Reducer: "join_check",
				Policy:  policyA,
				Inputs:  []kernel.PortSpec{{Name: "left", Schema: "count_v1"}, {Name: "right", Schema: "count_v1"}},
				Output:  "result_v1",
				Slots:   joinSlots,
				Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					out, err := fns.checkReview("review_join", "1", true, false, 1, 1)
					if err != nil {
						return kernel.ReducerOutput{}, err
					}
					return toKernelReducerOutput(out), nil
				},
			},
		}
	}
	dnProg, err := kernel.Bind(dPlan, prof, mkDiamondBindings(f02NativeReducerFuncs()))
	if err != nil {
		t.Fatal(err)
	}
	dfProg, err := kernel.Bind(dPlan, prof, mkDiamondBindings(f02FariReducerFuncs()))
	if err != nil {
		t.Fatal(err)
	}
	dIn := kernel.Input{
		Trigger: "t-diamond-deny", TriggerBindingDigest: "b-diamond-deny", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			{ID: "beta", Revision: 1, LineageDigest: "lin-b", Schema: "count_v1", Status: kernel.SourceMissing},
		},
		Changed: []string{"alpha", "beta"},
	}
	dnp, err := dnProg.Prepare(dIn)
	if err != nil {
		t.Fatal(err)
	}
	dfp, err := dfProg.Prepare(dIn)
	if err != nil {
		t.Fatal(err)
	}
	dnProp, err := dnProg.Decide(dnp)
	if err != nil {
		t.Fatal(err)
	}
	dfProp, err := dfProg.Decide(dfp)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareProposalParity(dnProp, dfProp); err != nil {
		t.Fatalf("diamond upstream deny parity mismatch: %v", err)
	}
	if dec := dfProp.Decisions()[0]; dec.Outcome != kernel.OutcomeDeny || dec.Reason != kernel.ReasonUpstreamDenied {
		t.Fatalf("expected propagated upstream_denied, got %+v", dec)
	}

	// 8. Pinned TwoReviewWithPins + ApprovedPolicies + clean-boundary CachedValues reuse parity.
	pinnedSpec := f02TwoReviewProfileSpec(scope, "v1", pairs)
	pinnedSpec.ApprovedPolicies = []kernel.PolicyApproval{
		{Reducer: "normalize", Policy: f02fixtures.ReducersPlanDigest, ImplementationDigest: f02fixtures.ReducersSourceSHA256},
		{Reducer: "check_alpha", Policy: f02fixtures.ReducersGoSHA256, ImplementationDigest: f02fixtures.ReducersGoSHA256},
		{Reducer: "check_beta", Policy: f02fixtures.ReducersGoSHA256, ImplementationDigest: f02fixtures.ReducersGoSHA256},
	}
	pinnedProf, err := kernel.NewProfile(pinnedSpec)
	if err != nil {
		t.Fatalf("NewProfile(ApprovedPolicies): %v", err)
	}
	pinNatPlan, err := graph.Compile(f02BuildTwoReviewSpecNative(f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256, true, false), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	pinFariPlan, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoReviewWithPins(f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256)), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	pinNatProg, err := kernel.Bind(pinNatPlan, pinnedProf, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256, true, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	pinFariProg, err := kernel.Bind(pinFariPlan, pinnedProf, f02BuildTwoReviewBindings(f02FariReducerFuncs(), f02fixtures.ReducersPlanDigest, f02fixtures.ReducersGoSHA256, true, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	// Run diamond incremental reuse with CachedValues on beta_view while alpha changes.
	dCachedIn := kernel.Input{
		Trigger: "t-diamond-cache", TriggerBindingDigest: "b-diamond-cache", RequestSource: "alpha",
		PriorSources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", []byte("0")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Sources: []kernel.SourceEntry{
			validSource("alpha", 2, "lin-a", []byte("1")),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha"},
		CachedValues: []kernel.CachedValue{{
			NodeID:         "beta_view",
			Schema:         "count_v1",
			Outcome:        kernel.OutcomeValue,
			Reason:         "normalized",
			Value:          kernel.NewDataValue("count_v1", []byte("1")),
			ContentDigest:  kernel.ContentDigest([]byte("1")),
			ProducerPolicy: policyB,
			PlanDigest:     dPlan.Digest(),
			ProfileDigest:  prof.Digest(),
			Support: []kernel.SourceSupport{{
				ID:            "beta",
				Revision:      1,
				LineageDigest: "lin-b",
				Status:        kernel.SourceValid,
				ContentDigest: kernel.ContentDigest([]byte("1")),
			}},
		}},
	}
	dcn, err := dnProg.Prepare(dCachedIn)
	if err != nil {
		t.Fatal(err)
	}
	dcf, err := dfProg.Prepare(dCachedIn)
	if err != nil {
		t.Fatal(err)
	}
	dcnProp, err := dnProg.Decide(dcn)
	if err != nil {
		t.Fatal(err)
	}
	dcfProp, err := dfProg.Decide(dcf)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareProposalParity(dcnProp, dcfProp); err != nil {
		t.Fatalf("diamond cached reuse parity mismatch: %v", err)
	}
	pinIn := kernel.Input{
		Trigger: "t-pin", TriggerBindingDigest: "b-pin", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("1")), validSource("beta", 1, "lin-beta", []byte("0"))},
		Changed: []string{"alpha", "beta"},
	}
	pnp, err := pinNatProg.Prepare(pinIn)
	if err != nil {
		t.Fatal(err)
	}
	pfp, err := pinFariProg.Prepare(pinIn)
	if err != nil {
		t.Fatal(err)
	}
	pnProp, err := pinNatProg.Decide(pnp)
	if err != nil {
		t.Fatal(err)
	}
	pfProp, err := pinFariProg.Decide(pfp)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareProposalParity(pnProp, pfProp); err != nil {
		t.Fatalf("TwoReviewWithPins + ApprovedPolicies parity mismatch: %v", err)
	}
}

func TestF02KernelTrapContainmentAndCancellationParity(t *testing.T) {
	scope := testScope(mater.Obligation)
	ps := f02TwoReviewProfileSpec(scope, "v1", []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}})
	// Allow empty bytes through codec so reducer itself hits the F5-BOUND trap.
	ps.Codecs[0].Validate = nil
	prof, err := kernel.NewProfile(ps)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoReview()), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	// 1. Kernel trap containment (panic & error) matches across native and F01 reducers.
	for _, panicMode := range []bool{false, true} {
		mkTrapProg := func(useFari bool) *kernel.Program {
			var normFn kernel.Reducer
			if useFari {
				normFn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					v := string(in[0].Value().Bytes())
					if panicMode {
						return toKernelReducerOutput(fromFariOutcome(materreducers.Normalize(v))), nil
					}
					o, err := materreducers.TryNormalize(v)
					if err != nil {
						return kernel.ReducerOutput{}, err
					}
					return toKernelReducerOutput(fromFariOutcome(o)), nil
				}
			} else {
				normFn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
					v := string(in[0].Value().Bytes())
					o, err := f02NativeNormalize(v)
					if err != nil {
						if panicMode {
							panic(err)
						}
						return kernel.ReducerOutput{}, err
					}
					return toKernelReducerOutput(o), nil
				}
			}
			bs := f02BuildTwoReviewBindings(f02FariReducerFuncs(), policyB, policyA, true, nil, nil)
			bs[0].Fn = normFn
			prog, err := kernel.Bind(plan, prof, bs)
			if err != nil {
				t.Fatal(err)
			}
			return prog
		}
		np := mkTrapProg(false)
		fp := mkTrapProg(true)
		in := kernel.Input{
			Trigger: "t-trap", TriggerBindingDigest: "b-trap", RequestSource: "alpha",
			Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-a", []byte("")), validSource("beta", 1, "lin-b", []byte("0"))},
			Changed: []string{"alpha", "beta"},
		}
		nPrep, err := np.Prepare(in)
		if err != nil {
			t.Fatal(err)
		}
		fPrep, err := fp.Prepare(in)
		if err != nil {
			t.Fatal(err)
		}
		nProp, nErr := np.Decide(nPrep)
		fProp, fErr := fp.Decide(fPrep)
		wantCode := kernel.CodeReducerError
		if panicMode {
			wantCode = kernel.CodeReducerPanic
		}
		assertKernelError(t, nErr, kernel.ErrReducer, wantCode)
		assertKernelError(t, fErr, kernel.ErrReducer, wantCode)
		if !nProp.IsEmpty() || !fProp.IsEmpty() {
			t.Fatalf("trap leaked partial proposal: native=%+v fari=%+v", nProp, fProp)
		}
	}

	// 2. Runner cancellation parity (pre-cancel and mid-pass before Commit).
	for _, useFari := range []bool{false, true} {
		label := "native"
		fns := f02NativeReducerFuncs()
		if useFari {
			label = "fari"
			fns = f02FariReducerFuncs()
		}
		t.Run("cancel_"+label, func(t *testing.T) {
			pSpec := f02BuildTwoReviewSpecNative(policyB, policyA, true, false)
			if useFari {
				pSpec = f02fixtures.ToGraphSpec(matergraph.TwoReview())
			}
			pl, err := graph.Compile(pSpec, graph.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			var evals atomic.Int64
			prog, err := kernel.Bind(pl, prof, f02BuildTwoReviewBindings(fns, policyB, policyA, true, nil, func(string) {
				evals.Add(1)
			}))
			if err != nil {
				t.Fatal(err)
			}

			// Pre-cancelled context: zero evaluations, zero commits.
			host1 := &f02CancelHost{prog: prog, scope: scope, blockCh: make(chan struct{}), enteredCh: make(chan struct{})}
			ada1, err := mater.NewWithReducer(scope, host1, prog, testMaterLimits(), mater.Options{})
			if err != nil {
				t.Fatal(err)
			}
			preCtx, preCancel := context.WithCancel(t.Context())
			preCancel()
			if rerr := ada1.Run(preCtx); !errors.Is(rerr, context.Canceled) {
				t.Fatalf("%s pre-cancelled Run err=%v, want context.Canceled", label, rerr)
			}
			if evals.Load() != 0 || host1.commits.Load() != 0 {
				t.Fatalf("%s pre-cancelled mutated: evals=%d commits=%d", label, evals.Load(), host1.commits.Load())
			}

			// Mid-pass cancellation before Commit proceeds: zero committed proposals.
			evals.Store(0)
			host2 := &f02CancelHost{prog: prog, scope: scope, blockCh: make(chan struct{}), enteredCh: make(chan struct{})}
			ada2, err := mater.NewWithReducer(scope, host2, prog, testMaterLimits(), mater.Options{})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			runErrCh := make(chan error, 1)
			go func() {
				runErrCh <- ada2.Run(ctx)
			}()
			ada2.Signal()
			select {
			case <-host2.enteredCh:
			case <-time.After(3 * time.Second):
				t.Fatalf("%s timed out waiting for Commit barrier", label)
			}
			cancel()
			close(host2.blockCh)
			rerr := <-runErrCh
			if !errors.Is(rerr, context.Canceled) {
				t.Fatalf("%s mid-pass cancel Run err=%v, want context.Canceled", label, rerr)
			}
			if host2.commits.Load() != 0 {
				t.Fatalf("%s committed after cancellation: commits=%d", label, host2.commits.Load())
			}
		})
	}
}

type f02CancelHost struct {
	prog      *kernel.Program
	scope     mater.Scope
	enteredCh chan struct{}
	blockCh   chan struct{}
	once      sync.Once
	commits   atomic.Int64
}

func (h *f02CancelHost) Recover(context.Context, mater.Scope) (uint64, error) { return 1, nil }

func (h *f02CancelHost) Next(_ context.Context, owner mater.Owner, _ mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
	prep, err := h.prog.Prepare(kernel.Input{
		Trigger:              "cancel-trigger",
		TriggerBindingDigest: "cancel-bind",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-alpha", []byte("1")),
			validSource("beta", 1, "lin-beta", []byte("0")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		return mater.Snapshot[kernel.Prepared]{}, false, err
	}
	return mater.Snapshot[kernel.Prepared]{
		Guard: mater.Guard{Owner: owner, Revision: 1, Trigger: "cancel-trigger", Version: prep.Version(), Step: 1},
		Items: 2,
		Bytes: prep.ByteSize(),
		Input: prep,
	}, true, nil
}

func (h *f02CancelHost) Commit(ctx context.Context, _ mater.Guard, _ kernel.Proposal) (mater.Result, error) {
	h.once.Do(func() { close(h.enteredCh) })
	select {
	case <-h.blockCh:
	case <-ctx.Done():
		return mater.Result{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	h.commits.Add(1)
	return mater.Result{Status: mater.Applied}, nil
}

func (h *f02CancelHost) Release(context.Context, mater.Owner) error { return nil }

func TestF02NegativeControlBrokenGeneratedDouble(t *testing.T) {
	// Disposable generated test double mutating ONLY the "required" reason code.
	broken := f02FariReducerFuncs()
	origAlpha := broken.checkAlpha
	broken.checkAlpha = func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
		out, err := origAlpha(v, sv, d, c, ceil)
		if err == nil && out.Reason == "required" {
			out.Reason = "required_mut"
		}
		return out, err
	}
	if err := compareReducerParity(f02NativeReducerFuncs(), broken); err == nil {
		t.Fatal("negative control failed: compareReducerParity did not catch mutated reason code")
	} else if !strings.Contains(err.Error(), "required_mut") {
		t.Fatalf("expected mismatch citing required_mut, got: %v", err)
	}

	// Also prove Proposal comparator catches the single reason-code mutation at kernel boundary.
	scope := testScope(mater.Obligation)
	prof, err := kernel.NewProfile(f02TwoReviewProfileSpec(scope, "v1", []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}}))
	if err != nil {
		t.Fatal(err)
	}
	plan, err := graph.Compile(f02fixtures.ToGraphSpec(matergraph.TwoReview()), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	goodProg, err := kernel.Bind(plan, prof, f02BuildTwoReviewBindings(f02NativeReducerFuncs(), policyB, policyA, true, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	badProg, err := kernel.Bind(plan, prof, f02BuildTwoReviewBindings(broken, policyB, policyA, true, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	in := kernel.Input{
		Trigger: "t-neg", TriggerBindingDigest: "b-neg", RequestSource: "alpha",
		Sources: []kernel.SourceEntry{validSource("alpha", 1, "lin-alpha", []byte("1")), validSource("beta", 1, "lin-beta", []byte("0"))},
		Changed: []string{"alpha", "beta"},
	}
	gp, err := goodProg.Prepare(in)
	if err != nil {
		t.Fatal(err)
	}
	bp, err := badProg.Prepare(in)
	if err != nil {
		t.Fatal(err)
	}
	gProp, err := goodProg.Decide(gp)
	if err != nil {
		t.Fatal(err)
	}
	bProp, err := badProg.Decide(bp)
	if err != nil {
		t.Fatal(err)
	}
	if err := compareProposalParity(gProp, bProp); err == nil {
		t.Fatal("negative control failed: compareProposalParity did not catch mutated reason code")
	} else if !strings.Contains(err.Error(), "required_mut") {
		t.Fatalf("expected proposal mismatch citing required_mut, got: %v", err)
	}

	// Disposable generated source file double: mutate one reason code in a copy of
	// mater_reducers.go in t.TempDir() and verify offline go test catches the drift.
	rawGen, err := os.ReadFile(filepath.Join("..", "internal", "f02fixtures", "materreducers", "mater_reducers.go"))
	if err != nil {
		t.Fatalf("read generated mater_reducers.go: %v", err)
	}
	mutGen := bytes.Replace(rawGen, []byte(`"required"`), []byte(`"required_mut"`), 1)
	if bytes.Equal(mutGen, rawGen) {
		t.Fatal("failed to mutate generated mater_reducers.go copy")
	}
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "go.mod"), []byte("module example.com/f02neg\n\ngo 1.26.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "mater_reducers.go"), mutGen, 0o600); err != nil {
		t.Fatal(err)
	}
	negTest := `package materreducers_test

import (
	"testing"

	mr "example.com/f02neg"
)

func TestParity(t *testing.T) {
	out, err := mr.TryCheckAlpha("1", true, false, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if out.Reason != "required" {
		t.Fatalf("reason=%q, want %q", out.Reason, "required")
	}
}
`
	if err := os.WriteFile(filepath.Join(tmpDir, "neg_test.go"), []byte(negTest), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "test", "-count=1", ".")
	cmd.Dir = tmpDir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("disposable mutated mater_reducers.go unexpectedly passed parity test:\n%s", out)
	}
	if !strings.Contains(string(out), `reason="required_mut", want "required"`) {
		t.Fatalf("expected mutated generated file test failure citing required_mut, got:\n%s", out)
	}
}
