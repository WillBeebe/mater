package kernel_test

import (
	"bytes"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// TestPlanGetterReturnsIndependentHeader verifies that overwriting *prog.Plan()
// from an external package cannot mutate prog's internal plan or skip decisions,
// including under concurrent Prepare calls with -race.
func TestPlanGetterReturnsIndependentHeader(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	origPlan := loadTwoReviewPlan(t)
	prog, err := kernel.Bind(origPlan, prof, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}

	// Build a second compiled plan with identical source IDs but different edges.
	otherSpec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "only_beta", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}},
		},
	}
	otherPlan, err := graph.Compile(otherSpec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	// External overwrite of the returned *graph.Plan header must not affect prog.
	gotPtr := prog.Plan()
	if gotPtr == nil {
		t.Fatal("prog.Plan() returned nil")
	}
	*gotPtr = *otherPlan

	if prog.Plan().Digest() != origPlan.Digest() {
		t.Fatalf("external overwrite mutated Program.Plan().Digest(): got %s, want %s", prog.Plan().Digest(), origPlan.Digest())
	}

	srcs := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-a", []byte("1")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}
	srcsRev2 := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-a", []byte("1")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}
	prior := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-a", []byte("0")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			p := prog.Plan()
			*p = *otherPlan
		}()
		go func() {
			defer wg.Done()
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              "t1",
				TriggerBindingDigest: "b1",
				RequestSource:        "alpha",
				Sources:              srcs,
				Changed:              []string{"alpha", "beta"},
			})
			if err != nil {
				t.Errorf("Prepare failed: %v", err)
				return
			}
			wantAll := []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"}
			if !slices.Equal(prep.Dirty(), wantAll) {
				t.Errorf("Dirty() mutated to %v, want %v", prep.Dirty(), wantAll)
			}
			prepInc, err := prog.Prepare(kernel.Input{
				Trigger:              "t2",
				TriggerBindingDigest: "b2",
				RequestSource:        "alpha",
				PriorSources:         prior,
				Sources:              srcsRev2,
				Changed:              []string{"alpha"},
			})
			if err != nil {
				t.Errorf("Prepare incremental failed: %v", err)
				return
			}
			wantAlpha := []string{"alpha_view", "alpha_ready", "alpha_check"}
			if !slices.Equal(prepInc.Dirty(), wantAlpha) {
				t.Errorf("incremental Dirty() mutated to %v, want %v", prepInc.Dirty(), wantAlpha)
			}
		}()
	}
	wg.Wait()
}

// TestCachedValueRejectsUnavailableSupportAndBadReason verifies that:
//  1. OutcomeValue caches whose matching support contains any unavailable status
//     (missing, expired, revoked, contested) are rejected as ErrRebuildRequired.
//  2. Cached parent reason codes are validated with isValidName across all outcomes.
//  3. When a revoked input drives a read-only rebuild or cached abstain, the child
//     decision is never called and no slots are emitted.
func TestCachedValueRejectsUnavailableSupportAndBadReason(t *testing.T) {
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	dPlan := diamondPlan(t, true)
	var childCalls atomic.Int64
	bs := diamondBindings(true)
	origJoin := bs[1].Fn
	bs[1].Fn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		childCalls.Add(1)
		return origJoin(in)
	}
	prog, err := kernel.Bind(dPlan, prof, bs)
	if err != nil {
		t.Fatal(err)
	}

	staleVal := kernel.NewDataValue("count_v1", []byte("1"))
	for _, st := range []kernel.SourceStatus{
		kernel.SourceMissing,
		kernel.SourceExpired,
		kernel.SourceRevoked,
		kernel.SourceContested,
	} {
		t.Run("impossible_value_cache_"+string(st), func(t *testing.T) {
			childCalls.Store(0)
			prior := []kernel.SourceEntry{
				validSource("alpha", 1, "lin-a", []byte("0")),
				{ID: "beta", Revision: 2, LineageDigest: "lin-b", Schema: "count_v1", Status: st},
			}
			curr := []kernel.SourceEntry{
				validSource("alpha", 2, "lin-a", []byte("1")),
				{ID: "beta", Revision: 2, LineageDigest: "lin-b", Schema: "count_v1", Status: st},
			}
			impossibleCache := kernel.CachedValue{
				NodeID:         "beta_view",
				Schema:         "count_v1",
				Outcome:        kernel.OutcomeValue,
				Reason:         "ok",
				Value:          staleVal,
				ContentDigest:  staleVal.Digest(),
				ProducerPolicy: policyB,
				PlanDigest:     dPlan.Digest(),
				ProfileDigest:  prof.Digest(),
				Support: []kernel.SourceSupport{{
					ID:            "beta",
					Revision:      2,
					LineageDigest: "lin-b",
					Status:        st,
					ContentDigest: "",
				}},
			}
			_, err := prog.Prepare(kernel.Input{
				Trigger:              "t-" + string(st),
				TriggerBindingDigest: "b-" + string(st),
				RequestSource:        "alpha",
				PriorSources:         prior,
				Sources:              curr,
				Changed:              []string{"alpha"},
				CachedValues:         []kernel.CachedValue{impossibleCache},
			})
			assertKernelError(t, err, kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)

			// Rebuilding read-only with unavailable beta must skip child and emit 0 slots.
			rebuildPrep, err := prog.Prepare(kernel.Input{
				Trigger:              "rb-" + string(st),
				TriggerBindingDigest: "b-rb-" + string(st),
				PriorSources:         prior,
				Sources:              curr,
				Changed:              []string{"alpha"},
				ReadOnlyRebuild:      true,
			})
			if err != nil {
				t.Fatalf("Prepare ReadOnlyRebuild: %v", err)
			}
			prop, err := prog.Decide(rebuildPrep)
			if err != nil {
				t.Fatalf("Decide ReadOnlyRebuild: %v", err)
			}
			if childCalls.Load() != 0 {
				t.Fatalf("child decision called %d times despite unavailable %s parent", childCalls.Load(), st)
			}
			if len(prop.Slots()) != 0 {
				t.Fatalf("expected 0 slots, got %d", len(prop.Slots()))
			}
			dec := prop.Decisions()[0]
			if dec.Outcome != kernel.OutcomeAbstain || dec.Reason != kernel.ReasonMissingEvidence {
				t.Fatalf("decision = %+v, want abstain/missing_evidence", dec)
			}
		})
	}

	// Invalid cached reason codes rejected consistently for both OutcomeValue and OutcomeAbstain.
	priorValid := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-a", []byte("0")),
		validSource("beta", 1, "lin-b", []byte("1")),
	}
	currValid := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-a", []byte("1")),
		validSource("beta", 1, "lin-b", []byte("1")),
	}
	for _, badReason := range []string{"", "   ", "UPPER", "has space", strings.Repeat("a", 65), "secret:val"} {
		for _, outcome := range []kernel.Outcome{kernel.OutcomeValue, kernel.OutcomeAbstain} {
			cv := kernel.CachedValue{
				NodeID:         "beta_view",
				Schema:         "count_v1",
				Outcome:        outcome,
				Reason:         badReason,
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
			}
			if outcome == kernel.OutcomeValue {
				cv.Value = staleVal
				cv.ContentDigest = staleVal.Digest()
			}
			_, err := prog.Prepare(kernel.Input{
				Trigger:              "bad-reason",
				TriggerBindingDigest: "b-bad-reason",
				RequestSource:        "alpha",
				PriorSources:         priorValid,
				Sources:              currValid,
				Changed:              []string{"alpha"},
				CachedValues:         []kernel.CachedValue{cv},
			})
			assertKernelError(t, err, kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
		}
	}
}

// TestInitialSeedingSpuriousSeedsAndScopeReconciliation verifies CONTRACT.md §2:
// - First use (no PriorSources) must seed all declared inputs.
// - Subsequent passes reject both omitted changes and spurious unchanged seeds.
// - Obligation rejects zero-change passes; Projection allows idle reconciliation.
// - ReadOnlyRebuild allows zero-change upgrade rebuilds with slots suppressed.
func TestInitialSeedingSpuriousSeedsAndScopeReconciliation(t *testing.T) {
	oblProf, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	projProf, err := kernel.NewProfile(testProfileSpec(mater.Projection))
	if err != nil {
		t.Fatal(err)
	}

	oblProg, err := kernel.Bind(loadTwoReviewPlan(t), oblProf, twoReviewBindings())
	if err != nil {
		t.Fatal(err)
	}
	var projCalls atomic.Int64
	projBS := diamondBindings(false)
	for i := range projBS {
		orig := projBS[i].Fn
		projBS[i].Fn = func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			projCalls.Add(1)
			return orig(in)
		}
	}
	projProg, err := kernel.Bind(diamondPlan(t, false), projProf, projBS)
	if err != nil {
		t.Fatal(err)
	}

	srcs := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-a", []byte("1")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}
	srcsRev2 := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-a", []byte("1")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}

	// First use without prior vector: empty and partial Changed fail closed.
	for _, ch := range [][]string{nil, {}, {"alpha"}, {"alpha", "alpha"}, {"beta"}} {
		_, err := oblProg.Prepare(kernel.Input{
			Trigger:              "init",
			TriggerBindingDigest: "b-init",
			RequestSource:        "alpha",
			Sources:              srcs,
			Changed:              ch,
		})
		if len(ch) == 1 && ch[0] == "beta" {
			assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeIncompleteInitialSeed)
		} else if len(ch) == 0 {
			assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeIncompleteInitialSeed)
		} else {
			assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeIncompleteInitialSeed)
		}

		_, err = projProg.Prepare(kernel.Input{
			Trigger:              "init-p",
			TriggerBindingDigest: "b-init-p",
			Sources:              srcs,
			Changed:              ch,
		})
		assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeIncompleteInitialSeed)
	}

	// Subsequent pass with unchanged prior: spurious seed rejected on both scopes.
	_, err = oblProg.Prepare(kernel.Input{
		Trigger:              "spurious",
		TriggerBindingDigest: "b-spurious",
		RequestSource:        "alpha",
		PriorSources:         srcs,
		Sources:              srcs,
		Changed:              []string{"alpha"},
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeSpuriousChange)

	_, err = oblProg.Prepare(kernel.Input{
		Trigger:              "spurious-extra",
		TriggerBindingDigest: "b-spurious-extra",
		RequestSource:        "alpha",
		PriorSources:         srcs,
		Sources:              srcsRev2,
		Changed:              []string{"alpha", "beta"}, // beta unchanged!
	})
	assertKernelError(t, err, kernel.ErrSourceConflict, kernel.CodeSpuriousChange)

	// Subsequent pass with unchanged prior and empty Changed:
	// Obligation MUST reject (both intake and follow-up); Projection MUST succeed idle with 0 calls.
	_, err = oblProg.Prepare(kernel.Input{
		Trigger:              "obl-idle",
		TriggerBindingDigest: "b-obl-idle",
		FollowUp:             true,
		PriorSources:         srcs,
		Sources:              srcs,
		Changed:              nil,
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingChangedInput)

	projIdle, err := projProg.Prepare(kernel.Input{
		Trigger:              "proj-idle",
		TriggerBindingDigest: "b-proj-idle",
		PriorSources:         srcs,
		Sources:              srcs,
		Changed:              nil,
	})
	if err != nil {
		t.Fatalf("Projection idle reconciliation failed: %v", err)
	}
	propIdle, err := projProg.Decide(projIdle)
	if err != nil || !propIdle.IsEmpty() || projCalls.Load() != 0 {
		t.Fatalf("Projection idle Decide: err=%v empty=%v calls=%d", err, propIdle.IsEmpty(), projCalls.Load())
	}

	// Obligation ReadOnlyRebuild with unchanged prior succeeds and suppresses all slots.
	rbPrep, err := oblProg.Prepare(kernel.Input{
		Trigger:              "obl-rebuild",
		TriggerBindingDigest: "b-obl-rebuild",
		PriorSources:         srcs,
		Sources:              srcs,
		Changed:              nil,
		ReadOnlyRebuild:      true,
	})
	if err != nil {
		t.Fatalf("Obligation ReadOnlyRebuild with unchanged prior failed: %v", err)
	}
	rbProp, err := oblProg.Decide(rbPrep)
	if err != nil || !rbProp.IsReadOnlyRebuild() || len(rbProp.Slots()) != 0 {
		t.Fatalf("Obligation ReadOnlyRebuild Decide: err=%v rebuild=%v slots=%d", err, rbProp.IsReadOnlyRebuild(), len(rbProp.Slots()))
	}
}

// TestCodecValidatePanicContainment verifies panics (including panic(nil)) inside
// CodecSpec.Validate are recovered at all 4 boundaries (source, cache, output, slot)
// without leaking panic payload text.
func TestCodecValidatePanicContainment(t *testing.T) {
	for _, panicNil := range []bool{false, true} {
		mode := "string_panic"
		if panicNil {
			mode = "nil_panic"
		}
		triggerPanic := func() {
			if panicNil {
				panic(nil)
			}
			panic("SECRET_CODEC_PANIC_TOKEN")
		}

		t.Run("source_"+mode, func(t *testing.T) {
			ps := testProfileSpec(mater.Obligation)
			ps.Codecs[0].Validate = func([]byte) error { triggerPanic(); return nil }
			prof, _ := kernel.NewProfile(ps)
			prog, _ := kernel.Bind(loadTwoReviewPlan(t), prof, twoReviewBindings())
			_, err := prog.Prepare(kernel.Input{
				Trigger:              "t",
				TriggerBindingDigest: "b",
				RequestSource:        "alpha",
				Sources: []kernel.SourceEntry{
					validSource("alpha", 1, "lin-a", []byte("0")),
					validSource("beta", 1, "lin-b", []byte("0")),
				},
				Changed: []string{"alpha", "beta"},
			})
			ke := assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeCodecPanic)
			if strings.Contains(ke.Error(), "SECRET_CODEC_PANIC_TOKEN") {
				t.Fatalf("leaked codec panic text: %s", ke.Error())
			}
		})

		t.Run("cache_"+mode, func(t *testing.T) {
			ps := testProfileSpec(mater.Obligation)
			ps.Codecs[0].Validate = func(b []byte) error {
				if string(b) == "c" {
					triggerPanic()
				}
				return nil
			}
			prof, _ := kernel.NewProfile(ps)
			dPlan := diamondPlan(t, false)
			prog, _ := kernel.Bind(dPlan, prof, diamondBindings(false))
			cvVal := kernel.NewDataValue("count_v1", []byte("c"))
			_, err := prog.Prepare(kernel.Input{
				Trigger:              "t",
				TriggerBindingDigest: "b",
				RequestSource:        "alpha",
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
					Reason:         "ok",
					Value:          cvVal,
					ContentDigest:  cvVal.Digest(),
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
			})
			ke := assertKernelError(t, err, kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			if strings.Contains(ke.Error(), "SECRET_CODEC_PANIC_TOKEN") {
				t.Fatalf("leaked codec panic text: %s", ke.Error())
			}
		})

		t.Run("output_"+mode, func(t *testing.T) {
			ps := testProfileSpec(mater.Obligation)
			ps.Codecs[1].Validate = func([]byte) error { triggerPanic(); return nil } // result_v1
			prof, _ := kernel.NewProfile(ps)
			prog, _ := kernel.Bind(loadTwoReviewPlan(t), prof, twoReviewBindings())
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              "t",
				TriggerBindingDigest: "b",
				RequestSource:        "alpha",
				Sources: []kernel.SourceEntry{
					validSource("alpha", 1, "lin-a", []byte("0")),
					validSource("beta", 1, "lin-b", []byte("0")),
				},
				Changed: []string{"alpha", "beta"},
			})
			if err != nil {
				t.Fatal(err)
			}
			prop, err := prog.Decide(prep)
			ke := assertKernelError(t, err, kernel.ErrReducer, kernel.CodeCodecPanic)
			if !prop.IsEmpty() || strings.Contains(ke.Error(), "SECRET_CODEC_PANIC_TOKEN") {
				t.Fatalf("output codec panic leaked: prop=%+v err=%s", prop, ke.Error())
			}
		})

		t.Run("slot_"+mode, func(t *testing.T) {
			ps := testProfileSpec(mater.Obligation)
			ps.Codecs[2].Validate = func([]byte) error { triggerPanic(); return nil } // request_v1
			prof, _ := kernel.NewProfile(ps)
			prog, _ := kernel.Bind(loadTwoReviewPlan(t), prof, twoReviewBindings())
			prep, err := prog.Prepare(kernel.Input{
				Trigger:              "t",
				TriggerBindingDigest: "b",
				RequestSource:        "alpha",
				Sources: []kernel.SourceEntry{
					validSource("alpha", 1, "lin-a", []byte("1")),
					validSource("beta", 1, "lin-b", []byte("0")),
				},
				Changed: []string{"alpha", "beta"},
			})
			if err != nil {
				t.Fatal(err)
			}
			prop, err := prog.Decide(prep)
			ke := assertKernelError(t, err, kernel.ErrProposal, kernel.CodeCodecPanic)
			if !prop.IsEmpty() || strings.Contains(ke.Error(), "SECRET_CODEC_PANIC_TOKEN") {
				t.Fatalf("slot codec panic leaked: prop=%+v err=%s", prop, ke.Error())
			}
		})
	}
}

// TestRepeatedPortsOversizedOutputAndHugeSlotSlice verifies:
//  1. Multiple ports referencing one max-sized source share immutable DataValues
//     without per-port payload copies (even for abstention or 1-payload transient budget).
//  2. Oversized reducer output/slot payload is rejected via Len() before cloning Bytes().
//  3. A huge unvalidated reducer Slots slice does not pre-allocate beyond declared slots.
func TestRepeatedPortsOversizedOutputAndHugeSlotSlice(t *testing.T) {
	const bigSize = 512 * 1024
	bigPayload := bytes.Repeat([]byte("a"), bigSize)

	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID:      "dup_dec",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "dup_fn",
				Policy:  policyA,
				Inputs: []graph.Port{
					{Name: "p1", From: "alpha", Schema: "count_v1"},
					{Name: "p2", From: "alpha", Schema: "count_v1"},
					{Name: "p3", From: "beta", Schema: "count_v1"},
				},
				Slots: []graph.Slot{
					{Name: "slot_a", Capability: "review", Purpose: "check", Schema: "request_v1", Ceiling: 1},
				},
			},
		},
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}

	ps := testProfileSpec(mater.Obligation)
	ps.PassLimits.MaxPayloadBytes = bigSize
	ps.PassLimits.MaxTransientBytes = bigSize // 1-payload transient budget
	ps.Codecs[0].Validate = nil
	prof, err := kernel.NewProfile(ps)
	if err != nil {
		t.Fatal(err)
	}

	var mode string
	oversizedVal := kernel.NewDataValue("result_v1", bytes.Repeat([]byte("z"), bigSize+1))
	hugeSlots := make([]kernel.SlotProposal, 200_000)
	hugeSlots[0] = kernel.SlotProposal{Name: "slot_a", Payload: kernel.NewDataValue("request_v1", []byte("x")), Cost: 1}
	hugeSlots[1] = kernel.SlotProposal{Name: "slot_a", Payload: kernel.NewDataValue("request_v1", []byte("x")), Cost: 1}

	prog, err := kernel.Bind(plan, prof, []kernel.Binding{{
		Reducer: "dup_fn",
		Policy:  policyA,
		Inputs: []kernel.PortSpec{
			{Name: "p1", Schema: "count_v1"},
			{Name: "p2", Schema: "count_v1"},
			{Name: "p3", Schema: "count_v1"},
		},
		Output: "result_v1",
		Slots:  spec.Nodes[2].Slots,
		Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			if in[0].Value().Len() != bigSize || in[1].Value().Len() != bigSize {
				return kernel.ReducerOutput{}, errors.New("unexpected size")
			}
			switch mode {
			case "oversized":
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: oversizedVal}, nil
			case "huge_slots":
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("1")), Slots: hugeSlots}, nil
			default:
				return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "ok", Value: kernel.NewDataValue("result_v1", []byte("1"))}, nil
			}
		},
	}})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Repeated ports referencing one max-sized source fit 1-payload transient budget with no per-port 512 KiB copy.
	prepOK, err := prog.Prepare(kernel.Input{
		Trigger:              "dup",
		TriggerBindingDigest: "b-dup",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", bigPayload),
			validSource("beta", 1, "lin-b", []byte("1")),
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatalf("Prepare dup: %v", err)
	}
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	prop, err := prog.Decide(prepOK)
	runtime.ReadMemStats(&mAfter)
	if err != nil {
		t.Fatalf("Decide dup: %v", err)
	}
	if len(prop.Decisions()) != 1 {
		t.Fatalf("expected 1 decision, got %d", len(prop.Decisions()))
	}
	if delta := mAfter.TotalAlloc - mBefore.TotalAlloc; delta >= bigSize {
		t.Fatalf("Decide duplicated %d-byte repeated-port source payload (TotalAlloc delta=%d)", bigSize, delta)
	}

	// Also confirm abstention with repeated max-sized ports avoids copying payload.
	prepAbs, err := prog.Prepare(kernel.Input{
		Trigger:              "dup-abs",
		TriggerBindingDigest: "b-dup-abs",
		RequestSource:        "alpha",
		Sources: []kernel.SourceEntry{
			validSource("alpha", 1, "lin-a", bigPayload),
			{ID: "beta", Revision: 1, LineageDigest: "lin-b", Schema: "count_v1", Status: kernel.SourceMissing},
		},
		Changed: []string{"alpha", "beta"},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&mBefore)
	propAbs, err := prog.Decide(prepAbs)
	runtime.ReadMemStats(&mAfter)
	if err != nil || propAbs.Decisions()[0].Outcome != kernel.OutcomeAbstain {
		t.Fatalf("Decide abstention failed: err=%v prop=%+v", err, propAbs)
	}
	if delta := mAfter.TotalAlloc - mBefore.TotalAlloc; delta >= bigSize {
		t.Fatalf("Decide copied %d-byte payload during abstention (TotalAlloc delta=%d)", bigSize, delta)
	}

	// 2. Oversized output rejected via Len() before cloning Bytes().
	mode = "oversized"
	runtime.ReadMemStats(&mBefore)
	_, err = prog.Decide(prepOK)
	runtime.ReadMemStats(&mAfter)
	assertKernelError(t, err, kernel.ErrProposal, kernel.CodeCeilingExceeded)
	if delta := mAfter.TotalAlloc - mBefore.TotalAlloc; delta >= bigSize {
		t.Fatalf("Decide cloned oversized payload before Len check (TotalAlloc delta=%d)", delta)
	}

	// 3. Huge unvalidated reducer slot slice fails on duplicate without allocating proportional to len(hugeSlots).
	mode = "huge_slots"
	runtime.ReadMemStats(&mBefore)
	_, err = prog.Decide(prepOK)
	runtime.ReadMemStats(&mAfter)
	assertKernelError(t, err, kernel.ErrProposal, kernel.CodeDuplicateSlot)
	if delta := mAfter.TotalAlloc - mBefore.TotalAlloc; delta >= 256*1024 {
		t.Fatalf("Decide allocated proportional to unvalidated huge slot slice (TotalAlloc delta=%d)", delta)
	}
}

// TestObligationRequestBindingAndFollowUpMode verifies CONTRACT.md §2 line 75:
//   - Intake in mater.Obligation requires an explicit host-identified RequestSource
//     that is valid with verified bytes, changed/versioned, and bound via a
//     TriggerBindingDigest distinct from the raw ContentDigest.
//   - Unchanged request + changed sibling evidence MUST be rejected on intake,
//     preventing emitting a fresh effect slot from an old request.
//   - FollowUp mode explicitly permits follow-up fact passes when PriorSources is
//     populated, and fails closed without PriorSources or in Projection scopes.
func TestObligationRequestBindingAndFollowUpMode(t *testing.T) {
	spec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "evidence", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "request", Kind: graph.KindInput, Output: "count_v1"},
			{
				ID:      "decide",
				Kind:    graph.KindDecision,
				Output:  "result_v1",
				Reducer: "decide_fn",
				Policy:  policyA,
				Inputs: []graph.Port{
					{Name: "evidence", From: "evidence", Schema: "count_v1"},
					{Name: "request", From: "request", Schema: "count_v1"},
				},
				Slots: []graph.Slot{{
					Name:       "emit_slot",
					Capability: "review",
					Purpose:    "check",
					Schema:     "request_v1",
					Ceiling:    1,
				}},
			},
		},
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	prof, err := kernel.NewProfile(testProfileSpec(mater.Obligation))
	if err != nil {
		t.Fatal(err)
	}
	prog, err := kernel.Bind(plan, prof, []kernel.Binding{{
		Reducer: "decide_fn",
		Policy:  policyA,
		Inputs: []kernel.PortSpec{
			{Name: "evidence", Schema: "count_v1"},
			{Name: "request", Schema: "count_v1"},
		},
		Output: "result_v1",
		Slots:  spec.Nodes[2].Slots,
		Fn: func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
			return kernel.ReducerOutput{
				Outcome: kernel.OutcomeValue,
				Reason:  "required",
				Value:   kernel.NewDataValue("result_v1", []byte("1")),
				Slots: []kernel.SlotProposal{{
					Name:    "emit_slot",
					Payload: kernel.NewDataValue("request_v1", []byte("1")),
					Cost:    1,
				}},
			}, nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}

	reqBind := mater.RequestBinding{
		Destination:  "room-alpha",
		Conversation: "conv-1",
		Purpose:      "check",
		BodyDigest:   kernel.ContentDigest([]byte("req-1")),
	}
	rev1 := []kernel.SourceEntry{
		validSource("evidence", 1, "lin-ev", []byte("ev-1")),
		validSource("request", 1, "lin-req", []byte("req-1")),
	}
	rev2EvOnly := []kernel.SourceEntry{
		validSource("evidence", 2, "lin-ev", []byte("ev-2")),
		validSource("request", 1, "lin-req", []byte("req-1")),
	}
	rev2Req := []kernel.SourceEntry{
		validSource("evidence", 2, "lin-ev", []byte("ev-2")),
		validSource("request", 2, "lin-req", []byte("req-2")),
	}

	// 1. Initial intake with valid RequestSource="request" and distinct TriggerBindingDigest succeeds.
	prepInit, err := prog.Prepare(kernel.Input{
		Trigger:              "req-1",
		TriggerBindingDigest: reqBind.Digest(),
		RequestSource:        "request",
		Sources:              rev1,
		Changed:              []string{"evidence", "request"},
	})
	if err != nil {
		t.Fatalf("valid initial intake failed: %v", err)
	}
	if prepInit.RequestSource() != "request" || prepInit.IsFollowUp() {
		t.Fatalf("unexpected Prepared flags: RequestSource=%q IsFollowUp=%v", prepInit.RequestSource(), prepInit.IsFollowUp())
	}

	// 2. Counterexample: request stays valid at rev 1, evidence alone advances to rev 2,
	//    new Trigger + non-empty TriggerBindingDigest. Both omitted RequestSource and
	//    RequestSource="request" (unchanged) MUST fail closed so old request cannot emit slots.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "req-sneak-1",
		TriggerBindingDigest: "bind-sneak-1",
		PriorSources:         rev1,
		Sources:              rev2EvOnly,
		Changed:              []string{"evidence"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingRequestBinding)

	_, err = prog.Prepare(kernel.Input{
		Trigger:              "req-sneak-2",
		TriggerBindingDigest: "bind-sneak-2",
		RequestSource:        "request",
		PriorSources:         rev1,
		Sources:              rev2EvOnly,
		Changed:              []string{"evidence"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingRequestBinding)

	// 3. Raw ContentDigest cannot masquerade as TriggerBindingDigest.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "req-raw-digest",
		TriggerBindingDigest: rev1[1].ContentDigest,
		RequestSource:        "request",
		Sources:              rev1,
		Changed:              []string{"evidence", "request"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeBindingDigestCollision)

	// 4. Unknown, computed, and unavailable RequestSource fail closed.
	for _, badSrc := range []string{"unknown", "decide"} {
		_, err = prog.Prepare(kernel.Input{
			Trigger:              "req-bad-src",
			TriggerBindingDigest: reqBind.Digest(),
			RequestSource:        badSrc,
			Sources:              rev1,
			Changed:              []string{"evidence", "request"},
		})
		assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingRequestBinding)
	}
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "req-unavail",
		TriggerBindingDigest: reqBind.Digest(),
		RequestSource:        "request",
		Sources: []kernel.SourceEntry{
			validSource("evidence", 1, "lin-ev", []byte("ev-1")),
			{ID: "request", Revision: 1, LineageDigest: "lin-req", Schema: "count_v1", Status: kernel.SourceMissing},
		},
		Changed: []string{"evidence", "request"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingRequestBinding)

	// 5. FollowUp without PriorSources fails closed; FollowUp + RequestSource fails closed.
	_, err = prog.Prepare(kernel.Input{
		Trigger:              "fu-no-prior",
		TriggerBindingDigest: reqBind.Digest(),
		FollowUp:             true,
		Sources:              rev1,
		Changed:              []string{"evidence", "request"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeMissingPriorSources)

	_, err = prog.Prepare(kernel.Input{
		Trigger:              "fu-with-req",
		TriggerBindingDigest: reqBind.Digest(),
		RequestSource:        "request",
		FollowUp:             true,
		PriorSources:         rev1,
		Sources:              rev2EvOnly,
		Changed:              []string{"evidence"},
	})
	assertKernelError(t, err, kernel.ErrInvalidInput, kernel.CodeInvalidInput)

	// 6. Explicit FollowUp pass with PriorSources and changed sibling evidence succeeds.
	prepFU, err := prog.Prepare(kernel.Input{
		Trigger:              "fu-ev-2",
		TriggerBindingDigest: reqBind.Digest(),
		FollowUp:             true,
		PriorSources:         rev1,
		Sources:              rev2EvOnly,
		Changed:              []string{"evidence"},
	})
	if err != nil {
		t.Fatalf("explicit FollowUp pass failed: %v", err)
	}
	if !prepFU.IsFollowUp() || prepFU.RequestSource() != "" {
		t.Fatalf("unexpected FollowUp Prepared flags: IsFollowUp=%v RequestSource=%q", prepFU.IsFollowUp(), prepFU.RequestSource())
	}
	propFU, err := prog.Decide(prepFU)
	if err != nil || len(propFU.Decisions()) != 1 {
		t.Fatalf("FollowUp Decide failed: err=%v prop=%+v", err, propFU)
	}

	// 7. New obligation intake succeeds when RequestSource itself advances to rev 2.
	reqBind2 := mater.RequestBinding{
		Destination:  "room-alpha",
		Conversation: "conv-1",
		Purpose:      "check",
		BodyDigest:   kernel.ContentDigest([]byte("req-2")),
	}
	prepNewReq, err := prog.Prepare(kernel.Input{
		Trigger:              "req-2",
		TriggerBindingDigest: reqBind2.Digest(),
		RequestSource:        "request",
		PriorSources:         rev2EvOnly,
		Sources:              rev2Req,
		Changed:              []string{"request"},
	})
	if err != nil {
		t.Fatalf("new obligation intake with changed RequestSource failed: %v", err)
	}
	if prepNewReq.RequestSource() != "request" || prepNewReq.IsFollowUp() {
		t.Fatalf("unexpected new intake flags: RequestSource=%q IsFollowUp=%v", prepNewReq.RequestSource(), prepNewReq.IsFollowUp())
	}

	// 8. Projection scope rejects both FollowUp and RequestSource.
	projProf, _ := kernel.NewProfile(testProfileSpec(mater.Projection))
	projProg, _ := kernel.Bind(diamondPlan(t, false), projProf, diamondBindings(false))
	pSrcs := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-a", []byte("0")),
		validSource("beta", 1, "lin-b", []byte("0")),
	}
	if _, err := projProg.Prepare(kernel.Input{
		Trigger:              "proj-fu",
		TriggerBindingDigest: "b-proj",
		FollowUp:             true,
		PriorSources:         pSrcs,
		Sources:              pSrcs,
	}); !errors.Is(err, kernel.ErrInvalidInput) {
		t.Fatalf("Projection accepted FollowUp: %v", err)
	}
	if _, err := projProg.Prepare(kernel.Input{
		Trigger:              "proj-req",
		TriggerBindingDigest: "b-proj",
		RequestSource:        "alpha",
		Sources:              pSrcs,
		Changed:              []string{"alpha", "beta"},
	}); !errors.Is(err, kernel.ErrInvalidInput) {
		t.Fatalf("Projection accepted RequestSource: %v", err)
	}
}
