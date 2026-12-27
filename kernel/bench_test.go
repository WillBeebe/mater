package kernel_test

import (
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// BenchmarkProgramDirtyBranches benchmarks pure kernel Prepare + Decide across
// 0, 1, and all dirty branches of the two-review graph at identical profile
// limits, reporting reducer calls/op alongside timings and allocations.
func BenchmarkProgramDirtyBranches(b *testing.B) {
	spec := testProfileSpec(mater.Projection)
	spec.Manifest.AllowedRights = nil
	spec.AllowedPurposes = nil
	spec.PassLimits.MaxProposedSlots = 0
	spec.PassLimits.MaxSlotCost = 0
	prof, err := kernel.NewProfile(spec)
	if err != nil {
		b.Fatal(err)
	}

	planSpec := graph.Spec{
		Schema: graph.SchemaV1,
		Nodes: []graph.Node{
			{ID: "alpha", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "beta", Kind: graph.KindInput, Output: "count_v1"},
			{ID: "alpha_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha", Schema: "count_v1"}}},
			{ID: "alpha_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "alpha_view", Schema: "count_v1"}}},
			{ID: "alpha_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_alpha", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "alpha_ready", Schema: "count_v1"}}},
			{ID: "beta_view", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "beta", Schema: "count_v1"}}},
			{ID: "beta_ready", Kind: graph.KindView, Output: "count_v1", Reducer: "normalize", Policy: policyB, Inputs: []graph.Port{{Name: "value", From: "beta_view", Schema: "count_v1"}}},
			{ID: "beta_check", Kind: graph.KindDecision, Output: "result_v1", Reducer: "check_beta", Policy: policyA, Inputs: []graph.Port{{Name: "value", From: "beta_ready", Schema: "count_v1"}}},
		},
	}
	plan, err := graph.Compile(planSpec, spec.GraphLimits)
	if err != nil {
		b.Fatal(err)
	}

	var calls atomic.Int64
	normFn := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		calls.Add(1)
		return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: "normalized", Value: in[0].Value()}, nil
	}
	checkFn := func(in []kernel.NamedValue) (kernel.ReducerOutput, error) {
		calls.Add(1)
		v := in[0].Value()
		reason := "keep"
		if len(v.Bytes()) == 1 && v.Bytes()[0] == '1' {
			reason = "required"
		}
		return kernel.ReducerOutput{Outcome: kernel.OutcomeValue, Reason: reason, Value: kernel.NewDataValue("result_v1", v.Bytes())}, nil
	}

	prog, err := kernel.Bind(plan, prof, []kernel.Binding{
		{Reducer: "normalize", Policy: policyB, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "count_v1", Fn: normFn},
		{Reducer: "check_alpha", Policy: policyA, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "result_v1", Fn: checkFn},
		{Reducer: "check_beta", Policy: policyA, Inputs: []kernel.PortSpec{{Name: "value", Schema: "count_v1"}}, Output: "result_v1", Fn: checkFn},
	})
	if err != nil {
		b.Fatal(err)
	}

	base := []kernel.SourceEntry{
		validSource("alpha", 1, "lin-alpha", []byte("0")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	oneDirty := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-alpha", []byte("1")),
		validSource("beta", 1, "lin-beta", []byte("0")),
	}
	allDirty := []kernel.SourceEntry{
		validSource("alpha", 2, "lin-alpha", []byte("1")),
		validSource("beta", 2, "lin-beta", []byte("1")),
	}

	cases := []struct {
		name      string
		in        kernel.Input
		wantCalls int64
	}{
		{
			name: "0_dirty",
			in: kernel.Input{
				Trigger:              "idle",
				TriggerBindingDigest: mater.TupleDigest("bench.bind/v1", "idle"),
				PriorSources:         base,
				Sources:              base,
			},
			wantCalls: 0,
		},
		{
			name: "1_dirty",
			in: kernel.Input{
				Trigger:              "one",
				TriggerBindingDigest: mater.TupleDigest("bench.bind/v1", "one"),
				PriorSources:         base,
				Sources:              oneDirty,
				Changed:              []string{"alpha"},
			},
			wantCalls: 3,
		},
		{
			name: "all_dirty",
			in: kernel.Input{
				Trigger:              "all",
				TriggerBindingDigest: mater.TupleDigest("bench.bind/v1", "all"),
				PriorSources:         base,
				Sources:              allDirty,
				Changed:              []string{"alpha", "beta"},
			},
			wantCalls: 6,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			calls.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				prep, err := prog.Prepare(tc.in)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := prog.Decide(prep); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			gotCallsPerOp := float64(calls.Load()) / float64(b.N)
			if calls.Load() != tc.wantCalls*int64(b.N) {
				b.Fatalf("calls = %d for b.N=%d (%.2f/op), want %d/op", calls.Load(), b.N, gotCallsPerOp, tc.wantCalls)
			}
			b.ReportMetric(gotCallsPerOp, "calls/op")
		})
	}
}
