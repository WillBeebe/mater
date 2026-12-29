package kernel_test

import (
	"slices"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
)

// Run the same projection with native and Fari-generated reducers. The host
// reads its own committed cache while a correction is awaiting evaluation.
func TestValidateCachedView(t *testing.T) {
	plan, err := graph.Compile(f02BuildTwoReviewSpecNative(policyB, policyA, false, false), graph.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	profile, err := kernel.NewProfile(f02TwoReviewProfileSpec(testScope(mater.Projection), "v1", nil))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		reducers f02ReducerFuncs
	}{
		{"native", f02NativeReducerFuncs()},
		{"fari", f02FariReducerFuncs()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			bindings := f02BuildTwoReviewBindings(tc.reducers, policyB, policyA, false, nil, func(name string) {
				calls = append(calls, name)
			})
			prog, err := kernel.Bind(plan, profile, bindings)
			if err != nil {
				t.Fatal(err)
			}
			prepare := func(alpha kernel.SourceEntry, prior []kernel.SourceEntry, changed ...string) kernel.Prepared {
				t.Helper()
				in := kernel.Input{
					Trigger:              "demo",
					TriggerBindingDigest: "demo-binding",
					Sources:              []kernel.SourceEntry{alpha, validSource("beta", 1, "beta", []byte("1"))},
					PriorSources:         prior,
					Changed:              changed,
				}
				p, err := prog.Prepare(in)
				if err != nil {
					t.Fatal(err)
				}
				return p
			}
			decide := func(p kernel.Prepared) kernel.Proposal {
				t.Helper()
				prop, err := prog.Decide(p)
				if err != nil {
					t.Fatal(err)
				}
				return prop
			}
			views := func(p kernel.Prepared) map[string]kernel.CachedValue {
				t.Helper()
				cache := make(map[string]kernel.CachedValue)
				for _, view := range decide(p).Views() {
					cache[view.NodeID] = view.CachedValue()
				}
				return cache
			}
			initial := prepare(validSource("alpha", 1, "alpha", []byte("1")), nil, "alpha", "beta")
			cache := views(initial)
			alpha, beta := cache["alpha_ready"], cache["beta_ready"]
			if err := initial.ValidateCachedView("alpha_ready", alpha); err != nil {
				t.Fatal(err)
			}
			assertKernelError(t, kernel.Prepared{}.ValidateCachedView("alpha_ready", alpha), kernel.ErrProgramMismatch, kernel.CodeProgramMismatch)
			for _, id := range []string{"alpha", "alpha_check", "unknown"} {
				assertKernelError(t, initial.ValidateCachedView(id, alpha), kernel.ErrInvalidInput, kernel.CodeInvalidInput)
			}
			unsupported, wrongPolicy := alpha, alpha
			unsupported.Support = nil
			wrongPolicy.ProducerPolicy = policyC
			for _, bad := range []kernel.CachedValue{{}, beta, cache["alpha_view"], unsupported, wrongPolicy} {
				assertKernelError(t, initial.ValidateCachedView("alpha_ready", bad), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			}

			// Same bytes at a new revision still invalidate the old view. Repeated
			// notifications must not wake either the clean branch or a second pass.
			calls = nil
			next := validSource("alpha", 2, "alpha", []byte("1"))
			current := prepare(next, initial.Sources(), "alpha", "alpha")
			if current.Version() == initial.Version() {
				t.Fatal("stale commit guard survived correction")
			}
			assertKernelError(t, current.ValidateCachedView("alpha_ready", alpha), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			if err := current.ValidateCachedView("beta_ready", beta); err != nil {
				t.Fatal(err)
			}
			if len(calls) != 0 {
				t.Fatalf("cache validation ran reducers: %v", calls)
			}
			refresh := views(current)
			if !slices.Equal(calls, []string{"normalize", "normalize", "check_alpha"}) {
				t.Fatalf("correction calls = %v", calls)
			}
			calls = nil
			idle := prepare(next, current.Sources())
			if !decide(idle).IsEmpty() {
				t.Fatal("idle pass produced work")
			}
			assertKernelError(t, idle.ValidateCachedView("alpha_ready", alpha), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			if err := idle.ValidateCachedView("alpha_ready", refresh["alpha_ready"]); err != nil {
				t.Fatal(err)
			}
			if len(calls) != 0 {
				t.Fatalf("idle pass ran reducers: %v", calls)
			}

			other := prepare(validSource("alpha", 1, "other", []byte("1")), initial.Sources(), "alpha")
			assertKernelError(t, other.ValidateCachedView("alpha_ready", alpha), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			missing := prepare(kernel.SourceEntry{
				ID: "alpha", Schema: "count_v1", Status: kernel.SourceMissing, Revision: 2, LineageDigest: "alpha",
			}, initial.Sources(), "alpha")
			assertKernelError(t, missing.ValidateCachedView("alpha_ready", alpha), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
			held := views(missing)["alpha_ready"]
			if held.Outcome != kernel.OutcomeAbstain || held.Value.IsSet() || held.Reason != kernel.ReasonMissingEvidence {
				t.Fatalf("missing evidence yielded %+v", held)
			}
			if err := missing.ValidateCachedView("alpha_ready", held); err != nil {
				t.Fatal(err)
			}
			// Even a forged value carrying the current unavailable support is unusable.
			alpha.Support = held.Support
			assertKernelError(t, missing.ValidateCachedView("alpha_ready", alpha), kernel.ErrRebuildRequired, kernel.CodeRebuildRequired)
		})
	}
}
