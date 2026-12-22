// Package contracttest tests a host's pure recovery classifier without an
// actuator, store, credentials or network. Use only in tests.
package contracttest

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/mater/effect"
)

// Recovery checks all 20 v0.1 combinations in order. Pass an adapter mapping
// verified synthetic receiver states to recommendations, never a dispatcher.
func Recovery(t *testing.T, classify func(effect.Lookup, effect.Replay) effect.Disposition) {
	t.Helper()
	for i, row := range []struct {
		lookup effect.Lookup
		// Columns: closed, closed+dedup, open, open+dedup.
		want [4]effect.Disposition
	}{
		{effect.Applied, [4]effect.Disposition{effect.RecordApplied, effect.RecordApplied, effect.RecordApplied, effect.RecordApplied}},
		{effect.Rejected, [4]effect.Disposition{effect.RecordRejected, effect.RecordRejected, effect.RecordRejected, effect.RecordRejected}},
		{effect.Pending, [4]effect.Disposition{effect.Observe, effect.Observe, effect.Observe, effect.Observe}},
		{effect.ProvenAbsent, [4]effect.Disposition{effect.Hold, effect.Hold, effect.RetrySame, effect.RetrySame}},
		{effect.Uncertain, [4]effect.Disposition{effect.Hold, effect.Hold, effect.Hold, effect.RetrySame}},
	} {
		for j, want := range row.want {
			t.Run(fmt.Sprintf("R%02d", 4*i+j+1), func(t *testing.T) {
				r := effect.Replay{GateCurrent: j >= 2, DurableDeduplication: j%2 == 1}
				if got := classify(row.lookup, r); got != want {
					t.Errorf("%s %+v: got %q, want %q", row.lookup, r, got, want)
				}
			})
		}
	}
}
