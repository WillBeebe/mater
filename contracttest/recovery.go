// Package contracttest tests a host's pure recovery classifier without an
// actuator, store, credentials or network. Use only in tests.
package contracttest

import (
	"testing"

	"github.com/WillBeebe/mater/contracttest/internal/faricontract"
	"github.com/WillBeebe/mater/effect"
)

// Recovery checks all 20 v0.1 combinations in order. Pass an adapter mapping
// verified synthetic receiver states to recommendations, never a dispatcher.
func Recovery(t *testing.T, classify func(effect.Lookup, effect.Replay) effect.Disposition) {
	t.Helper()
	for idx := int64(0); idx < 20; idx++ {
		cell, err := faricontract.TryRecoveryMatrixCase(idx)
		if err != nil {
			t.Fatalf("recovery matrix cell %d: %v", idx, err)
		}
		t.Run(cell.Name, func(t *testing.T) {
			r := effect.Replay{GateCurrent: cell.GateCurrent, DurableDeduplication: cell.DurableDedup}
			got := classify(effect.Lookup(cell.Lookup), r)
			if v, verr := faricontract.TryVerifyRecoveryCell(idx, string(got)); verr != nil || !v.Ok {
				t.Errorf("%s %+v: got %q, want %q", cell.Lookup, r, got, cell.Want)
			}
		})
	}
}
