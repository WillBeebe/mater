package budget_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
)

func readV1BudgetFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "testdata", "kernel", "v1", name))
	if err != nil {
		t.Fatalf("read v1 fixture %s: %v", name, err)
	}
	return bytes.TrimRight(b, "\r\n")
}

func assertConserved(t *testing.T, l *budget.BudgetLedger, total, held, spent int64) {
	t.Helper()
	avail := l.Available()
	if l.Total() != total || l.Held() != held || l.Spent() != spent || l.Held()+l.Spent()+avail != l.Total() {
		t.Fatalf("conservation mismatch: total=%d held=%d spent=%d avail=%d (want total=%d held=%d spent=%d)",
			l.Total(), l.Held(), l.Spent(), avail, total, held, spent)
	}
}

func TestSnapshotExchangeAndGoldenV1JSON(t *testing.T) {
	t.Run("old_to_new_and_new_to_old_structs", func(t *testing.T) {
		oldLedger, err := mater.NewBoundedBudgetLedger(500, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := oldLedger.Reserve("op-1", 100); err != nil {
			t.Fatal(err)
		}
		if err := oldLedger.Settle("op-1", 60); err != nil {
			t.Fatal(err)
		}
		if err := oldLedger.Reserve("op-2", 80); err != nil {
			t.Fatal(err)
		}

		// Old -> New via RestoreBudgetLedger and (*budget.BudgetLedger).Restore.
		oldSnap := oldLedger.Snapshot()
		newRestored, err := budget.RestoreBudgetLedger(oldSnap)
		if err != nil {
			t.Fatalf("budget.RestoreBudgetLedger(oldSnap): %v", err)
		}
		assertConserved(t, newRestored, 500, 80, 60)
		if newRestored.MaxSettledOps() != 3 || newRestored.SettledCount() != 1 {
			t.Fatalf("newRestored metadata mismatch: max=%d settled=%d", newRestored.MaxSettledOps(), newRestored.SettledCount())
		}

		targetNew, err := budget.NewBudgetLedger(1)
		if err != nil {
			t.Fatal(err)
		}
		if err := targetNew.Restore(oldSnap); err != nil {
			t.Fatalf("targetNew.Restore(oldSnap): %v", err)
		}
		if err := targetNew.Settle("op-2", 50); err != nil {
			t.Fatalf("settle op-2 on restored new ledger: %v", err)
		}
		assertConserved(t, targetNew, 500, 0, 110)

		// New -> Old via mater.RestoreBudgetLedger and (*mater.BudgetLedger).Restore.
		newSnap := targetNew.Snapshot()
		oldRestored, err := mater.RestoreBudgetLedger(newSnap)
		if err != nil {
			t.Fatalf("mater.RestoreBudgetLedger(newSnap): %v", err)
		}
		assertConserved(t, oldRestored, 500, 0, 110)
		if err := oldRestored.Reserve("op-1", 10); !errors.Is(err, budget.ErrReservationExists) {
			t.Fatalf("re-reserving settled op-1 after new->old exchange: err=%v", err)
		}

		targetOld, err := mater.NewBudgetLedger(1)
		if err != nil {
			t.Fatal(err)
		}
		if err := targetOld.Restore(newSnap); err != nil {
			t.Fatalf("targetOld.Restore(newSnap): %v", err)
		}
		assertConserved(t, targetOld, 500, 0, 110)
	})

	t.Run("golden_v1_empty_json_byte_identical", func(t *testing.T) {
		want := readV1BudgetFixture(t, "budget_ledger_empty.json")
		nb, err := budget.NewBudgetLedger(100)
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(nb.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("empty budget JSON mismatch:\ngot:  %s\nwant: %s", got, want)
		}
		var snap budget.BudgetLedgerSnapshot
		if err := json.Unmarshal(want, &snap); err != nil {
			t.Fatal(err)
		}
		restoredOld, err := mater.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatal(err)
		}
		gotOld, err := json.Marshal(restoredOld.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotOld, want) {
			t.Fatalf("empty old round-trip mismatch:\ngot:  %s\nwant: %s", gotOld, want)
		}
	})

	t.Run("golden_v1_hold_settle_evict_json_byte_identical", func(t *testing.T) {
		want := readV1BudgetFixture(t, "budget_ledger_hold_settle_evict.json")
		l, err := budget.NewBoundedBudgetLedger(1000, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Reserve("hold-alpha", 50); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"op-z", "op-a", "op-m", "op-b", "op-c"} {
			if err := l.Reserve(id, 10); err != nil {
				t.Fatal(err)
			}
			if err := l.Settle(id, 7); err != nil {
				t.Fatal(err)
			}
		}
		got, err := json.Marshal(l.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("hold_settle_evict JSON mismatch:\ngot:  %s\nwant: %s", got, want)
		}
		var materSnap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(got, &materSnap); err != nil {
			t.Fatal(err)
		}
		fromMater, err := mater.RestoreBudgetLedger(materSnap)
		if err != nil {
			t.Fatal(err)
		}
		rt, err := json.Marshal(fromMater.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rt, want) {
			t.Fatalf("hold_settle_evict round-trip JSON mismatch:\ngot:  %s\nwant: %s", rt, want)
		}
	})

	t.Run("golden_v1_prior_omitted_fields_json_byte_identical", func(t *testing.T) {
		rawPrior := readV1BudgetFixture(t, "budget_ledger_prior_omitted.json")
		var snap budget.BudgetLedgerSnapshot
		if err := json.Unmarshal(rawPrior, &snap); err != nil {
			t.Fatal(err)
		}
		l, err := budget.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatal(err)
		}
		assertConserved(t, l, 100, 0, 25)
		wantCanonical := []byte(`{"total":100,"held":0,"spent":25,"settled":{"op-a":15,"op-b":10},"settled_order":["op-a","op-b"],"max_settled_ops":4096}`)
		got, err := json.Marshal(l.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, wantCanonical) {
			t.Fatalf("prior omitted canonical JSON mismatch:\ngot:  %s\nwant: %s", got, wantCanonical)
		}

		rawMinimal := readV1BudgetFixture(t, "budget_ledger_prior_omitted_minimal.json")
		var minSnap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(rawMinimal, &minSnap); err != nil {
			t.Fatal(err)
		}
		minRestored, err := budget.RestoreBudgetLedger(minSnap)
		if err != nil {
			t.Fatal(err)
		}
		wantEmpty := readV1BudgetFixture(t, "budget_ledger_empty.json")
		gotMin, err := json.Marshal(minRestored.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotMin, wantEmpty) {
			t.Fatalf("minimal prior JSON mismatch:\ngot:  %s\nwant: %s", gotMin, wantEmpty)
		}
	})
}

func TestFailedRestoreAtomicity(t *testing.T) {
	l, err := budget.NewBoundedBudgetLedger(200, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-1", 40); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle("op-1", 25); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-2", 30); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle("op-2", 15); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-hold", 50); err != nil {
		t.Fatal(err)
	}
	good := l.Snapshot()

	// Snapshot returns defensive copies; mutating maps/slices must not affect l.
	mutated := l.Snapshot()
	mutated.Holds["op-hold"] = 999
	mutated.Settled["op-1"] = 999
	mutated.SettledOrder[0] = "tampered"
	assertConserved(t, l, 200, 50, 40)

	cases := map[string]struct {
		mutate func(*budget.BudgetLedgerSnapshot)
		want   error
	}{
		"negative_total": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.Total = -1 },
			want:   budget.ErrInvalidBudget,
		},
		"negative_held": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.Held = -1 },
			want:   budget.ErrInvalidBudget,
		},
		"negative_spent": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.Spent = -1 },
			want:   budget.ErrInvalidBudget,
		},
		"shrunk_total_below_spent_plus_held": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.Total = 89 },
			want:   budget.ErrInvalidBudget,
		},
		"shrunk_max_settled_below_settled_len": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.MaxSettledOps = 1 },
			want:   budget.ErrInvalidBudget,
		},
		"holds_sum_mismatch": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.Held = 60 },
			want:   budget.ErrInvalidBudget,
		},
		"negative_hold_entry": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Holds = map[string]int64{"op-hold": -5, "op-other": 55}
			},
			want: budget.ErrInvalidBudget,
		},
		"zero_hold_entry": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Holds["op-zero"] = 0
			},
			want: budget.ErrInvalidBudget,
		},
		"settled_sum_exceeds_spent": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Settled["op-1"] = 100
			},
			want: budget.ErrInvalidBudget,
		},
		"negative_settled_entry": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Settled["op-1"] = -1
			},
			want: budget.ErrInvalidBudget,
		},
		"overlap_hold_and_settled": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Held = 60
				s.Holds["op-1"] = 10
			},
			want: budget.ErrReservationExists,
		},
		"unknown_settled_order": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.SettledOrder = append(slices.Clone(s.SettledOrder), "ghost")
			},
			want: budget.ErrInvalidBudget,
		},
		"duplicate_settled_order": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.SettledOrder = []string{"op-1", "op-1"}
			},
			want: budget.ErrInvalidBudget,
		},
		"invalid_max_settled_neg": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.MaxSettledOps = -1 },
			want:   budget.ErrInvalidBudget,
		},
		"invalid_max_settled_over": {
			mutate: func(s *budget.BudgetLedgerSnapshot) { s.MaxSettledOps = budget.DefaultMaxSettledOps + 1 },
			want:   budget.ErrInvalidBudget,
		},
		"invalid_utf8_order_entry": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.SettledOrder = []string{"\xff"}
			},
			want: budget.ErrInvalidBudget,
		},
		"oversized_op_id_hold": {
			mutate: func(s *budget.BudgetLedgerSnapshot) {
				s.Holds = map[string]int64{strings.Repeat("x", 513): 50}
			},
			want: budget.ErrInvalidBudget,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			bad := l.Snapshot()
			tc.mutate(&bad)
			if err := l.Restore(bad); !errors.Is(err, tc.want) {
				t.Fatalf("Restore(%s) err=%v, want %v", name, err, tc.want)
			}
			if _, err := budget.RestoreBudgetLedger(bad); !errors.Is(err, tc.want) {
				t.Fatalf("RestoreBudgetLedger(%s) err=%v, want %v", name, err, tc.want)
			}
			after := l.Snapshot()
			if !reflect.DeepEqual(after, good) {
				t.Fatalf("failed Restore(%s) mutated live ledger:\ngot:  %+v\nwant: %+v", name, after, good)
			}
		})
	}
}

func TestNilReceiverAndLifecycleBounds(t *testing.T) {
	var nilLedger *budget.BudgetLedger
	if err := nilLedger.Reserve("op-1", 10); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("nil.Reserve err=%v, want ErrInvalidBudget", err)
	}
	if err := nilLedger.Settle("op-1", 5); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("nil.Settle err=%v, want ErrInvalidBudget", err)
	}
	if err := nilLedger.Release("op-1"); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("nil.Release err=%v, want ErrInvalidBudget", err)
	}
	if err := nilLedger.Restore(budget.BudgetLedgerSnapshot{Total: 10}); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("nil.Restore err=%v, want ErrInvalidBudget", err)
	}
	if snap := nilLedger.Snapshot(); snap.Total != 0 || snap.Holds != nil || snap.Settled != nil || snap.SettledOrder != nil {
		t.Fatalf("nil.Snapshot = %+v, want zero", snap)
	}
	if nilLedger.Total() != 0 || nilLedger.Held() != 0 || nilLedger.Spent() != 0 ||
		nilLedger.Available() != 0 || nilLedger.SettledCount() != 0 || nilLedger.MaxSettledOps() != 0 {
		t.Fatal("nil getters returned nonzero")
	}

	if _, err := budget.NewBudgetLedger(-1); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("NewBudgetLedger(-1) err=%v, want ErrInvalidBudget", err)
	}
	if _, err := budget.NewBoundedBudgetLedger(100, 0); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("NewBoundedBudgetLedger(100, 0) err=%v, want ErrInvalidBudget", err)
	}
	if _, err := budget.NewBoundedBudgetLedger(100, budget.DefaultMaxSettledOps+1); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("NewBoundedBudgetLedger(100, cap+1) err=%v, want ErrInvalidBudget", err)
	}

	l, err := budget.NewBudgetLedger(100)
	if err != nil {
		t.Fatal(err)
	}
	assertConserved(t, l, 100, 0, 0)

	// Invalid Reserve inputs fail closed without changing totals.
	for _, bad := range []struct {
		id   string
		cost int64
	}{
		{"", 10},
		{"   ", 10},
		{strings.Repeat("a", 513), 10},
		{"bad-\xff", 10},
		{"op-zero", 0},
		{"op-neg", -5},
	} {
		if err := l.Reserve(bad.id, bad.cost); !errors.Is(err, budget.ErrInvalidBudget) {
			t.Fatalf("Reserve(%q, %d) err=%v, want ErrInvalidBudget", bad.id, bad.cost, err)
		}
	}
	assertConserved(t, l, 100, 0, 0)

	if err := l.Reserve("op-a", 40); err != nil {
		t.Fatal(err)
	}
	assertConserved(t, l, 100, 40, 0)
	if err := l.Reserve("op-a", 10); !errors.Is(err, budget.ErrReservationExists) {
		t.Fatalf("duplicate Reserve err=%v, want ErrReservationExists", err)
	}
	if err := l.Reserve("op-over", 61); !errors.Is(err, budget.ErrInsufficientBudget) {
		t.Fatalf("over-reserve err=%v, want ErrInsufficientBudget", err)
	}
	if err := l.Settle("op-a", 41); !errors.Is(err, budget.ErrBudgetOverrun) {
		t.Fatalf("overrun Settle err=%v, want ErrBudgetOverrun", err)
	}
	if err := l.Settle("op-a", -1); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("negative Settle err=%v, want ErrInvalidBudget", err)
	}
	if err := l.Settle("missing", 1); !errors.Is(err, budget.ErrReservationMissing) {
		t.Fatalf("missing Settle err=%v, want ErrReservationMissing", err)
	}
	assertConserved(t, l, 100, 40, 0)

	if err := l.Settle("op-a", 25); err != nil {
		t.Fatal(err)
	}
	assertConserved(t, l, 100, 0, 25)
	if err := l.Reserve("op-a", 5); !errors.Is(err, budget.ErrReservationExists) {
		t.Fatalf("re-reserve settled op err=%v, want ErrReservationExists", err)
	}

	if err := l.Reserve("op-unused", 30); err != nil {
		t.Fatal(err)
	}
	assertConserved(t, l, 100, 30, 25)
	if err := l.Release("op-unused"); err != nil {
		t.Fatal(err)
	}
	assertConserved(t, l, 100, 0, 25)
	if err := l.Release("op-unused"); !errors.Is(err, budget.ErrReservationMissing) {
		t.Fatalf("double Release err=%v, want ErrReservationMissing", err)
	}
}

func TestBoundedFIFOEvictionAndConcurrency(t *testing.T) {
	l, err := budget.NewBoundedBudgetLedger(1000, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("active-hold", 50); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"z-1", "a-2", "m-3", "b-4", "c-5"} {
		if err := l.Reserve(id, 10); err != nil {
			t.Fatal(err)
		}
		if err := l.Settle(id, 7); err != nil {
			t.Fatal(err)
		}
	}
	assertConserved(t, l, 1000, 50, 35)
	if l.SettledCount() != 3 {
		t.Fatalf("SettledCount = %d, want 3", l.SettledCount())
	}
	// Failed settle at capacity must NOT evict oldest retained settled ID ("m-3").
	if err := l.Settle("active-hold", 51); !errors.Is(err, budget.ErrBudgetOverrun) {
		t.Fatalf("overrun err=%v, want ErrBudgetOverrun", err)
	}
	snap := l.Snapshot()
	if !slices.Equal(snap.SettledOrder, []string{"m-3", "b-4", "c-5"}) {
		t.Fatalf("SettledOrder = %v, want [m-3 b-4 c-5]", snap.SettledOrder)
	}

	// Concurrent Reserve/Settle/Release + readers under -race.
	cl, err := budget.NewBudgetLedger(500)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("worker-%d", i)
			if err := cl.Reserve(id, 5); err != nil {
				t.Errorf("reserve %s: %v", id, err)
				return
			}
			snap := cl.Snapshot()
			if snap.Held < 0 || snap.Spent < 0 || snap.Held+snap.Spent > snap.Total {
				t.Errorf("atomic snapshot conservation broken mid-flight: %+v", snap)
			}
			if i%2 == 0 {
				if err := cl.Settle(id, 3); err != nil {
					t.Errorf("settle %s: %v", id, err)
				}
			} else {
				if err := cl.Release(id); err != nil {
					t.Errorf("release %s: %v", id, err)
				}
			}
		}(i)
	}
	wg.Wait()
	assertConserved(t, cl, 500, 0, 16*3)
}

func TestSentinelErrorIdentityBidirectional(t *testing.T) {
	pairs := []struct {
		name      string
		materErr  error
		budgetErr error
	}{
		{"ErrInvalidBudget", mater.ErrInvalidBudget, budget.ErrInvalidBudget},
		{"ErrInsufficientBudget", mater.ErrInsufficientBudget, budget.ErrInsufficientBudget},
		{"ErrReservationExists", mater.ErrReservationExists, budget.ErrReservationExists},
		{"ErrReservationMissing", mater.ErrReservationMissing, budget.ErrReservationMissing},
		{"ErrBudgetOverrun", mater.ErrBudgetOverrun, budget.ErrBudgetOverrun},
	}

	for _, p := range pairs {
		if p.materErr != p.budgetErr {
			t.Fatalf("%s pointer identity mismatch: mater=%p budget=%p", p.name, p.materErr, p.budgetErr)
		}
		if !errors.Is(p.materErr, p.budgetErr) || !errors.Is(p.budgetErr, p.materErr) {
			t.Fatalf("%s bidirectional errors.Is failed", p.name)
		}
	}

	// Verify live returned errors from both mater.* and budget.* match both sentinels.
	ml, _ := mater.NewBudgetLedger(50)
	bl, _ := budget.NewBudgetLedger(50)
	_ = ml.Reserve("held", 30)
	_ = bl.Reserve("held", 30)
	_ = ml.Reserve("done", 10)
	_ = bl.Reserve("done", 10)
	_ = ml.Settle("done", 5)
	_ = bl.Settle("done", 5)

	checks := []struct {
		name    string
		errM    error
		errB    error
		targetM error
		targetB error
	}{
		{
			name:    "invalid",
			errM:    ml.Reserve("", 5),
			errB:    bl.Reserve("", 5),
			targetM: mater.ErrInvalidBudget,
			targetB: budget.ErrInvalidBudget,
		},
		{
			name:    "insufficient",
			errM:    ml.Reserve("big", 100),
			errB:    bl.Reserve("big", 100),
			targetM: mater.ErrInsufficientBudget,
			targetB: budget.ErrInsufficientBudget,
		},
		{
			name:    "exists_held",
			errM:    ml.Reserve("held", 5),
			errB:    bl.Reserve("held", 5),
			targetM: mater.ErrReservationExists,
			targetB: budget.ErrReservationExists,
		},
		{
			name:    "exists_settled",
			errM:    ml.Reserve("done", 5),
			errB:    bl.Reserve("done", 5),
			targetM: mater.ErrReservationExists,
			targetB: budget.ErrReservationExists,
		},
		{
			name:    "missing",
			errM:    ml.Release("nope"),
			errB:    bl.Release("nope"),
			targetM: mater.ErrReservationMissing,
			targetB: budget.ErrReservationMissing,
		},
		{
			name:    "overrun",
			errM:    ml.Settle("held", 31),
			errB:    bl.Settle("held", 31),
			targetM: mater.ErrBudgetOverrun,
			targetB: budget.ErrBudgetOverrun,
		},
	}

	for _, tc := range checks {
		if !errors.Is(tc.errM, tc.targetB) || !errors.Is(tc.errM, tc.targetM) {
			t.Fatalf("%s mater error %v failed bidirectional match", tc.name, tc.errM)
		}
		if !errors.Is(tc.errB, tc.targetM) || !errors.Is(tc.errB, tc.targetB) {
			t.Fatalf("%s budget error %v failed bidirectional match", tc.name, tc.errB)
		}
	}
}

func TestHostTerminalReplayOutlivesLedgerCacheEviction(t *testing.T) {
	// BudgetLedger retains only MaxSettledOps settled IDs in its bounded FIFO cache.
	// Once op-1 is evicted, BudgetLedger itself intentionally no longer remembers op-1,
	// so relying on BudgetLedger alone for terminal deduplication would allow double-charge.
	rawLedger, err := budget.NewBoundedBudgetLedger(100, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"op-1", "op-2", "op-3"} {
		if err := rawLedger.Reserve(id, 10); err != nil {
			t.Fatal(err)
		}
		if err := rawLedger.Settle(id, 10); err != nil {
			t.Fatal(err)
		}
	}
	// op-1 was evicted from the bounded cache (retained: op-2, op-3).
	if err := rawLedger.Reserve("op-1", 10); err != nil {
		t.Fatalf("expected evicted op-1 to be absent from bounded ledger cache, got err=%v", err)
	}

	// Compliant host maintains one durable terminal operation record (single source of
	// truth outside BudgetLedger) and checks it BEFORE Reserve, surviving both cache
	// eviction and snapshot restart without duplicating terminal IDs inside BudgetLedger.
	type hostState struct {
		terminalOps map[string]int64
		ledger      *budget.BudgetLedger
	}
	executeOp := func(h *hostState, opID string, cost int64) (replayed bool, err error) {
		if _, terminal := h.terminalOps[opID]; terminal {
			return true, nil
		}
		if err := h.ledger.Reserve(opID, cost); err != nil {
			return false, err
		}
		if err := h.ledger.Settle(opID, cost); err != nil {
			return false, err
		}
		h.terminalOps[opID] = cost
		return false, nil
	}

	l, err := budget.NewBoundedBudgetLedger(100, 2)
	if err != nil {
		t.Fatal(err)
	}
	host := &hostState{
		terminalOps: make(map[string]int64),
		ledger:      l,
	}
	for _, id := range []string{"op-1", "op-2", "op-3"} {
		replayed, err := executeOp(host, id, 10)
		if err != nil || replayed {
			t.Fatalf("initial executeOp(%s): replayed=%v err=%v", id, replayed, err)
		}
	}
	// Simulate crash + restart from durable snapshot + durable terminal op log.
	snapBytes, err := json.Marshal(host.ledger.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var decoded budget.BudgetLedgerSnapshot
	if err := json.Unmarshal(snapBytes, &decoded); err != nil {
		t.Fatal(err)
	}
	reopened, err := budget.RestoreBudgetLedger(decoded)
	if err != nil {
		t.Fatal(err)
	}
	host.ledger = reopened

	// Replaying evicted op-1 must be caught by host terminal records without double-spending.
	replayed, err := executeOp(host, "op-1", 10)
	if err != nil || !replayed {
		t.Fatalf("replayed evicted op-1 after restart: replayed=%v err=%v, want replayed=true nil", replayed, err)
	}
	assertConserved(t, host.ledger, 100, 0, 30)
}

func TestReflectionPkgPathAndByteIdenticalJSON(t *testing.T) {
	// Type aliases preserve exact Go type identity while shifting PkgPath to mater/budget.
	if reflect.TypeFor[mater.BudgetLedger]() != reflect.TypeFor[budget.BudgetLedger]() {
		t.Fatal("mater.BudgetLedger is not identical to budget.BudgetLedger")
	}
	if reflect.TypeFor[mater.BudgetLedgerSnapshot]() != reflect.TypeFor[budget.BudgetLedgerSnapshot]() {
		t.Fatal("mater.BudgetLedgerSnapshot is not identical to budget.BudgetLedgerSnapshot")
	}
	if got := reflect.TypeFor[mater.BudgetLedger]().PkgPath(); got != "github.com/WillBeebe/mater/budget" {
		t.Fatalf("BudgetLedger.PkgPath() = %q, want github.com/WillBeebe/mater/budget", got)
	}
	if got := reflect.TypeFor[mater.BudgetLedgerSnapshot]().PkgPath(); got != "github.com/WillBeebe/mater/budget" {
		t.Fatalf("BudgetLedgerSnapshot.PkgPath() = %q, want github.com/WillBeebe/mater/budget", got)
	}
	if got := reflect.TypeFor[mater.BudgetLedger]().Name(); got != "BudgetLedger" {
		t.Fatalf("BudgetLedger.Name() = %q, want BudgetLedger", got)
	}
	if got := reflect.TypeFor[mater.BudgetLedgerSnapshot]().Name(); got != "BudgetLedgerSnapshot" {
		t.Fatalf("BudgetLedgerSnapshot.Name() = %q, want BudgetLedgerSnapshot", got)
	}

	// Verify encoding/json output is byte-identical between root alias and budget package.
	ml, err := mater.NewBoundedBudgetLedger(500, 2)
	if err != nil {
		t.Fatal(err)
	}
	bl, err := budget.NewBoundedBudgetLedger(500, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range []func(*budget.BudgetLedger){
		func(l *budget.BudgetLedger) {
			_ = l.Reserve("op-1", 40)
			_ = l.Settle("op-1", 30)
			_ = l.Reserve("op-2", 50)
		},
	} {
		fn(ml)
		fn(bl)
	}
	mj, err := json.Marshal(ml.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	bj, err := json.Marshal(bl.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mj, bj) {
		t.Fatalf("JSON output differed:\nmater:  %s\nbudget: %s", mj, bj)
	}
}
