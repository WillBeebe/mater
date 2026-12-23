package mater_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/mater"
)

func TestTupleDigest(t *testing.T) {
	d1 := mater.TupleDigest("op/v1", "a:b", "c")
	d2 := mater.TupleDigest("op/v1", "a", "b:c")
	d3 := mater.TupleDigest("op/v2", "a:b", "c")
	if d1 == "" || d1 == d2 || d1 == d3 {
		t.Fatalf("tuple collision or empty digest: d1=%s d2=%s d3=%s", d1, d2, d3)
	}
	if mater.TupleDigest("op/v1") != mater.TupleDigest("op/v1", []string{}...) {
		t.Fatal("nil and empty variadic slice differed")
	}
	if mater.TupleDigest("op/v1") == mater.TupleDigest("op/v1", "") {
		t.Fatal("empty tuple collided with single empty field")
	}
}

func TestRequestReplayAndKeys(t *testing.T) {
	key := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "req-1"}
	if err := key.Validate(); err != nil || key.Digest() == "" {
		t.Fatalf("valid key failed: err=%v digest=%q", err, key.Digest())
	}
	badKey := key
	badKey.RequestID = ""
	if err := badKey.Validate(); err == nil {
		t.Fatal("accepted empty RequestID")
	}

	b := mater.RequestBinding{
		Destination:  "room-alpha",
		Conversation: "conv-1",
		Purpose:      "inspect",
		BodyDigest:   "sha256:111",
	}
	if err := b.Validate(); err != nil || b.Digest() == "" {
		t.Fatalf("valid binding failed: err=%v", err)
	}
	if got := mater.CheckRequestReplay(nil, b); got != mater.ReplayNew {
		t.Fatalf("got %q, want %q", got, mater.ReplayNew)
	}
	if got := mater.CheckRequestReplay(&b, b); got != mater.ReplayIdentical {
		t.Fatalf("got %q, want %q", got, mater.ReplayIdentical)
	}

	for name, mutate := range map[string]func(*mater.RequestBinding){
		"destination":  func(x *mater.RequestBinding) { x.Destination = "room-beta" },
		"conversation": func(x *mater.RequestBinding) { x.Conversation = "conv-2" },
		"purpose":      func(x *mater.RequestBinding) { x.Purpose = "publish" },
		"body_digest":  func(x *mater.RequestBinding) { x.BodyDigest = "sha256:222" },
		"empty_new":    func(x *mater.RequestBinding) { *x = mater.RequestBinding{} },
	} {
		t.Run(name, func(t *testing.T) {
			mod := b
			mutate(&mod)
			if got := mater.CheckRequestReplay(&b, mod); got != mater.ReplayConflict {
				t.Fatalf("got %q, want %q", got, mater.ReplayConflict)
			}
		})
	}
	if got := mater.CheckRequestReplay(nil, mater.RequestBinding{}); got != mater.ReplayConflict {
		t.Fatalf("empty incoming without existing: got %q, want conflict", got)
	}
	if got := mater.CheckRequestReplay(nil, mater.RequestBinding{Destination: "   "}); got != mater.ReplayConflict {
		t.Fatalf("whitespace-only incoming without existing: got %q, want conflict", got)
	}
}

func TestDecisionKeyAndOperationID(t *testing.T) {
	g1 := mater.Guard{
		Owner:    mater.Owner{Scope: scope, Epoch: 1},
		Revision: 10,
		Trigger:  "evt-1",
		Version:  "pin-a",
		Step:     3,
	}
	g2 := mater.Guard{
		Owner:    mater.Owner{Scope: scope, Epoch: 9},
		Revision: 99,
		Trigger:  "evt-1",
		Version:  "pin-a",
		Step:     3,
	}
	dk1 := mater.DecisionKeyFromGuard(g1)
	dk2 := mater.DecisionKeyFromGuard(g2)
	if err := dk1.Validate(); err != nil {
		t.Fatal(err)
	}
	if dk1.Digest() != dk2.Digest() {
		t.Fatal("decision key depended on transient epoch/revision")
	}

	opA := mater.OperationID(dk1.Digest(), "slot-a")
	opB := mater.OperationID(dk1.Digest(), "slot-b")
	if opA == "" || opB == "" || opA == opB {
		t.Fatalf("bad operation IDs: a=%q b=%q", opA, opB)
	}
	if mater.OperationID("", "slot-a") != "" || mater.OperationID(dk1.Digest(), " ") != "" {
		t.Fatal("empty decision or slot produced non-empty OperationID")
	}
}

func TestValidateFence(t *testing.T) {
	expected := mater.Fence{OwnerEpoch: 2, Revision: 5, TaskGeneration: 3}
	if err := mater.ValidateFence(expected, expected); err != nil {
		t.Fatalf("matching fence failed: %v", err)
	}
	noTask := mater.Fence{OwnerEpoch: 1, Revision: 0, TaskGeneration: 0}
	if err := mater.ValidateFence(noTask, noTask); err != nil {
		t.Fatalf("matching zero-task fence failed: %v", err)
	}

	for name, actual := range map[string]struct {
		fence mater.Fence
		want  error
	}{
		"zero_epoch":      {mater.Fence{OwnerEpoch: 0, Revision: 5, TaskGeneration: 3}, mater.ErrInvalidFence},
		"stale_epoch":     {mater.Fence{OwnerEpoch: 1, Revision: 5, TaskGeneration: 3}, mater.ErrStaleFence},
		"stale_revision":  {mater.Fence{OwnerEpoch: 2, Revision: 4, TaskGeneration: 3}, mater.ErrStaleFence},
		"stale_task_gen":  {mater.Fence{OwnerEpoch: 2, Revision: 5, TaskGeneration: 2}, mater.ErrStaleFence},
		"unexpected_task": {mater.Fence{OwnerEpoch: 2, Revision: 5, TaskGeneration: 4}, mater.ErrStaleFence},
	} {
		t.Run(name, func(t *testing.T) {
			err := mater.ValidateFence(expected, actual.fence)
			if !errors.Is(err, actual.want) {
				t.Fatalf("err=%v, want %v", err, actual.want)
			}
		})
	}
}

func TestBudgetLedger(t *testing.T) {
	if _, err := mater.NewBudgetLedger(-1); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("negative total accepted: %v", err)
	}
	l, err := mater.NewBudgetLedger(100)
	if err != nil {
		t.Fatal(err)
	}
	if l.Total() != 100 || l.Available() != 100 || l.Held() != 0 {
		t.Fatalf("unexpected initial ledger: total=%d avail=%d held=%d", l.Total(), l.Available(), l.Held())
	}

	if err := l.Reserve("op-1", 40); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-1", 40); !errors.Is(err, mater.ErrReservationExists) {
		t.Fatalf("duplicate reserve: %v", err)
	}
	if err := l.Reserve("op-2", 70); !errors.Is(err, mater.ErrInsufficientBudget) {
		t.Fatalf("over-reserve: %v", err)
	}
	if l.Held() != 40 || l.Available() != 60 {
		t.Fatalf("after reserve: held=%d avail=%d", l.Held(), l.Available())
	}

	if err := l.Settle("op-1", 45); !errors.Is(err, mater.ErrBudgetOverrun) {
		t.Fatalf("overrun settle accepted: %v", err)
	}
	if err := l.Settle("op-1", 25); err != nil {
		t.Fatal(err)
	}
	if l.Held() != 0 || l.Available() != 75 || l.Spent() != 25 || l.Total() != 100 {
		t.Fatalf("after settle: held=%d avail=%d spent=%d total=%d", l.Held(), l.Available(), l.Spent(), l.Total())
	}
	if err := l.Reserve("op-1", 10); !errors.Is(err, mater.ErrReservationExists) {
		t.Fatalf("re-reserved settled op: %v", err)
	}

	if err := l.Reserve("op-unused", 30); err != nil {
		t.Fatal(err)
	}
	if err := l.Release("op-unused"); err != nil {
		t.Fatal(err)
	}
	if l.Held() != 0 || l.Available() != 75 {
		t.Fatalf("after release: held=%d avail=%d", l.Held(), l.Available())
	}
	if err := l.Release("op-unused"); !errors.Is(err, mater.ErrReservationMissing) {
		t.Fatalf("double release: %v", err)
	}

	// Race-check concurrent Reserve/Settle/Release across distinct ops.
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("worker-%d", i)
			if err := l.Reserve(id, 3); err != nil {
				t.Errorf("reserve %s: %v", id, err)
				return
			}
			if i%2 == 0 {
				if err := l.Settle(id, 2); err != nil {
					t.Errorf("settle %s: %v", id, err)
				}
			} else {
				if err := l.Release(id); err != nil {
					t.Errorf("release %s: %v", id, err)
				}
			}
		}(i)
	}
	wg.Wait()
	if l.Held() != 0 || l.Spent() != 45 || l.Available() != 55 {
		t.Fatalf("concurrent end state: held=%d spent=%d avail=%d", l.Held(), l.Spent(), l.Available())
	}
}

func TestBudgetLedgerSnapshotRestoreAndCrashBoundaries(t *testing.T) {
	l, err := mater.NewBoundedBudgetLedger(100, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-1", 30); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle("op-1", 20); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-2", 25); err != nil {
		t.Fatal(err)
	}

	// Capture state before an in-flight mutation, mutate, simulate persistence
	// failure before visibility, and verify Restore rolls back cleanly.
	preSnap := l.Snapshot()
	if err := l.Settle("op-2", 15); err != nil {
		t.Fatal(err)
	}
	if l.Spent() != 35 || l.Held() != 0 {
		t.Fatalf("post-settle state unexpected: spent=%d held=%d", l.Spent(), l.Held())
	}
	if err := l.Restore(preSnap); err != nil {
		t.Fatalf("Restore(preSnap): %v", err)
	}
	if l.Total() != 100 || l.Spent() != 20 || l.Held() != 25 || l.Available() != 55 || l.SettledCount() != 1 {
		t.Fatalf("rollback mismatch: total=%d spent=%d held=%d avail=%d settled=%d",
			l.Total(), l.Spent(), l.Held(), l.Available(), l.SettledCount())
	}

	// Mutating returned snapshot must not affect ledger.
	preSnap.Holds["op-2"] = 999
	preSnap.Settled["op-1"] = 999
	preSnap.SettledOrder[0] = "tampered"
	if l.Held() != 25 || l.Spent() != 20 {
		t.Fatalf("snapshot mutation leaked into ledger: held=%d spent=%d", l.Held(), l.Spent())
	}

	// Simulate persistence succeeding after mutation -> JSON round-trip -> fresh
	// RestoreBudgetLedger after crash recovery.
	if err := l.Settle("op-2", 15); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-3", 10); err != nil {
		t.Fatal(err)
	}
	postSnap := l.Snapshot()
	raw, err := json.Marshal(postSnap)
	if err != nil {
		t.Fatalf("Marshal snapshot: %v", err)
	}
	var decoded mater.BudgetLedgerSnapshot
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal snapshot: %v", err)
	}
	restored, err := mater.RestoreBudgetLedger(decoded)
	if err != nil {
		t.Fatalf("RestoreBudgetLedger: %v", err)
	}
	if restored.Total() != 100 || restored.Spent() != 35 || restored.Held() != 10 || restored.Available() != 55 || restored.MaxSettledOps() != 4 {
		t.Fatalf("restored mismatch: total=%d spent=%d held=%d avail=%d max=%d",
			restored.Total(), restored.Spent(), restored.Held(), restored.Available(), restored.MaxSettledOps())
	}
	if err := restored.Reserve("op-2", 5); !errors.Is(err, mater.ErrReservationExists) {
		t.Fatalf("restored settled op re-reserved: %v", err)
	}
	if err := restored.Reserve("op-3", 5); !errors.Is(err, mater.ErrReservationExists) {
		t.Fatalf("restored held op re-reserved: %v", err)
	}
	if err := restored.Settle("op-3", 7); err != nil {
		t.Fatalf("settle restored hold: %v", err)
	}
	if restored.Spent() != 42 || restored.Held() != 0 || restored.Available() != 58 {
		t.Fatalf("post-restore settle state bad: spent=%d held=%d avail=%d", restored.Spent(), restored.Held(), restored.Available())
	}

	// Corrupt snapshots must fail closed and leave restored untouched.
	good := restored.Snapshot()
	for name, tc := range map[string]struct {
		mutate func(*mater.BudgetLedgerSnapshot)
		want   error
	}{
		"negative_total": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.Total = -1 },
			want:   mater.ErrInvalidBudget,
		},
		"conservation_overflow": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.Spent = 95; s.Held = 10; s.Holds = map[string]int64{"x": 10} },
			want:   mater.ErrInvalidBudget,
		},
		"holds_sum_mismatch": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.Held = 10; s.Holds = map[string]int64{"x": 5} },
			want:   mater.ErrInvalidBudget,
		},
		"overlap_hold_and_settled": {
			mutate: func(s *mater.BudgetLedgerSnapshot) {
				s.Held = 5
				s.Holds = map[string]int64{"op-1": 5}
			},
			want: mater.ErrReservationExists,
		},
		"settled_sum_exceeds_spent": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.Spent = 1 },
			want:   mater.ErrInvalidBudget,
		},
		"settled_exceeds_max": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.MaxSettledOps = 1 },
			want:   mater.ErrInvalidBudget,
		},
		"unknown_settled_order": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.SettledOrder = append(slices.Clone(s.SettledOrder), "ghost") },
			want:   mater.ErrInvalidBudget,
		},
		"duplicate_settled_order": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.SettledOrder = []string{"op-1", "op-1"} },
			want:   mater.ErrInvalidBudget,
		},
		"invalid_max_settled_neg": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.MaxSettledOps = -1 },
			want:   mater.ErrInvalidBudget,
		},
		"invalid_max_settled_over": {
			mutate: func(s *mater.BudgetLedgerSnapshot) { s.MaxSettledOps = mater.DefaultMaxSettledOps + 1 },
			want:   mater.ErrInvalidBudget,
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := restored.Snapshot()
			tc.mutate(&bad)
			if err := restored.Restore(bad); !errors.Is(err, tc.want) {
				t.Fatalf("Restore(%s) err=%v, want %v", name, err, tc.want)
			}
			after := restored.Snapshot()
			if after.Total != good.Total || after.Spent != good.Spent || after.Held != good.Held || len(after.Settled) != len(good.Settled) {
				t.Fatalf("failed Restore(%s) mutated ledger: got %+v, want %+v", name, after, good)
			}
		})
	}
}

func TestBudgetLedgerBoundedSettledEviction(t *testing.T) {
	if _, err := mater.NewBoundedBudgetLedger(100, 0); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("zero maxSettledOps accepted: %v", err)
	}
	if _, err := mater.NewBoundedBudgetLedger(100, mater.DefaultMaxSettledOps+1); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("oversized maxSettledOps accepted: %v", err)
	}

	l, err := mater.NewBoundedBudgetLedger(1000, 3)
	if err != nil {
		t.Fatal(err)
	}
	// Keep an active hold across evictions; holds must never be evicted.
	if err := l.Reserve("active-hold", 50); err != nil {
		t.Fatal(err)
	}
	// Use non-lexicographic names to prove FIFO eviction order is respected.
	names := []string{"z-1", "a-2", "m-3", "b-4", "c-5"}
	for _, id := range names {
		if err := l.Reserve(id, 10); err != nil {
			t.Fatalf("reserve %s: %v", id, err)
		}
		if err := l.Settle(id, 7); err != nil {
			t.Fatalf("settle %s: %v", id, err)
		}
	}
	if l.SettledCount() != 3 || l.Spent() != 35 || l.Held() != 50 || l.Available() != 915 {
		t.Fatalf("bounded state bad: settled=%d spent=%d held=%d avail=%d",
			l.SettledCount(), l.Spent(), l.Held(), l.Available())
	}

	// Failed settle at capacity must NOT evict oldest retained settled op ("m-3").
	if err := l.Settle("active-hold", 999); !errors.Is(err, mater.ErrBudgetOverrun) {
		t.Fatalf("overrun settle err=%v", err)
	}
	if err := l.Settle("missing-op", 1); !errors.Is(err, mater.ErrReservationMissing) {
		t.Fatalf("missing settle err=%v", err)
	}
	snap := l.Snapshot()
	if !slices.Equal(snap.SettledOrder, []string{"m-3", "b-4", "c-5"}) {
		t.Fatalf("settled order=%v, want [m-3 b-4 c-5]", snap.SettledOrder)
	}

	// Restore preserves FIFO eviction order and allows spent > sum(retained settled).
	restored, err := mater.RestoreBudgetLedger(snap)
	if err != nil {
		t.Fatalf("RestoreBudgetLedger after eviction: %v", err)
	}
	if err := restored.Settle("active-hold", 40); err != nil {
		t.Fatalf("settle active-hold after restore: %v", err)
	}
	afterSnap := restored.Snapshot()
	if !slices.Equal(afterSnap.SettledOrder, []string{"b-4", "c-5", "active-hold"}) {
		t.Fatalf("post-restore FIFO order=%v, want [b-4 c-5 active-hold]", afterSnap.SettledOrder)
	}
	if restored.Spent() != 75 || restored.Held() != 0 || restored.Available() != 925 {
		t.Fatalf("post-restore conservation violated: spent=%d held=%d avail=%d",
			restored.Spent(), restored.Held(), restored.Available())
	}

	// Crossing the default 4096 Fari policy map bound must succeed with exact conservation.
	large, err := mater.NewBudgetLedger(10000)
	if err != nil {
		t.Fatal(err)
	}
	const totalOps = mater.DefaultMaxSettledOps + 12
	for i := range totalOps {
		id := fmt.Sprintf("op-%05d", i)
		if err := large.Reserve(id, 2); err != nil {
			t.Fatalf("reserve %s: %v", id, err)
		}
		if err := large.Settle(id, 1); err != nil {
			t.Fatalf("settle %s: %v", id, err)
		}
	}
	if large.SettledCount() != mater.DefaultMaxSettledOps || large.Spent() != totalOps || large.Held() != 0 || large.Available() != 10000-totalOps {
		t.Fatalf("over-4096 ledger bad: settled=%d spent=%d held=%d avail=%d",
			large.SettledCount(), large.Spent(), large.Held(), large.Available())
	}
}
