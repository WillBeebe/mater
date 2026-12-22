package mater_test

import (
	"errors"
	"fmt"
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
