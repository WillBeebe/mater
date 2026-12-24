package contracttest

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest/internal/faricontract"
)

func checkVerdict(t *testing.T, id string, v faricontract.ContractVerdict, err error, detail ...any) {
	t.Helper()
	if err != nil || !v.Ok {
		if len(detail) > 0 {
			t.Fatalf("%s: %s (err=%v, got=%+v)", id, v.Message, err, detail)
		}
		t.Fatalf("%s: %s (err=%v)", id, v.Message, err)
	}
}

// OperationHarness lets an embedding host substitute its own durable boundary
// or ObligationHost implementations for O01-O12. Any nil field defaults to
// Mater's core primitives and reference obligation host.
type OperationHarness struct {
	NewObligationHost func(t *testing.T, limits mater.Limits) ObligationHost
	CheckReplay       func(existing *mater.RequestBinding, incoming mater.RequestBinding) mater.RequestReplayVerdict
	ValidateFence     func(expected, actual mater.Fence) error
	NewBudgetLedger   func(total int64) (*mater.BudgetLedger, error)
	NarrowGrant       func(admitted, current []string) []string
}

// Operations runs the 12 operation, boundary, and policy conformance checks (O01-O12).
func Operations(t *testing.T, h OperationHarness) {
	t.Helper()

	checkReplay := h.CheckReplay
	if checkReplay == nil {
		checkReplay = mater.CheckRequestReplay
	}
	validateFence := h.ValidateFence
	if validateFence == nil {
		validateFence = mater.ValidateFence
	}
	newLedger := h.NewBudgetLedger
	if newLedger == nil {
		newLedger = mater.NewBudgetLedger
	}
	narrowGrant := h.NarrowGrant
	if narrowGrant == nil {
		narrowGrant = mater.NarrowGrant
	}
	makeHost := func(t *testing.T, limits mater.Limits) ObligationHost {
		if h.NewObligationHost != nil {
			return h.NewObligationHost(t, limits)
		}
		return newRefQueueHost()
	}

	opScope := mater.Scope{Tenant: "conformance", Application: "ops", Subject: "seat-a", Kind: mater.Obligation}
	baseLimits := mater.Limits{
		MaxItems:     16,
		MaxBytes:     256,
		PassTimeout:  2 * time.Second,
		Reconcile:    40 * time.Millisecond,
		Yield:        2 * time.Millisecond,
		StaleRetries: 1,
	}
	mustOK := func(t *testing.T, msg string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
	}
	mustNew := func(t *testing.T, msg string, q ObligationHost, dec func([]int) ([]int, error)) mater.Ada {
		t.Helper()
		if dec == nil {
			dec = func(in []int) ([]int, error) { return slices.Clone(in), nil }
		}
		a, err := mater.New(opScope, q, dec, baseLimits)
		mustOK(t, msg, err)
		return a
	}
	runAsync := func(t *testing.T, a mater.Ada) <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- a.Run(t.Context()) }()
		return ch
	}

	t.Run("O01", func(t *testing.T) {
		key := mater.RequestKey{Scope: opScope, AuthSource: "peer-a", RequestID: "req-1"}
		orig := mater.RequestBinding{Destination: "room-alpha", Conversation: "conv-1", Purpose: "review", BodyDigest: "sha256:body-1"}
		altered := orig
		altered.BodyDigest = "sha256:body-2"
		v, err := faricontract.TryVerifyO01ReplayVerdicts(
			key.Validate() == nil, key.Digest() != "",
			string(checkReplay(nil, orig)), string(checkReplay(&orig, orig)),
			string(checkReplay(&orig, altered)), string(checkReplay(nil, mater.RequestBinding{Destination: "  "})),
		)
		checkVerdict(t, "O01", v, err)
	})

	t.Run("O02", func(t *testing.T) {
		dk1 := mater.DecisionKeyFromGuard(mater.Guard{Owner: mater.Owner{Scope: opScope, Epoch: 1}, Revision: 4, Trigger: "trig-1", Version: "pin-1", Step: 2})
		dk2 := mater.DecisionKeyFromGuard(mater.Guard{Owner: mater.Owner{Scope: opScope, Epoch: 9}, Revision: 40, Trigger: "trig-1", Version: "pin-1", Step: 2})
		d1, d2 := dk1.Digest(), dk2.Digest()
		v, err := faricontract.TryVerifyO02DecisionKeys(dk1.Validate() == nil, d1, d2, mater.OperationID(d1, "slot-a"), mater.OperationID(d1, "slot-b"), mater.OperationID("", "slot-a"), mater.OperationID(d1, ""))
		checkVerdict(t, "O02", v, err)
	})

	t.Run("O03", func(t *testing.T) {
		v, err := faricontract.TryVerifyO03TupleDigests(mater.TupleDigest("op/v1", "x:y", "z"), mater.TupleDigest("op/v1", "x", "y:z"), mater.TupleDigest("op/v2", "x:y", "z"), mater.TupleDigest("op/v1"), mater.TupleDigest("op/v1", ""))
		checkVerdict(t, "O03", v, err)
	})
	t.Run("O04", func(t *testing.T) {
		exp := mater.Fence{OwnerEpoch: 3, Revision: 7, TaskGeneration: 2}
		v, err := faricontract.TryVerifyO04FenceOutcomes(
			validateFence(exp, exp) == nil,
			errors.Is(validateFence(exp, mater.Fence{OwnerEpoch: 0, Revision: 7, TaskGeneration: 2}), mater.ErrInvalidFence),
			errors.Is(validateFence(exp, mater.Fence{OwnerEpoch: 2, Revision: 7, TaskGeneration: 2}), mater.ErrStaleFence),
			errors.Is(validateFence(exp, mater.Fence{OwnerEpoch: 3, Revision: 6, TaskGeneration: 2}), mater.ErrStaleFence),
			errors.Is(validateFence(exp, mater.Fence{OwnerEpoch: 3, Revision: 7, TaskGeneration: 1}), mater.ErrStaleFence),
		)
		checkVerdict(t, "O04", v, err)
	})
	t.Run("O05", func(t *testing.T) {
		l, err := newLedger(100)
		mustOK(t, "O05: NewBudgetLedger", err)
		mustOK(t, "O05: Reserve", l.Reserve("op-a", 40))
		if err := l.Reserve("op-over", 61); !errors.Is(err, mater.ErrInsufficientBudget) {
			t.Fatalf("O05: over-reserve err=%v, want ErrInsufficientBudget", err)
		}
		if err := l.Settle("op-a", 41); !errors.Is(err, mater.ErrBudgetOverrun) {
			t.Fatalf("O05: overrun settle err=%v, want ErrBudgetOverrun", err)
		}
		mustOK(t, "O05: Settle", l.Settle("op-a", 25))
		v1, verr1 := faricontract.TryVerifyO05Ledger(l.Total(), l.Held(), l.Spent(), l.Available(), 100, 0, 25)
		checkVerdict(t, "O05", v1, verr1, l.Total(), l.Held(), l.Spent(), l.Available())
		if err := l.Reserve("op-a", 5); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("O05: re-reserve settled op err=%v", err)
		}
		mustOK(t, "O05: Reserve unused", l.Reserve("op-unused", 30))
		mustOK(t, "O05: Release", l.Release("op-unused"))
		if l.Held() != 0 || l.Available() != 75 {
			t.Fatalf("O05: release failed to restore available: held=%d avail=%d", l.Held(), l.Available())
		}
		snap := l.Snapshot()
		restored, err := mater.RestoreBudgetLedger(snap)
		mustOK(t, "O05: RestoreBudgetLedger", err)
		v2, verr2 := faricontract.TryVerifyO05Ledger(restored.Total(), restored.Held(), restored.Spent(), restored.Available(), 100, 0, 25)
		checkVerdict(t, "O05", v2, verr2, restored.Total(), restored.Spent(), restored.Held(), restored.Available())
		if err := restored.Reserve("op-a", 5); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("O05: restored settled op allowed re-reserve: %v", err)
		}
		badSnap := snap
		badSnap.Spent = badSnap.Total + 1
		if err := restored.Restore(badSnap); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("O05: corrupt snapshot accepted: %v", err)
		}
	})
	t.Run("O06", func(t *testing.T) {
		errLost := errors.New("lost commit ack")
		q := makeHost(t, baseLimits)
		q.Enqueue(42)
		q.SetLoseReply(true, errLost)
		var decisions atomic.Int32
		decide := func(in []int) ([]int, error) { decisions.Add(1); return slices.Clone(in), nil }
		a1 := mustNew(t, "O06: mater.New", q, decide)
		if err := a1.Run(t.Context()); !errors.Is(err, errLost) {
			t.Fatalf("O06: Run err=%v, want %v", err, errLost)
		}
		if err := a1.Run(t.Context()); err == nil {
			t.Fatal("O06: second Run on spent Ada succeeded")
		}
		v1, verr1 := faricontract.TryVerifyO06AmbiguousCommit(int64(q.Attempts()), q.Active(), int64(q.Releases()))
		checkVerdict(t, "O06", v1, verr1, q.Attempts(), q.Active(), q.Releases())

		q.SetLoseReply(false, nil)
		a2 := mustNew(t, "O06: fresh mater.New", q, decide)
		runErr := runAsync(t, a2)
		waitCond(t, 2*time.Second, "O06 fresh recovery ready", func() bool { return a2.State() == mater.StateReady })
		mustOK(t, "O06: drain fresh", a2.Drain(t.Context()))
		mustOK(t, "O06: run fresh", <-runErr)
		v2, verr2 := faricontract.TryVerifyO06Recovery(q.OwnerEpoch(), int64(decisions.Load()), slices.Equal(q.Outbox(), []int{42}))
		checkVerdict(t, "O06", v2, verr2, q.OwnerEpoch(), decisions.Load(), q.Outbox())
	})

	t.Run("O07", func(t *testing.T) {
		q := makeHost(t, baseLimits)
		q.Enqueue(7)
		q.SetStale(true)
		a := mustNew(t, "O07: mater.New", q, nil)
		runErr := runAsync(t, a)

		// StaleRetries=1 allows 2 fast attempts before backing off to Reconcile.
		waitCond(t, 2*time.Second, "O07 fast stale retry budget", func() bool { return q.Attempts() >= 2 })
		time.Sleep(baseLimits.Reconcile / 3)
		attemptsAtPause, outboxAtPause := int64(q.Attempts()), int64(len(q.Outbox()))

		q.SetStale(false)
		waitCond(t, 2*time.Second, "O07 recovery after contention clears", func() bool { return slices.Equal(q.Outbox(), []int{7}) })
		mustOK(t, "O07: drain", a.Drain(t.Context()))
		mustOK(t, "O07: run", <-runErr)
		v, verr := faricontract.TryVerifyO07StaleBackoff(attemptsAtPause, outboxAtPause, slices.Equal(q.Outbox(), []int{7}))
		checkVerdict(t, "O07", v, verr)
	})

	t.Run("O08", func(t *testing.T) {
		q := makeHost(t, baseLimits)
		q.Enqueue(9)
		entered, unblock := make(chan struct{}, 1), make(chan struct{})
		q.SetBlockFirstRead(entered, unblock)

		a := mustNew(t, "O08: mater.New", q, nil)
		runErr := runAsync(t, a)
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("O08: read did not enter")
		}

		shortCtx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer cancel()
		if err := a.Drain(shortCtx); !errors.Is(err, context.DeadlineExceeded) || !q.Active() || a.State() != mater.StateDraining {
			t.Fatalf("O08: premature release on drain timeout: err=%v active=%v state=%v", err, q.Active(), a.State())
		}
		close(unblock)
		mustOK(t, "O08: final drain", a.Drain(t.Context()))
		mustOK(t, "O08: run", <-runErr)
		if v, verr := faricontract.TryVerifyO08Drain(q.Active(), int64(q.Releases()), a.State() == mater.StateStopped); verr != nil || !v.Ok {
			t.Fatalf("O08: post-drain state bad: active=%v releases=%d state=%v", q.Active(), q.Releases(), a.State())
		}

		// Release failure must propagate to both Drain and Run.
		qRel, errRel := makeHost(t, baseLimits), errors.New("checkpoint write failed")
		qRel.SetReleaseErr(errRel)
		aRel := mustNew(t, "O08 release host", qRel, nil)
		relRunErr := runAsync(t, aRel)
		waitCond(t, 2*time.Second, "O08 release host ready", func() bool { return aRel.State() == mater.StateReady })
		if err := aRel.Drain(t.Context()); !errors.Is(err, errRel) {
			t.Fatalf("O08: drain did not receive release error: %v", err)
		}
		if err := <-relRunErr; !errors.Is(err, errRel) {
			t.Fatalf("O08: run did not receive release error: %v", err)
		}
	})

	t.Run("O09", func(t *testing.T) {
		for i := range int64(3) {
			tc, cerr := faricontract.TryO09BadSnapshotCase(i)
			if cerr != nil {
				t.Fatalf("O09 case %d: %v", i, cerr)
			}
			t.Run(tc.Name, func(t *testing.T) {
				q := makeHost(t, baseLimits)
				q.Enqueue(1, 2, 3)
				var readErr error
				if tc.HasReadErr {
					readErr = errors.New("source unavailable")
				}
				q.SetBadSnapshot(tc.WrongOwner, tc.Oversize, readErr)
				var decisions atomic.Int32
				a := mustNew(t, "O09: mater.New", q, func(in []int) ([]int, error) { decisions.Add(1); return in, nil })
				v, verr := faricontract.TryVerifyO09FailClosed(a.Run(t.Context()) != nil, int64(decisions.Load()), q.Active())
				checkVerdict(t, "O09/"+tc.Name, v, verr)
			})
		}
	})

	t.Run("O10", func(t *testing.T) {
		norm := func(s string) string {
			out, err := faricontract.TryNormalizeO10Family(s)
			if err != nil {
				return ""
			}
			return out
		}
		exp := mater.NewPurposeProof(opScope, "audit", "sha256:in")
		wrongPurpose := exp
		wrongPurpose.Purpose = "other"
		v, err := faricontract.TryVerifyO10WitnessPurpose(
			mater.CheckWitnessSeparation("family-a", "family-b") == nil,
			errors.Is(mater.CheckWitnessSeparation("Family-A", "family-a"), mater.ErrWitnessSeparation),
			errors.Is(mater.CheckWitnessSeparation("", "family-b"), mater.ErrWitnessSeparation),
			errors.Is(mater.CheckWitnessSeparationWithNormalizer("fam-a/pro", "fam-a/flash", norm), mater.ErrWitnessSeparation),
			mater.CheckWitnessSeparationWithNormalizer("fam-a/pro", "family-b", norm) == nil,
			mater.VerifyPurpose(exp, exp) == nil,
			errors.Is(mater.VerifyPurpose(exp, wrongPurpose), mater.ErrPurposeMismatch),
			errors.Is(mater.VerifyPurpose(mater.PurposeProof{}, exp), mater.ErrPurposeMismatch),
		)
		checkVerdict(t, "O10", v, err)
	})

	t.Run("O11", func(t *testing.T) {
		var zero mater.WindowGate
		zeroRet, zeroInc := zero.RawTracksRetained(), errors.Is(zero.TryApply(), mater.ErrWindowIncomplete)
		g, err := mater.NewWindowGate("audio", "frames")
		mustOK(t, "O11: NewWindowGate", err)
		mustOK(t, "O11: RecordPreview", g.RecordPreview("audio"))
		mustOK(t, "O11: RecordFinal", g.RecordFinal("frames"))
		prevRet, prevInc := g.RawTracksRetained(), errors.Is(g.TryApply(), mater.ErrWindowIncomplete)
		mustOK(t, "O11: RecordFinal audio", g.RecordFinal("audio"))
		mustOK(t, "O11: late preview", g.RecordPreview("audio"))
		v, verr := faricontract.TryVerifyO11WindowGate(zeroRet, zeroInc, prevRet, prevInc, g.RawTracksRetained(), g.TryApply() == nil)
		checkVerdict(t, "O11", v, verr)
	})

	t.Run("O12", func(t *testing.T) {
		okExt := mater.CheckpointExtension{IntentID: "intent-1", ObservedIntentID: "intent-1", ExpectedHead: "head-1", NextHead: "head-2", ActualHead: "head-2"}
		notApplied := okExt
		notApplied.ActualHead = notApplied.ExpectedHead
		diverged := okExt
		diverged.ActualHead = "head-99"
		invalidExt := okExt
		invalidExt.IntentID = ""
		manifest := mater.ProfileManifest{
			Scope: opScope, ProfileVersion: "v1", InputSchema: "in/v1", OutputSchema: "out/v1", Limits: baseLimits,
			PermittedEvidence: []string{"ledger-head"}, AllowedRights: []string{"read", "propose"},
			Specialists: []mater.SpecialistSpec{{Name: "reviewer", Version: "1.0", Purpose: "audit", MaxCost: 10}},
		}
		bad := manifest
		bad.PermittedEvidence = nil
		v, err := faricontract.TryVerifyO12CheckpointManifest(
			mater.VerifyCheckpointRepair(okExt) == nil, string(mater.ClassifyCheckpointRepair(okExt)),
			errors.Is(mater.VerifyCheckpointRepair(notApplied), mater.ErrExtensionNotApplied), string(mater.ClassifyCheckpointRepair(notApplied)),
			errors.Is(mater.VerifyCheckpointRepair(diverged), mater.ErrCheckpointMismatch), string(mater.ClassifyCheckpointRepair(diverged)),
			string(mater.ClassifyCheckpointRepair(invalidExt)),
			mater.ValidateManifest(manifest) == nil, errors.Is(mater.ValidateManifest(bad), mater.ErrInvalidProfileManifest),
			narrowGrant([]string{"read", "propose"}, []string{"read", "propose", "admin"}),
			narrowGrant([]string{"read", "propose"}, []string{"read", "admin"}),
		)
		checkVerdict(t, "O12", v, err)
	})
}
