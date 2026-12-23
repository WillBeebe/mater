package contracttest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
)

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

	t.Run("O01", func(t *testing.T) {
		key := mater.RequestKey{Scope: opScope, AuthSource: "peer-a", RequestID: "req-1"}
		if err := key.Validate(); err != nil || key.Digest() == "" {
			t.Fatalf("O01: valid RequestKey failed: err=%v", err)
		}
		orig := mater.RequestBinding{
			Destination:  "room-alpha",
			Conversation: "conv-1",
			Purpose:      "review",
			BodyDigest:   "sha256:body-1",
		}
		if got := checkReplay(nil, orig); got != mater.ReplayNew {
			t.Fatalf("O01: first intake got %q, want %q", got, mater.ReplayNew)
		}
		if got := checkReplay(&orig, orig); got != mater.ReplayIdentical {
			t.Fatalf("O01: identical replay got %q, want %q", got, mater.ReplayIdentical)
		}
		altered := orig
		altered.BodyDigest = "sha256:body-2"
		if got := checkReplay(&orig, altered); got != mater.ReplayConflict {
			t.Fatalf("O01: conflicting replay got %q, want %q", got, mater.ReplayConflict)
		}
		if got := checkReplay(nil, mater.RequestBinding{Destination: "  "}); got != mater.ReplayConflict {
			t.Fatalf("O01: blank binding got %q, want %q", got, mater.ReplayConflict)
		}
	})

	t.Run("O02", func(t *testing.T) {
		g1 := mater.Guard{Owner: mater.Owner{Scope: opScope, Epoch: 1}, Revision: 4, Trigger: "trig-1", Version: "pin-1", Step: 2}
		g2 := mater.Guard{Owner: mater.Owner{Scope: opScope, Epoch: 9}, Revision: 40, Trigger: "trig-1", Version: "pin-1", Step: 2}
		dk1 := mater.DecisionKeyFromGuard(g1)
		dk2 := mater.DecisionKeyFromGuard(g2)
		if err := dk1.Validate(); err != nil {
			t.Fatalf("O02: valid DecisionKey failed: %v", err)
		}
		if dk1.Digest() != dk2.Digest() {
			t.Fatal("O02: DecisionKey digest varied with transient owner epoch/revision")
		}
		op1 := mater.OperationID(dk1.Digest(), "slot-a")
		op2 := mater.OperationID(dk1.Digest(), "slot-b")
		if op1 == "" || op2 == "" || op1 == op2 {
			t.Fatalf("O02: bad operation IDs: %q vs %q", op1, op2)
		}
		if mater.OperationID("", "slot-a") != "" || mater.OperationID(dk1.Digest(), "") != "" {
			t.Fatal("O02: empty decision or slot did not fail closed")
		}
	})

	t.Run("O03", func(t *testing.T) {
		a := mater.TupleDigest("op/v1", "x:y", "z")
		b := mater.TupleDigest("op/v1", "x", "y:z")
		c := mater.TupleDigest("op/v2", "x:y", "z")
		if a == b || a == c || mater.TupleDigest("op/v1") == mater.TupleDigest("op/v1", "") {
			t.Fatal("O03: TupleDigest collision across delimiter, tag, or arity")
		}
	})

	t.Run("O04", func(t *testing.T) {
		exp := mater.Fence{OwnerEpoch: 3, Revision: 7, TaskGeneration: 2}
		if err := validateFence(exp, exp); err != nil {
			t.Fatalf("O04: matching fence failed: %v", err)
		}
		if err := validateFence(exp, mater.Fence{OwnerEpoch: 0, Revision: 7, TaskGeneration: 2}); !errors.Is(err, mater.ErrInvalidFence) {
			t.Fatalf("O04: zero epoch err=%v, want ErrInvalidFence", err)
		}
		for _, stale := range []mater.Fence{
			{OwnerEpoch: 2, Revision: 7, TaskGeneration: 2},
			{OwnerEpoch: 3, Revision: 6, TaskGeneration: 2},
			{OwnerEpoch: 3, Revision: 7, TaskGeneration: 1},
		} {
			if err := validateFence(exp, stale); !errors.Is(err, mater.ErrStaleFence) {
				t.Fatalf("O04: stale %+v err=%v, want ErrStaleFence", stale, err)
			}
		}
	})

	t.Run("O05", func(t *testing.T) {
		l, err := newLedger(100)
		if err != nil {
			t.Fatalf("O05: NewBudgetLedger: %v", err)
		}
		if err := l.Reserve("op-a", 40); err != nil {
			t.Fatalf("O05: Reserve: %v", err)
		}
		if err := l.Reserve("op-over", 61); !errors.Is(err, mater.ErrInsufficientBudget) {
			t.Fatalf("O05: over-reserve err=%v, want ErrInsufficientBudget", err)
		}
		if err := l.Settle("op-a", 41); !errors.Is(err, mater.ErrBudgetOverrun) {
			t.Fatalf("O05: overrun settle err=%v, want ErrBudgetOverrun", err)
		}
		if err := l.Settle("op-a", 25); err != nil {
			t.Fatalf("O05: Settle: %v", err)
		}
		if l.Held() != 0 || l.Available() != 75 || l.Spent() != 25 || l.Total() != 100 {
			t.Fatalf("O05: ledger conservation violated: total=%d avail=%d held=%d spent=%d", l.Total(), l.Available(), l.Held(), l.Spent())
		}
		if err := l.Reserve("op-a", 5); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("O05: re-reserve settled op err=%v", err)
		}
		if err := l.Reserve("op-unused", 30); err != nil {
			t.Fatalf("O05: Reserve unused: %v", err)
		}
		if err := l.Release("op-unused"); err != nil {
			t.Fatalf("O05: Release: %v", err)
		}
		if l.Held() != 0 || l.Available() != 75 {
			t.Fatalf("O05: release failed to restore available: held=%d avail=%d", l.Held(), l.Available())
		}
		snap := l.Snapshot()
		restored, err := mater.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatalf("O05: RestoreBudgetLedger: %v", err)
		}
		if restored.Total() != 100 || restored.Spent() != 25 || restored.Held() != 0 || restored.Available() != 75 {
			t.Fatalf("O05: restored conservation violated: total=%d spent=%d held=%d avail=%d",
				restored.Total(), restored.Spent(), restored.Held(), restored.Available())
		}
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
		decide := func(in []int) ([]int, error) {
			decisions.Add(1)
			return slices.Clone(in), nil
		}
		a1, err := mater.New(opScope, q, decide, baseLimits)
		if err != nil {
			t.Fatalf("O06: mater.New: %v", err)
		}
		if err := a1.Run(t.Context()); !errors.Is(err, errLost) {
			t.Fatalf("O06: Run err=%v, want %v", err, errLost)
		}
		if err := a1.Run(t.Context()); err == nil {
			t.Fatal("O06: second Run on spent Ada succeeded")
		}
		if q.Attempts() != 1 || q.Active() || q.Releases() != 1 {
			t.Fatalf("O06: ambiguous commit retried or unreleased: attempts=%d active=%v releases=%d", q.Attempts(), q.Active(), q.Releases())
		}

		q.SetLoseReply(false, nil)
		a2, err := mater.New(opScope, q, decide, baseLimits)
		if err != nil {
			t.Fatalf("O06: fresh mater.New: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- a2.Run(t.Context()) }()
		waitCond(t, 2*time.Second, "O06 fresh recovery ready", func() bool {
			return a2.State() == mater.StateReady
		})
		if err := a2.Drain(t.Context()); err != nil {
			t.Fatalf("O06: drain fresh: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("O06: run fresh: %v", err)
		}
		if q.OwnerEpoch() != 2 || decisions.Load() != 1 || !slices.Equal(q.Outbox(), []int{42}) {
			t.Fatalf("O06: replayed or wrong epoch: epoch=%d decisions=%d outbox=%v", q.OwnerEpoch(), decisions.Load(), q.Outbox())
		}
	})

	t.Run("O07", func(t *testing.T) {
		q := makeHost(t, baseLimits)
		q.Enqueue(7)
		q.SetStale(true)
		a, err := mater.New(opScope, q, func(in []int) ([]int, error) { return slices.Clone(in), nil }, baseLimits)
		if err != nil {
			t.Fatalf("O07: mater.New: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- a.Run(t.Context()) }()

		// StaleRetries=1 allows 2 fast attempts before backing off to Reconcile.
		waitCond(t, 2*time.Second, "O07 fast stale retry budget", func() bool {
			return q.Attempts() >= 2
		})
		time.Sleep(baseLimits.Reconcile / 3)
		if got := q.Attempts(); got != 2 || len(q.Outbox()) != 0 {
			t.Fatalf("O07: stale retry backoff broken: attempts=%d outbox=%v", got, q.Outbox())
		}

		q.SetStale(false)
		waitCond(t, 2*time.Second, "O07 recovery after contention clears", func() bool {
			return slices.Equal(q.Outbox(), []int{7})
		})
		if err := a.Drain(t.Context()); err != nil {
			t.Fatalf("O07: drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("O07: run: %v", err)
		}
	})

	t.Run("O08", func(t *testing.T) {
		q := makeHost(t, baseLimits)
		q.Enqueue(9)
		entered := make(chan struct{}, 1)
		unblock := make(chan struct{})
		q.SetBlockFirstRead(entered, unblock)

		a, err := mater.New(opScope, q, func(in []int) ([]int, error) { return slices.Clone(in), nil }, baseLimits)
		if err != nil {
			t.Fatalf("O08: mater.New: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- a.Run(t.Context()) }()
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
		if err := a.Drain(t.Context()); err != nil {
			t.Fatalf("O08: final drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("O08: run: %v", err)
		}
		if q.Active() || q.Releases() != 1 || a.State() != mater.StateStopped {
			t.Fatalf("O08: post-drain state bad: active=%v releases=%d state=%v", q.Active(), q.Releases(), a.State())
		}

		// Release failure must propagate to both Drain and Run.
		qRel := makeHost(t, baseLimits)
		errRel := errors.New("checkpoint write failed")
		qRel.SetReleaseErr(errRel)
		aRel, err := mater.New(opScope, qRel, func(in []int) ([]int, error) { return slices.Clone(in), nil }, baseLimits)
		if err != nil {
			t.Fatalf("O08 release host: %v", err)
		}
		relRunErr := make(chan error, 1)
		go func() { relRunErr <- aRel.Run(t.Context()) }()
		waitCond(t, 2*time.Second, "O08 release host ready", func() bool {
			return aRel.State() == mater.StateReady
		})
		if err := aRel.Drain(t.Context()); !errors.Is(err, errRel) {
			t.Fatalf("O08: drain did not receive release error: %v", err)
		}
		if err := <-relRunErr; !errors.Is(err, errRel) {
			t.Fatalf("O08: run did not receive release error: %v", err)
		}
	})

	t.Run("O09", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			wrongOwner bool
			oversize   bool
			readErr    error
		}{
			{name: "wrong_owner", wrongOwner: true},
			{name: "oversize_bytes", oversize: true},
			{name: "read_error", readErr: errors.New("source unavailable")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				q := makeHost(t, baseLimits)
				q.Enqueue(1, 2, 3)
				q.SetBadSnapshot(tc.wrongOwner, tc.oversize, tc.readErr)
				var decisions atomic.Int32
				a, err := mater.New(opScope, q, func(in []int) ([]int, error) {
					decisions.Add(1)
					return in, nil
				}, baseLimits)
				if err != nil {
					t.Fatalf("O09: mater.New: %v", err)
				}
				if err := a.Run(t.Context()); err == nil || decisions.Load() != 0 || q.Active() {
					t.Fatalf("O09 %s: err=%v decisions=%d active=%v", tc.name, err, decisions.Load(), q.Active())
				}
			})
		}
	})

	t.Run("O10", func(t *testing.T) {
		if err := mater.CheckWitnessSeparation("family-a", "family-b"); err != nil {
			t.Fatalf("O10: distinct families failed: %v", err)
		}
		if err := mater.CheckWitnessSeparation("Family-A", "family-a"); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("O10: same family err=%v", err)
		}
		if err := mater.CheckWitnessSeparation("", "family-b"); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("O10: empty family err=%v", err)
		}
		norm := func(s string) string {
			s = strings.ToLower(strings.TrimSpace(s))
			if strings.HasPrefix(s, "fam-a/") {
				return "family-a"
			}
			return s
		}
		if err := mater.CheckWitnessSeparationWithNormalizer("fam-a/pro", "fam-a/flash", norm); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("O10: normalized same family err=%v", err)
		}
		if err := mater.CheckWitnessSeparationWithNormalizer("fam-a/pro", "family-b", norm); err != nil {
			t.Fatalf("O10: normalized distinct families failed: %v", err)
		}
		exp := mater.NewPurposeProof(opScope, "audit", "sha256:in")
		if err := mater.VerifyPurpose(exp, exp); err != nil {
			t.Fatalf("O10: valid proof failed: %v", err)
		}
		wrongPurpose := exp
		wrongPurpose.Purpose = "other"
		if err := mater.VerifyPurpose(exp, wrongPurpose); !errors.Is(err, mater.ErrPurposeMismatch) {
			t.Fatalf("O10: wrong purpose err=%v", err)
		}
		if err := mater.VerifyPurpose(mater.PurposeProof{}, exp); !errors.Is(err, mater.ErrPurposeMismatch) {
			t.Fatalf("O10: empty expected purpose err=%v", err)
		}
	})

	t.Run("O11", func(t *testing.T) {
		var zero mater.WindowGate
		if zero.RawTracksRetained() || !errors.Is(zero.TryApply(), mater.ErrWindowIncomplete) {
			t.Fatal("O11: zero-value WindowGate did not fail closed")
		}
		g, err := mater.NewWindowGate("audio", "frames")
		if err != nil {
			t.Fatalf("O11: NewWindowGate: %v", err)
		}
		if err := g.RecordPreview("audio"); err != nil {
			t.Fatalf("O11: RecordPreview: %v", err)
		}
		if err := g.RecordFinal("frames"); err != nil {
			t.Fatalf("O11: RecordFinal: %v", err)
		}
		if g.RawTracksRetained() || !errors.Is(g.TryApply(), mater.ErrWindowIncomplete) {
			t.Fatal("O11: preview-only track authorized WindowGate")
		}
		if err := g.RecordFinal("audio"); err != nil {
			t.Fatalf("O11: RecordFinal audio: %v", err)
		}
		if err := g.RecordPreview("audio"); err != nil {
			t.Fatalf("O11: late preview: %v", err)
		}
		if !g.RawTracksRetained() || g.TryApply() != nil {
			t.Fatal("O11: finalized WindowGate failed apply or lost raw retention")
		}
	})

	t.Run("O12", func(t *testing.T) {
		okExt := mater.CheckpointExtension{
			IntentID:         "intent-1",
			ObservedIntentID: "intent-1",
			ExpectedHead:     "head-1",
			NextHead:         "head-2",
			ActualHead:       "head-2",
		}
		if err := mater.VerifyCheckpointRepair(okExt); err != nil {
			t.Fatalf("O12: valid repair failed: %v", err)
		}
		if got := mater.ClassifyCheckpointRepair(okExt); got != mater.RepairCheckpoint {
			t.Fatalf("O12: valid repair disposition=%q, want %q", got, mater.RepairCheckpoint)
		}
		notApplied := okExt
		notApplied.ActualHead = notApplied.ExpectedHead
		if err := mater.VerifyCheckpointRepair(notApplied); !errors.Is(err, mater.ErrExtensionNotApplied) {
			t.Fatalf("O12: unapplied err=%v", err)
		}
		if got := mater.ClassifyCheckpointRepair(notApplied); got != mater.RetryExtension {
			t.Fatalf("O12: unapplied disposition=%q, want %q", got, mater.RetryExtension)
		}
		diverged := okExt
		diverged.ActualHead = "head-99"
		if err := mater.VerifyCheckpointRepair(diverged); !errors.Is(err, mater.ErrCheckpointMismatch) {
			t.Fatalf("O12: diverged err=%v", err)
		}
		if got := mater.ClassifyCheckpointRepair(diverged); got != mater.HoldDiverged {
			t.Fatalf("O12: diverged disposition=%q, want %q", got, mater.HoldDiverged)
		}
		invalidExt := okExt
		invalidExt.IntentID = ""
		if got := mater.ClassifyCheckpointRepair(invalidExt); got != mater.QuarantineInvalid {
			t.Fatalf("O12: invalid disposition=%q, want %q", got, mater.QuarantineInvalid)
		}

		manifest := mater.ProfileManifest{
			Scope:             opScope,
			ProfileVersion:    "v1",
			InputSchema:       "in/v1",
			OutputSchema:      "out/v1",
			Limits:            baseLimits,
			PermittedEvidence: []string{"ledger-head"},
			AllowedRights:     []string{"read", "propose"},
			Specialists:       []mater.SpecialistSpec{{Name: "reviewer", Version: "1.0", Purpose: "audit", MaxCost: 10}},
		}
		if err := mater.ValidateManifest(manifest); err != nil {
			t.Fatalf("O12: valid manifest failed: %v", err)
		}
		bad := manifest
		bad.PermittedEvidence = nil
		if err := mater.ValidateManifest(bad); !errors.Is(err, mater.ErrInvalidProfileManifest) {
			t.Fatalf("O12: missing evidence err=%v", err)
		}
		if got := narrowGrant([]string{"read", "propose"}, []string{"read", "propose", "admin"}); !slices.Equal(got, []string{"propose", "read"}) {
			t.Fatalf("O12: profile widened admitted grant: %v", got)
		}
		if got := narrowGrant([]string{"read", "propose"}, []string{"read", "admin"}); !slices.Equal(got, []string{"read"}) {
			t.Fatalf("O12: profile did not revoke dropped right: %v", got)
		}
	})
}
