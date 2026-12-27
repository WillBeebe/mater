package obligation_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/obligation"
)

var testBinding = obligation.Binding{
	Destination:   "room-alpha",
	PayloadDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	Schema:        "request_v1",
	Purpose:       "check",
}

func testReceipt(id, issuer string, cost int64, acc obligation.BusinessAcceptance) *obligation.Receipt {
	return &obligation.Receipt{
		ID:         id,
		Issuer:     issuer,
		Digest:     "sha256:receipt-" + id,
		CostKnown:  true,
		Cost:       cost,
		Verified:   true,
		Acceptance: acc,
		ProofRefs:  []string{"ref-1"},
		Metadata:   map[string]string{"env": "demo"},
	}
}

func makeState(t *testing.T, st obligation.Status) obligation.State {
	t.Helper()
	switch st {
	case obligation.StatusPlanned:
		s, err := obligation.NewPlanned("review_alpha", 10, "", obligation.Binding{}, map[string]string{"branch": "alpha"})
		if err != nil {
			t.Fatal(err)
		}
		return s
	case obligation.StatusSending:
		return obligation.State{
			Status:      obligation.StatusSending,
			Acceptance:  obligation.AcceptancePending,
			Slot:        "review_alpha",
			OperationID: "op-1",
			Binding:     testBinding,
			Ceiling:     10,
			Held:        6,
			Attempt:     1,
			LastReason:  obligation.ReasonClaimed,
			Metadata:    map[string]string{"branch": "alpha"},
		}
	case obligation.StatusObserving:
		return obligation.State{
			Status:      obligation.StatusObserving,
			Acceptance:  obligation.AcceptancePending,
			Slot:        "review_alpha",
			OperationID: "op-1",
			Binding:     testBinding,
			Ceiling:     10,
			Held:        6,
			Attempt:     1,
			LastReason:  obligation.ReasonPending,
		}
	case obligation.StatusHeld:
		return obligation.State{
			Status:        obligation.StatusHeld,
			Acceptance:    obligation.AcceptancePending,
			Slot:          "review_alpha",
			OperationID:   "op-1",
			Binding:       testBinding,
			Ceiling:       10,
			Held:          6,
			Attempt:       1,
			ConflictFence: true,
			LastReason:    obligation.ReasonHeldForReconciliation,
		}
	case obligation.StatusApplied:
		return obligation.State{
			Status:      obligation.StatusApplied,
			Acceptance:  obligation.AcceptanceAccepted,
			Slot:        "review_alpha",
			OperationID: "op-1",
			Binding:     testBinding,
			Ceiling:     10,
			Held:        0,
			SettledCost: 4,
			Attempt:     1,
			LastReason:  obligation.ReasonReceiptApplied,
			Receipt:     testReceipt("rcpt-1", "receiver-a", 4, obligation.AcceptanceAccepted),
		}
	case obligation.StatusRejected:
		return obligation.State{
			Status:      obligation.StatusRejected,
			Acceptance:  obligation.AcceptanceDeclined,
			Slot:        "review_alpha",
			OperationID: "op-1",
			Binding:     testBinding,
			Ceiling:     10,
			Held:        0,
			SettledCost: 2,
			Attempt:     1,
			LastReason:  obligation.ReasonReceiptRejected,
			Receipt:     testReceipt("rcpt-rej", "receiver-a", 2, obligation.AcceptanceDeclined),
		}
	case obligation.StatusRefused:
		return obligation.State{
			Status:     obligation.StatusRefused,
			Acceptance: obligation.AcceptanceNotApplicable,
			Slot:       "review_alpha",
			Ceiling:    10,
			Attempt:    0,
			LastReason: obligation.ReasonCancelledBeforeSend,
		}
	default:
		return obligation.State{
			Status:     st,
			Acceptance: obligation.AcceptancePending,
			Slot:       "review_alpha",
			Ceiling:    10,
		}
	}
}

func canonicalEvent(kind obligation.EventKind, forStatus obligation.Status) obligation.Event {
	switch kind {
	case obligation.EventClaim:
		return obligation.Event{
			Kind:           obligation.EventClaim,
			OperationID:    "op-1",
			Binding:        testBinding,
			Hold:           6,
			FenceValid:     true,
			LiveGatesValid: true,
		}
	case obligation.EventCancel:
		return obligation.Event{
			Kind:   obligation.EventCancel,
			Reason: obligation.ReasonCancelledBeforeSend,
		}
	case obligation.EventReceiptApplied:
		return obligation.Event{
			Kind:           obligation.EventReceiptApplied,
			OperationID:    "op-1",
			Binding:        testBinding,
			ExpectedIssuer: "receiver-a",
			Receipt:        testReceipt("rcpt-1", "receiver-a", 4, obligation.AcceptanceAccepted),
		}
	case obligation.EventReceiptRejected:
		return obligation.Event{
			Kind:           obligation.EventReceiptRejected,
			OperationID:    "op-1",
			Binding:        testBinding,
			ExpectedIssuer: "receiver-a",
			Receipt:        testReceipt("rcpt-rej", "receiver-a", 2, obligation.AcceptanceDeclined),
		}
	case obligation.EventPending:
		return obligation.Event{
			Kind:        obligation.EventPending,
			OperationID: "op-1",
			Binding:     testBinding,
		}
	case obligation.EventUncertain:
		return obligation.Event{
			Kind:        obligation.EventUncertain,
			OperationID: "op-1",
			Binding:     testBinding,
		}
	case obligation.EventRecover:
		// Use ProvenAbsent + GateCurrent + fresh gates -> RetrySame on open slots.
		_ = forStatus
		return obligation.Event{
			Kind:           obligation.EventRecover,
			OperationID:    "op-1",
			Binding:        testBinding,
			Lookup:         effect.ProvenAbsent,
			Replay:         effect.Replay{GateCurrent: true, DurableDeduplication: false},
			FenceValid:     true,
			LiveGatesValid: true,
		}
	case obligation.EventWithdrawAbsent:
		return obligation.Event{
			Kind:                 obligation.EventWithdrawAbsent,
			OperationID:          "op-1",
			Binding:              testBinding,
			PermissionWithdrawn:  true,
			AbsenceProofVerified: true,
			AbsenceProof:         "proof-absent-1",
		}
	default:
		return obligation.Event{Kind: kind}
	}
}

type expectedOutcome struct {
	outcome       obligation.Outcome
	toStatus      obligation.Status
	errSentinel   error
	reason        obligation.Reason
	quarantine    bool
	settleAmt     int64
	releaseAmt    int64
	reserveAmt    int64
	nextHeld      int64
	nextAttempt   uint64
	conflictFence bool
}

// handwrittenMatrixOracle encodes CONTRACT.md §3 independently of the generated Fari policy.
func handwrittenMatrixOracle(from obligation.Status, ev obligation.EventKind) expectedOutcome {
	// Invalid statuses fail closed regardless of event.
	if from < 1 || from > 7 {
		return expectedOutcome{
			outcome:     obligation.OutcomeRejected,
			toStatus:    from,
			errSentinel: obligation.ErrInvalidState,
			reason:      obligation.ReasonInvalidState,
		}
	}
	// Invalid events fail closed on any valid status.
	isOpen := from == obligation.StatusSending || from == obligation.StatusObserving || from == obligation.StatusHeld
	if ev < 1 || ev > 8 {
		held := int64(0)
		att := uint64(0)
		if isOpen {
			held = 6
			att = 1
		} else if from == obligation.StatusApplied || from == obligation.StatusRejected {
			att = 1
		}
		return expectedOutcome{
			outcome:       obligation.OutcomeRejected,
			toStatus:      from,
			errSentinel:   obligation.ErrInvalidEvent,
			reason:        obligation.ReasonInvalidEvent,
			nextHeld:      held,
			nextAttempt:   att,
			conflictFence: from == obligation.StatusHeld,
		}
	}

	switch from {
	case obligation.StatusPlanned:
		switch ev {
		case obligation.EventClaim:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusSending,
				reason:      obligation.ReasonClaimed,
				reserveAmt:  6,
				nextHeld:    6,
				nextAttempt: 1,
			}
		case obligation.EventCancel:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusRefused,
				reason:      obligation.ReasonCancelledBeforeSend,
				nextHeld:    0,
				nextAttempt: 0,
			}
		default:
			return expectedOutcome{
				outcome:     obligation.OutcomeRejected,
				toStatus:    obligation.StatusPlanned,
				errSentinel: obligation.ErrInvalidTransition,
				reason:      obligation.ReasonNotSent,
			}
		}

	case obligation.StatusSending, obligation.StatusObserving, obligation.StatusHeld:
		switch ev {
		case obligation.EventClaim, obligation.EventCancel:
			return expectedOutcome{
				outcome:       obligation.OutcomeRejected,
				toStatus:      from,
				errSentinel:   obligation.ErrInvalidTransition,
				reason:        obligation.ReasonAlreadySent,
				nextHeld:      6,
				nextAttempt:   1,
				conflictFence: from == obligation.StatusHeld,
			}
		case obligation.EventReceiptApplied:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusApplied,
				reason:      obligation.ReasonReceiptApplied,
				settleAmt:   4,
				releaseAmt:  2,
				nextHeld:    0,
				nextAttempt: 1,
			}
		case obligation.EventReceiptRejected:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusRejected,
				reason:      obligation.ReasonReceiptRejected,
				settleAmt:   2,
				releaseAmt:  4,
				nextHeld:    0,
				nextAttempt: 1,
			}
		case obligation.EventPending:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusObserving,
				reason:      obligation.ReasonPending,
				nextHeld:    6,
				nextAttempt: 1,
			}
		case obligation.EventUncertain:
			return expectedOutcome{
				outcome:       obligation.OutcomeTransition,
				toStatus:      obligation.StatusHeld,
				reason:        obligation.ReasonHeldForReconciliation,
				nextHeld:      6,
				nextAttempt:   1,
				conflictFence: true,
			}
		case obligation.EventRecover:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusSending,
				reason:      obligation.ReasonRetrySame,
				nextHeld:    6,
				nextAttempt: 2,
			}
		case obligation.EventWithdrawAbsent:
			return expectedOutcome{
				outcome:     obligation.OutcomeTransition,
				toStatus:    obligation.StatusRefused,
				reason:      obligation.ReasonWithdrawnProvenAbsent,
				releaseAmt:  6,
				nextHeld:    0,
				nextAttempt: 1,
			}
		}

	case obligation.StatusApplied:
		switch ev {
		case obligation.EventReceiptApplied:
			return expectedOutcome{
				outcome:     obligation.OutcomeIdempotent,
				toStatus:    obligation.StatusApplied,
				reason:      obligation.ReasonIdempotentReceipt,
				nextAttempt: 1,
			}
		case obligation.EventReceiptRejected:
			return expectedOutcome{
				outcome:     obligation.OutcomeQuarantined,
				toStatus:    obligation.StatusApplied,
				errSentinel: obligation.ErrReceiptConflict,
				reason:      obligation.ReasonReceiptConflict,
				quarantine:  true,
				nextAttempt: 1,
			}
		default:
			return expectedOutcome{
				outcome:     obligation.OutcomeRejected,
				toStatus:    obligation.StatusApplied,
				errSentinel: obligation.ErrInvalidTransition,
				reason:      obligation.ReasonTerminalState,
				nextAttempt: 1,
			}
		}

	case obligation.StatusRejected:
		switch ev {
		case obligation.EventReceiptRejected:
			return expectedOutcome{
				outcome:     obligation.OutcomeIdempotent,
				toStatus:    obligation.StatusRejected,
				reason:      obligation.ReasonIdempotentReceipt,
				nextAttempt: 1,
			}
		case obligation.EventReceiptApplied:
			return expectedOutcome{
				outcome:     obligation.OutcomeQuarantined,
				toStatus:    obligation.StatusRejected,
				errSentinel: obligation.ErrReceiptConflict,
				reason:      obligation.ReasonReceiptConflict,
				quarantine:  true,
				nextAttempt: 1,
			}
		default:
			return expectedOutcome{
				outcome:     obligation.OutcomeRejected,
				toStatus:    obligation.StatusRejected,
				errSentinel: obligation.ErrInvalidTransition,
				reason:      obligation.ReasonTerminalState,
				nextAttempt: 1,
			}
		}

	case obligation.StatusRefused:
		switch ev {
		case obligation.EventReceiptApplied, obligation.EventReceiptRejected:
			return expectedOutcome{
				outcome:     obligation.OutcomeQuarantined,
				toStatus:    obligation.StatusRefused,
				errSentinel: obligation.ErrReceiptConflict,
				reason:      obligation.ReasonReceiptConflict,
				quarantine:  true,
			}
		default:
			return expectedOutcome{
				outcome:     obligation.OutcomeRejected,
				toStatus:    obligation.StatusRefused,
				errSentinel: obligation.ErrInvalidTransition,
				reason:      obligation.ReasonTerminalState,
			}
		}
	}
	panic("unreachable")
}

func checkDecisionMatches(dec obligation.Decision, err error, want expectedOutcome) error {
	if dec.AuthorityRestored {
		return fmt.Errorf("AuthorityRestored must always be false")
	}
	if dec.Outcome != want.outcome {
		return fmt.Errorf("outcome=%s, want %s (err=%v)", dec.Outcome, want.outcome, err)
	}
	if dec.State.Status != want.toStatus {
		return fmt.Errorf("toStatus=%s, want %s", dec.State.Status, want.toStatus)
	}
	if want.errSentinel == nil && err != nil {
		return fmt.Errorf("unexpected err=%v", err)
	}
	if want.errSentinel != nil && !errors.Is(err, want.errSentinel) {
		return fmt.Errorf("err=%v, want sentinel %v", err, want.errSentinel)
	}
	if dec.Reason != want.reason {
		return fmt.Errorf("reason=%q, want %q", dec.Reason, want.reason)
	}
	if dec.Quarantine != want.quarantine {
		return fmt.Errorf("quarantine=%v, want %v", dec.Quarantine, want.quarantine)
	}
	if dec.SettleAmount != want.settleAmt || dec.ReleaseHoldAmount != want.releaseAmt || dec.ReserveHoldAmount != want.reserveAmt {
		return fmt.Errorf("amounts settle=%d release=%d reserve=%d, want %d/%d/%d",
			dec.SettleAmount, dec.ReleaseHoldAmount, dec.ReserveHoldAmount,
			want.settleAmt, want.releaseAmt, want.reserveAmt)
	}
	if dec.State.Held != want.nextHeld || dec.State.Attempt != want.nextAttempt || dec.State.ConflictFence != want.conflictFence {
		return fmt.Errorf("state held=%d attempt=%d fence=%v, want %d/%d/%v",
			dec.State.Held, dec.State.Attempt, dec.State.ConflictFence,
			want.nextHeld, want.nextAttempt, want.conflictFence)
	}
	return nil
}

func TestExhaustiveStateEventMatrixAndNegativeControl(t *testing.T) {
	// Root scope kind constants remain untouched.
	if mater.Projection != 1 || mater.Obligation != 2 {
		t.Fatalf("root scope kind constants drifted: projection=%d obligation=%d", mater.Projection, mater.Obligation)
	}

	statuses := []obligation.Status{
		obligation.StatusInvalid,
		obligation.StatusPlanned,
		obligation.StatusSending,
		obligation.StatusObserving,
		obligation.StatusHeld,
		obligation.StatusApplied,
		obligation.StatusRejected,
		obligation.StatusRefused,
		obligation.Status(8),
		obligation.Status(255),
	}
	events := []obligation.EventKind{
		obligation.EventInvalid,
		obligation.EventClaim,
		obligation.EventCancel,
		obligation.EventReceiptApplied,
		obligation.EventReceiptRejected,
		obligation.EventPending,
		obligation.EventUncertain,
		obligation.EventRecover,
		obligation.EventWithdrawAbsent,
		obligation.EventKind(9),
		obligation.EventKind(255),
	}

	checked := 0
	for _, st := range statuses {
		for _, ek := range events {
			checked++
			cur := makeState(t, st)
			before := cur.Clone()
			ev := canonicalEvent(ek, st)
			want := handwrittenMatrixOracle(st, ek)

			dec, err := obligation.Evaluate(cur, ev)
			if cmpErr := checkDecisionMatches(dec, err, want); cmpErr != nil {
				t.Fatalf("matrix[%s x %s]: %v", st, ek, cmpErr)
			}
			// Transition wrapper returns identical State and error.
			next, terr := obligation.Transition(cur, ev)
			if !reflect.DeepEqual(next, dec.State) || (terr != nil) != (err != nil) {
				t.Fatalf("Transition[%s x %s] diverged from Evaluate", st, ek)
			}
			// Rejection/quarantine/idempotent never mutate caller state.
			if want.outcome != obligation.OutcomeTransition && !reflect.DeepEqual(dec.State, before) {
				t.Fatalf("non-transition[%s x %s] altered state:\ngot:  %+v\nwant: %+v", st, ek, dec.State, before)
			}
			// effect.Recover must never run on planned or terminal states.
			if !st.IsOpen() && dec.Disposition != "" {
				t.Fatalf("effect.Recover unexpectedly invoked on non-open state %s: disp=%s", st, dec.Disposition)
			}
		}
	}
	if checked != 110 {
		t.Fatalf("expected 110 matrix cells, checked %d", checked)
	}

	// Negative control: mutating one expected outcome must be caught by the comparator.
	dec, err := obligation.Evaluate(makeState(t, obligation.StatusPlanned), canonicalEvent(obligation.EventClaim, obligation.StatusPlanned))
	mutatedWant := handwrittenMatrixOracle(obligation.StatusPlanned, obligation.EventClaim)
	mutatedWant.toStatus = obligation.StatusHeld
	if checkDecisionMatches(dec, err, mutatedWant) == nil {
		t.Fatal("negative control failed: comparator accepted mutated expected status")
	}
}

func TestEffectRecover20CellParityAndUnknownLookups(t *testing.T) {
	lookups := []effect.Lookup{
		effect.Applied,
		effect.Rejected,
		effect.Pending,
		effect.ProvenAbsent,
		effect.Uncertain,
		"",
		effect.Lookup("timeout"),
	}
	bools := []bool{false, true}
	openStates := []obligation.Status{obligation.StatusSending, obligation.StatusObserving, obligation.StatusHeld}

	for _, st := range openStates {
		for _, lookup := range lookups {
			for _, gateCurrent := range bools {
				for _, dedup := range bools {
					rep := effect.Replay{GateCurrent: gateCurrent, DurableDeduplication: dedup}
					wantDisp := effect.Recover(lookup, rep)
					cur := makeState(t, st)
					ev := obligation.Event{
						Kind:           obligation.EventRecover,
						OperationID:    "op-1",
						Binding:        testBinding,
						ExpectedIssuer: "receiver-a",
						Lookup:         lookup,
						Replay:         rep,
						FenceValid:     gateCurrent,
						LiveGatesValid: gateCurrent,
					}
					if lookup == effect.Applied {
						ev.Receipt = testReceipt("rcpt-a", "receiver-a", 4, obligation.AcceptanceAccepted)
					} else if lookup == effect.Rejected {
						ev.Receipt = testReceipt("rcpt-r", "receiver-a", 2, obligation.AcceptanceDeclined)
					}

					dec, err := obligation.Evaluate(cur, ev)
					if err != nil {
						t.Fatalf("recover[%s, %q, gate=%v, dedup=%v]: unexpected err=%v", st, lookup, gateCurrent, dedup, err)
					}
					if dec.Disposition != wantDisp {
						t.Fatalf("recover[%s, %q, gate=%v, dedup=%v]: disp=%s, want %s", st, lookup, gateCurrent, dedup, dec.Disposition, wantDisp)
					}
					switch wantDisp {
					case effect.RecordApplied:
						if dec.State.Status != obligation.StatusApplied || dec.AuthorityRestored {
							t.Fatalf("expected applied without restoring authority: %+v", dec)
						}
					case effect.RecordRejected:
						if dec.State.Status != obligation.StatusRejected || dec.AuthorityRestored {
							t.Fatalf("expected rejected without restoring authority: %+v", dec)
						}
					case effect.Observe:
						if dec.State.Status != obligation.StatusObserving || dec.State.Held != 6 || dec.State.Attempt != 1 {
							t.Fatalf("expected observing preserving hold/attempt: %+v", dec)
						}
					case effect.Hold:
						if dec.State.Status != obligation.StatusHeld || !dec.State.ConflictFence || dec.State.Held != 6 {
							t.Fatalf("expected held with conflict fence and hold: %+v", dec)
						}
					case effect.RetrySame:
						if dec.State.Status != obligation.StatusSending || dec.State.Attempt != 2 || !dec.AttemptIncremented || dec.State.Held != 6 {
							t.Fatalf("expected retry_same sending attempt=2 hold=6: %+v", dec)
						}
					}
				}
			}
		}
	}
}

func TestH03ToH08PureInvariantsAndEdgeCases(t *testing.T) {
	t.Run("H03_stale_fence_and_gates_rejected", func(t *testing.T) {
		planned := makeState(t, obligation.StatusPlanned)
		for _, tc := range []struct {
			name string
			ev   obligation.Event
		}{
			{"stale_fence", obligation.Event{Kind: obligation.EventClaim, OperationID: "op-1", Binding: testBinding, Hold: 5, FenceValid: false, LiveGatesValid: true}},
			{"stale_gate", obligation.Event{Kind: obligation.EventClaim, OperationID: "op-1", Binding: testBinding, Hold: 5, FenceValid: true, LiveGatesValid: false}},
			{"withdrawn", obligation.Event{Kind: obligation.EventClaim, OperationID: "op-1", Binding: testBinding, Hold: 5, FenceValid: true, LiveGatesValid: true, PermissionWithdrawn: true}},
		} {
			next, err := obligation.Transition(planned, tc.ev)
			if !errors.Is(err, obligation.ErrGateRejected) || next.Status != obligation.StatusPlanned || next.Held != 0 {
				t.Fatalf("%s: err=%v next=%+v, want ErrGateRejected unchanged", tc.name, err, next)
			}
		}

		// RetrySame from held requires live gates and fence revalidated.
		held := makeState(t, obligation.StatusHeld)
		retryStale := canonicalEvent(obligation.EventRecover, obligation.StatusHeld)
		retryStale.FenceValid = false
		if next, err := obligation.Transition(held, retryStale); !errors.Is(err, obligation.ErrGateRejected) || next.Status != obligation.StatusHeld || next.Attempt != 1 {
			t.Fatalf("retry with stale fence: err=%v next=%+v", err, next)
		}
		retryStale.FenceValid = true
		retryStale.LiveGatesValid = false
		if next, err := obligation.Transition(held, retryStale); !errors.Is(err, obligation.ErrGateRejected) || next.Status != obligation.StatusHeld || next.Attempt != 1 {
			t.Fatalf("retry with stale live gates: err=%v next=%+v", err, next)
		}
	})

	t.Run("H04_H05_held_and_retry_constraints", func(t *testing.T) {
		held := makeState(t, obligation.StatusHeld)
		// Fresh claim from held is always refused.
		if _, err := obligation.Transition(held, canonicalEvent(obligation.EventClaim, obligation.StatusHeld)); !errors.Is(err, obligation.ErrInvalidTransition) {
			t.Fatalf("fresh claim from held err=%v, want ErrInvalidTransition", err)
		}
		// RetrySame cannot change hold amount.
		retryChangeHold := canonicalEvent(obligation.EventRecover, obligation.StatusHeld)
		retryChangeHold.Hold = 9
		if _, err := obligation.Transition(held, retryChangeHold); !errors.Is(err, obligation.ErrInvalidEvent) {
			t.Fatalf("retry changing hold err=%v, want ErrInvalidEvent", err)
		}
		// RetrySame with matching explicit Hold succeeds.
		retrySameHold := canonicalEvent(obligation.EventRecover, obligation.StatusHeld)
		retrySameHold.Hold = 6
		next, err := obligation.Transition(held, retrySameHold)
		if err != nil || next.Status != obligation.StatusSending || next.Attempt != 2 {
			t.Fatalf("retry with matching hold: err=%v next=%+v", err, next)
		}
		// Attempt overflow fails closed without wrapping.
		heldMax := makeState(t, obligation.StatusHeld)
		heldMax.Attempt = math.MaxUint64
		if next, err := obligation.Transition(heldMax, canonicalEvent(obligation.EventRecover, obligation.StatusHeld)); !errors.Is(err, obligation.ErrAttemptOverflow) || next.Attempt != math.MaxUint64 {
			t.Fatalf("attempt overflow: err=%v attempt=%d", err, next.Attempt)
		}
	})

	t.Run("H06_late_receipt_after_revocation_never_restores_authority", func(t *testing.T) {
		held := makeState(t, obligation.StatusHeld)
		ev := obligation.Event{
			Kind:                obligation.EventReceiptApplied,
			OperationID:         "op-1",
			Binding:             testBinding,
			ExpectedIssuer:      "receiver-a",
			FenceValid:          false,
			LiveGatesValid:      false,
			PermissionWithdrawn: true,
			Receipt:             testReceipt("rcpt-late", "receiver-a", 5, obligation.AcceptanceAccepted),
		}
		dec, err := obligation.Evaluate(held, ev)
		if err != nil || dec.State.Status != obligation.StatusApplied || dec.AuthorityRestored || dec.SettleAmount != 5 || dec.ReleaseHoldAmount != 1 {
			t.Fatalf("late receipt after revocation failed: err=%v dec=%+v", err, dec)
		}
		// Contradictory permission_withdrawn + gate_current on recover fails closed.
		badEv := obligation.Event{
			Kind:                obligation.EventRecover,
			OperationID:         "op-1",
			Binding:             testBinding,
			Lookup:              effect.ProvenAbsent,
			Replay:              effect.Replay{GateCurrent: true},
			PermissionWithdrawn: true,
		}
		if _, err := obligation.Evaluate(held, badEv); !errors.Is(err, obligation.ErrInvalidEvent) {
			t.Fatalf("contradictory gate+withdrawal err=%v, want ErrInvalidEvent", err)
		}
	})

	t.Run("H07_bad_receipts_and_identity_mismatches_fail_closed", func(t *testing.T) {
		held := makeState(t, obligation.StatusHeld)
		// Unverified receipt.
		rUnver := testReceipt("r1", "receiver-a", 3, obligation.AcceptanceAccepted)
		rUnver.Verified = false
		if _, err := obligation.Transition(held, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, Receipt: rUnver}); !errors.Is(err, obligation.ErrReceiptInvalid) {
			t.Fatalf("unverified receipt err=%v, want ErrReceiptInvalid", err)
		}
		// Wrong issuer.
		if _, err := obligation.Transition(held, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-b", Receipt: testReceipt("r1", "receiver-a", 3, obligation.AcceptanceAccepted)}); !errors.Is(err, obligation.ErrReceiptInvalid) {
			t.Fatalf("wrong issuer err=%v, want ErrReceiptInvalid", err)
		}
		// Zero acceptance on receipt.
		rBadAcc := testReceipt("r1", "receiver-a", 3, obligation.AcceptanceInvalid)
		if _, err := obligation.Transition(held, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, Receipt: rBadAcc}); !errors.Is(err, obligation.ErrReceiptInvalid) {
			t.Fatalf("zero acceptance receipt err=%v, want ErrReceiptInvalid", err)
		}
		// Mismatched operation ID, destination, payload digest, schema, purpose.
		for name, mutate := range map[string]func(*obligation.Event){
			"op_id":   func(e *obligation.Event) { e.OperationID = "op-2" },
			"dest":    func(e *obligation.Event) { e.Binding.Destination = "room-beta" },
			"payload": func(e *obligation.Event) { e.Binding.PayloadDigest = "sha256:bbbb" },
			"schema":  func(e *obligation.Event) { e.Binding.Schema = "request_v2" },
			"purpose": func(e *obligation.Event) { e.Binding.Purpose = "publish" },
		} {
			ev := canonicalEvent(obligation.EventReceiptApplied, obligation.StatusHeld)
			mutate(&ev)
			if next, err := obligation.Transition(held, ev); !errors.Is(err, obligation.ErrIdentityMismatch) || next.Status != obligation.StatusHeld || !next.ConflictFence {
				t.Fatalf("mismatch %s: err=%v next=%+v", name, err, next)
			}
		}
		// Contradictory lookup passed to EventPending / EventUncertain / EventWithdrawAbsent.
		badPending := canonicalEvent(obligation.EventPending, obligation.StatusSending)
		badPending.Lookup = effect.Applied
		if _, err := obligation.Transition(held, badPending); !errors.Is(err, obligation.ErrInvalidEvent) {
			t.Fatalf("EventPending with applied lookup err=%v, want ErrInvalidEvent", err)
		}
		badUncertain := canonicalEvent(obligation.EventUncertain, obligation.StatusSending)
		badUncertain.Lookup = effect.ProvenAbsent
		if _, err := obligation.Transition(held, badUncertain); !errors.Is(err, obligation.ErrInvalidEvent) {
			t.Fatalf("EventUncertain with proven_absent lookup err=%v, want ErrInvalidEvent", err)
		}
	})

	t.Run("H08_costs_withdrawal_and_terminal_quarantine", func(t *testing.T) {
		sending := makeState(t, obligation.StatusSending) // Held=6
		// Unknown cost.
		rUnk := testReceipt("r1", "receiver-a", 0, obligation.AcceptanceAccepted)
		rUnk.CostKnown = false
		if next, err := obligation.Transition(sending, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: rUnk}); !errors.Is(err, obligation.ErrCostInvalid) || next.Status != obligation.StatusSending {
			t.Fatalf("unknown cost: err=%v next=%+v", err, next)
		}
		// Negative cost.
		rNeg := testReceipt("r1", "receiver-a", -1, obligation.AcceptanceAccepted)
		if _, err := obligation.Transition(sending, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: rNeg}); !errors.Is(err, obligation.ErrCostInvalid) {
			t.Fatalf("negative cost err=%v, want ErrCostInvalid", err)
		}
		// Overrun cost.
		rOver := testReceipt("r1", "receiver-a", 7, obligation.AcceptanceAccepted)
		if next, err := obligation.Transition(sending, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: rOver}); !errors.Is(err, obligation.ErrCostOverrun) || next.Status != obligation.StatusSending || next.Held != 6 {
			t.Fatalf("overrun cost: err=%v next=%+v", err, next)
		}
		// Zero known cost is valid and releases full hold; also test StatusApplied + AcceptanceDeclined independence!
		rZero := testReceipt("r0", "receiver-a", 0, obligation.AcceptanceDeclined)
		dec, err := obligation.Evaluate(sending, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: rZero})
		if err != nil || dec.State.Status != obligation.StatusApplied || dec.State.Acceptance != obligation.AcceptanceDeclined || dec.SettleAmount != 0 || dec.ReleaseHoldAmount != 6 {
			t.Fatalf("zero cost applied+declined: err=%v dec=%+v", err, dec)
		}

		// Proven absent withdrawal via EventRecover requires PermissionWithdrawn + AbsenceProofVerified + AbsenceProof.
		recWithdraw := obligation.Event{
			Kind:                 obligation.EventRecover,
			OperationID:          "op-1",
			Binding:              testBinding,
			Lookup:               effect.ProvenAbsent,
			Replay:               effect.Replay{GateCurrent: false},
			PermissionWithdrawn:  true,
			AbsenceProofVerified: true,
			AbsenceProof:         "proof-1",
		}
		decW, err := obligation.Evaluate(sending, recWithdraw)
		if err != nil || decW.State.Status != obligation.StatusRefused || !decW.State.HoldReleased || decW.ReleaseHoldAmount != 6 {
			t.Fatalf("recover withdraw_absent: err=%v dec=%+v", err, decW)
		}
		// Without verified absence proof, withdrawal fails closed (does not release hold).
		badW := recWithdraw
		badW.AbsenceProofVerified = false
		if next, err := obligation.Transition(sending, badW); !errors.Is(err, obligation.ErrInvalidEvent) || next.Held != 6 {
			t.Fatalf("unverified absence proof withdrawal: err=%v next=%+v", err, next)
		}
		// Uncertain lookup with permission_withdrawn NEVER releases hold; holds for reconciliation.
		uncW := obligation.Event{
			Kind:                obligation.EventRecover,
			OperationID:         "op-1",
			Binding:             testBinding,
			Lookup:              effect.Uncertain,
			Replay:              effect.Replay{GateCurrent: false},
			PermissionWithdrawn: true,
		}
		decU, err := obligation.Evaluate(sending, uncW)
		if err != nil || decU.State.Status != obligation.StatusHeld || decU.State.Held != 6 || decU.ReleaseHoldAmount != 0 {
			t.Fatalf("uncertain+withdrawn must hold, not release: err=%v dec=%+v", err, decU)
		}

		// Conflicting same-outcome terminal receipt (different digest/cost/metadata/proofRefs) quarantines without overwriting.
		applied := makeState(t, obligation.StatusApplied)
		for name, mutate := range map[string]func(*obligation.Receipt){
			"digest":    func(r *obligation.Receipt) { r.Digest = "sha256:other" },
			"cost":      func(r *obligation.Receipt) { r.Cost = 5 },
			"id":        func(r *obligation.Receipt) { r.ID = "rcpt-2" },
			"accept":    func(r *obligation.Receipt) { r.Acceptance = obligation.AcceptanceDeclined },
			"metadata":  func(r *obligation.Receipt) { r.Metadata["env"] = "other" },
			"proof_ref": func(r *obligation.Receipt) { r.ProofRefs = []string{"ref-2"} },
		} {
			r := testReceipt("rcpt-1", "receiver-a", 4, obligation.AcceptanceAccepted)
			mutate(r)
			decC, err := obligation.Evaluate(applied, obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-1", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: r})
			if !errors.Is(err, obligation.ErrReceiptConflict) || !decC.Quarantine || decC.Outcome != obligation.OutcomeQuarantined || !reflect.DeepEqual(decC.State, applied) {
				t.Fatalf("conflict %s: err=%v dec=%+v", name, err, decC)
			}
		}
	})
}

func TestPrePinnedPlannedSlotDeepCopyAndJSON(t *testing.T) {
	// Pre-pinned planned slot (T04) accepts matching claim and rejects mismatched claim.
	meta := map[string]string{"k": "v"}
	planned, err := obligation.NewPlanned("review_alpha", 10, "op-pinned", testBinding, meta)
	if err != nil {
		t.Fatal(err)
	}
	meta["k"] = "mutated"
	if planned.Metadata["k"] != "v" {
		t.Fatal("NewPlanned aliased caller metadata map")
	}
	badClaim := obligation.Event{Kind: obligation.EventClaim, OperationID: "op-other", Binding: testBinding, Hold: 1, FenceValid: true, LiveGatesValid: true}
	if _, err := obligation.Transition(planned, badClaim); !errors.Is(err, obligation.ErrIdentityMismatch) {
		t.Fatalf("mismatched pre-pinned claim err=%v, want ErrIdentityMismatch", err)
	}
	goodClaim := obligation.Event{Kind: obligation.EventClaim, OperationID: "op-pinned", Binding: testBinding, Hold: 1, FenceValid: true, LiveGatesValid: true}
	sending, err := obligation.Transition(planned, goodClaim)
	if err != nil || sending.OperationID != "op-pinned" {
		t.Fatalf("matching pre-pinned claim failed: err=%v next=%+v", err, sending)
	}

	// Deep-copy isolation across Event.Receipt -> State.Receipt.
	rcpt := testReceipt("rcpt-iso", "receiver-a", 1, obligation.AcceptanceAccepted)
	ev := obligation.Event{Kind: obligation.EventReceiptApplied, OperationID: "op-pinned", Binding: testBinding, ExpectedIssuer: "receiver-a", Receipt: rcpt}
	applied, err := obligation.Transition(sending, ev)
	if err != nil {
		t.Fatal(err)
	}
	rcpt.Metadata["env"] = "caller-tampered"
	rcpt.ProofRefs[0] = "caller-tampered"
	applied.Metadata["k"] = "output-tampered"
	if applied.Receipt.Metadata["env"] != "demo" || applied.Receipt.ProofRefs[0] != "ref-1" {
		t.Fatal("Transition aliased caller Event.Receipt map or slice")
	}
	if sending.Metadata["k"] != "v" {
		t.Fatal("Transition aliased input State.Metadata map")
	}

	// JSON round-trip and fail-closed on invalid/null/case-aliased enum values.
	for _, st := range []obligation.Status{1, 2, 3, 4, 5, 6, 7} {
		b, err := json.Marshal(st)
		if err != nil {
			t.Fatalf("marshal %s: %v", st, err)
		}
		var out obligation.Status
		if err := json.Unmarshal(b, &out); err != nil || out != st {
			t.Fatalf("unmarshal %s: err=%v out=%s", b, err, out)
		}
	}
	for _, badJSON := range []string{`""`, `"PLANNED"`, `" planned "`, `"unknown"`, `null`, `1`, `{}`} {
		var s obligation.Status
		if err := json.Unmarshal([]byte(badJSON), &s); err == nil {
			t.Fatalf("Status accepted invalid JSON %s", badJSON)
		}
		var a obligation.BusinessAcceptance
		if err := json.Unmarshal([]byte(badJSON), &a); err == nil {
			t.Fatalf("BusinessAcceptance accepted invalid JSON %s", badJSON)
		}
		var e obligation.EventKind
		if err := json.Unmarshal([]byte(badJSON), &e); err == nil {
			t.Fatalf("EventKind accepted invalid JSON %s", badJSON)
		}
		var o obligation.Outcome
		if err := json.Unmarshal([]byte(badJSON), &o); err == nil {
			t.Fatalf("Outcome accepted invalid JSON %s", badJSON)
		}
	}
	if _, err := json.Marshal(obligation.StatusInvalid); err == nil {
		t.Fatal("marshaled StatusInvalid")
	}
	if _, err := json.Marshal(obligation.AcceptanceInvalid); err == nil {
		t.Fatal("marshaled AcceptanceInvalid")
	}
	if _, err := json.Marshal(obligation.EventInvalid); err == nil {
		t.Fatal("marshaled EventInvalid")
	}
	if _, err := json.Marshal(obligation.OutcomeInvalid); err == nil {
		t.Fatal("marshaled OutcomeInvalid")
	}
	if _, err := obligation.ParseStatus("Planned"); err == nil {
		t.Fatal("ParseStatus accepted mixed case")
	}
	if _, err := obligation.ParseBusinessAcceptance("ACCEPTED"); err == nil {
		t.Fatal("ParseBusinessAcceptance accepted uppercase")
	}
	if _, err := obligation.ParseEventKind("Claim"); err == nil {
		t.Fatal("ParseEventKind accepted mixed case")
	}
	// Invalid UTF-8 and oversized tokens rejected.
	if _, err := obligation.NewPlanned("slot-\xff", 1, "", obligation.Binding{}, nil); err == nil {
		t.Fatal("NewPlanned accepted invalid UTF-8 slot")
	}
	if _, err := obligation.NewPlanned(strings.Repeat("s", 513), 1, "", obligation.Binding{}, nil); err == nil {
		t.Fatal("NewPlanned accepted oversized slot")
	}
	// Zero-value State fails closed.
	if _, err := obligation.Transition(obligation.State{}, obligation.Event{Kind: obligation.EventClaim}); !errors.Is(err, obligation.ErrInvalidState) {
		t.Fatalf("zero State err=%v, want ErrInvalidState", err)
	}
	// Invalid cancel reason (invalid UTF-8 / uppercase) fails closed.
	if _, err := obligation.Transition(planned, obligation.Event{Kind: obligation.EventCancel, Reason: obligation.Reason("BAD")}); !errors.Is(err, obligation.ErrInvalidEvent) {
		t.Fatalf("bad cancel reason err=%v, want ErrInvalidEvent", err)
	}
}

func TestHeldRequiresConflictFenceTrustedIssuerAndContradictoryEvidence(t *testing.T) {
	// StatusHeld with ConflictFence=false must fail closed.
	badHeld := makeState(t, obligation.StatusHeld)
	badHeld.ConflictFence = false
	if err := badHeld.Validate(); !errors.Is(err, obligation.ErrInvalidState) {
		t.Fatalf("Held without ConflictFence validated: err=%v", err)
	}
	if _, err := obligation.Transition(badHeld, canonicalEvent(obligation.EventPending, obligation.StatusHeld)); !errors.Is(err, obligation.ErrInvalidState) {
		t.Fatalf("Transition on Held without ConflictFence err=%v, want ErrInvalidState", err)
	}

	// Empty or whitespace ExpectedIssuer fails closed (never matches any issuer).
	held := makeState(t, obligation.StatusHeld)
	for _, exp := range []string{"", "   "} {
		ev := canonicalEvent(obligation.EventReceiptApplied, obligation.StatusHeld)
		ev.ExpectedIssuer = exp
		if _, err := obligation.Transition(held, ev); !errors.Is(err, obligation.ErrReceiptInvalid) {
			t.Fatalf("ExpectedIssuer=%q err=%v, want ErrReceiptInvalid", exp, err)
		}
	}

	// Contradictory verified receipt on withdraw_absent, retry_same, recover-withdraw, pending, uncertain fails closed and keeps hold!
	rcpt := testReceipt("rcpt-contra", "receiver-a", 6, obligation.AcceptanceAccepted)
	wEv := canonicalEvent(obligation.EventWithdrawAbsent, obligation.StatusHeld)
	wEv.ExpectedIssuer = "receiver-a"
	wEv.Receipt = rcpt
	if dec, err := obligation.Evaluate(held, wEv); !errors.Is(err, obligation.ErrInvalidEvent) || dec.State.Held != 6 || dec.ReleaseHoldAmount != 0 {
		t.Fatalf("withdraw_absent with receipt must reject & keep hold: err=%v dec=%+v", err, dec)
	}

	recW := obligation.Event{
		Kind:                 obligation.EventRecover,
		OperationID:          "op-1",
		Binding:              testBinding,
		ExpectedIssuer:       "receiver-a",
		Lookup:               effect.ProvenAbsent,
		Replay:               effect.Replay{GateCurrent: false},
		PermissionWithdrawn:  true,
		AbsenceProofVerified: true,
		AbsenceProof:         "proof-1",
		Receipt:              rcpt,
	}
	if dec, err := obligation.Evaluate(held, recW); !errors.Is(err, obligation.ErrInvalidEvent) || dec.State.Held != 6 || dec.ReleaseHoldAmount != 0 {
		t.Fatalf("recover withdraw_absent with receipt must reject & keep hold: err=%v dec=%+v", err, dec)
	}

	recRetry := canonicalEvent(obligation.EventRecover, obligation.StatusHeld)
	recRetry.ExpectedIssuer = "receiver-a"
	recRetry.Receipt = rcpt
	if dec, err := obligation.Evaluate(held, recRetry); !errors.Is(err, obligation.ErrInvalidEvent) || dec.State.Held != 6 || dec.State.Attempt != 1 {
		t.Fatalf("recover retry_same with receipt must reject: err=%v dec=%+v", err, dec)
	}

	pEv := canonicalEvent(obligation.EventPending, obligation.StatusHeld)
	pEv.Receipt = rcpt
	if _, err := obligation.Evaluate(held, pEv); !errors.Is(err, obligation.ErrInvalidEvent) {
		t.Fatalf("pending with receipt must reject: err=%v", err)
	}

	uEv := canonicalEvent(obligation.EventUncertain, obligation.StatusHeld)
	uEv.Receipt = rcpt
	if _, err := obligation.Evaluate(held, uEv); !errors.Is(err, obligation.ErrInvalidEvent) {
		t.Fatalf("uncertain with receipt must reject: err=%v", err)
	}
}
