package obligation

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/obligation/internal/fariobligation"
)

const (
	maxTokenBytes  = 512
	maxReasonBytes = 64
)

var (
	ErrInvalidState      = errors.New("obligation: invalid slot state")
	ErrInvalidEvent      = errors.New("obligation: invalid event")
	ErrInvalidTransition = errors.New("obligation: transition not permitted")
	ErrGateRejected      = errors.New("obligation: live gate or fence check failed")
	ErrIdentityMismatch  = errors.New("obligation: operation identity or binding mismatch")
	ErrReceiptInvalid    = errors.New("obligation: receipt unverified or invalid")
	ErrReceiptConflict   = errors.New("obligation: conflicting terminal receipt quarantined")
	ErrCostInvalid       = errors.New("obligation: settlement cost unknown or negative")
	ErrCostOverrun       = errors.New("obligation: settlement cost exceeds held reservation")
	ErrAttemptOverflow   = errors.New("obligation: attempt counter overflow")
)

// TransitionError describes a rejected or quarantined transition using only
// stable symbolic identifiers (never raw payload bytes or credentials).
type TransitionError struct {
	Err        error
	From       Status
	Event      EventKind
	Reason     Reason
	Quarantine bool
}

func (e *TransitionError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%s (from=%s event=%s reason=%s)", e.Err, e.From, e.Event, e.Reason)
}

func (e *TransitionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Status is the transport lifecycle state of a retained obligation slot.
// Zero (0) is invalid and fails closed.
type Status uint8

const (
	StatusInvalid   Status = 0
	StatusPlanned   Status = 1
	StatusSending   Status = 2
	StatusObserving Status = 3
	StatusHeld      Status = 4
	StatusApplied   Status = 5
	StatusRejected  Status = 6
	StatusRefused   Status = 7
)

func (s Status) Valid() bool {
	ok, err := fariobligation.TryIsValidStatus(uint8(s))
	return err == nil && ok
}

func (s Status) IsTerminal() bool {
	ok, err := fariobligation.TryIsTerminalStatus(uint8(s))
	return err == nil && ok
}

func (s Status) IsOpen() bool {
	ok, err := fariobligation.TryIsOpenStatus(uint8(s))
	return err == nil && ok
}

func (s Status) String() string {
	name, err := fariobligation.TryStatusName(uint8(s))
	if err != nil || name == "invalid" {
		return fmt.Sprintf("Status(%d)", s)
	}
	return name
}

// ParseStatus parses a canonical lowercase Status name. Unknown, empty, or
// case-aliased values fail closed with ErrInvalidState.
func ParseStatus(name string) (Status, error) {
	v, err := fariobligation.TryStatusFromName(name)
	if err != nil || v == 0 {
		return StatusInvalid, fmt.Errorf("%w: unknown status %q", ErrInvalidState, name)
	}
	return Status(v), nil
}

func (s Status) MarshalJSON() ([]byte, error) {
	if !s.Valid() {
		return nil, fmt.Errorf("%w: cannot marshal %s", ErrInvalidState, s)
	}
	return json.Marshal(s.String())
}

func (s *Status) UnmarshalJSON(data []byte) error {
	raw, err := unmarshalJSONString(data, ErrInvalidState, "status")
	if err != nil {
		*s = StatusInvalid
		return err
	}
	parsed, err := ParseStatus(raw)
	if err != nil {
		*s = StatusInvalid
		return err
	}
	*s = parsed
	return nil
}

// BusinessAcceptance records business-level disposition independently of
// transport slot Status. Zero (0) is invalid and fails closed.
type BusinessAcceptance uint8

const (
	AcceptanceInvalid       BusinessAcceptance = 0
	AcceptancePending       BusinessAcceptance = 1
	AcceptanceAccepted      BusinessAcceptance = 2
	AcceptanceDeclined      BusinessAcceptance = 3
	AcceptanceNotApplicable BusinessAcceptance = 4
)

func (a BusinessAcceptance) Valid() bool {
	ok, err := fariobligation.TryIsValidAcceptance(uint8(a))
	return err == nil && ok
}

func (a BusinessAcceptance) String() string {
	name, err := fariobligation.TryAcceptanceName(uint8(a))
	if err != nil || name == "invalid" {
		return fmt.Sprintf("BusinessAcceptance(%d)", a)
	}
	return name
}

// ParseBusinessAcceptance parses a canonical lowercase BusinessAcceptance name.
func ParseBusinessAcceptance(name string) (BusinessAcceptance, error) {
	v, err := fariobligation.TryAcceptanceFromName(name)
	if err != nil || v == 0 {
		return AcceptanceInvalid, fmt.Errorf("%w: unknown acceptance %q", ErrInvalidState, name)
	}
	return BusinessAcceptance(v), nil
}

func (a BusinessAcceptance) MarshalJSON() ([]byte, error) {
	if !a.Valid() {
		return nil, fmt.Errorf("%w: cannot marshal %s", ErrInvalidState, a)
	}
	return json.Marshal(a.String())
}

func (a *BusinessAcceptance) UnmarshalJSON(data []byte) error {
	raw, err := unmarshalJSONString(data, ErrInvalidState, "acceptance")
	if err != nil {
		*a = AcceptanceInvalid
		return err
	}
	parsed, err := ParseBusinessAcceptance(raw)
	if err != nil {
		*a = AcceptanceInvalid
		return err
	}
	*a = parsed
	return nil
}

// EventKind identifies a transition event applied to a slot State.
// Zero (0) is invalid and fails closed.
type EventKind uint8

const (
	EventInvalid         EventKind = 0
	EventClaim           EventKind = 1
	EventCancel          EventKind = 2
	EventReceiptApplied  EventKind = 3
	EventReceiptRejected EventKind = 4
	EventPending         EventKind = 5
	EventUncertain       EventKind = 6
	EventRecover         EventKind = 7
	EventWithdrawAbsent  EventKind = 8
)

func (e EventKind) Valid() bool {
	ok, err := fariobligation.TryIsValidEvent(uint8(e))
	return err == nil && ok
}

func (e EventKind) String() string {
	name, err := fariobligation.TryEventName(uint8(e))
	if err != nil || name == "invalid" {
		return fmt.Sprintf("EventKind(%d)", e)
	}
	return name
}

// ParseEventKind parses a canonical lowercase EventKind name.
func ParseEventKind(name string) (EventKind, error) {
	v, err := fariobligation.TryEventFromName(name)
	if err != nil || v == 0 {
		return EventInvalid, fmt.Errorf("%w: unknown event %q", ErrInvalidEvent, name)
	}
	return EventKind(v), nil
}

func (e EventKind) MarshalJSON() ([]byte, error) {
	if !e.Valid() {
		return nil, fmt.Errorf("%w: cannot marshal %s", ErrInvalidEvent, e)
	}
	return json.Marshal(e.String())
}

func (e *EventKind) UnmarshalJSON(data []byte) error {
	raw, err := unmarshalJSONString(data, ErrInvalidEvent, "event kind")
	if err != nil {
		*e = EventInvalid
		return err
	}
	parsed, err := ParseEventKind(raw)
	if err != nil {
		*e = EventInvalid
		return err
	}
	*e = parsed
	return nil
}

// Outcome classifies the result of evaluating an Event against a State.
// Zero (0) is invalid and fails closed.
type Outcome uint8

const (
	OutcomeInvalid     Outcome = 0
	OutcomeTransition  Outcome = 1
	OutcomeIdempotent  Outcome = 2
	OutcomeQuarantined Outcome = 3
	OutcomeRejected    Outcome = 4
)

func (o Outcome) Valid() bool {
	return o >= OutcomeTransition && o <= OutcomeRejected
}

func (o Outcome) String() string {
	switch o {
	case OutcomeTransition:
		return "transition"
	case OutcomeIdempotent:
		return "idempotent"
	case OutcomeQuarantined:
		return "quarantined"
	case OutcomeRejected:
		return "rejected"
	default:
		return fmt.Sprintf("Outcome(%d)", o)
	}
}

func (o Outcome) MarshalJSON() ([]byte, error) {
	if !o.Valid() {
		return nil, fmt.Errorf("%w: cannot marshal %s", ErrInvalidState, o)
	}
	return json.Marshal(o.String())
}

func (o *Outcome) UnmarshalJSON(data []byte) error {
	raw, err := unmarshalJSONString(data, ErrInvalidState, "outcome")
	if err != nil {
		*o = OutcomeInvalid
		return err
	}
	switch raw {
	case "transition":
		*o = OutcomeTransition
	case "idempotent":
		*o = OutcomeIdempotent
	case "quarantined":
		*o = OutcomeQuarantined
	case "rejected":
		*o = OutcomeRejected
	default:
		*o = OutcomeInvalid
		return fmt.Errorf("%w: unknown outcome %q", ErrInvalidState, raw)
	}
	return nil
}

// Reason is a stable symbolic reason code for a transition or refusal.
type Reason string

const (
	ReasonPlanned                      Reason = "planned"
	ReasonClaimed                      Reason = "claimed"
	ReasonCancelledBeforeSend          Reason = "cancelled_before_send"
	ReasonRefusedBeforeSend            Reason = "refused_before_send"
	ReasonReceiptApplied               Reason = "receipt_applied"
	ReasonReceiptRejected              Reason = "receipt_rejected"
	ReasonPending                      Reason = "pending"
	ReasonHeldForReconciliation        Reason = "held_for_reconciliation"
	ReasonRetrySame                    Reason = "retry_same"
	ReasonWithdrawnProvenAbsent        Reason = "withdrawn_proven_absent"
	ReasonIdempotentReceipt            Reason = "idempotent_receipt"
	ReasonReceiptConflict              Reason = "receipt_conflict"
	ReasonInvalidState                 Reason = "invalid_state"
	ReasonInvalidEvent                 Reason = "invalid_event"
	ReasonNotSent                      Reason = "not_sent"
	ReasonAlreadySent                  Reason = "already_sent"
	ReasonTerminalState                Reason = "terminal_state"
	ReasonIdentityMismatch             Reason = "identity_mismatch"
	ReasonMissingIdentityOrBinding     Reason = "missing_identity_or_binding"
	ReasonGatesNotCurrent              Reason = "gates_not_current"
	ReasonPermissionNotWithdrawn       Reason = "permission_not_withdrawn"
	ReasonContradictoryGateWithdrawal  Reason = "contradictory_gate_and_withdrawal"
	ReasonContradictoryReceiptEvidence Reason = "contradictory_receipt_evidence"
	ReasonAbsenceProofRequired         Reason = "absence_proof_required"
	ReasonInvalidHoldAmount            Reason = "invalid_hold_amount"
	ReasonCannotChangeHold             Reason = "cannot_change_hold"
	ReasonReceiptUnverifiedOrInvalid   Reason = "receipt_unverified_or_invalid"
	ReasonCostUnknownOrNegative        Reason = "cost_unknown_or_negative"
	ReasonCostExceedsReservation       Reason = "cost_exceeds_reservation"
	ReasonAttemptOverflow              Reason = "attempt_overflow"
	ReasonInvalidCancelEvent           Reason = "invalid_cancel_event"
	ReasonInvalidPendingEvent          Reason = "invalid_pending_event"
	ReasonInvalidUncertainEvent        Reason = "invalid_uncertain_event"
	ReasonInvalidWithdrawEvent         Reason = "invalid_withdraw_event"
	ReasonInvalidRecoveryDisposition   Reason = "invalid_recovery_disposition"
)

func (r Reason) Valid() bool {
	if len(r) == 0 || len(r) > maxReasonBytes {
		return false
	}
	for i := 0; i < len(r); i++ {
		c := r[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLower {
			return false
		}
		if !isLower && !isDigit && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// Binding captures the immutable destination and payload commitments pinned
// before an obligation slot crosses the durable sending boundary.
type Binding struct {
	Destination   string `json:"destination"`
	PayloadDigest string `json:"payload_digest"`
	Schema        string `json:"schema,omitempty"`
	Purpose       string `json:"purpose,omitempty"`
}

func (b Binding) IsZero() bool { return b == (Binding{}) }

func (b Binding) Equal(other Binding) bool { return b == other }

func (b Binding) Valid() bool {
	if !isValidToken(b.Destination) || !isValidToken(b.PayloadDigest) {
		return false
	}
	if b.Schema != "" && !isValidToken(b.Schema) {
		return false
	}
	if b.Purpose != "" && !isValidToken(b.Purpose) {
		return false
	}
	return true
}

// Receipt records a host-verified terminal receipt from a receiver.
type Receipt struct {
	ID         string             `json:"id"`
	Issuer     string             `json:"issuer"`
	Digest     string             `json:"digest"`
	CostKnown  bool               `json:"cost_known"`
	Cost       int64              `json:"cost"`
	Verified   bool               `json:"verified"`
	Acceptance BusinessAcceptance `json:"acceptance"`
	ProofRefs  []string           `json:"proof_refs,omitempty"`
	Metadata   map[string]string  `json:"metadata,omitempty"`
}

func (r *Receipt) Clone() *Receipt {
	if r == nil {
		return nil
	}
	cp := *r
	cp.ProofRefs = slices.Clone(r.ProofRefs)
	cp.Metadata = maps.Clone(r.Metadata)
	return &cp
}

func (r *Receipt) Valid() bool {
	if r == nil || !isValidToken(r.ID) || !isValidToken(r.Issuer) || !isValidToken(r.Digest) || !r.Acceptance.Valid() {
		return false
	}
	for _, ref := range r.ProofRefs {
		if !isValidToken(ref) {
			return false
		}
	}
	return isValidStringMap(r.Metadata)
}

func (r *Receipt) Equal(other *Receipt) bool {
	if r == nil || other == nil {
		return r == other
	}
	return r.ID == other.ID &&
		r.Issuer == other.Issuer &&
		r.Digest == other.Digest &&
		r.CostKnown == other.CostKnown &&
		r.Cost == other.Cost &&
		r.Verified == other.Verified &&
		r.Acceptance == other.Acceptance &&
		slices.Equal(r.ProofRefs, other.ProofRefs) &&
		maps.Equal(r.Metadata, other.Metadata)
}

// State is the pure, caller-owned state of a single retained obligation slot.
type State struct {
	Status        Status             `json:"status"`
	Acceptance    BusinessAcceptance `json:"acceptance"`
	Slot          string             `json:"slot"`
	OperationID   string             `json:"operation_id,omitempty"`
	Binding       Binding            `json:"binding"`
	Ceiling       int64              `json:"ceiling"`
	Held          int64              `json:"held"`
	SettledCost   int64              `json:"settled_cost"`
	HoldReleased  bool               `json:"hold_released,omitempty"`
	Attempt       uint64             `json:"attempt"`
	ConflictFence bool               `json:"conflict_fence,omitempty"`
	LastReason    Reason             `json:"last_reason,omitempty"`
	Receipt       *Receipt           `json:"receipt,omitempty"`
	AbsenceProof  string             `json:"absence_proof,omitempty"`
	Metadata      map[string]string  `json:"metadata,omitempty"`
}

// NewPlanned constructs a valid initial planned slot State.
func NewPlanned(slot string, ceiling int64, opID string, binding Binding, metadata map[string]string) (State, error) {
	s := State{
		Status:      StatusPlanned,
		Acceptance:  AcceptancePending,
		Slot:        slot,
		OperationID: opID,
		Binding:     binding,
		Ceiling:     ceiling,
		LastReason:  ReasonPlanned,
		Metadata:    maps.Clone(metadata),
	}
	if err := s.Validate(); err != nil {
		return State{}, err
	}
	return s, nil
}

// Clone returns a deep copy of s with no shared pointer, slice, or map aliases.
func (s State) Clone() State {
	cp := s
	cp.Receipt = s.Receipt.Clone()
	cp.Metadata = maps.Clone(s.Metadata)
	return cp
}

// Validate checks all structural and accounting invariants on s.
func (s State) Validate() error {
	if !s.Status.Valid() || !s.Acceptance.Valid() || !isValidToken(s.Slot) {
		return ErrInvalidState
	}
	if s.Ceiling <= 0 || s.Held < 0 || s.SettledCost < 0 || s.Held > s.Ceiling || s.SettledCost > s.Ceiling {
		return ErrInvalidState
	}
	if s.LastReason != "" && !s.LastReason.Valid() {
		return ErrInvalidState
	}
	if !isValidStringMap(s.Metadata) {
		return ErrInvalidState
	}
	switch s.Status {
	case StatusPlanned:
		if s.Held != 0 || s.SettledCost != 0 || s.Attempt != 0 || s.HoldReleased || s.ConflictFence || s.Receipt != nil || s.AbsenceProof != "" {
			return ErrInvalidState
		}
		if s.OperationID != "" && !isValidToken(s.OperationID) {
			return ErrInvalidState
		}
		if !s.Binding.IsZero() && !s.Binding.Valid() {
			return ErrInvalidState
		}
	case StatusSending, StatusObserving:
		if !isValidToken(s.OperationID) || !s.Binding.Valid() || s.Held <= 0 || s.SettledCost != 0 || s.Attempt == 0 || s.HoldReleased || s.Receipt != nil || s.AbsenceProof != "" {
			return ErrInvalidState
		}
	case StatusHeld:
		if !isValidToken(s.OperationID) || !s.Binding.Valid() || s.Held <= 0 || s.SettledCost != 0 || s.Attempt == 0 || s.HoldReleased || !s.ConflictFence || s.Receipt != nil || s.AbsenceProof != "" {
			return ErrInvalidState
		}
	case StatusApplied, StatusRejected:
		if !isValidToken(s.OperationID) || !s.Binding.Valid() || s.Held != 0 || s.Attempt == 0 || s.HoldReleased || s.ConflictFence || s.AbsenceProof != "" {
			return ErrInvalidState
		}
		if s.Receipt == nil || !s.Receipt.Valid() || !s.Receipt.Verified || !s.Receipt.CostKnown || s.Receipt.Cost < 0 || s.SettledCost != s.Receipt.Cost {
			return ErrInvalidState
		}
	case StatusRefused:
		if s.Held != 0 || s.SettledCost != 0 || s.Receipt != nil || s.ConflictFence {
			return ErrInvalidState
		}
		if s.Attempt == 0 {
			if s.HoldReleased || s.AbsenceProof != "" {
				return ErrInvalidState
			}
			if s.OperationID != "" && !isValidToken(s.OperationID) {
				return ErrInvalidState
			}
			if !s.Binding.IsZero() && !s.Binding.Valid() {
				return ErrInvalidState
			}
		} else {
			if !s.HoldReleased || !isValidToken(s.OperationID) || !s.Binding.Valid() || !isValidToken(s.AbsenceProof) {
				return ErrInvalidState
			}
		}
	default:
		return ErrInvalidState
	}
	return nil
}

// Event is a single host-supplied input driving Evaluate or Transition.
type Event struct {
	Kind                 EventKind         `json:"kind"`
	OperationID          string            `json:"operation_id,omitempty"`
	Binding              Binding           `json:"binding,omitempty"`
	ExpectedIssuer       string            `json:"expected_issuer,omitempty"`
	Hold                 int64             `json:"hold,omitempty"`
	FenceValid           bool              `json:"fence_valid,omitempty"`
	LiveGatesValid       bool              `json:"live_gates_valid,omitempty"`
	Lookup               effect.Lookup     `json:"lookup,omitempty"`
	Replay               effect.Replay     `json:"replay,omitempty"`
	PermissionWithdrawn  bool              `json:"permission_withdrawn,omitempty"`
	AbsenceProofVerified bool              `json:"absence_proof_verified,omitempty"`
	AbsenceProof         string            `json:"absence_proof,omitempty"`
	Receipt              *Receipt          `json:"receipt,omitempty"`
	Reason               Reason            `json:"reason,omitempty"`
	Metadata             map[string]string `json:"metadata,omitempty"`
}

// Clone returns a deep copy of e with no shared pointer, slice, or map aliases.
func (e Event) Clone() Event {
	cp := e
	cp.Receipt = e.Receipt.Clone()
	cp.Metadata = maps.Clone(e.Metadata)
	return cp
}

// Decision is the deterministic output of Evaluate(State, Event).
type Decision struct {
	State              State              `json:"state"`
	Outcome            Outcome            `json:"outcome"`
	Reason             Reason             `json:"reason"`
	Disposition        effect.Disposition `json:"disposition,omitempty"`
	Quarantine         bool               `json:"quarantine,omitempty"`
	AuthorityRestored  bool               `json:"authority_restored"`
	SettleAmount       int64              `json:"settle_amount,omitempty"`
	ReleaseHoldAmount  int64              `json:"release_hold_amount,omitempty"`
	ReserveHoldAmount  int64              `json:"reserve_hold_amount,omitempty"`
	AttemptIncremented bool               `json:"attempt_incremented,omitempty"`
}

// Transition evaluates ev against state and returns the resulting deep-copied
// State and any refusal or quarantine error.
func Transition(state State, ev Event) (State, error) {
	dec, err := Evaluate(state, ev)
	return dec.State, err
}

// Evaluate checks state and ev against the Fari 5 obligation policy, invoking
// effect.Recover directly for open slots (sending, observing, held).
// Returned state is always a deep copy; on rejection or quarantine it matches
// state without modification.
func Evaluate(state State, ev Event) (Decision, error) {
	cur := state.Clone()
	inEv := ev.Clone()

	stateValid := cur.Validate() == nil
	if stateValid && (!isValidStringMap(inEv.Metadata) ||
		(inEv.OperationID != "" && !isValidToken(inEv.OperationID)) ||
		(!inEv.Binding.IsZero() && !inEv.Binding.Valid())) {
		return rejectedDecision(cur, inEv.Kind, ErrInvalidEvent, ReasonInvalidEvent, "")
	}

	var (
		disp                 effect.Disposition
		lookupValidForEvent  = true
		lookupIsProvenAbsent bool
	)

	if stateValid && cur.Status.IsOpen() && inEv.Kind.Valid() {
		switch inEv.Kind {
		case EventRecover:
			disp = effect.Recover(inEv.Lookup, inEv.Replay)
			lookupIsProvenAbsent = inEv.Lookup == effect.ProvenAbsent
		case EventPending:
			if inEv.Lookup != "" && inEv.Lookup != effect.Pending {
				lookupValidForEvent = false
			} else {
				disp = effect.Recover(effect.Pending, inEv.Replay)
			}
		case EventUncertain:
			lookup := inEv.Lookup
			if lookup == "" {
				lookup = effect.Uncertain
			}
			probe := effect.Recover(lookup, effect.Replay{})
			if probe != effect.Hold || inEv.Lookup == effect.ProvenAbsent {
				lookupValidForEvent = false
			} else {
				disp = probe
			}
		case EventWithdrawAbsent:
			if inEv.Lookup != "" && inEv.Lookup != effect.ProvenAbsent {
				lookupValidForEvent = false
			} else {
				disp = effect.Recover(effect.ProvenAbsent, effect.Replay{GateCurrent: inEv.Replay.GateCurrent})
				lookupIsProvenAbsent = true
			}
		}
	}

	hasUnexpectedHold := inEv.Hold != 0
	if inEv.Kind == EventClaim {
		hasUnexpectedHold = false
	} else if inEv.Kind == EventRecover && disp == effect.RetrySame && inEv.Hold == cur.Held {
		hasUnexpectedHold = false
	}

	cancelReason := string(ReasonCancelledBeforeSend)
	cancelReasonValid := true
	if inEv.Kind == EventCancel && inEv.Reason != "" {
		if inEv.Reason.Valid() {
			cancelReason = string(inEv.Reason)
		} else {
			cancelReason = ""
			cancelReasonValid = false
		}
	}

	receiptPresent := inEv.Receipt != nil
	receiptStructValid := receiptPresent && inEv.Receipt.Valid()
	receiptVerified := receiptStructValid && inEv.Receipt.Verified
	receiptCostKnown := receiptStructValid && inEv.Receipt.CostKnown
	var receiptCost int64
	var receiptAcceptance uint8
	if receiptPresent {
		receiptCost = inEv.Receipt.Cost
		receiptAcceptance = uint8(inEv.Receipt.Acceptance)
	}
	receiptIssuerMatches := false
	if receiptPresent && isValidToken(inEv.ExpectedIssuer) {
		receiptIssuerMatches = inEv.Receipt.Issuer == inEv.ExpectedIssuer
	}
	receiptMatchesRecorded := receiptPresent && cur.Receipt != nil && cur.Receipt.Equal(inEv.Receipt)

	in := fariobligation.TransitionInput{
		FromStatus:             uint8(cur.Status),
		FromAcceptance:         uint8(cur.Acceptance),
		StateValid:             stateValid,
		EventKind:              uint8(inEv.Kind),
		StateHasOpId:           cur.OperationID != "",
		StateHasBinding:        !cur.Binding.IsZero(),
		EventHasOpId:           isValidToken(inEv.OperationID),
		EventHasBinding:        inEv.Binding.Valid(),
		OpIdMatches:            cur.OperationID != "" && inEv.OperationID == cur.OperationID,
		BindingMatches:         !cur.Binding.IsZero() && cur.Binding.Equal(inEv.Binding),
		Ceiling:                cur.Ceiling,
		Held:                   cur.Held,
		Attempt:                cur.Attempt,
		ClaimHold:              inEv.Hold,
		HasUnexpectedHold:      hasUnexpectedHold,
		FenceValid:             inEv.FenceValid,
		LiveGatesValid:         inEv.LiveGatesValid,
		ReplayGateCurrent:      inEv.Replay.GateCurrent,
		PermissionWithdrawn:    inEv.PermissionWithdrawn,
		AbsenceProofVerified:   inEv.AbsenceProofVerified,
		HasAbsenceProof:        isValidToken(inEv.AbsenceProof),
		LookupValidForEvent:    lookupValidForEvent,
		LookupIsProvenAbsent:   lookupIsProvenAbsent,
		RecoverDisposition:     string(disp),
		ReceiptPresent:         receiptPresent,
		ReceiptStructValid:     receiptStructValid,
		ReceiptVerified:        receiptVerified,
		ReceiptIssuerMatches:   receiptIssuerMatches,
		ReceiptCostKnown:       receiptCostKnown,
		ReceiptCost:            receiptCost,
		ReceiptMatchesRecorded: receiptMatchesRecorded,
		ReceiptAcceptance:      receiptAcceptance,
		CancelReason:           cancelReason,
		CancelReasonValid:      cancelReasonValid,
		AttemptWouldOverflow:   cur.Attempt == math.MaxUint64,
	}

	out, err := fariobligation.TryDecideTransition(in)
	if err != nil {
		return rejectedDecision(cur, inEv.Kind, ErrInvalidEvent, ReasonInvalidEvent, disp)
	}

	reason := Reason(out.Reason)
	switch Outcome(out.Outcome) {
	case OutcomeTransition:
		next := cur.Clone()
		next.Status = Status(out.ToStatus)
		next.Acceptance = BusinessAcceptance(out.ToAcceptance)
		next.Held = out.NextHeld
		next.Attempt = out.NextAttempt
		next.ConflictFence = out.ConflictFence
		next.LastReason = reason
		if inEv.Kind == EventClaim {
			next.OperationID = inEv.OperationID
			next.Binding = inEv.Binding
		}
		if out.RecordReceipt {
			next.Receipt = inEv.Receipt.Clone()
			next.SettledCost = out.SettleAmount
		}
		if out.RecordAbsenceProof {
			next.AbsenceProof = inEv.AbsenceProof
			next.HoldReleased = true
		}
		if err := next.Validate(); err != nil {
			return rejectedDecision(cur, inEv.Kind, ErrInvalidState, ReasonInvalidState, disp)
		}
		return Decision{
			State:              next,
			Outcome:            OutcomeTransition,
			Reason:             reason,
			Disposition:        disp,
			Quarantine:         false,
			AuthorityRestored:  false,
			SettleAmount:       out.SettleAmount,
			ReleaseHoldAmount:  out.ReleaseHoldAmount,
			ReserveHoldAmount:  out.ReserveHoldAmount,
			AttemptIncremented: out.AttemptIncremented,
		}, nil

	case OutcomeIdempotent:
		return Decision{
			State:             cur,
			Outcome:           OutcomeIdempotent,
			Reason:            reason,
			Disposition:       disp,
			Quarantine:        false,
			AuthorityRestored: false,
		}, nil

	case OutcomeQuarantined:
		terr := &TransitionError{
			Err:        ErrReceiptConflict,
			From:       cur.Status,
			Event:      inEv.Kind,
			Reason:     reason,
			Quarantine: true,
		}
		return Decision{
			State:             cur,
			Outcome:           OutcomeQuarantined,
			Reason:            reason,
			Disposition:       disp,
			Quarantine:        true,
			AuthorityRestored: false,
		}, terr

	default:
		return rejectedDecision(cur, inEv.Kind, mapErrCode(out.ErrCode), reason, disp)
	}
}

func rejectedDecision(cur State, kind EventKind, sentinel error, reason Reason, disp effect.Disposition) (Decision, error) {
	if reason == "" {
		reason = ReasonInvalidEvent
	}
	terr := &TransitionError{
		Err:    sentinel,
		From:   cur.Status,
		Event:  kind,
		Reason: reason,
	}
	return Decision{
		State:             cur,
		Outcome:           OutcomeRejected,
		Reason:            reason,
		Disposition:       disp,
		Quarantine:        false,
		AuthorityRestored: false,
	}, terr
}

func mapErrCode(code string) error {
	switch code {
	case "invalid_state":
		return ErrInvalidState
	case "invalid_event":
		return ErrInvalidEvent
	case "invalid_transition":
		return ErrInvalidTransition
	case "gate_rejected":
		return ErrGateRejected
	case "identity_mismatch":
		return ErrIdentityMismatch
	case "receipt_invalid":
		return ErrReceiptInvalid
	case "receipt_conflict":
		return ErrReceiptConflict
	case "cost_invalid":
		return ErrCostInvalid
	case "cost_overrun":
		return ErrCostOverrun
	case "attempt_overflow":
		return ErrAttemptOverflow
	default:
		return ErrInvalidEvent
	}
}

func isValidToken(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && len(s) <= maxTokenBytes
}

func isValidStringMap(m map[string]string) bool {
	for k, v := range m {
		if !isValidToken(k) || !utf8.ValidString(v) || len(v) > maxTokenBytes {
			return false
		}
	}
	return true
}

func unmarshalJSONString(data []byte, sentinel error, label string) (string, error) {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return "", fmt.Errorf("%w: null %s", sentinel, label)
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", fmt.Errorf("%w: invalid %s: %v", sentinel, label, err)
	}
	return s, nil
}
