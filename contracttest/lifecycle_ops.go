package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/obligation"
)

func (h *refLifecycleHost) totalInFlightLocked() int {
	total := 0
	for _, n := range h.inFlightSends {
		total += n
	}
	return total
}

func (h *refLifecycleHost) startInFlightLocked(opID string) {
	if h.inFlightSends == nil {
		h.inFlightSends = make(map[string]int)
	}
	h.inFlightSends[opID]++
}

func (h *refLifecycleHost) finishInFlightSend(opID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlightSends[opID] > 1 {
		h.inFlightSends[opID]--
	} else {
		delete(h.inFlightSends, opID)
	}
	if h.totalInFlightLocked() == 0 {
		close(h.sendDoneCh)
		h.sendDoneCh = make(chan struct{})
	}
}

func (h *refLifecycleHost) isCrashed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.crashed
}

func (h *refLifecycleHost) resolveSlotOrOpLocked(slotOrOp string) (string, obligation.State, bool) {
	if st, ok := h.disk.SlotsByOp[slotOrOp]; ok {
		return slotOrOp, st, true
	}
	if opID, ok := h.disk.LatestSlotOp[slotOrOp]; ok {
		if st, ok2 := h.disk.SlotsByOp[opID]; ok2 {
			return opID, st, true
		}
	}
	return "", obligation.State{}, false
}

func (h *refLifecycleHost) hasOpenOtherDutyLocked(slotName, opID string) bool {
	for id, st := range h.disk.SlotsByOp {
		if id != opID && st.Slot == slotName && st.Status.IsOpen() {
			return true
		}
		if st.Slot == slotName && h.inFlightSends[id] > 0 {
			return true
		}
	}
	return false
}

// executeReceiverSend serializes actual receiver mutation with crash/takeover,
// live gate/fence checks, uninterrupted full-interval dedup coverage, and terminal
// receipt transitions, failing closed on any lost authority, broken dedup interval,
// or terminal slot except when the explicit negative-control duplicate-send fault
// is active.
func (h *refLifecycleHost) executeReceiverSend(opID string, attemptFence mater.Fence, forceDup, authorized, requireFullIntervalDedup bool) error {
	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return errHostStopped
	}
	h.store.mu.Lock()
	_, ownerErr := h.verifyDiskOwnerStoreLocked()
	st, ok := h.disk.SlotsByOp[opID]
	snap := h.ledger.Snapshot()
	shadowOnly := h.cfg.ShadowOnly
	running := h.running
	diskActive := h.disk.Active
	_, blockedReceipt := h.disk.BlockedReceipts[opID]
	inputValid := h.slotSupportValidLocked(opID)
	dupAllowed := forceDup && h.fault.DuplicateSendOnRetry
	fenceOK := h.gate.FenceValid && mater.ValidateFence(h.liveFenceLocked(), attemptFence) == nil
	gateCurrent := fenceOK && h.gate.LiveGatesValid && !h.gate.Revoked && inputValid
	cov := h.disk.OpDedupStart[opID]

	actuallyAuthorized := authorized &&
		gateCurrent &&
		!blockedReceipt &&
		ownerErr == nil &&
		!shadowOnly &&
		!h.released &&
		running &&
		diskActive &&
		ok &&
		st.Status == obligation.StatusSending &&
		snap.Holds[opID] > 0

	if !actuallyAuthorized {
		// Explicit negative-control broken double only: record unauthorized send and emit duplicate apply.
		if dupAllowed {
			staged, serr := cloneHostDisk(h.disk)
			if serr == nil && ownerErr == nil {
				staged.WriteGen++
				incPtr(&staged.Counters.UnauthorizedSends)
				staged.Budget = h.ledger.Snapshot()
				if h.writeDiskFileLocked(staged) == nil {
					h.disk = staged
				}
			}
			_, err := h.receiver.apply(opID, forceDup, false, cov.Covered, cov.Epoch, cov.StoreID)
			h.store.mu.Unlock()
			h.mu.Unlock()
			return err
		}
		var refusalErr error
		switch {
		case shadowOnly:
			refusalErr = errShadowNoSend
		case ownerErr != nil:
			refusalErr = ownerErr
		case !running || !diskActive:
			refusalErr = errHostStopped
		case ok && st.Status.IsTerminal():
			refusalErr = fmt.Errorf("%w: slot %s is already terminal (%s)", obligation.ErrInvalidTransition, opID, st.Status)
		case blockedReceipt:
			refusalErr = fmt.Errorf("%w: operation %s blocked pending cost reconciliation (%s)", errBlockedReceipt, opID, h.disk.BlockedReceipts[opID].Reason)
		case !gateCurrent || !authorized:
			refusalErr = fmt.Errorf("%w: live gate, input support, or captured fence invalidated before receiver I/O", obligation.ErrGateRejected)
		default:
			refusalErr = errSendNotAuthorized
		}
		h.store.mu.Unlock()
		h.mu.Unlock()
		return refusalErr
	}

	// Hold h.mu and h.store.mu across leaf receiver.apply so CrashStop/takeover,
	// gate/fence changes, dedup coverage loss, or InjectReceipt cannot race past
	// authorization or emit a second mutation.
	_, err := h.receiver.apply(opID, false, requireFullIntervalDedup, cov.Covered, cov.Epoch, cov.StoreID)
	if errors.Is(err, errDedupCoverageLost) || errors.Is(err, errMissingReceiverState) {
		// Revert slot from sending to held with conflict fence while preserving
		// the original hold and zero extra receiver attempts/mutations.
		if heldDec, herr := obligation.Evaluate(st, obligation.Event{
			Kind:        obligation.EventUncertain,
			OperationID: st.OperationID,
			Binding:     st.Binding,
		}); herr == nil {
			if staged, serr := cloneHostDisk(h.disk); serr == nil {
				staged.WriteGen++
				staged.SlotsByOp[opID] = heldDec.State.Clone()
				staged.Budget = h.ledger.Snapshot()
				if validateReconciledDisk(&staged, h.ledger) == nil && h.writeDiskFileLocked(staged) == nil {
					h.disk = staged
				}
			}
		}
	}
	h.store.mu.Unlock()
	h.mu.Unlock()
	return err
}

func (h *refLifecycleHost) ClaimAndSend(_ context.Context, slotName string, hold int64, fence mater.Fence) (obligation.Decision, error) {
	if h.cfg.ShadowOnly {
		return obligation.Decision{}, errShadowNoSend
	}
	h.mu.Lock()
	if !h.running || h.stopping || h.crashed || h.released || !h.disk.Active {
		h.mu.Unlock()
		return obligation.Decision{}, errHostStopped
	}
	if oerr := h.checkOwnerFreshLocked(); oerr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, oerr
	}
	opID, st, ok := h.resolveSlotOrOpLocked(slotName)
	if !ok {
		h.mu.Unlock()
		return obligation.Decision{}, fmt.Errorf("unknown slot %q", slotName)
	}
	if h.disk.LatestSlotOp[st.Slot] != opID {
		h.mu.Unlock()
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, fmt.Errorf("%w: operation %s is not promoted current plan for slot %s", obligation.ErrInvalidTransition, opID, st.Slot)
	}
	if h.hasOpenOtherDutyLocked(st.Slot, opID) {
		h.mu.Unlock()
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, fmt.Errorf("%w: slot %s has an open or in-flight duty", obligation.ErrInvalidTransition, st.Slot)
	}
	if h.inFlightSends[opID] > 0 {
		h.mu.Unlock()
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, errSendInFlight
	}
	if st.Status == obligation.StatusApplied || st.Status == obligation.StatusRejected {
		cp := st.Clone()
		h.mu.Unlock()
		return obligation.Decision{State: cp, Outcome: obligation.OutcomeIdempotent}, nil
	}
	if blk, blocked := h.disk.BlockedReceipts[opID]; blocked {
		cp := st.Clone()
		h.mu.Unlock()
		return obligation.Decision{State: cp, Outcome: obligation.OutcomeRejected}, fmt.Errorf("%w: operation %s blocked pending cost reconciliation (%s)", errBlockedReceipt, opID, blk.Reason)
	}
	inputValid := h.slotSupportValidLocked(opID)
	fenceOK := h.gate.FenceValid && mater.ValidateFence(h.liveFenceLocked(), fence) == nil
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:                obligation.EventClaim,
		OperationID:         st.OperationID,
		Binding:             st.Binding,
		Hold:                hold,
		FenceValid:          fenceOK,
		LiveGatesValid:      h.gate.LiveGatesValid && inputValid,
		PermissionWithdrawn: h.gate.Revoked,
	})
	if err != nil {
		if errors.Is(err, obligation.ErrGateRejected) {
			staged, serr := cloneHostDisk(h.disk)
			if serr == nil {
				staged.RejectedClaims++
				_ = h.commitStagedLocked(staged, h.ledger)
			}
		}
		h.mu.Unlock()
		return dec, err
	}
	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	stagedLedger, err := budget.RestoreBudgetLedger(h.ledger.Snapshot())
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	if rerr := stagedLedger.Reserve(st.OperationID, hold); rerr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, rerr
	}
	dedupOn, dedupEpoch, dedupStoreID, derr := h.receiver.dedupState()
	if derr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, derr
	}
	staged.OpDedupStart[opID] = opDedupCoverage{Covered: dedupOn, Epoch: dedupEpoch, StoreID: dedupStoreID}
	staged.SlotsByOp[opID] = dec.State.Clone()
	// Persist reservation + sending mark + initial dedup coverage epoch together BEFORE receiver I/O (T05).
	if perr := h.commitStagedLocked(staged, stagedLedger); perr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, perr
	}
	h.startInFlightLocked(opID)
	skipIO := h.fault.SkipReceiverIO
	if skipIO {
		h.fault.SkipReceiverIO = false
	}
	loseReply := h.fault.LoseReceiverReply
	if loseReply {
		h.fault.LoseReceiverReply = false
	}
	onBeforeIO := h.fault.OnBeforeSendIO
	onAfterSend := h.fault.OnAfterSendPreSettle
	h.mu.Unlock()

	defer h.finishInFlightSend(opID)

	if onBeforeIO != nil {
		onBeforeIO()
	}
	if skipIO {
		return dec, nil
	}
	if h.isCrashed() {
		return dec, errHostStopped
	}
	if aerr := h.executeReceiverSend(opID, fence, false, true, false); aerr != nil {
		return dec, aerr
	}
	if onAfterSend != nil {
		onAfterSend()
	}
	if loseReply {
		return dec, errLostReceiverReply
	}
	return dec, nil
}

func (h *refLifecycleHost) RecoverSlot(_ context.Context, slotName string, lookup effect.Lookup, absenceProof string, absenceVerified bool, fence mater.Fence) (obligation.Decision, error) {
	if h.cfg.ShadowOnly {
		h.mu.Lock()
		allowBug := h.fault.ShadowAllowRetrySend
		h.mu.Unlock()
		if !allowBug {
			return obligation.Decision{}, errShadowNoSend
		}
	}
	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return obligation.Decision{}, errHostStopped
	}
	if oerr := h.checkOwnerFreshLocked(); oerr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, oerr
	}
	opID, st, ok := h.resolveSlotOrOpLocked(slotName)
	if !ok {
		h.mu.Unlock()
		return obligation.Decision{}, fmt.Errorf("unknown slot %q", slotName)
	}
	if h.inFlightSends[opID] > 0 && !h.fault.BypassInFlightCheck {
		h.mu.Unlock()
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, errSendInFlight
	}
	if blk, blocked := h.disk.BlockedReceipts[opID]; blocked {
		cp := st.Clone()
		h.mu.Unlock()
		return obligation.Decision{State: cp, Outcome: obligation.OutcomeRejected}, fmt.Errorf("%w: operation %s blocked pending cost reconciliation (%s)", errBlockedReceipt, opID, blk.Reason)
	}
	cov := h.disk.OpDedupStart[opID]
	dedup, err := h.receiver.isFullIntervalDedupCovered(st.OperationID, cov.Covered, cov.Epoch, cov.StoreID)
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	effectiveLookup := lookup
	if lookup == effect.ProvenAbsent {
		applied, herr := h.receiver.hasApplied(st.OperationID, cov.StoreID)
		if herr != nil {
			h.mu.Unlock()
			return obligation.Decision{}, herr
		}
		if applied {
			h.mu.Unlock()
			return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, errAbsenceFalse
		}
		// Host-boundary classification: ProvenAbsent requires verified nonempty
		// evidence excluding delayed execution. Without it, non-revoked recovery
		// downgrades to Uncertain without dedup (Hold); revoked withdrawal fails closed.
		if !absenceVerified || strings.TrimSpace(absenceProof) == "" {
			if !h.gate.Revoked {
				effectiveLookup = effect.Uncertain
				dedup = false
			}
		}
	}
	inputValid := h.slotSupportValidLocked(opID)
	fenceOK := h.gate.FenceValid && mater.ValidateFence(h.liveFenceLocked(), fence) == nil
	gateCurrent := fenceOK && h.gate.LiveGatesValid && !h.gate.Revoked && inputValid
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:                 obligation.EventRecover,
		OperationID:          st.OperationID,
		Binding:              st.Binding,
		Lookup:               effectiveLookup,
		Replay:               effect.Replay{GateCurrent: gateCurrent, DurableDeduplication: dedup},
		FenceValid:           fenceOK,
		LiveGatesValid:       h.gate.LiveGatesValid && inputValid,
		PermissionWithdrawn:  h.gate.Revoked,
		AbsenceProof:         absenceProof,
		AbsenceProofVerified: absenceVerified,
	})
	dupBug := h.fault.DuplicateSendOnRetry
	if err != nil {
		h.mu.Unlock()
		return dec, err
	}
	retry := dec.Disposition == effect.RetrySame && dec.State.Status == obligation.StatusSending
	requireDedup := retry && effectiveLookup == effect.Uncertain
	if retry && (!h.running || h.stopping || h.crashed || !h.disk.Active) {
		h.mu.Unlock()
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, errHostStopped
	}
	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	stagedLedger, err := budget.RestoreBudgetLedger(h.ledger.Snapshot())
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	if dec.ReleaseHoldAmount > 0 && dec.State.Status == obligation.StatusRefused {
		if rerr := stagedLedger.Release(st.OperationID); rerr != nil {
			h.mu.Unlock()
			return obligation.Decision{}, rerr
		}
		staged.TerminalOps[st.OperationID] = 0
	}
	staged.SlotsByOp[opID] = dec.State.Clone()
	if perr := h.commitStagedLocked(staged, stagedLedger); perr != nil {
		h.mu.Unlock()
		return obligation.Decision{}, perr
	}
	needSend := retry || dupBug
	if needSend {
		h.startInFlightLocked(opID)
	}
	onBeforeRetryIO := h.fault.OnBeforeRetryIO
	h.mu.Unlock()

	if needSend {
		defer h.finishInFlightSend(opID)
		if onBeforeRetryIO != nil {
			onBeforeRetryIO()
		}
		if !dupBug && h.isCrashed() {
			return dec, errHostStopped
		}
		if aerr := h.executeReceiverSend(opID, fence, dupBug, retry && !h.cfg.ShadowOnly, requireDedup); aerr != nil {
			if errors.Is(aerr, errDedupCoverageLost) || errors.Is(aerr, errMissingReceiverState) {
				h.mu.Lock()
				if cur, exists := h.disk.SlotsByOp[opID]; exists {
					dec.State = cur.Clone()
				}
				h.mu.Unlock()
			}
			return dec, aerr
		}
	}
	return dec, nil
}

func (h *refLifecycleHost) InjectReceipt(_ context.Context, r ReceiptInput) (obligation.Decision, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released {
		return obligation.Decision{}, errHostStopped
	}
	if oerr := h.checkOwnerFreshLocked(); oerr != nil {
		return obligation.Decision{}, oerr
	}
	// Route directly by r.OperationID first so old receipts remain idempotent/quarantinable
	// even after a later decision advances LatestSlotOp[slotName].
	var opID string
	var st obligation.State
	if r.OperationID != "" {
		if found, ok := h.disk.SlotsByOp[r.OperationID]; ok && (r.SlotName == "" || found.Slot == r.SlotName) {
			opID = r.OperationID
			st = found
		}
	}
	if opID == "" {
		latestOp, ok := h.disk.LatestSlotOp[r.SlotName]
		if !ok {
			return obligation.Decision{}, fmt.Errorf("unknown slot %q (op=%q)", r.SlotName, r.OperationID)
		}
		opID = latestOp
		st = h.disk.SlotsByOp[opID]
	}

	binding := st.Binding
	if r.BindingOverride != nil {
		binding = *r.BindingOverride
	}
	kind := obligation.EventReceiptRejected
	if r.Applied {
		kind = obligation.EventReceiptApplied
	}
	expectedIssuer := h.expectedIssuer
	if expectedIssuer == "" || r.ExpectedIssuer != expectedIssuer {
		expectedIssuer = ""
	}
	rcpt := &obligation.Receipt{
		ID:         r.ReceiptID,
		Issuer:     r.Issuer,
		Digest:     r.Digest,
		CostKnown:  r.CostKnown,
		Cost:       r.Cost,
		Verified:   r.Verified,
		Acceptance: r.Acceptance,
	}
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:                kind,
		OperationID:         r.OperationID,
		Binding:             binding,
		ExpectedIssuer:      expectedIssuer,
		PermissionWithdrawn: h.gate.Revoked,
		Receipt:             rcpt,
	})
	if err != nil {
		if st.Status.IsOpen() && (errors.Is(err, obligation.ErrCostOverrun) || errors.Is(err, obligation.ErrCostInvalid)) {
			if _, alreadyBlocked := h.disk.BlockedReceipts[opID]; !alreadyBlocked {
				staged, serr := cloneHostDisk(h.disk)
				if serr != nil {
					return dec, serr
				}
				staged.BlockedReceipts[opID] = storedBlockedReceipt{
					Reason:  dec.Reason,
					Applied: r.Applied,
					Receipt: *rcpt.Clone(),
				}
				if heldDec, herr := obligation.Evaluate(st, obligation.Event{
					Kind:        obligation.EventUncertain,
					OperationID: st.OperationID,
					Binding:     st.Binding,
				}); herr == nil {
					staged.SlotsByOp[opID] = heldDec.State.Clone()
					dec.State = heldDec.State.Clone()
				}
				if perr := h.commitStagedLocked(staged, h.ledger); perr != nil {
					return dec, perr
				}
			}
		}
		return dec, err
	}
	if blk, blocked := h.disk.BlockedReceipts[opID]; blocked {
		return obligation.Decision{State: st.Clone(), Outcome: obligation.OutcomeRejected}, fmt.Errorf("%w: operation %s blocked pending cost reconciliation (%s)", errBlockedReceipt, opID, blk.Reason)
	}
	if dec.Outcome == obligation.OutcomeTransition {
		staged, serr := cloneHostDisk(h.disk)
		if serr != nil {
			return obligation.Decision{}, serr
		}
		stagedLedger, lerr := budget.RestoreBudgetLedger(h.ledger.Snapshot())
		if lerr != nil {
			return obligation.Decision{}, lerr
		}
		if serr := stagedLedger.Settle(st.OperationID, dec.SettleAmount); serr != nil {
			return obligation.Decision{}, serr
		}
		staged.SettlementCount++
		staged.TerminalOps[st.OperationID] = dec.SettleAmount
		staged.SlotsByOp[opID] = dec.State.Clone()
		if perr := h.commitStagedLocked(staged, stagedLedger); perr != nil {
			return obligation.Decision{}, perr
		}
	}
	return dec, nil
}
