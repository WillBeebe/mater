package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

const (
	supportedHostVersionV1  = "ref-host/v1"
	supportedHostVersionV11 = "ref-host/v1.1"
)

var (
	supportedHostVersions = map[string]bool{
		supportedHostVersionV1:  true,
		supportedHostVersionV11: true,
	}
	errLostCommitReply      = errors.New("contracttest: lost commit reply")
	errLostReceiverReply    = errors.New("contracttest: lost receiver reply")
	errUnknownHostVer       = errors.New("contracttest: unknown persisted host version")
	errScopeMismatch        = errors.New("contracttest: persisted scope mismatch")
	errOwnerActive          = errors.New("contracttest: owner already active")
	errOwnerConflict        = errors.New("contracttest: durable owner or generation changed")
	errHostStopped          = errors.New("contracttest: stopped host cannot mutate or send")
	errShadowNoSend         = errors.New("contracttest: shadow mode cannot execute side effects")
	errSendNotAuthorized    = errors.New("contracttest: send not authorized at dispatch")
	errInjectedPersist      = errors.New("contracttest: injected persistence failure")
	errStateCorrupt         = errors.New("contracttest: persisted slot/budget invariant mismatch")
	errAbsenceFalse         = errors.New("contracttest: receiver records operation as already applied")
	errSendInFlight         = errors.New("contracttest: send attempt currently in flight")
	errDedupCoverageLost    = errors.New("contracttest: full-interval durable receiver deduplication coverage broken")
	errBlockedReceipt       = errors.New("contracttest: operation blocked pending cost reconciliation")
	errMissingHostState     = errors.New("contracttest: persisted host state missing on reopen")
	errMissingReceiverState = errors.New("contracttest: persisted receiver state missing or replaced")
)

type storeEntry struct {
	mu            sync.Mutex
	activeOwnerID string
}

var (
	storeRegistryMu sync.Mutex
	storeRegistry   = make(map[string]*storeEntry)
	instanceSeq     atomic.Uint64
)

func nextInstanceID() string {
	return fmt.Sprintf("host-%d", instanceSeq.Add(1))
}

func storeEntryForPath(hostPath string) *storeEntry {
	key := filepath.Clean(hostPath)
	if abs, err := filepath.Abs(key); err == nil {
		key = abs
	}
	storeRegistryMu.Lock()
	defer storeRegistryMu.Unlock()
	ent, ok := storeRegistry[key]
	if !ok {
		ent = &storeEntry{}
		storeRegistry[key] = ent
	}
	return ent
}

type storedRequest struct {
	Seq           uint64               `json:"seq"`
	KeyDigest     string               `json:"key_digest"`
	Binding       mater.RequestBinding `json:"binding"`
	BindingDigest string               `json:"binding_digest"`
	Input         FactInput            `json:"input"`
	Committed     bool                 `json:"committed"`
	DecisionID    string               `json:"decision_id,omitempty"`
	PlanDigest    string               `json:"plan_digest,omitempty"`
}

type storedSource struct {
	Revision uint64              `json:"revision"`
	Value    string              `json:"value"`
	Status   kernel.SourceStatus `json:"status,omitempty"`
}

type persistedCounters struct {
	StaleCommits      *int64 `json:"stale_commits"`
	UnauthorizedSends *int64 `json:"unauthorized_sends"`
	IdleModelCalls    *int64 `json:"idle_model_calls"`
	CrossScopeReads   *int64 `json:"cross_scope_reads"`
}

type opDedupCoverage struct {
	Covered bool   `json:"covered"`
	Epoch   uint64 `json:"epoch"`
	StoreID string `json:"store_id,omitempty"`
}

type storedSlotSupport struct {
	SourceID      string `json:"source_id"`
	Revision      uint64 `json:"revision"`
	ContentDigest string `json:"content_digest"`
}

type storedBlockedReceipt struct {
	Reason  obligation.Reason  `json:"reason"`
	Applied bool               `json:"applied"`
	Receipt obligation.Receipt `json:"receipt"`
}

type hostDisk struct {
	Scope            mater.Scope                     `json:"scope"`
	HostVersion      string                          `json:"host_version"`
	ProfileVersion   string                          `json:"profile_version"`
	BetaPolicy       string                          `json:"beta_policy"`
	OwnerID          string                          `json:"owner_id,omitempty"`
	WriteGen         uint64                          `json:"write_gen"`
	Epoch            uint64                          `json:"epoch"`
	Revision         uint64                          `json:"revision"`
	TaskGen          uint64                          `json:"task_gen"`
	Active           bool                            `json:"active"`
	NextSeq          uint64                          `json:"next_seq"`
	CursorSeq        uint64                          `json:"cursor_seq"`
	SettlementCount  int64                           `json:"settlement_count"`
	RejectedClaims   int64                           `json:"rejected_claims"`
	Sources          map[string]storedSource         `json:"sources"`
	CommittedSources map[string]storedSource         `json:"committed_sources"`
	Requests         map[string]*storedRequest       `json:"requests"`
	Unconsumed       []string                        `json:"unconsumed"`
	IntakeLog        []FactInput                     `json:"intake_log"`
	Decisions        map[string]DecisionSummary      `json:"decisions"`
	Views            map[string]ViewSnapshot         `json:"views"`
	SlotsByOp        map[string]obligation.State     `json:"slots_by_op"`
	LatestSlotOp     map[string]string               `json:"latest_slot_op"`
	TerminalOps      map[string]int64                `json:"terminal_ops"`
	OpDedupStart     map[string]opDedupCoverage      `json:"op_dedup_start,omitempty"`
	SlotSupport      map[string][]storedSlotSupport  `json:"slot_support,omitempty"`
	BlockedReceipts  map[string]storedBlockedReceipt `json:"blocked_receipts,omitempty"`
	Budget           budget.BudgetLedgerSnapshot     `json:"budget"`
	CommittedTrace   []TraceRecord                   `json:"committed_trace"`
	AttemptedTrace   []TraceRecord                   `json:"attempted_trace"`
	Counters         persistedCounters               `json:"counters"`
}

func cloneHostDisk(d hostDisk) (hostDisk, error) {
	raw, err := json.Marshal(d)
	if err != nil {
		return hostDisk{}, err
	}
	var cp hostDisk
	if err := json.Unmarshal(raw, &cp); err != nil {
		return hostDisk{}, err
	}
	ensureDiskMaps(&cp)
	return cp, nil
}

func ensureDiskMaps(d *hostDisk) {
	if d.Sources == nil {
		d.Sources = make(map[string]storedSource)
	}
	if d.CommittedSources == nil {
		d.CommittedSources = make(map[string]storedSource)
	}
	if d.Requests == nil {
		d.Requests = make(map[string]*storedRequest)
	}
	if d.Decisions == nil {
		d.Decisions = make(map[string]DecisionSummary)
	}
	if d.Views == nil {
		d.Views = make(map[string]ViewSnapshot)
	}
	if d.SlotsByOp == nil {
		d.SlotsByOp = make(map[string]obligation.State)
	}
	if d.LatestSlotOp == nil {
		d.LatestSlotOp = make(map[string]string)
	}
	if d.TerminalOps == nil {
		d.TerminalOps = make(map[string]int64)
	}
	if d.OpDedupStart == nil {
		d.OpDedupStart = make(map[string]opDedupCoverage)
	}
	if d.SlotSupport == nil {
		d.SlotSupport = make(map[string][]storedSlotSupport)
	}
	if d.BlockedReceipts == nil {
		d.BlockedReceipts = make(map[string]storedBlockedReceipt)
	}
}

func int64Ptr(v int64) *int64 { return &v }

func incPtr(p **int64) {
	if *p == nil {
		*p = int64Ptr(1)
		return
	}
	v := **p + 1
	*p = &v
}

func checkedAddInt64(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func validateReconciledDisk(d *hostDisk, l *budget.BudgetLedger) error {
	if d.SettlementCount < 0 || d.RejectedClaims < 0 {
		return fmt.Errorf("%w: negative persisted counters", errStateCorrupt)
	}
	snap := l.Snapshot()
	var openHeld, settledSum int64
	var openCount int
	var settlementCount int64
	openOpBySlot := make(map[string]string)

	for opID, st := range d.SlotsByOp {
		if opID == "" || st.OperationID != opID {
			return fmt.Errorf("%w: slots_by_op key %q != operation_id %q", errStateCorrupt, opID, st.OperationID)
		}
		if err := st.Validate(); err != nil {
			return fmt.Errorf("%w: slot %s invalid: %v", errStateCorrupt, opID, err)
		}
		if _, ok := d.LatestSlotOp[st.Slot]; !ok {
			return fmt.Errorf("%w: slot %s missing latest_slot_op pointer for %s", errStateCorrupt, opID, st.Slot)
		}
		if st.Status.IsOpen() {
			if prevOpen, dup := openOpBySlot[st.Slot]; dup {
				return fmt.Errorf("%w: slot %s has multiple open duties (%s and %s)", errStateCorrupt, st.Slot, prevOpen, opID)
			}
			openOpBySlot[st.Slot] = opID
		}
		_, inHolds := snap.Holds[opID]
		termAmt, inTerm := d.TerminalOps[opID]

		switch st.Status {
		case obligation.StatusPlanned:
			if st.Held != 0 || inHolds || inTerm {
				return fmt.Errorf("%w: planned slot %s has hold/terminal entry", errStateCorrupt, opID)
			}
		case obligation.StatusSending, obligation.StatusObserving, obligation.StatusHeld:
			if inTerm {
				return fmt.Errorf("%w: open slot %s also present in terminal_ops", errStateCorrupt, opID)
			}
			if !inHolds || snap.Holds[opID] != st.Held {
				return fmt.Errorf("%w: open slot %s hold %d != budget hold %d (present=%v)", errStateCorrupt, opID, st.Held, snap.Holds[opID], inHolds)
			}
			var ok bool
			openHeld, ok = checkedAddInt64(openHeld, st.Held)
			if !ok {
				return fmt.Errorf("%w: open hold sum overflow", errStateCorrupt)
			}
			openCount++
		case obligation.StatusApplied, obligation.StatusRejected:
			if inHolds {
				return fmt.Errorf("%w: terminal slot %s still holds budget", errStateCorrupt, opID)
			}
			if !inTerm || termAmt != st.SettledCost {
				return fmt.Errorf("%w: terminal slot %s cost mismatch (terminal_ops=%d present=%v slot=%d)", errStateCorrupt, opID, termAmt, inTerm, st.SettledCost)
			}
			if sAmt, inSettled := snap.Settled[opID]; inSettled && sAmt != st.SettledCost {
				return fmt.Errorf("%w: terminal slot %s settled map mismatch (%d != %d)", errStateCorrupt, opID, sAmt, st.SettledCost)
			}
			var ok bool
			settledSum, ok = checkedAddInt64(settledSum, st.SettledCost)
			if !ok {
				return fmt.Errorf("%w: cumulative settled sum overflow", errStateCorrupt)
			}
			settlementCount++
		case obligation.StatusRefused:
			if inHolds || st.SettledCost != 0 {
				return fmt.Errorf("%w: refused slot %s has hold or nonzero settled cost", errStateCorrupt, opID)
			}
			if st.HoldReleased && (!inTerm || termAmt != 0) {
				return fmt.Errorf("%w: withdrawn slot %s missing zero terminal_ops record", errStateCorrupt, opID)
			}
			if inTerm && termAmt != 0 {
				return fmt.Errorf("%w: refused slot %s nonzero terminal_ops=%d", errStateCorrupt, opID, termAmt)
			}
		default:
			return fmt.Errorf("%w: unexpected slot status %s", errStateCorrupt, st.Status)
		}
	}

	for opID, termAmt := range d.TerminalOps {
		if termAmt < 0 {
			return fmt.Errorf("%w: negative terminal_ops[%s]=%d", errStateCorrupt, opID, termAmt)
		}
		st, ok := d.SlotsByOp[opID]
		if !ok || !st.Status.IsTerminal() {
			return fmt.Errorf("%w: terminal_ops[%s] lacks terminal slot", errStateCorrupt, opID)
		}
		if termAmt != st.SettledCost {
			return fmt.Errorf("%w: terminal_ops[%s]=%d != settled_cost=%d", errStateCorrupt, opID, termAmt, st.SettledCost)
		}
	}
	for opID, sAmt := range snap.Settled {
		st, ok := d.SlotsByOp[opID]
		if !ok || !st.Status.IsTerminal() || st.SettledCost != sAmt || d.TerminalOps[opID] != sAmt {
			return fmt.Errorf("%w: budget settled entry %s=%d does not match slot history", errStateCorrupt, opID, sAmt)
		}
	}
	if settlementCount != d.SettlementCount {
		return fmt.Errorf("%w: settlement_count=%d != terminal slots=%d", errStateCorrupt, d.SettlementCount, settlementCount)
	}
	if settledSum != snap.Spent {
		return fmt.Errorf("%w: terminal settled sum=%d != budget spent=%d", errStateCorrupt, settledSum, snap.Spent)
	}
	if settlementCount > 0 && snap.MaxSettledOps > 0 && len(snap.Settled) == 0 {
		return fmt.Errorf("%w: budget settled history cleared while %d paid settlements remain", errStateCorrupt, settlementCount)
	}
	if openHeld != snap.Held || len(snap.Holds) != openCount {
		return fmt.Errorf("%w: open holds sum=%d count=%d != budget held=%d holds=%d", errStateCorrupt, openHeld, openCount, snap.Held, len(snap.Holds))
	}
	for slotName, opID := range d.LatestSlotOp {
		st, ok := d.SlotsByOp[opID]
		if !ok {
			return fmt.Errorf("%w: latest_slot_op[%s] references unknown op %s", errStateCorrupt, slotName, opID)
		}
		if st.Slot != slotName {
			return fmt.Errorf("%w: latest_slot_op[%s] references slot %s (%s)", errStateCorrupt, slotName, st.Slot, opID)
		}
		if openOp, hasOpen := openOpBySlot[slotName]; hasOpen && opID != openOp {
			return fmt.Errorf("%w: latest_slot_op[%s]=%s ignores open duty %s", errStateCorrupt, slotName, opID, openOp)
		}
	}
	for opID, cov := range d.OpDedupStart {
		if _, ok := d.SlotsByOp[opID]; !ok {
			return fmt.Errorf("%w: op_dedup_start[%s] references unknown op", errStateCorrupt, opID)
		}
		if cov.StoreID == "" {
			return fmt.Errorf("%w: op_dedup_start[%s] missing pinned receiver store_id", errStateCorrupt, opID)
		}
	}
	for opID, sup := range d.SlotSupport {
		if _, ok := d.SlotsByOp[opID]; !ok {
			return fmt.Errorf("%w: slot_support[%s] references unknown op", errStateCorrupt, opID)
		}
		if len(sup) == 0 {
			return fmt.Errorf("%w: slot_support[%s] is empty", errStateCorrupt, opID)
		}
		for _, entry := range sup {
			if entry.SourceID == "" || entry.Revision == 0 || entry.ContentDigest == "" {
				return fmt.Errorf("%w: slot_support[%s] has invalid entry %+v", errStateCorrupt, opID, entry)
			}
		}
	}
	for opID, blk := range d.BlockedReceipts {
		st, ok := d.SlotsByOp[opID]
		if !ok || !st.Status.IsOpen() {
			return fmt.Errorf("%w: blocked_receipts[%s] requires an open slot", errStateCorrupt, opID)
		}
		if !blk.Receipt.Valid() || !blk.Receipt.Verified {
			return fmt.Errorf("%w: blocked_receipts[%s] holds invalid or unverified receipt", errStateCorrupt, opID)
		}
		if blk.Receipt.CostKnown && blk.Receipt.Cost >= 0 && blk.Receipt.Cost <= st.Held {
			return fmt.Errorf("%w: blocked_receipts[%s] cost=%d fits within hold=%d", errStateCorrupt, opID, blk.Receipt.Cost, st.Held)
		}
	}
	return nil
}

func (h *refLifecycleHost) loadOrInit(cfg LifecycleConfig, requireExisting bool) error {
	h.store.mu.Lock()
	defer h.store.mu.Unlock()

	raw, err := os.ReadFile(h.hostPath)
	if errors.Is(err, os.ErrNotExist) {
		if requireExisting || cfg.TakeoverAfterCrash {
			return fmt.Errorf("%w: %s", errMissingHostState, h.hostPath)
		}
		l, lerr := budget.NewBoundedBudgetLedger(cfg.TotalBudget, cfg.MaxSettledOps)
		if lerr != nil {
			return lerr
		}
		d := hostDisk{
			Scope:          cfg.Scope,
			HostVersion:    cfg.HostVersion,
			ProfileVersion: cfg.ProfileVersion,
			BetaPolicy:     TwoReviewPolicyCheck,
			WriteGen:       1,
			TaskGen:        1,
			Budget:         l.Snapshot(),
			Counters: persistedCounters{
				StaleCommits:      int64Ptr(0),
				UnauthorizedSends: int64Ptr(0),
				IdleModelCalls:    int64Ptr(0),
				CrossScopeReads:   int64Ptr(0),
			},
		}
		ensureDiskMaps(&d)
		h.disk = d
		h.ledger = l
		return h.writeDiskFileLocked(d)
	}
	if err != nil {
		return err
	}
	var d hostDisk
	if err := json.Unmarshal(raw, &d); err != nil {
		return fmt.Errorf("%w: decode host.json: %v", errStateCorrupt, err)
	}
	if !supportedHostVersions[d.HostVersion] {
		return fmt.Errorf("%w: disk=%q", errUnknownHostVer, d.HostVersion)
	}
	if d.Scope != cfg.Scope {
		return fmt.Errorf("%w: disk=%+v cfg=%+v", errScopeMismatch, d.Scope, cfg.Scope)
	}
	ensureDiskMaps(&d)
	l, err := budget.RestoreBudgetLedger(d.Budget)
	if err != nil {
		return fmt.Errorf("%w: budget: %v", errStateCorrupt, err)
	}
	if err := validateReconciledDisk(&d, l); err != nil {
		return err
	}
	// Compatible version upgrade preserves data and advances persisted host version on next write.
	d.HostVersion = cfg.HostVersion
	h.disk = d
	h.ledger = l
	return nil
}

func (h *refLifecycleHost) writeDiskFileLocked(d hostDisk) error {
	if h.fault.FailNextPersist {
		h.fault.FailNextPersist = false
		return errInjectedPersist
	}
	if err := os.MkdirAll(filepath.Dir(h.hostPath), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, err = durable.ReplaceFile(h.hostPath, raw, durable.Options{Perm: 0o600})
	return err
}

func (h *refLifecycleHost) verifyDiskOwnerStoreLocked() (hostDisk, error) {
	if h.store.activeOwnerID != "" && h.store.activeOwnerID != h.instanceID {
		return hostDisk{}, errOwnerConflict
	}
	raw, err := os.ReadFile(h.hostPath)
	if err != nil {
		return hostDisk{}, err
	}
	var cur hostDisk
	if err := json.Unmarshal(raw, &cur); err != nil {
		return hostDisk{}, fmt.Errorf("%w: decode host.json: %v", errStateCorrupt, err)
	}
	ensureDiskMaps(&cur)
	if cur.Scope != h.cfg.Scope {
		return hostDisk{}, errScopeMismatch
	}
	if cur.Epoch != h.disk.Epoch || cur.OwnerID != h.disk.OwnerID || cur.Active != h.disk.Active {
		return hostDisk{}, errOwnerConflict
	}
	if cur.Revision != h.disk.Revision || cur.TaskGen != h.disk.TaskGen || cur.WriteGen != h.disk.WriteGen {
		return hostDisk{}, errOwnerConflict
	}
	return cur, nil
}

func (h *refLifecycleHost) checkOwnerFreshLocked() error {
	if h.crashed || h.released {
		return errHostStopped
	}
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	_, err := h.verifyDiskOwnerStoreLocked()
	return err
}

func (h *refLifecycleHost) commitStagedLocked(staged hostDisk, stagedLedger *budget.BudgetLedger) error {
	if h.crashed || h.released {
		return errHostStopped
	}
	staged.WriteGen++
	staged.Budget = stagedLedger.Snapshot()
	if err := validateReconciledDisk(&staged, stagedLedger); err != nil {
		return err
	}

	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if _, err := h.verifyDiskOwnerStoreLocked(); err != nil {
		return err
	}
	if err := h.writeDiskFileLocked(staged); err != nil {
		return err
	}
	h.disk = staged
	h.ledger = stagedLedger
	return nil
}

func (h *refLifecycleHost) Recover(_ context.Context, scope mater.Scope) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released {
		return 0, errHostStopped
	}

	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if h.store.activeOwnerID != "" && h.store.activeOwnerID != h.instanceID {
		return 0, errOwnerActive
	}
	raw, err := os.ReadFile(h.hostPath)
	if err != nil {
		return 0, err
	}
	var diskNow hostDisk
	if err := json.Unmarshal(raw, &diskNow); err != nil {
		return 0, fmt.Errorf("%w: decode host.json: %v", errStateCorrupt, err)
	}
	ensureDiskMaps(&diskNow)
	if diskNow.Scope != scope || scope != h.cfg.Scope {
		incPtr(&diskNow.Counters.CrossScopeReads)
		return 0, errScopeMismatch
	}
	if !supportedHostVersions[diskNow.HostVersion] {
		return 0, errUnknownHostVer
	}
	if diskNow.Active && !h.cfg.TakeoverAfterCrash {
		return 0, errOwnerActive
	}
	l, err := budget.RestoreBudgetLedger(diskNow.Budget)
	if err != nil {
		return 0, fmt.Errorf("%w: budget: %v", errStateCorrupt, err)
	}
	if err := validateReconciledDisk(&diskNow, l); err != nil {
		return 0, err
	}
	// Rebuild and validate compiled program from acquired disk state before lease publication.
	newPlan, newProf, newProg, perr := h.buildProgram(diskNow.BetaPolicy, diskNow.ProfileVersion)
	if perr != nil {
		return 0, perr
	}
	diskNow.HostVersion = h.cfg.HostVersion
	diskNow.WriteGen++
	diskNow.Epoch++
	diskNow.OwnerID = h.instanceID
	diskNow.Active = true
	diskNow.Budget = l.Snapshot()
	if err := h.writeDiskFileLocked(diskNow); err != nil {
		return 0, err
	}
	h.store.activeOwnerID = h.instanceID
	h.hasLease = true
	h.plan, h.prof, h.prog = newPlan, newProf, newProg
	h.disk = diskNow
	h.ledger = l
	return h.disk.Epoch, nil
}

func (h *refLifecycleHost) Release(ctx context.Context, owner mater.Owner) error {
	for {
		h.mu.Lock()
		if h.crashed {
			h.mu.Unlock()
			// Suppress Release writes after CrashStop so newer bytes cannot be overwritten.
			return nil
		}
		if h.totalInFlightLocked() > 0 {
			sendDone := h.sendDoneCh
			crashCh := h.crashCh
			onWait := h.fault.OnStopWaitSenders
			h.fault.OnStopWaitSenders = nil
			h.mu.Unlock()
			if onWait != nil {
				onWait()
			}
			select {
			case <-sendDone:
				continue
			case <-crashCh:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		defer h.mu.Unlock()

		h.store.mu.Lock()
		defer h.store.mu.Unlock()
		if h.store.activeOwnerID == h.instanceID {
			h.store.activeOwnerID = ""
		}
		if _, err := h.verifyDiskOwnerStoreLocked(); err != nil {
			return err
		}
		if h.disk.Epoch != owner.Epoch {
			return errOwnerConflict
		}
		staged, err := cloneHostDisk(h.disk)
		if err != nil {
			return err
		}
		staged.WriteGen++
		staged.Active = false
		staged.Budget = h.ledger.Snapshot()
		if err := h.writeDiskFileLocked(staged); err != nil {
			return err
		}
		h.disk = staged
		return nil
	}
}

type hostRunState struct {
	ada    mater.Ada
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	err    error
}

func (r *hostRunState) Err() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *hostRunState) setErr(err error) {
	r.mu.Lock()
	r.err = err
	r.mu.Unlock()
}

func slotTraceString(s kernel.RequestedSlot, tamperPayload bool) string {
	payloadDigest := s.Payload.Digest()
	if tamperPayload {
		payloadDigest = kernel.ContentDigest([]byte("tampered"))
	}
	return fmt.Sprintf("%s:%d:%s:%s:%s:%s", s.Name, s.Cost, s.Capability, s.Purpose, s.Schema, payloadDigest)
}
