package contracttest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

// refLifecycleHost is a synthetic, test-only persisted reference host strictly for
// the two-review ACCEPTANCE.md fixture. It is NOT a generic production store.
type refLifecycleHost struct {
	mu         sync.Mutex
	instanceID string
	store      *storeEntry
	cfg        LifecycleConfig
	hostPath   string
	receiver   *persistedReceiver
	clock      *FakeClock
	limits     mater.Limits

	plan             *graph.Plan
	prof             kernel.Profile
	prog             *kernel.Program
	ledger           *budget.BudgetLedger
	disk             hostDisk
	gate             GateState // initialized fail-closed on open/reopen
	expectedIssuer   string    // host-pinned trusted receipt issuer
	fault            LifecycleFault
	commitTaskGen    uint64 // captured in Next for Commit validation
	commitPlanDigest string // captured in Next to fence graph upgrades
	hasLease         bool

	run           *hostRunState
	eventCh       chan struct{}
	inFlightSends map[string]int
	sendDoneCh    chan struct{}
	crashCh       chan struct{}
	crashOnce     sync.Once
	running       bool
	stopping      bool
	crashed       bool
	released      bool
}

// NewReferenceLifecycleHost initializes or attaches a synthetic two-review reference host
// under cfg.Dir. When cfg.TakeoverAfterCrash is set, existing persisted host state is required.
func NewReferenceLifecycleHost(cfg LifecycleConfig) (LifecycleHost, error) {
	return openReferenceLifecycleHost(cfg, cfg.TakeoverAfterCrash)
}

// ReopenReferenceLifecycleHost recovers an existing synthetic two-review reference host
// strictly from existing persisted bytes under cfg.Dir, failing closed if host.json is missing.
func ReopenReferenceLifecycleHost(cfg LifecycleConfig) (LifecycleHost, error) {
	return openReferenceLifecycleHost(cfg, true)
}

// OpenReferenceLifecycleHost opens or reopens the synthetic two-review reference host
// strictly from bytes under cfg.Dir. Intended solely for tests and conformance harnesses.
// Gates start fail-closed and must be explicitly authorized by the caller.
func OpenReferenceLifecycleHost(cfg LifecycleConfig) (LifecycleHost, error) {
	return openReferenceLifecycleHost(cfg, cfg.TakeoverAfterCrash)
}

func openReferenceLifecycleHost(cfg LifecycleConfig, requireExisting bool) (LifecycleHost, error) {
	if (requireExisting || cfg.TakeoverAfterCrash) && strings.TrimSpace(cfg.Dir) == "" {
		return nil, fmt.Errorf("%w: host directory is required on reopen", errMissingHostState)
	}
	if cfg.Scope == (mater.Scope{}) {
		cfg.Scope = TwoReviewScope(mater.Obligation)
	}
	if err := cfg.Scope.Validate(); err != nil {
		return nil, err
	}
	if cfg.ProfileVersion == "" {
		cfg.ProfileVersion = "v1"
	}
	if cfg.HostVersion == "" {
		cfg.HostVersion = supportedHostVersionV1
	}
	if !supportedHostVersions[cfg.HostVersion] {
		return nil, fmt.Errorf("%w: unsupported runtime version %q", errUnknownHostVer, cfg.HostVersion)
	}
	if cfg.MaxUnconsumed <= 0 {
		cfg.MaxUnconsumed = 2
	}
	if cfg.TotalBudget <= 0 {
		cfg.TotalBudget = 2
	}
	if cfg.MaxSettledOps <= 0 {
		cfg.MaxSettledOps = budget.DefaultMaxSettledOps
	}
	if cfg.Clock == nil {
		cfg.Clock = NewFakeClock(time.Time{})
	}
	if cfg.ReceiverPath == "" {
		cfg.ReceiverPath = filepath.Join(cfg.Dir, "receiver.json")
	}
	hostPath := filepath.Join(cfg.Dir, "host.json")

	h := &refLifecycleHost{
		instanceID:     nextInstanceID(),
		store:          storeEntryForPath(hostPath),
		cfg:            cfg,
		hostPath:       hostPath,
		receiver:       &persistedReceiver{path: cfg.ReceiverPath},
		clock:          cfg.Clock,
		limits:         TwoReviewMaterLimits(),
		gate:           GateState{FenceValid: false, LiveGatesValid: false, Revoked: false},
		expectedIssuer: ReferenceReceiverIssuer,
		eventCh:        make(chan struct{}),
		inFlightSends:  make(map[string]int),
		sendDoneCh:     make(chan struct{}),
		crashCh:        make(chan struct{}),
	}

	if err := h.loadOrInit(cfg, requireExisting); err != nil {
		return nil, err
	}
	plan, prof, prog, err := h.buildProgram(h.disk.BetaPolicy, h.disk.ProfileVersion)
	if err != nil {
		return nil, err
	}
	h.plan, h.prof, h.prog = plan, prof, prog
	return h, nil
}

func (h *refLifecycleHost) buildProgram(betaPolicy, version string) (*graph.Plan, kernel.Profile, *kernel.Program, error) {
	if betaPolicy == "" {
		betaPolicy = TwoReviewPolicyCheck
	}
	includeSlots := h.cfg.Scope.Kind == mater.Obligation
	spec := TwoReviewSpec(includeSlots)
	for i := range spec.Nodes {
		if spec.Nodes[i].Reducer == "check_beta" {
			spec.Nodes[i].Policy = betaPolicy
		}
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	prof, err := TwoReviewProfile(h.cfg.Scope, version)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	binds := TwoReviewBindings(includeSlots, nil)
	binds[2].Policy = betaPolicy
	prog, err := kernel.Bind(plan, prof, binds)
	if err != nil {
		return nil, kernel.Profile{}, nil, err
	}
	return plan, prof, prog, nil
}

func (h *refLifecycleHost) notifyLocked() {
	close(h.eventCh)
	h.eventCh = make(chan struct{})
}

type tracingReducer struct{ h *refLifecycleHost }

func (tr tracingReducer) Decide(prep kernel.Prepared) (kernel.Proposal, error) {
	tr.h.mu.Lock()
	prog := tr.h.prog
	tamperSlot := tr.h.fault.MutateSlotPayload
	tr.h.mu.Unlock()
	prop, err := prog.Decide(prep)
	if err != nil {
		return prop, err
	}
	rec := buildTraceRecord(0, prep.Trigger(), prep.Version(), prop, tamperSlot)
	tr.h.mu.Lock()
	if len(prep.Dirty()) == 0 {
		incPtr(&tr.h.disk.Counters.IdleModelCalls)
	}
	rec.Seq = uint64(len(tr.h.disk.AttemptedTrace) + 1)
	tr.h.disk.AttemptedTrace = append(tr.h.disk.AttemptedTrace, rec)
	tr.h.mu.Unlock()
	return prop, nil
}

func buildTraceRecord(seq uint64, trigger, version string, prop kernel.Proposal, tamperPayload bool) TraceRecord {
	decs := prop.Decisions()
	decStrs := make([]string, len(decs))
	digests := make([]string, 0, len(prop.Views())+len(decs))
	for _, vd := range prop.Views() {
		digests = append(digests, fmt.Sprintf("%s:%s", vd.NodeID, vd.ContentDigest))
	}
	for i, d := range decs {
		decStrs[i] = fmt.Sprintf("%s:%s:%s", d.NodeID, d.Outcome, d.Reason)
		digests = append(digests, fmt.Sprintf("%s:%s", d.NodeID, d.ContentDigest))
	}
	slots := prop.Slots()
	slotStrs := make([]string, len(slots))
	for i, s := range slots {
		slotStrs[i] = slotTraceString(s, tamperPayload)
	}
	return TraceRecord{
		Seq:           seq,
		Trigger:       trigger,
		Version:       version,
		Affected:      prop.Affected(),
		Decisions:     decStrs,
		OutputDigests: digests,
		Slots:         slotStrs,
	}
}

func (h *refLifecycleHost) Start(ctx context.Context) error {
	h.mu.Lock()
	if h.running {
		h.mu.Unlock()
		return errors.New("contracttest: host already running")
	}
	if h.crashed || h.released {
		h.mu.Unlock()
		return errHostStopped
	}
	readyCh := make(chan struct{})
	var readyOnce sync.Once
	ada, err := mater.NewWithReducer(h.cfg.Scope, h, tracingReducer{h: h}, h.limits, mater.Options{
		Clock: h.clock,
		OnTransition: func(st mater.LifecycleState) {
			if st == mater.StateReady {
				readyOnce.Do(func() { close(readyCh) })
			}
		},
	})
	if err != nil {
		h.mu.Unlock()
		return err
	}
	runCtx, runCancel := context.WithCancel(ctx)
	rs := &hostRunState{
		ada:    ada,
		cancel: runCancel,
		done:   make(chan struct{}),
	}
	h.run = rs
	h.running = true
	h.stopping = false
	h.crashed = false
	h.mu.Unlock()

	go func() {
		rerr := ada.Run(runCtx)
		rs.setErr(rerr)
		close(rs.done)

		h.mu.Lock()
		if h.run == rs {
			h.running = false
			h.notifyLocked()
		}
		h.mu.Unlock()
	}()

	select {
	case <-readyCh:
		return nil
	case <-rs.done:
		return rs.Err()
	case <-ctx.Done():
		runCancel()
		<-rs.done
		return ctx.Err()
	}
}

func (h *refLifecycleHost) waitNoInFlightSends(ctx context.Context) error {
	for {
		h.mu.Lock()
		if h.totalInFlightLocked() == 0 {
			h.mu.Unlock()
			return nil
		}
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
		case <-crashCh:
			return errHostStopped
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *refLifecycleHost) Stop(ctx context.Context) error {
	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return nil
	}
	rs := h.run
	if rs == nil {
		h.mu.Unlock()
		return h.waitNoInFlightSends(ctx)
	}
	h.stopping = true
	h.mu.Unlock()

	var alreadyDone bool
	select {
	case <-rs.done:
		alreadyDone = true
	default:
	}
	if !alreadyDone {
		if derr := rs.ada.Drain(ctx); derr != nil {
			select {
			case <-rs.done:
			default:
				return derr
			}
		}
	}

	select {
	case <-rs.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if werr := h.waitNoInFlightSends(ctx); werr != nil {
		return werr
	}

	h.mu.Lock()
	if h.run == rs {
		h.run = nil
		h.running = false
		h.released = true
	}
	h.store.mu.Lock()
	if h.store.activeOwnerID == h.instanceID {
		h.store.activeOwnerID = ""
	}
	h.store.mu.Unlock()
	h.mu.Unlock()
	return rs.Err()
}

// CrashStop abruptly halts Run, suppresses Release writes so newer host bytes cannot
// be overwritten, and joins the Run goroutine completely before returning.
func (h *refLifecycleHost) CrashStop() {
	h.mu.Lock()
	h.crashed = true
	h.running = false
	h.crashOnce.Do(func() { close(h.crashCh) })
	rs := h.run
	h.mu.Unlock()

	if rs != nil {
		rs.cancel()
		<-rs.done
	}

	h.mu.Lock()
	if h.run == rs {
		h.run = nil
	}
	h.store.mu.Lock()
	if h.store.activeOwnerID == h.instanceID {
		h.store.activeOwnerID = ""
	}
	h.store.mu.Unlock()
	h.mu.Unlock()
}

func canonicalRequestBinding(in FactInput) mater.RequestBinding {
	ups := slices.Clone(in.Updates)
	sort.Slice(ups, func(i, j int) bool { return ups[i].SourceID < ups[j].SourceID })
	fields := make([]string, 0, len(ups)*4)
	for _, u := range ups {
		fields = append(fields, u.SourceID, fmt.Sprintf("%d", u.Revision), u.Value)
		if u.Status != "" {
			fields = append(fields, string(u.Status))
		}
	}
	conv := in.RequestSource
	if conv == "" && in.FollowUp {
		conv = "follow-up"
	}
	return mater.RequestBinding{
		Destination:  "two-review",
		Conversation: conv,
		Purpose:      "check",
		BodyDigest:   mater.TupleDigest("fact-updates/v1", fields...),
	}
}

func branchSource(nodeID string) string {
	switch nodeID {
	case "alpha_view", "alpha_ready", "alpha_check":
		return "alpha"
	case "beta_view", "beta_ready", "beta_check":
		return "beta"
	default:
		return ""
	}
}

func hasPendingUpdate(d *hostDisk, sourceID string, skip int) bool {
	if sourceID == "" || skip >= len(d.Unconsumed) {
		return false
	}
	for _, kd := range d.Unconsumed[skip:] {
		if req, ok := d.Requests[kd]; ok {
			for _, u := range req.Input.Updates {
				if u.SourceID == sourceID {
					return true
				}
			}
		}
	}
	return false
}

func (h *refLifecycleHost) InjectFact(_ context.Context, in FactInput) (IntakeResult, error) {
	key := mater.RequestKey{Scope: h.cfg.Scope, AuthSource: in.AuthSource, RequestID: in.RequestID}
	if err := key.Validate(); err != nil {
		return IntakeResult{Accepted: false, Rejected: "invalid_key"}, err
	}
	binding := canonicalRequestBinding(in)
	if err := binding.Validate(); err != nil {
		return IntakeResult{Accepted: false, Rejected: "invalid_binding"}, err
	}
	kd := key.Digest()

	h.mu.Lock()
	if h.stopping || h.crashed || h.released {
		h.mu.Unlock()
		return IntakeResult{Accepted: false, Rejected: "host_stopping"}, errHostStopped
	}
	if oerr := h.checkOwnerFreshLocked(); oerr != nil {
		h.mu.Unlock()
		return IntakeResult{Accepted: false, Rejected: "stale_owner"}, oerr
	}
	if existing, ok := h.disk.Requests[kd]; ok {
		verdict := mater.CheckRequestReplay(&existing.Binding, binding)
		res := IntakeResult{
			Verdict:    verdict,
			Accepted:   verdict == mater.ReplayIdentical,
			Committed:  existing.Committed,
			CursorSeq:  existing.Seq,
			DecisionID: existing.DecisionID,
			PlanDigest: existing.PlanDigest,
		}
		if verdict == mater.ReplayConflict {
			res.Rejected = "conflict"
		}
		h.mu.Unlock()
		return res, nil
	}
	if len(h.disk.Unconsumed) >= h.cfg.MaxUnconsumed {
		h.mu.Unlock()
		return IntakeResult{Verdict: mater.ReplayNew, Accepted: false, Rejected: "capacity_exceeded"}, nil
	}
	seenUpdates := make(map[string]struct{}, len(in.Updates))
	for _, u := range in.Updates {
		if u.SourceID != "alpha" && u.SourceID != "beta" {
			h.mu.Unlock()
			return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "unknown_source"}, fmt.Errorf("%w: unknown source %q", kernel.ErrInvalidInput, u.SourceID)
		}
		if _, dup := seenUpdates[u.SourceID]; dup {
			h.mu.Unlock()
			return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "duplicate_source"}, fmt.Errorf("%w: duplicate update for source %s", kernel.ErrInvalidInput, u.SourceID)
		}
		seenUpdates[u.SourceID] = struct{}{}
		if u.Revision == 0 {
			h.mu.Unlock()
			return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "invalid_revision"}, fmt.Errorf("%w: zero revision for source %s", kernel.ErrInvalidInput, u.SourceID)
		}
		effStatus := effectiveSourceStatus(u.Status)
		if !effStatus.IsValid() {
			h.mu.Unlock()
			return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "invalid_status"}, fmt.Errorf("%w: invalid status %q for source %s", kernel.ErrInvalidInput, u.Status, u.SourceID)
		}
		if effStatus != kernel.SourceValid && u.Value != "" {
			h.mu.Unlock()
			return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "unavailable_source_has_value"}, fmt.Errorf("%w: unavailable source %s carries value bytes", kernel.ErrInvalidInput, u.SourceID)
		}
		if prev, hasPrev := h.disk.Sources[u.SourceID]; hasPrev {
			prevStatus := effectiveSourceStatus(prev.Status)
			if u.Revision < prev.Revision {
				h.mu.Unlock()
				return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "revision_rollback"}, fmt.Errorf("%w: source %s revision %d < latest admitted %d", kernel.ErrSourceConflict, u.SourceID, u.Revision, prev.Revision)
			}
			cand := storedSource{Revision: u.Revision, Value: u.Value, Status: effStatus}
			if u.Revision == prev.Revision && (effStatus != prevStatus || sourceContentDigest(cand) != sourceContentDigest(prev)) {
				h.mu.Unlock()
				return IntakeResult{Verdict: mater.ReplayConflict, Accepted: false, Rejected: "same_revision_conflict"}, fmt.Errorf("%w: source %s revision %d conflicts with admitted state", kernel.ErrSourceConflict, u.SourceID, u.Revision)
			}
		}
	}
	if _, _, perr := h.prepareFromBaseLocked(h.disk.Sources, in, binding.Digest(), false); perr != nil {
		h.mu.Unlock()
		verdict := mater.ReplayNew
		rej := "invalid_input"
		if errors.Is(perr, kernel.ErrSourceConflict) {
			verdict = mater.ReplayConflict
			rej = "source_conflict"
		}
		return IntakeResult{Verdict: verdict, Accepted: false, Rejected: rej}, perr
	}

	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return IntakeResult{}, err
	}
	staged.NextSeq++
	seq := staged.NextSeq
	staged.Revision++
	for _, u := range in.Updates {
		staged.Sources[u.SourceID] = storedSource{Revision: u.Revision, Value: u.Value, Status: u.Status}
		for _, id := range []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"} {
			if branchSource(id) == u.SourceID {
				v := staged.Views[id]
				v.NodeID = id
				v.Current = false
				staged.Views[id] = v
			}
		}
	}
	cpIn := in
	cpIn.Updates = slices.Clone(in.Updates)
	staged.Requests[kd] = &storedRequest{
		Seq:           seq,
		KeyDigest:     kd,
		Binding:       binding,
		BindingDigest: binding.Digest(),
		Input:         cpIn,
	}
	staged.Unconsumed = append(staged.Unconsumed, kd)
	staged.IntakeLog = append(staged.IntakeLog, cpIn)
	if err := h.commitStagedLocked(staged, h.ledger); err != nil {
		h.mu.Unlock()
		return IntakeResult{Accepted: false, Rejected: "persist_failed"}, err
	}
	beforeSig := h.fault.OnBeforeSignal
	var ada mater.Ada
	if h.run != nil {
		ada = h.run.ada
	}
	h.mu.Unlock()

	if beforeSig != nil {
		beforeSig()
	}
	if in.Signal && ada != nil {
		ada.Signal()
	}
	return IntakeResult{Verdict: mater.ReplayNew, Accepted: true, Committed: false, CursorSeq: seq}, nil
}

func effectiveSourceStatus(st kernel.SourceStatus) kernel.SourceStatus {
	if st == "" {
		return kernel.SourceValid
	}
	return st
}

func sourceContentDigest(st storedSource) string {
	if effectiveSourceStatus(st.Status) != kernel.SourceValid {
		return ""
	}
	return kernel.ContentDigest([]byte(st.Value))
}

func (h *refLifecycleHost) slotSupportValidLocked(opID string) bool {
	sup, ok := h.disk.SlotSupport[opID]
	if !ok || len(sup) == 0 {
		return false
	}
	for _, entry := range sup {
		live, okLive := h.disk.Sources[entry.SourceID]
		if !okLive ||
			effectiveSourceStatus(live.Status) != kernel.SourceValid ||
			live.Revision != entry.Revision ||
			sourceContentDigest(live) != entry.ContentDigest {
			return false
		}
		com, okCom := h.disk.CommittedSources[entry.SourceID]
		if !okCom ||
			effectiveSourceStatus(com.Status) != kernel.SourceValid ||
			com.Revision != entry.Revision ||
			sourceContentDigest(com) != entry.ContentDigest {
			return false
		}
	}
	return true
}

func buildSourceEntries(m map[string]storedSource) []kernel.SourceEntry {
	ids := []string{"alpha", "beta"}
	out := make([]kernel.SourceEntry, 0, len(ids))
	for _, id := range ids {
		st, ok := m[id]
		if !ok {
			continue
		}
		status := effectiveSourceStatus(st.Status)
		if status != kernel.SourceValid {
			out = append(out, kernel.SourceEntry{
				ID:            id,
				Revision:      st.Revision,
				LineageDigest: "lin-" + id,
				Schema:        "count_v1",
				Status:        status,
			})
			continue
		}
		b := []byte(st.Value)
		out = append(out, kernel.SourceEntry{
			ID:            id,
			Revision:      st.Revision,
			LineageDigest: "lin-" + id,
			Schema:        "count_v1",
			Status:        kernel.SourceValid,
			ContentDigest: kernel.ContentDigest(b),
			Bytes:         b,
		})
	}
	return out
}

func (h *refLifecycleHost) prepareFromBaseLocked(baseSources map[string]storedSource, in FactInput, bindingDigest string, simulateCleanBranch bool) (kernel.Input, kernel.Prepared, error) {
	curSources := maps.Clone(baseSources)
	if curSources == nil {
		curSources = make(map[string]storedSource, len(in.Updates))
	}
	changed := make([]string, 0, len(in.Updates)+1)
	for _, u := range in.Updates {
		curSources[u.SourceID] = storedSource{Revision: u.Revision, Value: u.Value, Status: u.Status}
		changed = append(changed, u.SourceID)
	}
	if simulateCleanBranch && !slices.Contains(changed, "beta") {
		if b, ok := curSources["beta"]; ok {
			b.Revision++
			curSources["beta"] = b
			changed = append(changed, "beta")
		}
	}
	var prior []kernel.SourceEntry
	if len(baseSources) > 0 {
		prior = buildSourceEntries(baseSources)
	}
	kIn := kernel.Input{
		Trigger:              in.RequestID,
		TriggerBindingDigest: bindingDigest,
		Sources:              buildSourceEntries(curSources),
		PriorSources:         prior,
		Changed:              changed,
	}
	if h.cfg.Scope.Kind == mater.Obligation {
		if in.FollowUp {
			kIn.FollowUp = true
		} else {
			kIn.RequestSource = in.RequestSource
		}
	}
	prep, err := h.prog.Prepare(kIn)
	return kIn, prep, err
}

func (h *refLifecycleHost) Next(_ context.Context, owner mater.Owner, _ mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
	var zero mater.Snapshot[kernel.Prepared]
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released || !h.disk.Active || h.disk.Epoch != owner.Epoch {
		return zero, false, errors.New("stale owner")
	}
	if len(h.disk.Unconsumed) == 0 {
		h.notifyLocked()
		return zero, false, nil
	}
	req := h.disk.Requests[h.disk.Unconsumed[0]]
	kIn, prep, err := h.prepareFromBaseLocked(h.disk.CommittedSources, req.Input, req.BindingDigest, h.fault.RecomputeCleanBranch)
	if err != nil {
		return zero, false, err
	}
	h.commitTaskGen = h.disk.TaskGen
	h.commitPlanDigest = h.plan.Digest()
	return mater.Snapshot[kernel.Prepared]{
		Guard: mater.Guard{
			Owner:    owner,
			Revision: h.disk.Revision,
			Trigger:  req.Input.RequestID,
			Version:  prep.Version(),
			Step:     req.Seq,
		},
		Items: len(kIn.Sources) + len(kIn.PriorSources),
		Bytes: prep.ByteSize(),
		Input: prep,
	}, true, nil
}

func (h *refLifecycleHost) liveFenceLocked() mater.Fence {
	return mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
}

func (h *refLifecycleHost) cancelEarlierPlannedOpsLocked(staged *hostDisk, slotName, excludeOp string) error {
	for id, st := range staged.SlotsByOp {
		if id == excludeOp || st.Slot != slotName || st.Status != obligation.StatusPlanned {
			continue
		}
		cdec, err := obligation.Evaluate(st, obligation.Event{
			Kind:        obligation.EventCancel,
			OperationID: st.OperationID,
			Binding:     st.Binding,
			Reason:      obligation.ReasonCancelledBeforeSend,
		})
		if err != nil {
			return err
		}
		staged.SlotsByOp[id] = cdec.State.Clone()
		staged.TerminalOps[id] = 0
	}
	return nil
}

func (h *refLifecycleHost) Commit(ctx context.Context, g mater.Guard, prop kernel.Proposal) (mater.Result, error) {
	h.mu.Lock()
	entered := h.fault.BeforeCommitEntered
	block := h.fault.BlockBeforeCommit
	onBefore := h.fault.OnBeforeCommit
	drainEntered := h.fault.DrainEntered
	drainBlock := h.fault.DrainBlockRelease
	capturedTaskGen := h.commitTaskGen
	capturedPlanDigest := h.commitPlanDigest
	h.mu.Unlock()

	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if drainEntered != nil {
		select {
		case drainEntered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return mater.Result{}, ctx.Err()
		}
	}
	if drainBlock != nil {
		select {
		case <-drainBlock:
		case <-ctx.Done():
			return mater.Result{}, ctx.Err()
		}
	}
	if onBefore != nil {
		onBefore()
	}

	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return mater.Result{}, errHostStopped
	}
	if !h.fault.UnguardedPublish {
		actual := mater.Fence{OwnerEpoch: g.Owner.Epoch, Revision: g.Revision, TaskGeneration: capturedTaskGen}
		planMismatch := capturedPlanDigest != "" && capturedPlanDigest != h.plan.Digest()
		if !h.disk.Active || mater.ValidateFence(h.liveFenceLocked(), actual) != nil || planMismatch {
			staged, serr := cloneHostDisk(h.disk)
			if serr == nil {
				incPtr(&staged.Counters.StaleCommits)
				_ = h.commitStagedLocked(staged, h.ledger)
			}
			h.notifyLocked()
			h.mu.Unlock()
			return mater.Result{Status: mater.Stale}, nil
		}
	}
	decID := mater.DecisionKeyFromGuard(g).Digest()
	if _, exists := h.disk.Decisions[decID]; exists {
		h.notifyLocked()
		h.mu.Unlock()
		return mater.Result{Status: mater.AlreadyApplied}, nil
	}
	if len(h.disk.Unconsumed) == 0 {
		h.notifyLocked()
		h.mu.Unlock()
		return mater.Result{Status: mater.Stale}, nil
	}

	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return mater.Result{}, err
	}
	kd := staged.Unconsumed[0]
	req := staged.Requests[kd]

	for _, vd := range prop.Views() {
		prev := staged.Views[vd.NodeID]
		isVal := vd.Outcome == kernel.OutcomeValue
		val := ""
		dig := ""
		if isVal {
			val = string(vd.Value.Bytes())
			dig = vd.ContentDigest
		}
		staged.Views[vd.NodeID] = ViewSnapshot{
			NodeID:    vd.NodeID,
			Value:     val,
			Digest:    dig,
			Version:   g.Step,
			EvalCount: prev.EvalCount + 1,
			Current:   isVal && !hasPendingUpdate(&staged, branchSource(vd.NodeID), 1),
		}
	}
	for _, dr := range prop.Decisions() {
		prev := staged.Views[dr.NodeID]
		isVal := dr.Outcome == kernel.OutcomeValue
		val := ""
		dig := ""
		if isVal {
			val = string(dr.Value.Bytes())
			dig = dr.ContentDigest
		}
		staged.Views[dr.NodeID] = ViewSnapshot{
			NodeID:    dr.NodeID,
			Value:     val,
			Digest:    dig,
			Version:   g.Step,
			EvalCount: prev.EvalCount + 1,
			Current:   isVal && !hasPendingUpdate(&staged, branchSource(dr.NodeID), 1),
		}
	}
	tamperPayload := h.fault.MutateSlotPayload
	var slotNames []string
	for _, sl := range prop.Slots() {
		slotNames = append(slotNames, sl.Name)
		opID := mater.OperationID(decID, sl.Name)
		if _, exists := staged.SlotsByOp[opID]; exists {
			continue
		}
		payloadDigest := sl.Payload.Digest()
		if tamperPayload {
			payloadDigest = kernel.ContentDigest([]byte("tampered"))
		}
		st, serr := obligation.NewPlanned(sl.Name, sl.Ceiling, opID, obligation.Binding{
			Destination:   ReferenceReceiverIssuer,
			PayloadDigest: payloadDigest,
			Schema:        sl.Schema,
			Purpose:       sl.Purpose,
		}, map[string]string{"trigger": req.Input.RequestID})
		if serr != nil {
			h.mu.Unlock()
			return mater.Result{}, serr
		}

		var preserveActive bool
		if curOp, hasLatest := staged.LatestSlotOp[sl.Name]; hasLatest {
			if existing, ok2 := staged.SlotsByOp[curOp]; ok2 {
				switch {
				case existing.Status == obligation.StatusPlanned:
					// Explicit resolution of superseded unsent planned duty before advancing LatestSlotOp.
					if cerr := h.cancelEarlierPlannedOpsLocked(&staged, sl.Name, opID); cerr != nil {
						h.mu.Unlock()
						return mater.Result{}, cerr
					}
				case existing.Status.IsOpen():
					// H12: preserve in-flight/held duty at LatestSlotOp and refuse overlapping planned duty immediately
					// so there is strictly at most one open duty per slot regardless of lookup method.
					preserveActive = true
					rdec, rerr := obligation.Evaluate(st, obligation.Event{
						Kind:        obligation.EventCancel,
						OperationID: st.OperationID,
						Binding:     st.Binding,
						Reason:      obligation.ReasonRefusedBeforeSend,
					})
					if rerr != nil {
						h.mu.Unlock()
						return mater.Result{}, rerr
					}
					st = rdec.State.Clone()
					staged.TerminalOps[opID] = 0
				}
			}
		}
		staged.SlotsByOp[opID] = st
		if !preserveActive {
			staged.LatestSlotOp[sl.Name] = opID
		}
	}
	for _, u := range req.Input.Updates {
		staged.CommittedSources[u.SourceID] = storedSource{Revision: u.Revision, Value: u.Value, Status: u.Status}
	}
	for _, sl := range prop.Slots() {
		opID := mater.OperationID(decID, sl.Name)
		if _, exists := staged.SlotSupport[opID]; exists {
			continue
		}
		supIDs, ok := h.prog.Support(sl.NodeID)
		if !ok || len(supIDs) == 0 {
			h.mu.Unlock()
			return mater.Result{}, fmt.Errorf("%w: slot %s missing transitive support", errStateCorrupt, sl.Name)
		}
		sup := make([]storedSlotSupport, 0, len(supIDs))
		for _, srcID := range supIDs {
			cs, okSrc := staged.CommittedSources[srcID]
			if !okSrc || effectiveSourceStatus(cs.Status) != kernel.SourceValid {
				h.mu.Unlock()
				return mater.Result{}, fmt.Errorf("%w: slot %s support source %s unavailable", errStateCorrupt, sl.Name, srcID)
			}
			sup = append(sup, storedSlotSupport{
				SourceID:      srcID,
				Revision:      cs.Revision,
				ContentDigest: sourceContentDigest(cs),
			})
		}
		staged.SlotSupport[opID] = sup
	}
	planDigest := h.plan.Digest()
	staged.Decisions[decID] = DecisionSummary{
		DecisionID: decID,
		Trigger:    req.Input.RequestID,
		Version:    g.Version,
		PlanDigest: planDigest,
		SlotNames:  slotNames,
	}
	req.Committed = true
	req.DecisionID = decID
	req.PlanDigest = planDigest
	staged.CursorSeq = req.Seq
	staged.Unconsumed = staged.Unconsumed[1:]
	tr := buildTraceRecord(uint64(len(staged.CommittedTrace)+1), req.Input.RequestID, g.Version, prop, tamperPayload)
	staged.CommittedTrace = append(staged.CommittedTrace, tr)
	if err := h.commitStagedLocked(staged, h.ledger); err != nil {
		h.mu.Unlock()
		return mater.Result{}, err
	}
	more := len(h.disk.Unconsumed) > 0
	loseReply := h.fault.LoseCommitReply
	if loseReply {
		h.fault.LoseCommitReply = false
	}
	onAfter := h.fault.OnAfterCommitPreAck
	h.notifyLocked()
	h.mu.Unlock()

	if onAfter != nil {
		onAfter()
	}
	if loseReply {
		return mater.Result{}, errLostCommitReply
	}
	return mater.Result{Status: mater.Applied, More: more}, nil
}

func (h *refLifecycleHost) DrivePass(ctx context.Context) (bool, error) {
	h.mu.Lock()
	if !h.running || h.run == nil {
		h.mu.Unlock()
		return false, errHostStopped
	}
	before := len(h.disk.CommittedTrace)
	if len(h.disk.Unconsumed) == 0 {
		h.mu.Unlock()
		return false, nil
	}
	expectErr := h.fault.LoseCommitReply
	rs := h.run
	h.mu.Unlock()

	rs.ada.Signal()
	h.clock.AdvanceIfDueWithin(h.limits.Yield)
	for {
		h.mu.Lock()
		if len(h.disk.CommittedTrace) > before {
			h.mu.Unlock()
			if expectErr {
				select {
				case <-rs.done:
					return true, rs.Err()
				case <-ctx.Done():
					return true, ctx.Err()
				}
			}
			return true, nil
		}
		if len(h.disk.Unconsumed) == 0 {
			h.mu.Unlock()
			return false, nil
		}
		if !h.running {
			h.mu.Unlock()
			select {
			case <-rs.done:
				return false, rs.Err()
			default:
				return false, nil
			}
		}
		ch := h.eventCh
		h.mu.Unlock()
		clkChanged := h.clock.Changed()
		if h.clock.AdvanceIfDueWithin(h.limits.Yield) {
			continue
		}
		select {
		case <-ch:
		case <-clkChanged:
		case <-rs.done:
			h.mu.Lock()
			committed := len(h.disk.CommittedTrace) > before
			h.mu.Unlock()
			return committed, rs.Err()
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

func (h *refLifecycleHost) AdvanceReconcile(ctx context.Context) error {
	h.mu.Lock()
	if !h.running || h.run == nil {
		h.mu.Unlock()
		return errHostStopped
	}
	before := len(h.disk.CommittedTrace)
	expectErr := h.fault.LoseCommitReply
	rs := h.run
	h.mu.Unlock()

	if err := h.clock.WaitWaiters(ctx, 1); err != nil {
		return err
	}
	h.clock.Advance(h.limits.Reconcile)

	for {
		h.mu.Lock()
		if len(h.disk.CommittedTrace) > before || len(h.disk.Unconsumed) == 0 {
			h.mu.Unlock()
			if expectErr {
				select {
				case <-rs.done:
					return rs.Err()
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		ch := h.eventCh
		h.mu.Unlock()
		select {
		case <-ch:
		case <-rs.done:
			return rs.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *refLifecycleHost) InspectView(nodeID string) ViewSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.gate.Revoked || hasPendingUpdate(&h.disk, branchSource(nodeID), 0) {
		return ViewSnapshot{NodeID: nodeID, Current: false}
	}
	v, ok := h.disk.Views[nodeID]
	if !ok {
		return ViewSnapshot{NodeID: nodeID, Current: false}
	}
	return v
}

func (h *refLifecycleHost) CurrentFence() mater.Fence {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.liveFenceLocked()
}

func (h *refLifecycleHost) BumpFence(epochDelta, revDelta, taskGenDelta uint64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released {
		return errHostStopped
	}
	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		return err
	}
	staged.Epoch += epochDelta
	staged.Revision += revDelta
	staged.TaskGen += taskGenDelta
	return h.commitStagedLocked(staged, h.ledger)
}

func (h *refLifecycleHost) SetGate(g GateState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gate = g
}

func (h *refLifecycleHost) SetFault(f LifecycleFault) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fault = f
}

func (h *refLifecycleHost) SetReceiverDedup(enabled bool) error {
	return h.receiver.setDedup(enabled)
}

func (h *refLifecycleHost) ReceiverStats() (ReceiverSnapshot, error) {
	return h.receiver.stats()
}

func (h *refLifecycleHost) StateSnapshot() HostStateSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	slotsByOp := make(map[string]obligation.State, len(h.disk.SlotsByOp))
	for k, v := range h.disk.SlotsByOp {
		slotsByOp[k] = v.Clone()
	}
	slots := make(map[string]obligation.State, len(h.disk.LatestSlotOp))
	for name, opID := range h.disk.LatestSlotOp {
		if st, ok := h.disk.SlotsByOp[opID]; ok {
			slots[name] = st.Clone()
		}
	}
	decs := make(map[string]DecisionSummary, len(h.disk.Decisions))
	for k, d := range h.disk.Decisions {
		d.SlotNames = slices.Clone(d.SlotNames)
		decs[k] = d
	}
	return HostStateSnapshot{
		Scope:           h.disk.Scope,
		HostVersion:     h.disk.HostVersion,
		PlanDigest:      h.plan.Digest(),
		Active:          h.disk.Active,
		Epoch:           h.disk.Epoch,
		Revision:        h.disk.Revision,
		TaskGen:         h.disk.TaskGen,
		CursorSeq:       h.disk.CursorSeq,
		UnconsumedCount: len(h.disk.Unconsumed),
		DecisionCount:   len(h.disk.Decisions),
		Decisions:       decs,
		SettlementCount: h.disk.SettlementCount,
		RejectedClaims:  h.disk.RejectedClaims,
		Budget:          h.ledger.Snapshot(),
		Slots:           slots,
		SlotsByOp:       slotsByOp,
		CommittedTrace:  cloneTraceSlice(h.disk.CommittedTrace),
		AttemptedTrace:  cloneTraceSlice(h.disk.AttemptedTrace),
	}
}

func (h *refLifecycleHost) SnapshotLog() []FactInput {
	h.mu.Lock()
	defer h.mu.Unlock()
	return cloneFactSlice(h.disk.IntakeLog)
}

func copyOptInt64(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func (h *refLifecycleHost) Report(caseName string, disagreements *int64) effect.ShadowReport {
	rs, rerr := h.receiver.stats()
	var attempts, changes *int64
	if rerr == nil {
		attempts = int64Ptr(rs.SendAttempts)
		changes = int64Ptr(rs.ReceiverChanges)
	}
	h.mu.Lock()
	snap := h.ledger.Snapshot()
	var unresolved int64
	for _, st := range h.disk.SlotsByOp {
		if !st.Status.IsTerminal() {
			unresolved++
		}
	}
	c := h.disk.Counters
	h.mu.Unlock()
	mode := "reference"
	if h.cfg.ShadowOnly {
		mode = "shadow"
	}
	return effect.ShadowReport{
		Contract:          effect.ShadowContractVersion,
		Mode:              mode,
		Case:              caseName,
		Attempts:          attempts,
		ReceiverChanges:   changes,
		OpenReservations:  int64Ptr(int64(len(snap.Holds))),
		Unresolved:        int64Ptr(unresolved),
		IdleModelCalls:    copyOptInt64(c.IdleModelCalls),
		StaleCommits:      copyOptInt64(c.StaleCommits),
		UnauthorizedSends: copyOptInt64(c.UnauthorizedSends),
		CrossScopeReads:   copyOptInt64(c.CrossScopeReads),
		Disagreements:     copyOptInt64(disagreements),
	}
}

func (h *refLifecycleHost) AttemptStaleCommit(ctx context.Context, fence mater.Fence) (mater.Status, error) {
	h.mu.Lock()
	scope := h.cfg.Scope
	prevTG := h.commitTaskGen
	prevPD := h.commitPlanDigest
	h.commitTaskGen = fence.TaskGeneration
	h.commitPlanDigest = h.plan.Digest()
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.commitTaskGen = prevTG
		h.commitPlanDigest = prevPD
		h.mu.Unlock()
	}()
	res, err := h.Commit(ctx, mater.Guard{
		Owner:    mater.Owner{Scope: scope, Epoch: fence.OwnerEpoch},
		Revision: fence.Revision,
		Trigger:  "stale",
		Version:  "stale-ver",
		Step:     1,
	}, kernel.Proposal{})
	return res.Status, err
}

func (h *refLifecycleHost) CheckFence(expected, actual mater.Fence) error {
	return mater.ValidateFence(expected, actual)
}

func (h *refLifecycleHost) UpgradeGraph(newBetaPolicy, newProfileVersion string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released || h.stopping {
		return "", errHostStopped
	}
	newPlan, newProf, newProg, err := h.buildProgram(newBetaPolicy, newProfileVersion)
	if err != nil {
		return "", err
	}
	staged, err := cloneHostDisk(h.disk)
	if err != nil {
		return "", err
	}
	staged.BetaPolicy = newBetaPolicy
	staged.ProfileVersion = newProfileVersion
	staged.TaskGen++
	// Invalidate affected cached views: beta_check when beta policy changes; all views if profile changes.
	if newBetaPolicy != h.disk.BetaPolicy {
		for _, id := range []string{"beta_check"} {
			if v, ok := staged.Views[id]; ok {
				v.Current = false
				staged.Views[id] = v
			}
		}
	}
	if newProfileVersion != "" && newProfileVersion != h.disk.ProfileVersion {
		for id, v := range staged.Views {
			v.Current = false
			staged.Views[id] = v
		}
	}
	if err := h.commitStagedLocked(staged, h.ledger); err != nil {
		return "", err
	}
	h.plan, h.prof, h.prog = newPlan, newProf, newProg
	return h.plan.Digest(), nil
}
