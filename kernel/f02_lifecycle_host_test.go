package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/internal/f02fixtures"
	"github.com/WillBeebe/mater/internal/f02fixtures/matergraph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

const f02ReceiverIssuer = "f02-ref-receiver"

var (
	errF02LostCommit   = errors.New("f02: lost commit reply")
	errF02LostRecv     = errors.New("f02: lost receiver reply")
	errF02HostStopped  = errors.New("f02: host stopped")
	errF02ShadowNoSend = errors.New("f02: shadow host cannot send")
)

type f02FakeTimer struct {
	deadline time.Time
	ch       chan time.Time
}

type f02FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*f02FakeTimer
	changed chan struct{}
}

func newF02FakeClock() *f02FakeClock {
	return &f02FakeClock{
		now:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		changed: make(chan struct{}),
	}
}

func (c *f02FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *f02FakeClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.timers = append(c.timers, &f02FakeTimer{deadline: c.now.Add(d), ch: ch})
	close(c.changed)
	c.changed = make(chan struct{})
	return ch
}

func (c *f02FakeClock) fireDueLocked() {
	var rem []*f02FakeTimer
	for _, tm := range c.timers {
		if !tm.deadline.After(c.now) {
			tm.ch <- c.now
		} else {
			rem = append(rem, tm)
		}
	}
	c.timers = rem
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *f02FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.fireDueLocked()
	c.mu.Unlock()
}

func (c *f02FakeClock) AdvanceIfDueWithin(d time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	target := c.now.Add(d)
	due := false
	for _, tm := range c.timers {
		if !tm.deadline.After(target) {
			due = true
			break
		}
	}
	if !due {
		return false
	}
	c.now = target
	c.fireDueLocked()
	return true
}

func (c *f02FakeClock) Changed() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changed
}

func (c *f02FakeClock) WaitWaiters(ctx context.Context, n int) error {
	for {
		c.mu.Lock()
		if len(c.timers) >= n {
			c.mu.Unlock()
			return nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type f02FactUpdate struct {
	SourceID string `json:"source_id"`
	Revision uint64 `json:"revision"`
	Value    string `json:"value"`
}

type f02FactInput struct {
	AuthSource    string          `json:"auth_source"`
	RequestID     string          `json:"request_id"`
	RequestSource string          `json:"request_source"`
	Updates       []f02FactUpdate `json:"updates"`
	Signal        bool            `json:"signal"`
}

type f02ViewSnap struct {
	NodeID    string `json:"node_id"`
	Value     string `json:"value"`
	Digest    string `json:"digest"`
	Version   uint64 `json:"version"`
	EvalCount int    `json:"eval_count"`
	Current   bool   `json:"current"`
}

type f02TraceRecord struct {
	Seq           uint64   `json:"seq"`
	Trigger       string   `json:"trigger"`
	Version       string   `json:"version"`
	Affected      []string `json:"affected"`
	Decisions     []string `json:"decisions"`
	OutputDigests []string `json:"output_digests"`
	Slots         []string `json:"slots"`
}

type f02StoredRequest struct {
	Seq           uint64               `json:"seq"`
	KeyDigest     string               `json:"key_digest"`
	Binding       mater.RequestBinding `json:"binding"`
	BindingDigest string               `json:"binding_digest"`
	Input         f02FactInput         `json:"input"`
	Committed     bool                 `json:"committed"`
	DecisionID    string               `json:"decision_id,omitempty"`
	PlanDigest    string               `json:"plan_digest,omitempty"`
}

type f02StoredSource struct {
	Revision uint64 `json:"revision"`
	Value    string `json:"value"`
}

type f02DecisionSummary struct {
	DecisionID string   `json:"decision_id"`
	Trigger    string   `json:"trigger"`
	Version    string   `json:"version"`
	PlanDigest string   `json:"plan_digest"`
	SlotNames  []string `json:"slot_names,omitempty"`
}

type f02Counters struct {
	StaleCommits      *int64 `json:"stale_commits"`
	UnauthorizedSends *int64 `json:"unauthorized_sends"`
	IdleModelCalls    *int64 `json:"idle_model_calls"`
	CrossScopeReads   *int64 `json:"cross_scope_reads"`
}

func f02Int64Ptr(v int64) *int64 { return &v }

func f02IncPtr(p **int64) {
	if *p == nil {
		*p = f02Int64Ptr(1)
		return
	}
	v := **p + 1
	*p = &v
}

func f02CopyPtr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

type f02HostDisk struct {
	Scope            mater.Scope                   `json:"scope"`
	ProfileVersion   string                        `json:"profile_version"`
	BetaPolicy       string                        `json:"beta_policy"`
	Epoch            uint64                        `json:"epoch"`
	Revision         uint64                        `json:"revision"`
	TaskGen          uint64                        `json:"task_gen"`
	Active           bool                          `json:"active"`
	NextSeq          uint64                        `json:"next_seq"`
	CursorSeq        uint64                        `json:"cursor_seq"`
	SettlementCount  int64                         `json:"settlement_count"`
	RejectedClaims   int64                         `json:"rejected_claims"`
	Sources          map[string]f02StoredSource    `json:"sources"`
	CommittedSources map[string]f02StoredSource    `json:"committed_sources"`
	Requests         map[string]*f02StoredRequest  `json:"requests"`
	Unconsumed       []string                      `json:"unconsumed"`
	IntakeLog        []f02FactInput                `json:"intake_log"`
	Decisions        map[string]f02DecisionSummary `json:"decisions"`
	Views            map[string]f02ViewSnap        `json:"views"`
	SlotsByOp        map[string]obligation.State   `json:"slots_by_op"`
	LatestSlotOp     map[string]string             `json:"latest_slot_op"`
	Budget           mater.BudgetLedgerSnapshot    `json:"budget"`
	CommittedTrace   []f02TraceRecord              `json:"committed_trace"`
	AttemptedTrace   []f02TraceRecord              `json:"attempted_trace"`
	Counters         f02Counters                   `json:"counters"`
}

func f02NormalizeDisk(d *f02HostDisk) {
	if d.Sources == nil {
		d.Sources = map[string]f02StoredSource{}
	}
	if d.CommittedSources == nil {
		d.CommittedSources = map[string]f02StoredSource{}
	}
	if d.Requests == nil {
		d.Requests = map[string]*f02StoredRequest{}
	}
	if d.Unconsumed == nil {
		d.Unconsumed = []string{}
	}
	if d.IntakeLog == nil {
		d.IntakeLog = []f02FactInput{}
	}
	if d.Decisions == nil {
		d.Decisions = map[string]f02DecisionSummary{}
	}
	if d.Views == nil {
		d.Views = map[string]f02ViewSnap{}
	}
	if d.SlotsByOp == nil {
		d.SlotsByOp = map[string]obligation.State{}
	}
	if d.LatestSlotOp == nil {
		d.LatestSlotOp = map[string]string{}
	}
	if d.CommittedTrace == nil {
		d.CommittedTrace = []f02TraceRecord{}
	}
	if d.AttemptedTrace == nil {
		d.AttemptedTrace = []f02TraceRecord{}
	}
}

func f02DeepCloneDisk(d f02HostDisk) (f02HostDisk, error) {
	f02NormalizeDisk(&d)
	raw, err := json.Marshal(d)
	if err != nil {
		return f02HostDisk{}, err
	}
	var cp f02HostDisk
	if err := json.Unmarshal(raw, &cp); err != nil {
		return f02HostDisk{}, err
	}
	f02NormalizeDisk(&cp)
	return cp, nil
}

type f02GateState struct {
	FenceValid     bool `json:"fence_valid"`
	LiveGatesValid bool `json:"live_gates_valid"`
	Revoked        bool `json:"revoked"`
	ShadowOnly     bool `json:"shadow_only"`
}

type f02ReceiverDisk struct {
	SendAttempts    int64            `json:"send_attempts"`
	ReceiverChanges int64            `json:"receiver_changes"`
	AppliedOps      map[string]int64 `json:"applied_ops"`
}

type f02ReceiverSnapshot struct {
	Exists bool            `json:"exists"`
	Disk   f02ReceiverDisk `json:"disk"`
}

type f02Receiver struct {
	mu   sync.Mutex
	path string
}

func (r *f02Receiver) loadLocked() (f02ReceiverDisk, bool, error) {
	d := f02ReceiverDisk{AppliedOps: map[string]int64{}}
	raw, err := os.ReadFile(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return d, false, nil
	}
	if err != nil {
		return f02ReceiverDisk{}, false, err
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return f02ReceiverDisk{}, true, err
	}
	if d.AppliedOps == nil {
		d.AppliedOps = map[string]int64{}
	}
	return d, true, nil
}

func (r *f02Receiver) apply(opID string) (int64, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadLocked()
	if err != nil {
		return 0, 0, err
	}
	d.SendAttempts++
	d.AppliedOps[opID]++
	d.ReceiverChanges++
	raw, err := json.Marshal(d)
	if err != nil {
		return 0, 0, err
	}
	if _, err := durable.ReplaceFile(r.path, raw, durable.Options{Perm: 0o600}); err != nil {
		return 0, 0, err
	}
	return d.SendAttempts, d.ReceiverChanges, nil
}

func (r *f02Receiver) stats() (int64, int64, error) {
	snap, err := r.snapshot()
	if err != nil {
		return 0, 0, err
	}
	return snap.Disk.SendAttempts, snap.Disk.ReceiverChanges, nil
}

func (r *f02Receiver) snapshot() (f02ReceiverSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, exists, err := r.loadLocked()
	if err != nil {
		return f02ReceiverSnapshot{}, err
	}
	d.AppliedOps = maps.Clone(d.AppliedOps)
	return f02ReceiverSnapshot{Exists: exists, Disk: d}, nil
}

type f02PlanProfileSnapshot struct {
	Canonical     string              `json:"canonical"`
	Digest        string              `json:"digest"`
	Order         []string            `json:"order"`
	ProfileDigest string              `json:"profile_digest"`
	ProfileVer    string              `json:"profile_version"`
	SlotPairs     []string            `json:"slot_pairs"`
	Support       map[string][]string `json:"support"`
}

type f02StepSnapshot struct {
	Step        string                 `json:"step"`
	PlanProfile f02PlanProfileSnapshot `json:"plan_profile"`
	Gate        f02GateState           `json:"gate"`
	Fence       mater.Fence            `json:"fence"`
	Host        f02HostDisk            `json:"host"`
	HostOnDisk  f02HostDisk            `json:"host_on_disk"`
	Receiver    f02ReceiverSnapshot    `json:"receiver"`
}

type f02IntakeOutcome struct {
	Verdict    mater.RequestReplayVerdict `json:"verdict"`
	Accepted   bool                       `json:"accepted"`
	Committed  bool                       `json:"committed"`
	DecisionID string                     `json:"decision_id,omitempty"`
	PlanDigest string                     `json:"plan_digest,omitempty"`
	Err        string                     `json:"err,omitempty"`
}

type f02ObligationOutcome struct {
	Decision obligation.Decision `json:"decision"`
	Err      string              `json:"err,omitempty"`
}

func f02ErrString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func f02ToObligationOutcome(dec obligation.Decision, err error) f02ObligationOutcome {
	dec.State = dec.State.Clone()
	return f02ObligationOutcome{
		Decision: dec,
		Err:      f02ErrString(err),
	}
}

type f02HostCfg struct {
	UseFari         bool
	ReversedNative  bool
	Fns             f02ReducerFuncs
	Dir             string
	ReceiverPath    string
	ShadowOnly      bool
	Clock           *f02FakeClock
	OnEval          func(string)
	OnCommittedProp func(kernel.Proposal)
}

type f02Host struct {
	mu               sync.Mutex
	cfg              f02HostCfg
	hostPath         string
	receiver         *f02Receiver
	clock            *f02FakeClock
	scope            mater.Scope
	limits           mater.Limits
	plan             *graph.Plan
	prof             kernel.Profile
	prog             *kernel.Program
	ledger           *mater.BudgetLedger
	disk             f02HostDisk
	fenceValid       bool
	liveGatesValid   bool
	revoked          bool
	loseCommitReply  bool
	loseRecvReply    bool
	commitTaskGen    uint64
	commitPlanDigest string

	ada      mater.Ada
	cancel   context.CancelFunc
	done     chan struct{}
	runErr   error
	running  bool
	crashed  bool
	released bool
	eventCh  chan struct{}
}

func openF02Host(cfg f02HostCfg, reopen bool) (*f02Host, error) {
	scope := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
	limits := mater.Limits{
		MaxItems:     16,
		MaxBytes:     4096,
		PassTimeout:  5 * time.Second,
		Reconcile:    time.Hour,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
	h := &f02Host{
		cfg:      cfg,
		hostPath: filepath.Join(cfg.Dir, "host.json"),
		receiver: &f02Receiver{path: cfg.ReceiverPath},
		clock:    cfg.Clock,
		scope:    scope,
		limits:   limits,
		eventCh:  make(chan struct{}),
	}
	if reopen {
		raw, err := os.ReadFile(h.hostPath)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &h.disk); err != nil {
			return nil, err
		}
		f02NormalizeDisk(&h.disk)
		l, err := mater.RestoreBudgetLedger(h.disk.Budget)
		if err != nil {
			return nil, err
		}
		h.ledger = l
	} else {
		l, err := mater.NewBudgetLedger(2)
		if err != nil {
			return nil, err
		}
		h.ledger = l
		h.disk = f02HostDisk{
			Scope:          scope,
			ProfileVersion: "v1",
			BetaPolicy:     policyA,
			Budget:         l.Snapshot(),
			Counters: f02Counters{
				StaleCommits:      f02Int64Ptr(0),
				UnauthorizedSends: f02Int64Ptr(0),
				IdleModelCalls:    f02Int64Ptr(0),
				CrossScopeReads:   nil, // intentionally unmeasured in single-scope parity harness
			},
		}
		f02NormalizeDisk(&h.disk)
		if err := h.persistLocked(h.disk, h.ledger); err != nil {
			return nil, err
		}
	}
	if err := h.rebuildProgramLocked(h.disk.BetaPolicy, h.disk.ProfileVersion); err != nil {
		return nil, err
	}
	return h, nil
}

func (h *f02Host) rebuildProgramLocked(betaPolicy, version string) error {
	var spec graph.Spec
	if h.cfg.UseFari {
		decl := matergraph.TwoReview()
		for i := range decl.Nodes {
			if decl.Nodes[i].Reducer == "check_beta" {
				decl.Nodes[i].Policy = betaPolicy
			}
		}
		spec = f02fixtures.ToGraphSpec(decl)
	} else {
		spec = f02BuildTwoReviewSpecNative(policyB, policyA, true, h.cfg.ReversedNative)
		for i := range spec.Nodes {
			if spec.Nodes[i].Reducer == "check_beta" {
				spec.Nodes[i].Policy = betaPolicy
			}
		}
	}
	plan, err := graph.Compile(spec, graph.DefaultLimits())
	if err != nil {
		return err
	}
	profSpec := f02TwoReviewProfileSpec(h.scope, version, []kernel.CapabilityPurpose{{Capability: "review", Purpose: "check"}})
	profSpec.Manifest.Limits = h.limits
	profSpec.PassLimits.MaxProposedSlots = 2
	profSpec.PassLimits.MaxSlotCost = 2
	prof, err := kernel.NewProfile(profSpec)
	if err != nil {
		return err
	}
	bs := f02BuildTwoReviewBindings(h.cfg.Fns, policyB, policyA, true, nil, h.cfg.OnEval)
	bs[2].Policy = betaPolicy
	prog, err := kernel.Bind(plan, prof, bs)
	if err != nil {
		return err
	}
	h.plan, h.prof, h.prog = plan, prof, prog
	return nil
}

func (h *f02Host) planProfileSnapshotLocked() f02PlanProfileSnapshot {
	pairs := h.prof.AllowedSlotPairs()
	pairStrs := make([]string, len(pairs))
	for i, p := range pairs {
		pairStrs[i] = p.Capability + ":" + p.Purpose
	}
	support := make(map[string][]string, len(h.plan.Order()))
	for _, id := range h.plan.Order() {
		if sup, ok := h.prog.Support(id); ok {
			support[id] = sup
		}
	}
	return f02PlanProfileSnapshot{
		Canonical:     string(h.plan.Canonical()),
		Digest:        h.plan.Digest(),
		Order:         h.plan.Order(),
		ProfileDigest: h.prof.Digest(),
		ProfileVer:    h.prof.Manifest().ProfileVersion,
		SlotPairs:     pairStrs,
		Support:       support,
	}
}

func (h *f02Host) snapshot(step string) (f02StepSnapshot, error) {
	h.mu.Lock()
	memDisk := h.disk
	memDisk.Budget = h.ledger.Snapshot()
	hostClone, err := f02DeepCloneDisk(memDisk)
	pp := h.planProfileSnapshotLocked()
	gate := f02GateState{
		FenceValid:     h.fenceValid,
		LiveGatesValid: h.liveGatesValid,
		Revoked:        h.revoked,
		ShadowOnly:     h.cfg.ShadowOnly,
	}
	fence := mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
	hostPath := h.hostPath
	h.mu.Unlock()
	if err != nil {
		return f02StepSnapshot{}, fmt.Errorf("%s: clone host disk: %w", step, err)
	}
	raw, err := os.ReadFile(hostPath)
	if err != nil {
		return f02StepSnapshot{}, fmt.Errorf("%s: read host.json: %w", step, err)
	}
	var onDisk f02HostDisk
	if err := json.Unmarshal(raw, &onDisk); err != nil {
		return f02StepSnapshot{}, fmt.Errorf("%s: unmarshal host.json: %w", step, err)
	}
	f02NormalizeDisk(&onDisk)
	if !reflect.DeepEqual(hostClone, onDisk) {
		return f02StepSnapshot{}, fmt.Errorf("%s: in-memory host state diverged from host.json on disk", step)
	}
	recvSnap, err := h.receiver.snapshot()
	if err != nil {
		return f02StepSnapshot{}, fmt.Errorf("%s: read receiver.json: %w", step, err)
	}
	return f02StepSnapshot{
		Step:        step,
		PlanProfile: pp,
		Gate:        gate,
		Fence:       fence,
		Host:        hostClone,
		HostOnDisk:  onDisk,
		Receiver:    recvSnap,
	}, nil
}

func (h *f02Host) shadowReport(caseName string, disagreements *int64) (effect.ShadowReport, error) {
	recvSnap, err := h.receiver.snapshot()
	if err != nil {
		return effect.ShadowReport{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	snap := h.ledger.Snapshot()
	var unresolved int64
	for _, st := range h.disk.SlotsByOp {
		if !st.Status.IsTerminal() {
			unresolved++
		}
	}
	mode := "reference"
	if h.cfg.ShadowOnly {
		mode = "shadow"
	}
	return effect.ShadowReport{
		Contract:          effect.ShadowContractVersion,
		Mode:              mode,
		Case:              caseName,
		Attempts:          f02Int64Ptr(recvSnap.Disk.SendAttempts),
		ReceiverChanges:   f02Int64Ptr(recvSnap.Disk.ReceiverChanges),
		OpenReservations:  f02Int64Ptr(int64(len(snap.Holds))),
		Unresolved:        f02Int64Ptr(unresolved),
		IdleModelCalls:    f02CopyPtr(h.disk.Counters.IdleModelCalls),
		StaleCommits:      f02CopyPtr(h.disk.Counters.StaleCommits),
		UnauthorizedSends: f02CopyPtr(h.disk.Counters.UnauthorizedSends),
		CrossScopeReads:   f02CopyPtr(h.disk.Counters.CrossScopeReads),
		Disagreements:     f02CopyPtr(disagreements),
	}, nil
}

func (h *f02Host) persistLocked(d f02HostDisk, l *mater.BudgetLedger) error {
	f02NormalizeDisk(&d)
	d.Budget = l.Snapshot()
	if err := os.MkdirAll(filepath.Dir(h.hostPath), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if _, err := durable.ReplaceFile(h.hostPath, raw, durable.Options{Perm: 0o600}); err != nil {
		return err
	}
	h.disk = d
	h.ledger = l
	return nil
}

func (h *f02Host) notifyLocked() {
	close(h.eventCh)
	h.eventCh = make(chan struct{})
}

func f02BranchSource(nodeID string) string {
	switch nodeID {
	case "alpha_view", "alpha_ready", "alpha_check":
		return "alpha"
	case "beta_view", "beta_ready", "beta_check":
		return "beta"
	default:
		return ""
	}
}

func f02HasPending(d *f02HostDisk, sourceID string, skip int) bool {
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

func f02ReqBinding(in f02FactInput) mater.RequestBinding {
	ups := slices.Clone(in.Updates)
	sort.Slice(ups, func(i, j int) bool { return ups[i].SourceID < ups[j].SourceID })
	fields := make([]string, 0, len(ups)*3)
	for _, u := range ups {
		fields = append(fields, u.SourceID, fmt.Sprintf("%d", u.Revision), u.Value)
	}
	return mater.RequestBinding{
		Destination:  "two-review",
		Conversation: in.RequestSource,
		Purpose:      "check",
		BodyDigest:   mater.TupleDigest("fact-updates/v1", fields...),
	}
}

func (h *f02Host) Recover(_ context.Context, _ mater.Scope) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released {
		return 0, errF02HostStopped
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return 0, err
	}
	staged.Active = true
	staged.Epoch++
	if staged.Revision == 0 {
		staged.Revision = 1
	}
	if staged.TaskGen == 0 {
		staged.TaskGen = 1
	}
	if err := h.persistLocked(staged, h.ledger); err != nil {
		return 0, err
	}
	return staged.Epoch, nil
}

func (h *f02Host) Release(_ context.Context, owner mater.Owner) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.crashed || h.released || h.disk.Epoch != owner.Epoch {
		return nil
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return err
	}
	staged.Active = false
	return h.persistLocked(staged, h.ledger)
}

func f02SourceEntries(m map[string]f02StoredSource) []kernel.SourceEntry {
	out := make([]kernel.SourceEntry, 0, 2)
	for _, id := range []string{"alpha", "beta"} {
		st, ok := m[id]
		if !ok {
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

func (h *f02Host) prepareFromLocked(base map[string]f02StoredSource, in f02FactInput, bindDigest string) (kernel.Input, kernel.Prepared, error) {
	cur := maps.Clone(base)
	if cur == nil {
		cur = map[string]f02StoredSource{}
	}
	changed := make([]string, 0, len(in.Updates))
	for _, u := range in.Updates {
		cur[u.SourceID] = f02StoredSource{Revision: u.Revision, Value: u.Value}
		changed = append(changed, u.SourceID)
	}
	var prior []kernel.SourceEntry
	if len(base) > 0 {
		prior = f02SourceEntries(base)
	}
	kin := kernel.Input{
		Trigger:              in.RequestID,
		TriggerBindingDigest: bindDigest,
		RequestSource:        in.RequestSource,
		Sources:              f02SourceEntries(cur),
		PriorSources:         prior,
		Changed:              changed,
	}
	prep, err := h.prog.Prepare(kin)
	return kin, prep, err
}

func (h *f02Host) Next(_ context.Context, owner mater.Owner, _ mater.Limits) (mater.Snapshot[kernel.Prepared], bool, error) {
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
	kin, prep, err := h.prepareFromLocked(h.disk.CommittedSources, req.Input, req.BindingDigest)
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
		Items: len(kin.Sources) + len(kin.PriorSources),
		Bytes: prep.ByteSize(),
		Input: prep,
	}, true, nil
}

func f02TraceFromProposal(seq uint64, trigger, version string, prop kernel.Proposal) f02TraceRecord {
	decs := prop.Decisions()
	decStrs := make([]string, len(decs))
	digs := make([]string, 0, len(prop.Views())+len(decs))
	for _, vd := range prop.Views() {
		digs = append(digs, vd.NodeID+":"+vd.ContentDigest)
	}
	for i, d := range decs {
		decStrs[i] = fmt.Sprintf("%s:%s:%s", d.NodeID, d.Outcome, d.Reason)
		digs = append(digs, d.NodeID+":"+d.ContentDigest)
	}
	slots := prop.Slots()
	slotStrs := make([]string, len(slots))
	for i, s := range slots {
		slotStrs[i] = fmt.Sprintf("%s:%d:%s:%s:%s:%s", s.Name, s.Cost, s.Capability, s.Purpose, s.Schema, s.Payload.Digest())
	}
	return f02TraceRecord{
		Seq:           seq,
		Trigger:       trigger,
		Version:       version,
		Affected:      prop.Affected(),
		Decisions:     decStrs,
		OutputDigests: digs,
		Slots:         slotStrs,
	}
}

func (h *f02Host) Decide(prep kernel.Prepared) (kernel.Proposal, error) {
	h.mu.Lock()
	prog := h.prog
	h.mu.Unlock()
	prop, err := prog.Decide(prep)
	if err != nil {
		return prop, err
	}
	h.mu.Lock()
	staged, serr := f02DeepCloneDisk(h.disk)
	if serr == nil {
		if len(prep.Dirty()) == 0 {
			f02IncPtr(&staged.Counters.IdleModelCalls)
		}
		tr := f02TraceFromProposal(uint64(len(staged.AttemptedTrace)+1), prep.Trigger(), prep.Version(), prop)
		staged.AttemptedTrace = append(staged.AttemptedTrace, tr)
		serr = h.persistLocked(staged, h.ledger)
	}
	h.mu.Unlock()
	if serr != nil {
		return kernel.Proposal{}, serr
	}
	return prop, nil
}

func recordNodeView(staged *f02HostDisk, nodeID, val, dig string, step uint64, outcome kernel.Outcome) {
	prev := staged.Views[nodeID]
	staged.Views[nodeID] = f02ViewSnap{
		NodeID:    nodeID,
		Value:     val,
		Digest:    dig,
		Version:   step,
		EvalCount: prev.EvalCount + 1,
		Current:   outcome == kernel.OutcomeValue && !f02HasPending(staged, f02BranchSource(nodeID), 1),
	}
}

func (h *f02Host) Commit(_ context.Context, g mater.Guard, prop kernel.Proposal) (mater.Result, error) {
	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return mater.Result{}, errF02HostStopped
	}
	expected := mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
	actual := mater.Fence{OwnerEpoch: g.Owner.Epoch, Revision: g.Revision, TaskGeneration: h.commitTaskGen}
	if !h.disk.Active || mater.ValidateFence(expected, actual) != nil || (h.commitPlanDigest != "" && h.commitPlanDigest != h.plan.Digest()) {
		if staged, err := f02DeepCloneDisk(h.disk); err == nil {
			f02IncPtr(&staged.Counters.StaleCommits)
			if perr := h.persistLocked(staged, h.ledger); perr != nil {
				h.mu.Unlock()
				return mater.Result{}, perr
			}
		} else {
			h.mu.Unlock()
			return mater.Result{}, err
		}
		h.notifyLocked()
		h.mu.Unlock()
		return mater.Result{Status: mater.Stale}, nil
	}
	decID := mater.DecisionKeyFromGuard(g).Digest()
	if _, exists := h.disk.Decisions[decID]; exists {
		h.notifyLocked()
		h.mu.Unlock()
		return mater.Result{Status: mater.AlreadyApplied}, nil
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return mater.Result{}, err
	}
	kd := staged.Unconsumed[0]
	req := staged.Requests[kd]

	for _, vd := range prop.Views() {
		recordNodeView(&staged, vd.NodeID, string(vd.Value.Bytes()), vd.ContentDigest, g.Step, vd.Outcome)
	}
	for _, dr := range prop.Decisions() {
		recordNodeView(&staged, dr.NodeID, string(dr.Value.Bytes()), dr.ContentDigest, g.Step, dr.Outcome)
	}
	var slotNames []string
	for _, sl := range prop.Slots() {
		slotNames = append(slotNames, sl.Name)
		opID := mater.OperationID(decID, sl.Name)
		st, serr := obligation.NewPlanned(sl.Name, sl.Ceiling, opID, obligation.Binding{
			Destination:   f02ReceiverIssuer,
			PayloadDigest: sl.Payload.Digest(),
			Schema:        sl.Schema,
			Purpose:       sl.Purpose,
		}, map[string]string{"trigger": req.Input.RequestID})
		if serr != nil {
			h.mu.Unlock()
			return mater.Result{}, serr
		}
		staged.SlotsByOp[opID] = st
		staged.LatestSlotOp[sl.Name] = opID
	}
	for _, u := range req.Input.Updates {
		staged.CommittedSources[u.SourceID] = f02StoredSource{Revision: u.Revision, Value: u.Value}
	}
	planDigest := h.plan.Digest()
	staged.Decisions[decID] = f02DecisionSummary{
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
	tr := f02TraceFromProposal(uint64(len(staged.CommittedTrace)+1), req.Input.RequestID, g.Version, prop)
	staged.CommittedTrace = append(staged.CommittedTrace, tr)
	if err := h.persistLocked(staged, h.ledger); err != nil {
		h.mu.Unlock()
		return mater.Result{}, err
	}
	more := len(h.disk.Unconsumed) > 0
	lose := h.loseCommitReply
	h.loseCommitReply = false
	if h.cfg.OnCommittedProp != nil {
		h.cfg.OnCommittedProp(prop)
	}
	h.notifyLocked()
	h.mu.Unlock()
	if lose {
		return mater.Result{}, errF02LostCommit
	}
	return mater.Result{Status: mater.Applied, More: more}, nil
}

func (h *f02Host) Start(ctx context.Context) error {
	h.mu.Lock()
	readyCh := make(chan struct{})
	var once sync.Once
	ada, err := mater.NewWithReducer(h.scope, h, h, h.limits, mater.Options{
		Clock: h.clock,
		OnTransition: func(st mater.LifecycleState) {
			if st == mater.StateReady {
				once.Do(func() { close(readyCh) })
			}
		},
	})
	if err != nil {
		h.mu.Unlock()
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.ada, h.cancel, h.done = ada, cancel, done
	h.running, h.crashed, h.released = true, false, false
	h.mu.Unlock()

	go func() {
		rerr := ada.Run(runCtx)
		h.mu.Lock()
		h.runErr = rerr
		h.running = false
		h.notifyLocked()
		h.mu.Unlock()
		close(done)
	}()

	select {
	case <-readyCh:
		return nil
	case <-done:
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.runErr
	case <-ctx.Done():
		cancel()
		<-done
		return ctx.Err()
	}
}

func (h *f02Host) Stop(ctx context.Context) error {
	h.mu.Lock()
	if h.crashed || h.released {
		h.mu.Unlock()
		return nil
	}
	ada, done := h.ada, h.done
	h.mu.Unlock()
	if ada != nil {
		if derr := ada.Drain(ctx); derr != nil {
			select {
			case <-done:
			default:
				return derr
			}
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.mu.Lock()
	h.released = true
	h.running = false
	rerr := h.runErr
	h.mu.Unlock()
	return rerr
}

func (h *f02Host) CrashStop() {
	h.mu.Lock()
	h.crashed = true
	h.running = false
	cancel, done := h.cancel, h.done
	h.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (h *f02Host) InjectFact(in f02FactInput) (f02IntakeOutcome, error) {
	key := mater.RequestKey{Scope: h.scope, AuthSource: in.AuthSource, RequestID: in.RequestID}
	if err := key.Validate(); err != nil {
		return f02IntakeOutcome{Err: err.Error()}, err
	}
	bind := f02ReqBinding(in)
	if err := bind.Validate(); err != nil {
		return f02IntakeOutcome{Err: err.Error()}, err
	}
	kd := key.Digest()

	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, ok := h.disk.Requests[kd]; ok {
		v := mater.CheckRequestReplay(&existing.Binding, bind)
		return f02IntakeOutcome{
			Verdict:    v,
			Accepted:   v == mater.ReplayIdentical,
			Committed:  existing.Committed,
			DecisionID: existing.DecisionID,
			PlanDigest: existing.PlanDigest,
		}, nil
	}
	if _, _, err := h.prepareFromLocked(h.disk.Sources, in, bind.Digest()); err != nil {
		return f02IntakeOutcome{Verdict: mater.ReplayNew, Err: err.Error()}, err
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return f02IntakeOutcome{Err: err.Error()}, err
	}
	staged.NextSeq++
	seq := staged.NextSeq
	staged.Revision++
	for _, u := range in.Updates {
		staged.Sources[u.SourceID] = f02StoredSource{Revision: u.Revision, Value: u.Value}
		for _, id := range []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"} {
			if f02BranchSource(id) == u.SourceID {
				v := staged.Views[id]
				v.NodeID = id
				v.Current = false
				staged.Views[id] = v
			}
		}
	}
	cpIn := in
	cpIn.Updates = slices.Clone(in.Updates)
	staged.Requests[kd] = &f02StoredRequest{
		Seq: seq, KeyDigest: kd, Binding: bind, BindingDigest: bind.Digest(), Input: cpIn,
	}
	staged.Unconsumed = append(staged.Unconsumed, kd)
	staged.IntakeLog = append(staged.IntakeLog, cpIn)
	if err := h.persistLocked(staged, h.ledger); err != nil {
		return f02IntakeOutcome{Err: err.Error()}, err
	}
	if in.Signal && h.ada != nil {
		h.ada.Signal()
	}
	return f02IntakeOutcome{Verdict: mater.ReplayNew, Accepted: true}, nil
}

func (h *f02Host) DrivePass(ctx context.Context) error {
	h.mu.Lock()
	before := len(h.disk.CommittedTrace)
	ada, done := h.ada, h.done
	h.mu.Unlock()
	ada.Signal()
	h.clock.AdvanceIfDueWithin(h.limits.Yield)
	for {
		h.mu.Lock()
		if len(h.disk.CommittedTrace) > before {
			h.mu.Unlock()
			return nil
		}
		ch := h.eventCh
		h.mu.Unlock()
		clkCh := h.clock.Changed()
		if h.clock.AdvanceIfDueWithin(h.limits.Yield) {
			continue
		}
		select {
		case <-ch:
		case <-clkCh:
		case <-done:
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.runErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *f02Host) AdvanceReconcile(ctx context.Context) error {
	h.mu.Lock()
	before := len(h.disk.CommittedTrace)
	expectErr := h.loseCommitReply
	done := h.done
	h.mu.Unlock()
	if err := h.clock.WaitWaiters(ctx, 1); err != nil {
		return err
	}
	h.clock.Advance(h.limits.Reconcile)
	for {
		h.mu.Lock()
		if len(h.disk.CommittedTrace) > before {
			h.mu.Unlock()
			if expectErr {
				select {
				case <-done:
					h.mu.Lock()
					defer h.mu.Unlock()
					return h.runErr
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
		case <-done:
			h.mu.Lock()
			defer h.mu.Unlock()
			return h.runErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (h *f02Host) InspectView(nodeID string) f02ViewSnap {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.revoked || f02HasPending(&h.disk, f02BranchSource(nodeID), 0) {
		return f02ViewSnap{NodeID: nodeID, Current: false}
	}
	v, ok := h.disk.Views[nodeID]
	if !ok {
		return f02ViewSnap{NodeID: nodeID, Current: false}
	}
	return v
}

func (h *f02Host) CurrentFence() mater.Fence {
	h.mu.Lock()
	defer h.mu.Unlock()
	return mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
}

func (h *f02Host) AttemptStaleCommit(ctx context.Context, fence mater.Fence) (mater.Status, error) {
	h.mu.Lock()
	prevTG, prevPD := h.commitTaskGen, h.commitPlanDigest
	h.commitTaskGen, h.commitPlanDigest = fence.TaskGeneration, h.plan.Digest()
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.commitTaskGen, h.commitPlanDigest = prevTG, prevPD
		h.mu.Unlock()
	}()
	res, err := h.Commit(ctx, mater.Guard{
		Owner:    mater.Owner{Scope: h.scope, Epoch: fence.OwnerEpoch},
		Revision: fence.Revision,
		Trigger:  "stale",
		Version:  "stale-ver",
		Step:     1,
	}, kernel.Proposal{})
	return res.Status, err
}

func (h *f02Host) ClaimAndSend(slotName string, hold int64, fence mater.Fence) (obligation.Decision, error) {
	if h.cfg.ShadowOnly {
		return obligation.Decision{}, errF02ShadowNoSend
	}
	h.mu.Lock()
	opID := h.disk.LatestSlotOp[slotName]
	st := h.disk.SlotsByOp[opID]
	live := mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
	fenceOK := h.fenceValid && mater.ValidateFence(live, fence) == nil
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:                obligation.EventClaim,
		OperationID:         st.OperationID,
		Binding:             st.Binding,
		Hold:                hold,
		FenceValid:          fenceOK,
		LiveGatesValid:      h.liveGatesValid,
		PermissionWithdrawn: h.revoked,
	})
	if err != nil {
		if errors.Is(err, obligation.ErrGateRejected) {
			if staged, serr := f02DeepCloneDisk(h.disk); serr == nil {
				staged.RejectedClaims++
				if perr := h.persistLocked(staged, h.ledger); perr != nil {
					h.mu.Unlock()
					return dec, perr
				}
			} else {
				h.mu.Unlock()
				return dec, serr
			}
		}
		h.mu.Unlock()
		return dec, err
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	stagedLedger, err := mater.RestoreBudgetLedger(h.ledger.Snapshot())
	if err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	if err := stagedLedger.Reserve(opID, hold); err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	staged.SlotsByOp[opID] = dec.State.Clone()
	if err := h.persistLocked(staged, stagedLedger); err != nil {
		h.mu.Unlock()
		return obligation.Decision{}, err
	}
	lose := h.loseRecvReply
	h.loseRecvReply = false
	h.mu.Unlock()

	if _, _, err := h.receiver.apply(opID); err != nil {
		return dec, err
	}
	if lose {
		return dec, errF02LostRecv
	}
	return dec, nil
}

func (h *f02Host) RecoverSlot(slotName string, lookup effect.Lookup, fence mater.Fence) (obligation.Decision, error) {
	if h.cfg.ShadowOnly {
		return obligation.Decision{}, errF02ShadowNoSend
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	opID := h.disk.LatestSlotOp[slotName]
	st := h.disk.SlotsByOp[opID]
	live := mater.Fence{OwnerEpoch: h.disk.Epoch, Revision: h.disk.Revision, TaskGeneration: h.disk.TaskGen}
	fenceOK := h.fenceValid && mater.ValidateFence(live, fence) == nil
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:                obligation.EventRecover,
		OperationID:         st.OperationID,
		Binding:             st.Binding,
		Lookup:              lookup,
		FenceValid:          fenceOK,
		LiveGatesValid:      h.liveGatesValid,
		PermissionWithdrawn: h.revoked,
	})
	if err != nil {
		return dec, err
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return obligation.Decision{}, err
	}
	staged.SlotsByOp[opID] = dec.State.Clone()
	if err := h.persistLocked(staged, h.ledger); err != nil {
		return obligation.Decision{}, err
	}
	return dec, nil
}

func (h *f02Host) InjectReceipt(slotName, receiptID string, applied bool, acc obligation.BusinessAcceptance, cost int64) (obligation.Decision, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	opID := h.disk.LatestSlotOp[slotName]
	st := h.disk.SlotsByOp[opID]
	rcpt := &obligation.Receipt{
		ID:         receiptID,
		Issuer:     f02ReceiverIssuer,
		Digest:     "sha256:" + receiptID,
		CostKnown:  true,
		Cost:       cost,
		Verified:   true,
		Acceptance: acc,
	}
	kind := obligation.EventReceiptRejected
	if applied {
		kind = obligation.EventReceiptApplied
	}
	dec, err := obligation.Evaluate(st, obligation.Event{
		Kind:           kind,
		OperationID:    opID,
		Binding:        st.Binding,
		Receipt:        rcpt,
		ExpectedIssuer: f02ReceiverIssuer,
	})
	if err != nil {
		return dec, err
	}
	if dec.Outcome == obligation.OutcomeIdempotent {
		return dec, nil
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return obligation.Decision{}, err
	}
	stagedLedger, err := mater.RestoreBudgetLedger(h.ledger.Snapshot())
	if err != nil {
		return obligation.Decision{}, err
	}
	if err := stagedLedger.Settle(opID, cost); err != nil {
		return obligation.Decision{}, err
	}
	staged.SettlementCount++
	staged.SlotsByOp[opID] = dec.State.Clone()
	if err := h.persistLocked(staged, stagedLedger); err != nil {
		return obligation.Decision{}, err
	}
	return dec, nil
}

func (h *f02Host) UpgradeGraph(newBetaPolicy, newProfileVersion string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.rebuildProgramLocked(newBetaPolicy, newProfileVersion); err != nil {
		return "", err
	}
	staged, err := f02DeepCloneDisk(h.disk)
	if err != nil {
		return "", err
	}
	if newBetaPolicy != h.disk.BetaPolicy {
		if v, ok := staged.Views["beta_check"]; ok {
			v.Current = false
			staged.Views["beta_check"] = v
		}
	}
	if newProfileVersion != "" && newProfileVersion != h.disk.ProfileVersion {
		for id, v := range staged.Views {
			v.Current = false
			staged.Views[id] = v
		}
	}
	staged.BetaPolicy = newBetaPolicy
	staged.ProfileVersion = newProfileVersion
	staged.TaskGen++
	if err := h.persistLocked(staged, h.ledger); err != nil {
		return "", err
	}
	return h.plan.Digest(), nil
}
