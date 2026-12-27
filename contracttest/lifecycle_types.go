package contracttest

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

// ReferenceReceiverIssuer is the trusted issuer identifier for the synthetic reference receiver.
const ReferenceReceiverIssuer = "ref-receiver"

// FakeClock is a deterministic mater.Clock for tests without wall-clock sleeps.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	changed chan struct{}
}

type fakeTimer struct {
	deadline time.Time
	ch       chan time.Time
}

// NewFakeClock creates a FakeClock starting at start (or a fixed synthetic UTC epoch if zero).
func NewFakeClock(start time.Time) *FakeClock {
	if start.IsZero() {
		start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return &FakeClock{now: start, changed: make(chan struct{})}
}

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	if d <= 0 {
		ch <- c.now
		c.mu.Unlock()
		return ch
	}
	c.timers = append(c.timers, &fakeTimer{deadline: c.now.Add(d), ch: ch})
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
	return ch
}

// Advance moves the fake clock forward by d and fires all due timers.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	var remaining []*fakeTimer
	for _, tm := range c.timers {
		if !tm.deadline.After(c.now) {
			tm.ch <- c.now
		} else {
			remaining = append(remaining, tm)
		}
	}
	c.timers = remaining
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
}

// AdvanceYield advances the clock by d only if at least one timer is waiting with remaining <= d.
func (c *FakeClock) AdvanceIfDueWithin(d time.Duration) bool {
	c.mu.Lock()
	target := c.now.Add(d)
	due := false
	for _, tm := range c.timers {
		if !tm.deadline.After(target) {
			due = true
			break
		}
	}
	if !due {
		c.mu.Unlock()
		return false
	}
	c.now = target
	var remaining []*fakeTimer
	for _, tm := range c.timers {
		if !tm.deadline.After(c.now) {
			tm.ch <- c.now
		} else {
			remaining = append(remaining, tm)
		}
	}
	c.timers = remaining
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
	return true
}

// Changed returns a channel closed the next time a timer is added or fired.
func (c *FakeClock) Changed() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changed
}

// WaitWaiters blocks until at least n pending After timers exist or ctx is done.
func (c *FakeClock) WaitWaiters(ctx context.Context, n int) error {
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

// FactUpdate supplies one versioned source observation update for an intake request.
// Empty Status defaults to kernel.SourceValid.
type FactUpdate struct {
	SourceID string              `json:"source_id"`
	Revision uint64              `json:"revision"`
	Value    string              `json:"value"` // "0" or "1" when valid; empty when unavailable
	Status   kernel.SourceStatus `json:"status,omitempty"`
}

// FactInput is an authenticated intake request submitted to LifecycleHost.
type FactInput struct {
	AuthSource    string       `json:"auth_source"`
	RequestID     string       `json:"request_id"`
	RequestSource string       `json:"request_source"`
	FollowUp      bool         `json:"follow_up,omitempty"`
	Updates       []FactUpdate `json:"updates"`
	Signal        bool         `json:"signal"`
}

// IntakeResult summarizes the host's admission decision for an intake request.
type IntakeResult struct {
	Verdict    mater.RequestReplayVerdict `json:"verdict"`
	Accepted   bool                       `json:"accepted"`
	Committed  bool                       `json:"committed"`
	Rejected   string                     `json:"rejected,omitempty"`
	CursorSeq  uint64                     `json:"cursor_seq"`
	DecisionID string                     `json:"decision_id,omitempty"`
	PlanDigest string                     `json:"plan_digest,omitempty"`
}

// ViewSnapshot is a caller-owned inspection of one published view node.
type ViewSnapshot struct {
	NodeID    string `json:"node_id"`
	Value     string `json:"value"`
	Digest    string `json:"digest"`
	Version   uint64 `json:"version"`
	EvalCount int    `json:"eval_count"`
	Current   bool   `json:"current"`
}

// GateState controls live authorization gates for a host.
// On open/reopen, hosts initialize GateState fail-closed (all false).
type GateState struct {
	FenceValid     bool `json:"fence_valid"`
	LiveGatesValid bool `json:"live_gates_valid"`
	Revoked        bool `json:"revoked"`
}

// ReceiptInput delivers a terminal receipt to LifecycleHost.
type ReceiptInput struct {
	SlotName        string                        `json:"slot_name"`
	OperationID     string                        `json:"operation_id"`
	BindingOverride *obligation.Binding           `json:"binding_override,omitempty"`
	Applied         bool                          `json:"applied"`
	ReceiptID       string                        `json:"receipt_id"`
	Issuer          string                        `json:"issuer"`
	ExpectedIssuer  string                        `json:"expected_issuer"`
	Digest          string                        `json:"digest"`
	CostKnown       bool                          `json:"cost_known"`
	Cost            int64                         `json:"cost"`
	Verified        bool                          `json:"verified"`
	Acceptance      obligation.BusinessAcceptance `json:"acceptance"`
}

// TraceRecord captures one deterministic, payload-free semantic trace event.
// Committed and attempted evaluations are stored separately.
type TraceRecord struct {
	Seq           uint64   `json:"seq"`
	Trigger       string   `json:"trigger"`
	Version       string   `json:"version"`
	Affected      []string `json:"affected"`
	Decisions     []string `json:"decisions"`      // "<node>:<outcome>:<reason>"
	OutputDigests []string `json:"output_digests"` // "<node>:<sha256>"
	Slots         []string `json:"slots"`          // "<slot>:<cost>"
}

// TraceExport is the deterministic synthetic trace + aggregate report written for M06 review.
type TraceExport struct {
	Fixture        string              `json:"fixture"`
	Mode           string              `json:"mode"`
	CommittedTrace []TraceRecord       `json:"committed_trace"`
	AttemptedTrace []TraceRecord       `json:"attempted_trace"`
	ShadowTrace    []TraceRecord       `json:"shadow_trace,omitempty"`
	ShadowMatched  bool                `json:"shadow_matched"`
	Report         effect.ShadowReport `json:"report"`
}

// LifecycleFault controls deterministic fault injection for conformance and negative controls.
type LifecycleFault struct {
	LoseCommitReply      bool
	LoseReceiverReply    bool
	SkipReceiverIO       bool // persists sending+hold without calling receiver (for H04 pre-I/O absence)
	FailNextPersist      bool // simulates host.json write failure to verify staged rollback
	DuplicateSendOnRetry bool // negative control
	BypassInFlightCheck  bool // negative control: ignore in-flight local send attempts during recovery
	MutateSlotPayload    bool // negative control: alter slot payload digest while preserving slot name and cost
	UnguardedPublish     bool // negative control
	RecomputeCleanBranch bool // negative control
	ShadowAllowRetrySend bool // negative control
	BlockBeforeCommit    chan struct{}
	BeforeCommitEntered  chan struct{}
	DrainBlockRelease    chan struct{}
	DrainEntered         chan struct{}
	OnBeforeSignal       func()
	OnBeforeCommit       func()
	OnAfterCommitPreAck  func()
	OnBeforeSendIO       func()
	OnBeforeRetryIO      func()
	OnAfterSendPreSettle func()
	OnStopWaitSenders    func()
}

// LifecycleConfig parameterizes opening a LifecycleHost against persistent files in Dir.
type LifecycleConfig struct {
	Scope              mater.Scope
	Dir                string
	ReceiverPath       string
	ProfileVersion     string
	HostVersion        string
	MaxUnconsumed      int
	TotalBudget        int64
	MaxSettledOps      int
	ShadowOnly         bool
	TakeoverAfterCrash bool // explicitly required to acquire ownership if disk.Active is still true
	Clock              *FakeClock
}

// ReceiverSnapshot captures receiver-side counters independent of sender restarts.
type ReceiverSnapshot struct {
	SendAttempts    int64 `json:"send_attempts"`
	ReceiverChanges int64 `json:"receiver_changes"`
}

// DecisionSummary captures persisted decision metadata for a committed trigger.
type DecisionSummary struct {
	DecisionID string   `json:"decision_id"`
	Trigger    string   `json:"trigger"`
	Version    string   `json:"version"`
	PlanDigest string   `json:"plan_digest"`
	SlotNames  []string `json:"slot_names,omitempty"`
}

// HostStateSnapshot captures caller-owned observable persisted state of a LifecycleHost.
type HostStateSnapshot struct {
	Scope           mater.Scope                 `json:"scope"`
	HostVersion     string                      `json:"host_version"`
	PlanDigest      string                      `json:"plan_digest"`
	Active          bool                        `json:"active"`
	Epoch           uint64                      `json:"epoch"`
	Revision        uint64                      `json:"revision"`
	TaskGen         uint64                      `json:"task_gen"`
	CursorSeq       uint64                      `json:"cursor_seq"`
	UnconsumedCount int                         `json:"unconsumed_count"`
	DecisionCount   int                         `json:"decision_count"`
	Decisions       map[string]DecisionSummary  `json:"decisions"`
	SettlementCount int64                       `json:"settlement_count"`
	RejectedClaims  int64                       `json:"rejected_claims"`
	Budget          budget.BudgetLedgerSnapshot `json:"budget"`
	Slots           map[string]obligation.State `json:"slots"`       // latest op per slot name
	SlotsByOp       map[string]obligation.State `json:"slots_by_op"` // full per-operation history
	CommittedTrace  []TraceRecord               `json:"committed_trace"`
	AttemptedTrace  []TraceRecord               `json:"attempted_trace"`
}

// LifecycleHost is the narrow host surface exercised by contracttest.Lifecycle (T01-T08, H01-H12).
type LifecycleHost interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	CrashStop() // aborts Run, suppresses Release writes, and joins the Run goroutine
	InjectFact(ctx context.Context, in FactInput) (IntakeResult, error)
	DrivePass(ctx context.Context) (bool, error)
	AdvanceReconcile(ctx context.Context) error
	InspectView(nodeID string) ViewSnapshot
	CurrentFence() mater.Fence
	BumpFence(epochDelta, revDelta, taskGenDelta uint64) error
	SetGate(g GateState)
	SetFault(f LifecycleFault)
	SetReceiverDedup(enabled bool) error
	ClaimAndSend(ctx context.Context, slotName string, hold int64, fence mater.Fence) (obligation.Decision, error)
	RecoverSlot(ctx context.Context, slotName string, lookup effect.Lookup, absenceProof string, absenceVerified bool, fence mater.Fence) (obligation.Decision, error)
	InjectReceipt(ctx context.Context, r ReceiptInput) (obligation.Decision, error)
	ReceiverStats() (ReceiverSnapshot, error)
	StateSnapshot() HostStateSnapshot
	SnapshotLog() []FactInput
	Report(caseName string, disagreements *int64) effect.ShadowReport
	AttemptStaleCommit(ctx context.Context, fence mater.Fence) (mater.Status, error)
	CheckFence(expected, actual mater.Fence) error
	UpgradeGraph(newBetaPolicy string, newProfileVersion string) (string, error)
}

// LifecycleHarness configures contracttest.Lifecycle.
type LifecycleHarness struct {
	Mode               HarnessMode
	NewHost            func(t *testing.T, cfg LifecycleConfig) (LifecycleHost, error)
	ReopenHost         func(t *testing.T, cfg LifecycleConfig) (LifecycleHost, error)
	ClassifyCheckpoint func(mater.CheckpointExtension) mater.CheckpointDisposition
	VerifyProjection   func(t *testing.T)
	OnTraceExport      func(export TraceExport, oracleDiffMD string)
}

func resolveLifecycleHarness(t *testing.T, h LifecycleHarness) LifecycleHarness {
	t.Helper()
	if !h.Mode.Valid() {
		t.Fatalf("contracttest.Lifecycle: invalid HarnessMode %s (must be ModeReference, ModeConsumer, or ModeShadow)", h.Mode)
	}
	if h.Mode == ModeConsumer {
		var missing []string
		if h.NewHost == nil {
			missing = append(missing, "NewHost")
		}
		if h.ReopenHost == nil {
			missing = append(missing, "ReopenHost")
		}
		if h.ClassifyCheckpoint == nil {
			missing = append(missing, "ClassifyCheckpoint")
		}
		if h.VerifyProjection == nil {
			missing = append(missing, "VerifyProjection")
		}
		if len(missing) > 0 {
			t.Fatalf("contracttest.Lifecycle: ModeConsumer missing required hooks: %s (qualification blocked)", strings.Join(missing, ", "))
		}
		return h
	}
	if h.NewHost == nil {
		h.NewHost = func(t *testing.T, cfg LifecycleConfig) (LifecycleHost, error) {
			t.Helper()
			return NewReferenceLifecycleHost(cfg)
		}
	}
	if h.ReopenHost == nil {
		h.ReopenHost = func(t *testing.T, cfg LifecycleConfig) (LifecycleHost, error) {
			t.Helper()
			return ReopenReferenceLifecycleHost(cfg)
		}
	}
	if h.ClassifyCheckpoint == nil {
		h.ClassifyCheckpoint = mater.ClassifyCheckpointRepair
	}
	if h.VerifyProjection == nil {
		h.VerifyProjection = defaultProjectionRevocationCheck
	}
	return h
}

// ExportLifecycleArtifacts atomically writes trace_t01_t08.json and oracle_diff.md into dir.
func ExportLifecycleArtifacts(dir string, export TraceExport, oracleDiffMD string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(export, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if _, err := durable.ReplaceFile(filepath.Join(dir, "trace_t01_t08.json"), raw, durable.Options{Perm: 0o600}); err != nil {
		return err
	}
	_, err = durable.ReplaceFile(filepath.Join(dir, "oracle_diff.md"), []byte(oracleDiffMD), durable.Options{Perm: 0o600})
	return err
}
