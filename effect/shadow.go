package effect

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater/effect/internal/farieffect"
)

const (
	// ShadowContractVersion is the default contract tag emitted by ShadowRecorder.
	ShadowContractVersion = "mater/v0.1"
	// ShadowModeDefault is the default mode emitted by ShadowRecorder.
	ShadowModeDefault = "shadow"
)

var (
	ErrUnknownCounter = errors.New("effect: unknown shadow counter")
	ErrNegativeCount  = errors.New("effect: negative shadow counter value")
)

// ShadowCounter identifies one aggregate metric in the INTEGRATION.md shadow
// report. Unmeasured counters serialize as JSON null, distinct from 0.
type ShadowCounter string

const (
	CounterAttempts          ShadowCounter = "attempts"
	CounterReceiverChanges   ShadowCounter = "receiverChanges"
	CounterOpenReservations  ShadowCounter = "openReservations"
	CounterUnresolved        ShadowCounter = "unresolved"
	CounterIdleModelCalls    ShadowCounter = "idleModelCalls"
	CounterStaleCommits      ShadowCounter = "staleCommits"
	CounterUnauthorizedSends ShadowCounter = "unauthorizedSends"
	CounterCrossScopeReads   ShadowCounter = "crossScopeReads"
	CounterDisagreements     ShadowCounter = "disagreements"
)

// ShadowReport is the redacted aggregate-count JSON report defined in
// INTEGRATION.md. Pointer fields emit JSON null when not measured (never
// conflating unmeasured with 0), and no source records, identifiers, bodies,
// or receipts are attached.
type ShadowReport struct {
	Contract          string `json:"contract"`
	Mode              string `json:"mode"`
	Case              string `json:"case"`
	Attempts          *int64 `json:"attempts"`
	ReceiverChanges   *int64 `json:"receiverChanges"`
	OpenReservations  *int64 `json:"openReservations"`
	Unresolved        *int64 `json:"unresolved"`
	IdleModelCalls    *int64 `json:"idleModelCalls"`
	StaleCommits      *int64 `json:"staleCommits"`
	UnauthorizedSends *int64 `json:"unauthorizedSends"`
	CrossScopeReads   *int64 `json:"crossScopeReads"`
	Disagreements     *int64 `json:"disagreements"`
}

// AllMeasured reports whether every aggregate counter in r has been measured
// (non-nil). Per INTEGRATION.md, an unavailable counter cannot pass a gate.
func (r ShadowReport) AllMeasured() bool {
	ok, err := farieffect.TryShadowAllMeasured(
		r.Attempts != nil, r.ReceiverChanges != nil, r.OpenReservations != nil,
		r.Unresolved != nil, r.IdleModelCalls != nil, r.StaleCommits != nil,
		r.UnauthorizedSends != nil, r.CrossScopeReads != nil, r.Disagreements != nil,
	)
	return err == nil && ok
}

// HasDisagreements reports whether Disagreements was measured and exceeds zero.
func (r ShadowReport) HasDisagreements() bool {
	var val int64
	if r.Disagreements != nil {
		val = *r.Disagreements
	}
	ok, err := farieffect.TryShadowHasDisagreements(r.Disagreements != nil, val)
	return err == nil && ok
}

// ShadowStats summarizes in-memory Compare / CompareRecovery observations
// recorded by a ShadowRecorder.
type ShadowStats struct {
	Total                 int64
	Matches               int64
	Disagreements         int64
	DisagreementsMeasured bool
}

// ShadowRecorder is a concurrency-safe recorder for shadow-mode recovery
// comparisons and aggregate counters emitting the INTEGRATION.md JSON schema.
// A zero-value ShadowRecorder is ready for use with default contract and mode.
type ShadowRecorder struct {
	mu          sync.Mutex
	contract    string
	mode        string
	caseName    string
	state       farieffect.ShadowCounterState
	comparisons []Comparison
}

// NewShadowRecorder constructs a thread-safe ShadowRecorder for caseName using
// ShadowContractVersion ("mater/v0.1") and ShadowModeDefault ("shadow").
func NewShadowRecorder(caseName string) *ShadowRecorder {
	return NewShadowRecorderWithMode(ShadowModeDefault, caseName)
}

// NewShadowRecorderWithMode constructs a thread-safe ShadowRecorder with an
// explicit mode (defaulting to ShadowModeDefault if blank) and caseName.
func NewShadowRecorderWithMode(mode, caseName string) *ShadowRecorder {
	m := strings.TrimSpace(mode)
	if m == "" {
		m = ShadowModeDefault
	}
	st, _ := farieffect.TryShadowInit()
	return &ShadowRecorder{
		contract: ShadowContractVersion,
		mode:     m,
		caseName: strings.TrimSpace(caseName),
		state:    st,
	}
}

func mapShadowOutcomeErr(counter ShadowCounter, op string, val int64, out farieffect.ShadowCounterOutcome, err error) error {
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnknownCounter, err)
	}
	if out.Ok {
		return nil
	}
	if out.Code == "negative_count" {
		return fmt.Errorf("%w: %s%s%d", ErrNegativeCount, counter, op, val)
	}
	return fmt.Errorf("%w: %q", ErrUnknownCounter, counter)
}

// Set marks counter as measured and assigns it to value (>= 0).
func (r *ShadowRecorder) Set(counter ShadowCounter, value int64) error {
	return r.mutateCounter(counter, "=", value, func() (farieffect.ShadowCounterOutcome, error) {
		return farieffect.TryShadowSet(r.state, string(counter), value)
	})
}

// Add marks counter as measured (initializing nil to 0) and adds delta (>= 0).
func (r *ShadowRecorder) Add(counter ShadowCounter, delta int64) error {
	return r.mutateCounter(counter, "+=", delta, func() (farieffect.ShadowCounterOutcome, error) {
		return farieffect.TryShadowAdd(r.state, string(counter), delta)
	})
}

func (r *ShadowRecorder) mutateCounter(counter ShadowCounter, op string, val int64, fn func() (farieffect.ShadowCounterOutcome, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	out, err := fn()
	if merr := mapShadowOutcomeErr(counter, op, val, out, err); merr != nil {
		return merr
	}
	r.state = out.State
	return nil
}

// Record records a precomputed Comparison, marking Disagreements as measured
// and incrementing it whenever !c.Match.
func (r *ShadowRecorder) Record(c Comparison) Comparison {
	r.mu.Lock()
	defer r.mu.Unlock()
	if next, err := farieffect.TryShadowRecord(r.state, c.Match); err == nil {
		r.state = next
	}
	r.comparisons = append(r.comparisons, c)
	return c
}

// Compare runs Compare(host, mater, reason) and records the result.
func (r *ShadowRecorder) Compare(host, mater Disposition, reason string) Comparison {
	return r.Record(Compare(host, mater, reason))
}

// CompareRecovery runs CompareRecovery(host, lookup, replay, reason) and
// records the result.
func (r *ShadowRecorder) CompareRecovery(host Disposition, lookup Lookup, replay Replay, reason string) Comparison {
	return r.Record(CompareRecovery(host, lookup, replay, reason))
}

// Stats returns a point-in-time summary of recorded comparisons.
func (r *ShadowRecorder) Stats() ShadowStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	st, err := farieffect.TryShadowStats(r.state)
	if err != nil {
		return ShadowStats{}
	}
	return ShadowStats{Total: st.Total, Matches: st.Matches, Disagreements: st.Disagreements, DisagreementsMeasured: st.DisagreementsMeasured}
}

// Comparisons returns a defensive copy of all recorded comparisons.
func (r *ShadowRecorder) Comparisons() []Comparison {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.comparisons)
}

func slotPtr(s farieffect.CounterSlot) *int64 {
	if !s.Present {
		return nil
	}
	v := s.Val
	return &v
}

// Report returns a defensive copy of the redacted aggregate ShadowReport.
func (r *ShadowRecorder) Report() ShadowReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	snap, err := farieffect.TryBuildShadowReportSnapshot(r.state)
	if err != nil {
		return ShadowReport{Contract: ShadowContractVersion, Mode: ShadowModeDefault, Case: r.caseName}
	}
	contract, mode := r.contract, r.mode
	if contract == "" {
		contract = snap.DefaultContract
	}
	if mode == "" {
		mode = snap.DefaultMode
	}
	return ShadowReport{
		Contract: contract, Mode: mode, Case: r.caseName,
		Attempts: slotPtr(snap.Attempts), ReceiverChanges: slotPtr(snap.ReceiverChanges), OpenReservations: slotPtr(snap.OpenReservations),
		Unresolved: slotPtr(snap.Unresolved), IdleModelCalls: slotPtr(snap.IdleModelCalls), StaleCommits: slotPtr(snap.StaleCommits),
		UnauthorizedSends: slotPtr(snap.UnauthorizedSends), CrossScopeReads: slotPtr(snap.CrossScopeReads), Disagreements: slotPtr(snap.Disagreements),
	}
}

// MarshalJSON encodes the redacted INTEGRATION.md aggregate shadow JSON report.
func (r *ShadowRecorder) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.Report())
}
