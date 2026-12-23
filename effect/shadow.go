package effect

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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
	return r.Attempts != nil &&
		r.ReceiverChanges != nil &&
		r.OpenReservations != nil &&
		r.Unresolved != nil &&
		r.IdleModelCalls != nil &&
		r.StaleCommits != nil &&
		r.UnauthorizedSends != nil &&
		r.CrossScopeReads != nil &&
		r.Disagreements != nil
}

// HasDisagreements reports whether Disagreements was measured and exceeds zero.
func (r ShadowReport) HasDisagreements() bool {
	return r.Disagreements != nil && *r.Disagreements > 0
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
	report      ShadowReport
	total       int64
	matches     int64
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
	return &ShadowRecorder{
		contract: ShadowContractVersion,
		mode:     m,
		caseName: strings.TrimSpace(caseName),
	}
}

func (r *ShadowRecorder) counterSlotLocked(counter ShadowCounter) (**int64, error) {
	switch counter {
	case CounterAttempts:
		return &r.report.Attempts, nil
	case CounterReceiverChanges:
		return &r.report.ReceiverChanges, nil
	case CounterOpenReservations:
		return &r.report.OpenReservations, nil
	case CounterUnresolved:
		return &r.report.Unresolved, nil
	case CounterIdleModelCalls:
		return &r.report.IdleModelCalls, nil
	case CounterStaleCommits:
		return &r.report.StaleCommits, nil
	case CounterUnauthorizedSends:
		return &r.report.UnauthorizedSends, nil
	case CounterCrossScopeReads:
		return &r.report.CrossScopeReads, nil
	case CounterDisagreements:
		return &r.report.Disagreements, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownCounter, counter)
	}
}

// Set marks counter as measured and assigns it to value (>= 0).
func (r *ShadowRecorder) Set(counter ShadowCounter, value int64) error {
	if value < 0 {
		return fmt.Errorf("%w: %s=%d", ErrNegativeCount, counter, value)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	slot, err := r.counterSlotLocked(counter)
	if err != nil {
		return err
	}
	v := value
	*slot = &v
	return nil
}

// Add marks counter as measured (initializing nil to 0) and adds delta (>= 0).
func (r *ShadowRecorder) Add(counter ShadowCounter, delta int64) error {
	if delta < 0 {
		return fmt.Errorf("%w: %s+=%d", ErrNegativeCount, counter, delta)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	slot, err := r.counterSlotLocked(counter)
	if err != nil {
		return err
	}
	if *slot == nil {
		v := delta
		*slot = &v
		return nil
	}
	**slot += delta
	return nil
}

// Record records a precomputed Comparison, marking Disagreements as measured
// and incrementing it whenever !c.Match.
func (r *ShadowRecorder) Record(c Comparison) Comparison {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.report.Disagreements == nil {
		var zero int64
		r.report.Disagreements = &zero
	}
	r.total++
	if c.Match {
		r.matches++
	} else {
		*r.report.Disagreements++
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
	var dis int64
	measured := r.report.Disagreements != nil
	if measured {
		dis = *r.report.Disagreements
	}
	return ShadowStats{
		Total:                 r.total,
		Matches:               r.matches,
		Disagreements:         dis,
		DisagreementsMeasured: measured,
	}
}

// Comparisons returns a defensive copy of all recorded comparisons.
func (r *ShadowRecorder) Comparisons() []Comparison {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.comparisons)
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Report returns a defensive copy of the redacted aggregate ShadowReport.
func (r *ShadowRecorder) Report() ShadowReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	contract := r.contract
	if contract == "" {
		contract = ShadowContractVersion
	}
	mode := r.mode
	if mode == "" {
		mode = ShadowModeDefault
	}
	return ShadowReport{
		Contract:          contract,
		Mode:              mode,
		Case:              r.caseName,
		Attempts:          cloneInt64Ptr(r.report.Attempts),
		ReceiverChanges:   cloneInt64Ptr(r.report.ReceiverChanges),
		OpenReservations:  cloneInt64Ptr(r.report.OpenReservations),
		Unresolved:        cloneInt64Ptr(r.report.Unresolved),
		IdleModelCalls:    cloneInt64Ptr(r.report.IdleModelCalls),
		StaleCommits:      cloneInt64Ptr(r.report.StaleCommits),
		UnauthorizedSends: cloneInt64Ptr(r.report.UnauthorizedSends),
		CrossScopeReads:   cloneInt64Ptr(r.report.CrossScopeReads),
		Disagreements:     cloneInt64Ptr(r.report.Disagreements),
	}
}

// MarshalJSON encodes the redacted INTEGRATION.md aggregate shadow JSON report.
func (r *ShadowRecorder) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.Report())
}
