package mater

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

var (
	ErrWitnessSeparation      = errors.New("mater: witness family must be distinct from worker family")
	ErrWindowIncomplete       = errors.New("mater: window gate incomplete or preview-only")
	ErrPurposeMismatch        = errors.New("mater: purpose proof mismatch")
	ErrCheckpointInvalid      = errors.New("mater: invalid checkpoint extension")
	ErrExtensionNotApplied    = errors.New("mater: checkpoint extension not applied")
	ErrCheckpointMismatch     = errors.New("mater: checkpoint head diverged")
	ErrCheckpointIntentMatch  = errors.New("mater: checkpoint intent mismatch")
	ErrInvalidProfileManifest = errors.New("mater: invalid profile manifest")
)

// CheckWitnessSeparation enforces cross-family independence between worker and
// witness families. Empty families fail closed.
func CheckWitnessSeparation(workerFamily, witnessFamily string) error {
	w := strings.TrimSpace(workerFamily)
	v := strings.TrimSpace(witnessFamily)
	if w == "" || v == "" {
		return fmt.Errorf("%w: empty family name", ErrWitnessSeparation)
	}
	if strings.EqualFold(w, v) {
		return fmt.Errorf("%w: %q == %q", ErrWitnessSeparation, w, v)
	}
	return nil
}

// WindowGate enforces finality and raw-track retention across mandatory tracks
// before permitting a downstream slot to apply. Previews never satisfy finality.
type WindowGate struct {
	mu       sync.Mutex
	required []string
	previews map[string]int
	finals   map[string]bool
	rawKept  map[string]bool
}

// NewWindowGate constructs a WindowGate requiring at least one mandatory track.
func NewWindowGate(requiredTracks ...string) (*WindowGate, error) {
	if len(requiredTracks) == 0 {
		return nil, fmt.Errorf("%w: at least one required track must be specified", ErrWindowIncomplete)
	}
	seen := make(map[string]struct{}, len(requiredTracks))
	req := make([]string, 0, len(requiredTracks))
	for _, t := range requiredTracks {
		trimmed := strings.TrimSpace(t)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: empty track name", ErrWindowIncomplete)
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		req = append(req, trimmed)
	}
	return &WindowGate{
		required: req,
		previews: make(map[string]int),
		finals:   make(map[string]bool),
		rawKept:  make(map[string]bool),
	}, nil
}

// RecordPreview records a non-final preview observation for track. Previews do
// not clear existing final observations, and cannot by themselves authorize TryApply.
func (g *WindowGate) RecordPreview(track string) error {
	if g == nil || len(g.required) == 0 {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	trimmed := strings.TrimSpace(track)
	if trimmed == "" {
		return fmt.Errorf("%w: empty track name", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.previews == nil {
		g.previews = make(map[string]int)
	}
	g.previews[trimmed]++
	return nil
}

// RecordFinal records a final observation for track and retains its raw track.
func (g *WindowGate) RecordFinal(track string) error {
	if g == nil || len(g.required) == 0 {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	trimmed := strings.TrimSpace(track)
	if trimmed == "" {
		return fmt.Errorf("%w: empty track name", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.finals == nil {
		g.finals = make(map[string]bool)
	}
	if g.rawKept == nil {
		g.rawKept = make(map[string]bool)
	}
	g.finals[trimmed] = true
	g.rawKept[trimmed] = true
	return nil
}

// TryApply checks that every required track has a final observation and raw
// track retention; previews or missing tracks fail closed.
func (g *WindowGate) TryApply() error {
	if g == nil || len(g.required) == 0 {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	var missing []string
	var previewOnly []string
	for _, req := range g.required {
		if !g.finals[req] || !g.rawKept[req] {
			if g.previews[req] > 0 && !g.finals[req] {
				previewOnly = append(previewOnly, req)
			} else {
				missing = append(missing, req)
			}
		}
	}
	if len(previewOnly) > 0 || len(missing) > 0 {
		return fmt.Errorf("%w: preview_only=%v missing=%v", ErrWindowIncomplete, previewOnly, missing)
	}
	return nil
}

// RawTracksRetained reports whether all required tracks retain final raw tracks.
func (g *WindowGate) RawTracksRetained() bool {
	if g == nil || len(g.required) == 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, req := range g.required {
		if !g.finals[req] || !g.rawKept[req] {
			return false
		}
	}
	return true
}

// PurposeProof binds an observation or artifact digest to a Scope, Purpose, and InputDigest.
type PurposeProof struct {
	Scope       Scope
	Purpose     string
	InputDigest string
	ProofDigest string
}

// NewPurposeProof constructs a PurposeProof with a canonical ProofDigest.
func NewPurposeProof(scope Scope, purpose, inputDigest string) PurposeProof {
	return PurposeProof{
		Scope:       scope,
		Purpose:     purpose,
		InputDigest: inputDigest,
		ProofDigest: TupleDigest(
			"mater.purpose/v1",
			scope.Tenant,
			scope.Application,
			scope.Subject,
			scope.Kind.String(),
			purpose,
			inputDigest,
		),
	}
}

// VerifyPurpose verifies that actual matches expected across purpose, scope,
// input digest, and proof digest. Empty purposes fail closed.
func VerifyPurpose(expected, actual PurposeProof) error {
	if strings.TrimSpace(expected.Purpose) == "" || strings.TrimSpace(actual.Purpose) == "" {
		return fmt.Errorf("%w: purpose must be non-empty", ErrPurposeMismatch)
	}
	if actual.Purpose != expected.Purpose {
		return fmt.Errorf("%w: expected %q, got %q", ErrPurposeMismatch, expected.Purpose, actual.Purpose)
	}
	if expected.Scope != (Scope{}) {
		if err := expected.Scope.Validate(); err != nil {
			return fmt.Errorf("%w: %v", ErrPurposeMismatch, err)
		}
		if actual.Scope != expected.Scope {
			return fmt.Errorf("%w: scope mismatch", ErrPurposeMismatch)
		}
	}
	if expected.InputDigest != "" && actual.InputDigest != expected.InputDigest {
		return fmt.Errorf("%w: input digest mismatch", ErrPurposeMismatch)
	}
	if expected.ProofDigest != "" && actual.ProofDigest != expected.ProofDigest {
		return fmt.Errorf("%w: proof digest mismatch", ErrPurposeMismatch)
	}
	return nil
}

// CheckpointExtension captures an interrupted cross-store bridge transition
// between ExpectedHead and NextHead, alongside the observed ActualHead.
type CheckpointExtension struct {
	IntentID         string
	ObservedIntentID string
	ExpectedHead     string
	NextHead         string
	ActualHead       string
}

// VerifyCheckpointRepair confirms that an interrupted cross-store bridge
// completed the exact intended extension (ActualHead == NextHead != ExpectedHead)
// so the caller should repair the missing checkpoint instead of re-issuing.
func VerifyCheckpointRepair(ext CheckpointExtension) error {
	if strings.TrimSpace(ext.IntentID) == "" ||
		strings.TrimSpace(ext.ExpectedHead) == "" ||
		strings.TrimSpace(ext.NextHead) == "" ||
		strings.TrimSpace(ext.ActualHead) == "" ||
		ext.ExpectedHead == ext.NextHead {
		return ErrCheckpointInvalid
	}
	if ext.ObservedIntentID != "" && ext.ObservedIntentID != ext.IntentID {
		return fmt.Errorf("%w: expected %q, observed %q", ErrCheckpointIntentMatch, ext.IntentID, ext.ObservedIntentID)
	}
	if ext.ActualHead == ext.ExpectedHead {
		return fmt.Errorf("%w: head remains at %q", ErrExtensionNotApplied, ext.ExpectedHead)
	}
	if ext.ActualHead != ext.NextHead {
		return fmt.Errorf("%w: expected %q, actual %q", ErrCheckpointMismatch, ext.NextHead, ext.ActualHead)
	}
	return nil
}

// SpecialistSpec pins one external specialist's version, purpose, output schema,
// and maximum cost ceiling.
type SpecialistSpec struct {
	Name         string
	Version      string
	Purpose      string
	OutputSchema string
	MaxCost      int64
}

// ProfileManifest pins the complete runtime profile for one stable Scope.
type ProfileManifest struct {
	Scope             Scope
	ProfileVersion    string
	InputSchema       string
	OutputSchema      string
	Limits            Limits
	PermittedEvidence []string
	PermittedOutputs  []string
	AllowedRights     []string
	Specialists       []SpecialistSpec
}

// ValidateManifest checks that m pins a valid Scope, profile version, schemas,
// limits, permitted evidence, output contract, and any declared specialists.
func ValidateManifest(m ProfileManifest) error {
	if err := m.Scope.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfileManifest, err)
	}
	if strings.TrimSpace(m.ProfileVersion) == "" || strings.TrimSpace(m.InputSchema) == "" {
		return fmt.Errorf("%w: profile version and input schema are required", ErrInvalidProfileManifest)
	}
	if err := m.Limits.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfileManifest, err)
	}
	if strings.TrimSpace(m.OutputSchema) == "" && len(m.PermittedOutputs) == 0 {
		return fmt.Errorf("%w: output schema or permitted outputs required", ErrInvalidProfileManifest)
	}
	if len(m.PermittedEvidence) == 0 {
		return fmt.Errorf("%w: at least one permitted evidence pin is required", ErrInvalidProfileManifest)
	}
	for _, ev := range m.PermittedEvidence {
		if strings.TrimSpace(ev) == "" {
			return fmt.Errorf("%w: empty permitted evidence entry", ErrInvalidProfileManifest)
		}
	}
	for _, out := range m.PermittedOutputs {
		if strings.TrimSpace(out) == "" {
			return fmt.Errorf("%w: empty permitted output entry", ErrInvalidProfileManifest)
		}
	}
	for _, r := range m.AllowedRights {
		if strings.TrimSpace(r) == "" {
			return fmt.Errorf("%w: empty allowed right", ErrInvalidProfileManifest)
		}
	}
	seenSpec := make(map[string]struct{}, len(m.Specialists))
	for _, sp := range m.Specialists {
		name := strings.TrimSpace(sp.Name)
		if name == "" || strings.TrimSpace(sp.Version) == "" || strings.TrimSpace(sp.Purpose) == "" {
			return fmt.Errorf("%w: specialist name, version, and purpose are required", ErrInvalidProfileManifest)
		}
		if sp.MaxCost < 0 {
			return fmt.Errorf("%w: specialist %q has negative max cost", ErrInvalidProfileManifest, name)
		}
		if _, dup := seenSpec[name]; dup {
			return fmt.Errorf("%w: duplicate specialist %q", ErrInvalidProfileManifest, name)
		}
		seenSpec[name] = struct{}{}
	}
	return nil
}

// NarrowGrant enforces monotone rights narrowing when a profile updates:
// changing the profile can revoke rights but never widen the rights of an
// already-admitted operation.
func NarrowGrant(admitted, current []string) []string {
	if len(admitted) == 0 || len(current) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(current))
	for _, r := range current {
		trimmed := strings.TrimSpace(r)
		if trimmed != "" {
			allowed[trimmed] = struct{}{}
		}
	}
	seen := make(map[string]struct{}, len(admitted))
	var out []string
	for _, r := range admitted {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			continue
		}
		if _, ok := allowed[trimmed]; !ok {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	slices.Sort(out)
	return out
}
