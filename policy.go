package mater

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/WillBeebe/mater/effect/faripolicy"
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

// CheckWitnessSeparation enforces cross-family independence between canonical
// worker and witness family names (trimmed, case-insensitive). Empty families
// fail closed. Callers passing raw model or provider identifiers should map
// them to canonical families via CheckWitnessSeparationWithNormalizer.
func CheckWitnessSeparation(workerFamily, witnessFamily string) error {
	res, err := faripolicy.TryCheckWitnessSeparation(workerFamily, witnessFamily)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrWitnessSeparation, err)
	}
	switch res.Code {
	case "empty_family":
		return fmt.Errorf("%w: empty family name", ErrWitnessSeparation)
	case "same_family":
		return fmt.Errorf("%w: %q == %q", ErrWitnessSeparation, res.DetailA, res.DetailB)
	case "check_unicode":
		if strings.EqualFold(res.DetailA, res.DetailB) {
			return fmt.Errorf("%w: %q == %q", ErrWitnessSeparation, res.DetailA, res.DetailB)
		}
	}
	return nil
}

// CheckWitnessSeparationWithNormalizer canonicalizes workerFamily and
// witnessFamily using normalize (when non-nil) before enforcing cross-family
// separation via CheckWitnessSeparation. Blank raw or normalized values fail
// closed with ErrWitnessSeparation.
func CheckWitnessSeparationWithNormalizer(workerFamily, witnessFamily string, normalize func(string) string) error {
	rawWorker := strings.TrimSpace(workerFamily)
	rawWitness := strings.TrimSpace(witnessFamily)
	if rawWorker == "" || rawWitness == "" {
		return fmt.Errorf("%w: empty family name", ErrWitnessSeparation)
	}
	if normalize != nil {
		workerFamily = normalize(rawWorker)
		witnessFamily = normalize(rawWitness)
	}
	return CheckWitnessSeparation(workerFamily, witnessFamily)
}

// WindowGate enforces finality and raw-track retention across mandatory tracks
// before permitting a downstream slot to apply. Previews never satisfy finality.
type WindowGate struct {
	mu    sync.Mutex
	state faripolicy.WindowGateState
}

// NewWindowGate constructs a WindowGate requiring at least one mandatory track.
func NewWindowGate(requiredTracks ...string) (*WindowGate, error) {
	out, err := faripolicy.TryWindowGateInit(requiredTracks)
	if err != nil || !out.Ok {
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrWindowIncomplete, err)
		}
		return nil, fmt.Errorf("%w: %s", ErrWindowIncomplete, out.Code)
	}
	return &WindowGate{state: out.State}, nil
}

// RecordPreview records a non-final preview observation for track. Previews do
// not clear existing final observations, and cannot by themselves authorize TryApply.
func (g *WindowGate) RecordPreview(track string) error {
	if g == nil {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out, err := faripolicy.TryWindowGateRecordPreview(g.state, track)
	if err != nil || !out.Ok {
		if err != nil {
			return fmt.Errorf("%w: %v", ErrWindowIncomplete, err)
		}
		return fmt.Errorf("%w: %s", ErrWindowIncomplete, out.Code)
	}
	g.state = out.State
	return nil
}

// RecordFinal records a final observation for track and retains its raw track.
func (g *WindowGate) RecordFinal(track string) error {
	if g == nil {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out, err := faripolicy.TryWindowGateRecordFinal(g.state, track)
	if err != nil || !out.Ok {
		if err != nil {
			return fmt.Errorf("%w: %v", ErrWindowIncomplete, err)
		}
		return fmt.Errorf("%w: %s", ErrWindowIncomplete, out.Code)
	}
	g.state = out.State
	return nil
}

// TryApply checks that every required track has a final observation and raw
// track retention; previews or missing tracks fail closed.
func (g *WindowGate) TryApply() error {
	if g == nil {
		return fmt.Errorf("%w: uninitialized window gate", ErrWindowIncomplete)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out, err := faripolicy.TryWindowGateTryApply(g.state)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrWindowIncomplete, err)
	}
	if !out.Ok {
		return fmt.Errorf("%w: preview_only=%v missing=%v", ErrWindowIncomplete, out.PreviewOnly, out.Missing)
	}
	return nil
}

// RawTracksRetained reports whether all required tracks retain final raw tracks.
func (g *WindowGate) RawTracksRetained() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	ok, err := faripolicy.TryWindowGateRawRetained(g.state)
	return err == nil && ok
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
	if expected.Scope != (Scope{}) {
		if err := expected.Scope.Validate(); err != nil {
			return fmt.Errorf("%w: %v", ErrPurposeMismatch, err)
		}
	}
	toInput := func(p PurposeProof) faripolicy.PurposeInput {
		return faripolicy.PurposeInput{
			Scope: faripolicy.ScopeInput{
				Tenant:      p.Scope.Tenant,
				Application: p.Scope.Application,
				Subject:     p.Scope.Subject,
				Kind:        uint8(p.Scope.Kind),
			},
			Purpose:     p.Purpose,
			InputDigest: p.InputDigest,
			ProofDigest: p.ProofDigest,
		}
	}
	res, err := faripolicy.TryVerifyPurpose(toInput(expected), toInput(actual))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPurposeMismatch, err)
	}
	if !res.Ok {
		return fmt.Errorf("%w: %s", ErrPurposeMismatch, res.Message)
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

// CheckpointDisposition is the typed 4-way recovery classification for an
// interrupted cross-store bridge extension.
type CheckpointDisposition string

const (
	// RepairCheckpoint confirms ActualHead == NextHead != ExpectedHead with
	// matching (or absent) ObservedIntentID; repair the missing local
	// checkpoint without re-issuing the extension.
	RepairCheckpoint CheckpointDisposition = "repair_checkpoint"
	// RetryExtension confirms ActualHead == ExpectedHead with matching (or
	// absent) ObservedIntentID; the extension never applied and may be
	// conditionally retried when live gates still hold.
	RetryExtension CheckpointDisposition = "retry_extension"
	// HoldDiverged indicates the destination head or observed intent diverged
	// from the expected transition; hold without overwriting or blindly retrying.
	HoldDiverged CheckpointDisposition = "hold_diverged"
	// QuarantineInvalid indicates a structurally invalid checkpoint extension
	// (missing required fields, ExpectedHead == NextHead, or bound violation).
	QuarantineInvalid CheckpointDisposition = "quarantine_invalid"
)

// IsValidCheckpointDisposition reports whether d is a defined
// CheckpointDisposition constant.
func IsValidCheckpointDisposition(d CheckpointDisposition) bool {
	switch d {
	case RepairCheckpoint, RetryExtension, HoldDiverged, QuarantineInvalid:
		return true
	default:
		return false
	}
}

func evalCheckpointRepair(ext CheckpointExtension) (CheckpointDisposition, error) {
	res, err := faripolicy.TryVerifyCheckpointRepair(faripolicy.CheckpointExtensionInput{
		IntentId:         ext.IntentID,
		ObservedIntentId: ext.ObservedIntentID,
		ExpectedHead:     ext.ExpectedHead,
		NextHead:         ext.NextHead,
		ActualHead:       ext.ActualHead,
	})
	if err != nil {
		return QuarantineInvalid, fmt.Errorf("%w: %v", ErrCheckpointInvalid, err)
	}
	switch res.Code {
	case "ok":
		return RepairCheckpoint, nil
	case "invalid":
		return QuarantineInvalid, ErrCheckpointInvalid
	case "intent_mismatch":
		return HoldDiverged, fmt.Errorf("%w: expected %q, observed %q", ErrCheckpointIntentMatch, res.DetailA, res.DetailB)
	case "not_applied":
		return RetryExtension, fmt.Errorf("%w: head remains at %q", ErrExtensionNotApplied, res.DetailA)
	default:
		return HoldDiverged, fmt.Errorf("%w: expected %q, actual %q", ErrCheckpointMismatch, res.DetailA, res.DetailB)
	}
}

// ClassifyCheckpointRepair classifies an interrupted cross-store bridge
// extension into RepairCheckpoint, RetryExtension, HoldDiverged, or
// QuarantineInvalid using the same Fari policy as VerifyCheckpointRepair.
func ClassifyCheckpointRepair(ext CheckpointExtension) CheckpointDisposition {
	disp, _ := evalCheckpointRepair(ext)
	return disp
}

// VerifyCheckpointRepair confirms that an interrupted cross-store bridge
// completed the exact intended extension (ActualHead == NextHead != ExpectedHead)
// so the caller should repair the missing checkpoint instead of re-issuing.
func VerifyCheckpointRepair(ext CheckpointExtension) error {
	_, err := evalCheckpointRepair(ext)
	return err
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
	if err := m.Limits.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfileManifest, err)
	}
	specs := make([]faripolicy.SpecialistInput, len(m.Specialists))
	for i, sp := range m.Specialists {
		specs[i] = faripolicy.SpecialistInput{
			Name:         sp.Name,
			Version:      sp.Version,
			Purpose:      sp.Purpose,
			OutputSchema: sp.OutputSchema,
			MaxCost:      sp.MaxCost,
		}
	}
	res, err := faripolicy.TryValidateManifest(faripolicy.ManifestInput{
		ScopeOk:           true,
		LimitsOk:          true,
		ProfileVersion:    m.ProfileVersion,
		InputSchema:       m.InputSchema,
		OutputSchema:      m.OutputSchema,
		PermittedEvidence: m.PermittedEvidence,
		PermittedOutputs:  m.PermittedOutputs,
		AllowedRights:     m.AllowedRights,
		Specialists:       specs,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfileManifest, err)
	}
	if !res.Ok {
		return fmt.Errorf("%w: %s", ErrInvalidProfileManifest, res.Message)
	}
	return nil
}

// NarrowGrant enforces monotone rights narrowing when a profile updates:
// changing the profile can revoke rights but never widen the rights of an
// already-admitted operation.
func NarrowGrant(admitted, current []string) []string {
	out, err := faripolicy.TryNarrowGrant(admitted, current)
	if err != nil || len(out) == 0 {
		return nil
	}
	return out
}
