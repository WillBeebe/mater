// Package memory implements Mater's pure stdlib, identity-bound, rebuildable
// local memory engine. It separates historical attribution from live ledger
// duties and advisory forecasts, and stages generation switches atomically.
package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/mater/memory/internal/farimemory"
)

// Sentinel errors returned when memory boundaries, provenance, or invariants fail closed.
var (
	ErrInvalidManifest       = errors.New("memory: invalid source manifest")
	ErrIdentityMismatch      = errors.New("memory: tenant or subject mismatch")
	ErrMissingRequiredSource = errors.New("memory: missing required source")
	ErrSourceInaccessible    = errors.New("memory: source inaccessible or read failed")
	ErrGenerationConflict    = errors.New("memory: conflicting placements or records block activation")
	ErrNoActiveGeneration    = errors.New("memory: no active generation")
	ErrAudienceMismatch      = errors.New("memory: audience or pin mismatch")
	ErrRevoked               = errors.New("memory: access or source revoked")
	ErrBudgetExceeded        = errors.New("memory: mandatory wake payload exceeds context budget")
	ErrIncompleteHistory     = errors.New("memory: incomplete, forked, or cyclic correction chain")
	ErrPathViolation         = errors.New("memory: unsafe path or symlink rejected")
	ErrInvalidReceipt        = errors.New("memory: invalid or mismatched receipt")
	ErrGenerationNotReady    = errors.New("memory: generation is not validated for activation")
	ErrInvalidForecast       = errors.New("memory: invalid advisory forecast")
	ErrInvalidLedger         = errors.New("memory: invalid live ledger")
)

// SourceRole classifies source authoritativeness for deterministic precedence.
type SourceRole string

const (
	RolePrimary    SourceRole = "primary"
	RoleSegment    SourceRole = "segment"
	RoleReplica    SourceRole = "replica"
	RoleExport     SourceRole = "export"
	RoleUnresolved SourceRole = "unresolved"
)

// Valid reports whether r is a recognized source role.
func (r SourceRole) Valid() bool {
	ok, err := farimemory.TrySourceRoleValid(clampEnum(string(r)))
	return err == nil && ok
}

// Precedence returns the deterministic authority rank of r.
// Local authoritative roles strictly outrank lossy exports and unresolved copies.
func (r SourceRole) Precedence() int {
	p, err := farimemory.TrySourceRolePrecedence(clampEnum(string(r)))
	if err != nil {
		return 0
	}
	return int(p)
}

// AttributionKind identifies the speaker or document origin of a record.
type AttributionKind string

const (
	AttributionSelf      AttributionKind = "self"
	AttributionPeer      AttributionKind = "peer"
	AttributionSharedDoc AttributionKind = "shared_doc"
	AttributionSystem    AttributionKind = "system"
)

// Valid reports whether k is a recognized attribution kind.
func (k AttributionKind) Valid() bool {
	ok, err := farimemory.TryAttributionValid(clampEnum(string(k)))
	return err == nil && ok
}

// RecordStatus captures mutability so late closures below the cursor are revisited.
type RecordStatus string

const (
	RecordOpen    RecordStatus = "open"
	RecordClosed  RecordStatus = "closed"
	RecordDeleted RecordStatus = "deleted"
)

// GenerationStatus tracks staged build validation and activation state.
type GenerationStatus string

const (
	GenerationStaging    GenerationStatus = "staging"
	GenerationValidated  GenerationStatus = "validated"
	GenerationActive     GenerationStatus = "active"
	GenerationBlocked    GenerationStatus = "blocked"
	GenerationFailed     GenerationStatus = "failed"
	GenerationSuperseded GenerationStatus = "superseded"
	GenerationRevoked    GenerationStatus = "revoked"
)

// Audience binds one caller's query/wake scope at construction time.
type Audience struct {
	Tenant       string `json:"tenant"`
	Subject      string `json:"subject"`
	Principal    string `json:"principal"`
	Conversation string `json:"conversation"`
	Purpose      string `json:"purpose"`
	Task         string `json:"task,omitempty"`
}

// Validate ensures all mandatory audience isolation fields are populated.
func (a Audience) Validate() error {
	ok, err := farimemory.TryValidateAudience(toFariAudience(a))
	if err != nil || !ok {
		return fmt.Errorf("%w: empty audience field", ErrAudienceMismatch)
	}
	return nil
}

// Key returns an immutable digest identifying this audience tuple.
func (a Audience) Key() string {
	return tupleDigest("audience/v1", a.Tenant, a.Subject, a.Principal, a.Conversation, a.Purpose, a.Task)
}

// SourceKey returns the canonical manifest map key for (sourceID, placement).
func SourceKey(sourceID, placement string) string {
	return sourceID + "@" + placement
}

// SourceEntry declares one source placement in a SourceManifest.
type SourceEntry struct {
	SourceID          string     `json:"sourceId"`
	Placement         string     `json:"placement"`
	Lineage           string     `json:"lineage"`
	Role              SourceRole `json:"role"`
	Writer            string     `json:"writer"`
	SchemaFingerprint string     `json:"schemaFingerprint,omitempty"`
	Required          bool       `json:"required"`
	MaxPageSize       int        `json:"maxPageSize,omitempty"`
}

// SourceManifest binds a tenant and subject to an approved set of sources.
type SourceManifest struct {
	ManifestID     string        `json:"manifestId"`
	Tenant         string        `json:"tenant"`
	Subject        string        `json:"subject"`
	PolicyRevision string        `json:"policyRevision"`
	CreatedAt      time.Time     `json:"createdAt,omitempty"`
	Sources        []SourceEntry `json:"sources"`
}

// Validate verifies structural validity of the manifest without activating it.
func (m SourceManifest) Validate() error {
	hv, err := farimemory.TryValidateManifestHeader(fariKey(m.ManifestID), fariKey(m.Tenant), fariKey(m.Subject), fariKey(m.PolicyRevision), int64(len(m.Sources)))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}
	if !hv.Ok {
		return fmt.Errorf("%w: %s", ErrInvalidManifest, hv.Message)
	}
	seen := make(map[string]struct{}, len(m.Sources))
	for start := 0; start < len(m.Sources); start += 256 {
		end := min(start+256, len(m.Sources))
		chunk := make([]farimemory.SourceEntryInput, end-start)
		for i, s := range m.Sources[start:end] {
			sk := SourceKey(s.SourceID, s.Placement)
			_, dupPrior := seen[sk]
			chunk[i] = farimemory.SourceEntryInput{
				OrigIdx: int64(start + i), SourceId: fariKey(s.SourceID), Placement: fariKey(s.Placement),
				SourceKey: fariKey(sk), Lineage: fariKey(s.Lineage), Role: clampEnum(string(s.Role)),
				Writer: fariKey(s.Writer), DupInPrior: dupPrior,
			}
		}
		res, verr := farimemory.TryValidateManifestEntriesChunk(chunk)
		if verr != nil {
			return fmt.Errorf("%w: %v", ErrInvalidManifest, verr)
		}
		if !res.Ok {
			if res.BadIdx >= 0 && int(res.BadIdx) < len(m.Sources) {
				bad := m.Sources[res.BadIdx]
				detail := bad.SourceID
				if res.Code == "duplicate_source" {
					detail = SourceKey(bad.SourceID, bad.Placement)
				}
				return fmt.Errorf("%w: %s %q", ErrInvalidManifest, res.Message, detail)
			}
			return fmt.Errorf("%w: %s", ErrInvalidManifest, res.Message)
		}
		for _, s := range m.Sources[start:end] {
			seen[SourceKey(s.SourceID, s.Placement)] = struct{}{}
		}
	}
	return nil
}

// SourceRecord represents one candidate row returned by a PagedSource page.
type SourceRecord struct {
	SourceID         string            `json:"sourceId"`
	Placement        string            `json:"placement"`
	Lineage          string            `json:"lineage"`
	Role             SourceRole        `json:"role"`
	RecordKey        string            `json:"recordKey"`
	LogicalID        string            `json:"logicalId,omitempty"`
	Version          uint64            `json:"version"`
	Seq              uint64            `json:"seq"`
	Status           RecordStatus      `json:"status"`
	UpdatedAt        time.Time         `json:"updatedAt,omitempty"`
	EventTime        time.Time         `json:"eventTime,omitempty"`
	RecordedTime     time.Time         `json:"recordedTime,omitempty"`
	Tenant           string            `json:"tenant"`
	Subject          string            `json:"subject"`
	Principal        string            `json:"principal"`
	Conversation     string            `json:"conversation"`
	Purpose          string            `json:"purpose,omitempty"`
	Task             string            `json:"task,omitempty"`
	Author           string            `json:"author"`
	Attribution      AttributionKind   `json:"attribution"`
	HistoricalRole   string            `json:"historicalRole,omitempty"`
	Locator          string            `json:"locator,omitempty"`
	AccessLabels     []string          `json:"accessLabels,omitempty"`
	Title            string            `json:"title,omitempty"`
	Body             string            `json:"body"`
	ContentDigest    string            `json:"contentDigest,omitempty"`
	ClaimRef         string            `json:"claimRef,omitempty"`
	Supersedes       string            `json:"supersedes,omitempty"`
	CorrectionGround string            `json:"correctionGround,omitempty"`
	Build            int               `json:"build,omitempty"`
	Verifier         string            `json:"verifier,omitempty"`
	Verdict          string            `json:"verdict,omitempty"`
	RelationTarget   string            `json:"relationTarget,omitempty"`
	RelationKind     string            `json:"relationKind,omitempty"`
	Veto             bool              `json:"veto,omitempty"`
	VetoReason       string            `json:"vetoReason,omitempty"`
	OpenQuestion     string            `json:"openQuestion,omitempty"`
	Lossy            bool              `json:"lossy,omitempty"`
	Fixture          bool              `json:"fixture,omitempty"`
	HasCredentials   bool              `json:"hasCredentials,omitempty"`
	RawToolOutput    bool              `json:"rawToolOutput,omitempty"`
	PrivateReasoning bool              `json:"privateReasoning,omitempty"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// PageCursor tracks per-source high-water position and mutable open row keys.
type PageCursor struct {
	HighWaterSeq uint64   `json:"highWaterSeq"`
	OpenKeys     []string `json:"openKeys,omitempty"`
}

// SourcePage holds one bounded read batch from a source snapshot.
type SourcePage struct {
	Records       []SourceRecord `json:"records"`
	NextOffset    int            `json:"nextOffset"`
	HasMore       bool           `json:"hasMore"`
	ReadBoundary  string         `json:"readBoundary,omitempty"`
	SourceMissing bool           `json:"sourceMissing,omitempty"`
	Inaccessible  bool           `json:"inaccessible,omitempty"`
	Schema        string         `json:"schema,omitempty"`
}

// PagedSource reads bounded snapshot pages without modifying the upstream source.
type PagedSource interface {
	ReadPage(ctx context.Context, entry SourceEntry, cursor PageCursor, offset int, pageSize int) (SourcePage, error)
}

// Evidence is a normalized, provenance-bound indexed memory item.
type Evidence struct {
	ID               string            `json:"id"`
	Tenant           string            `json:"tenant"`
	Subject          string            `json:"subject"`
	Principal        string            `json:"principal"`
	Conversation     string            `json:"conversation"`
	Purpose          string            `json:"purpose,omitempty"`
	Task             string            `json:"task,omitempty"`
	SourceID         string            `json:"sourceId"`
	Placement        string            `json:"placement"`
	Lineage          string            `json:"lineage"`
	Role             SourceRole        `json:"role"`
	RecordKey        string            `json:"recordKey"`
	LogicalID        string            `json:"logicalId"`
	Version          uint64            `json:"version"`
	Seq              uint64            `json:"seq"`
	ContentDigest    string            `json:"contentDigest"`
	Author           string            `json:"author"`
	Attribution      AttributionKind   `json:"attribution"`
	HistoricalRole   string            `json:"historicalRole,omitempty"`
	Locator          string            `json:"locator,omitempty"`
	AccessLabels     []string          `json:"accessLabels,omitempty"`
	Title            string            `json:"title,omitempty"`
	Body             string            `json:"body"`
	ClaimRef         string            `json:"claimRef,omitempty"`
	Supersedes       string            `json:"supersedes,omitempty"`
	CorrectionGround string            `json:"correctionGround,omitempty"`
	Build            int               `json:"build,omitempty"`
	Verifier         string            `json:"verifier,omitempty"`
	Verdict          string            `json:"verdict,omitempty"`
	Veto             bool              `json:"veto,omitempty"`
	VetoReason       string            `json:"vetoReason,omitempty"`
	OpenQuestion     string            `json:"openQuestion,omitempty"`
	EventTime        time.Time         `json:"eventTime,omitempty"`
	RecordedTime     time.Time         `json:"recordedTime,omitempty"`
	Status           RecordStatus      `json:"status"`
	Lossy            bool              `json:"lossy,omitempty"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// Correction links one superseded claim to its replacement and rationale.
type Correction struct {
	ID           string          `json:"id"`
	Tenant       string          `json:"tenant"`
	Subject      string          `json:"subject"`
	Principal    string          `json:"principal"`
	Conversation string          `json:"conversation"`
	Purpose      string          `json:"purpose,omitempty"`
	Task         string          `json:"task,omitempty"`
	ClaimRef     string          `json:"claimRef"`
	Supersedes   string          `json:"supersedes,omitempty"`
	Grounds      string          `json:"grounds,omitempty"`
	Author       string          `json:"author"`
	Attribution  AttributionKind `json:"attribution"`
	Build        int             `json:"build"`
	EvidenceID   string          `json:"evidenceId"`
	RecordedAt   time.Time       `json:"recordedAt,omitempty"`
}

// Episode groups attributed evidence within one isolated audience scope.
type Episode struct {
	ID            string       `json:"id"`
	Tenant        string       `json:"tenant"`
	Subject       string       `json:"subject"`
	Principal     string       `json:"principal"`
	Conversation  string       `json:"conversation"`
	Purpose       string       `json:"purpose,omitempty"`
	Task          string       `json:"task,omitempty"`
	Title         string       `json:"title,omitempty"`
	Summary       string       `json:"summary"`
	EvidenceIDs   []string     `json:"evidenceIds"`
	Authors       []string     `json:"authors"`
	Closed        bool         `json:"closed"`
	HasVeto       bool         `json:"hasVeto,omitempty"`
	VetoReason    string       `json:"vetoReason,omitempty"`
	OpenQuestions []string     `json:"openQuestions,omitempty"`
	Corrections   []Correction `json:"corrections,omitempty"`
	LatestBuild   int          `json:"latestBuild,omitempty"`
	LatestClaim   string       `json:"latestClaim,omitempty"`
	LastEventAt   time.Time    `json:"lastEventAt,omitempty"`
}

// Relationship records an attributed historical edge without granting access.
type Relationship struct {
	ID             string          `json:"id"`
	Tenant         string          `json:"tenant"`
	Subject        string          `json:"subject"`
	Principal      string          `json:"principal"`
	Conversation   string          `json:"conversation"`
	Purpose        string          `json:"purpose,omitempty"`
	From           string          `json:"from"`
	To             string          `json:"to"`
	Kind           string          `json:"kind"`
	Attribution    AttributionKind `json:"attribution"`
	EvidenceIDs    []string        `json:"evidenceIds"`
	HistoricalOnly bool            `json:"historicalOnly"`
}

// GrantsAuthority always returns false; historical relationships grant no contact or access.
func (Relationship) GrantsAuthority() bool { return false }

// ConflictDetail identifies cross-placement disagreements blocking auto-activation.
type ConflictDetail struct {
	LogicalID  string   `json:"logicalId"`
	RecordKey  string   `json:"recordKey"`
	Version    uint64   `json:"version"`
	Placements []string `json:"placements"`
	Digests    []string `json:"digests,omitempty"`
	Reason     string   `json:"reason"`
}

// SourceCoverage records per-source accounting and cursor state during a build.
type SourceCoverage struct {
	SourceID     string     `json:"sourceId"`
	Placement    string     `json:"placement"`
	Role         SourceRole `json:"role"`
	ReadBoundary string     `json:"readBoundary,omitempty"`
	Schema       string     `json:"schema,omitempty"`
	Cursor       PageCursor `json:"cursor"`
	Total        int        `json:"total"`
	Indexed      int        `json:"indexed"`
	Excluded     int        `json:"excluded"`
	Duplicates   int        `json:"duplicates"`
	Quarantined  int        `json:"quarantined"`
	Accessible   bool       `json:"accessible"`
	Empty        bool       `json:"empty"`
	Error        string     `json:"error,omitempty"`
}

// GenerationReport summarizes exact build accounting, conflicts, and digest.
type GenerationReport struct {
	GenerationID   string           `json:"generationId"`
	Tenant         string           `json:"tenant"`
	Subject        string           `json:"subject"`
	ManifestID     string           `json:"manifestId"`
	PolicyRevision string           `json:"policyRevision"`
	LogicalDigest  string           `json:"logicalDigest"`
	Status         GenerationStatus `json:"status"`
	Total          int              `json:"total"`
	Indexed        int              `json:"indexed"`
	Excluded       int              `json:"excluded"`
	Duplicates     int              `json:"duplicates"`
	Quarantined    int              `json:"quarantined"`
	CorpusSize     int              `json:"corpusSize"`
	Conflicts      []ConflictDetail `json:"conflicts,omitempty"`
	MissingSources []string         `json:"missingSources,omitempty"`
	BlockedReason  string           `json:"blockedReason,omitempty"`
	Sources        []SourceCoverage `json:"sources,omitempty"`
	BuiltAt        time.Time        `json:"builtAt,omitempty"`
}

// AccountingBalanced reports whether every scanned candidate was accounted for once.
func (r GenerationReport) AccountingBalanced() bool {
	ok, err := farimemory.TryAccountingBalanced(int64(r.Total), int64(r.Indexed), int64(r.Excluded), int64(r.Duplicates), int64(r.Quarantined))
	return err == nil && ok
}

func fariKey(s string) string {
	if s == "" {
		return ""
	}
	return sha256String(s)
}
func fariKeys(xs []string) []string {
	if len(xs) == 0 {
		return nil
	}
	out := make([]string, len(xs))
	for i, s := range xs {
		out[i] = fariKey(s)
	}
	return out
}
func clampEnum(s string) string {
	if len(s) <= 32 && utf8.ValidString(s) {
		return s
	}
	return "__invalid__"
}
func cmpStr(a, b string) int8 {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
func sliceHasFariKey(xs []string, target string) []string {
	if target != "" {
		for _, x := range xs {
			if x == target {
				return []string{fariKey(target)}
			}
		}
	}
	return nil
}
func toFariAudience(a Audience) farimemory.AudienceInput {
	return farimemory.AudienceInput{Tenant: fariKey(a.Tenant), Subject: fariKey(a.Subject), Principal: fariKey(a.Principal), Conversation: fariKey(a.Conversation), Purpose: fariKey(a.Purpose), Task: fariKey(a.Task)}
}
func toFariRevocation(r Revocation) farimemory.RevocationInput {
	return farimemory.RevocationInput{Tenant: fariKey(r.Tenant), Subject: fariKey(r.Subject), Principal: fariKey(r.Principal), Conversation: fariKey(r.Conversation), Purpose: fariKey(r.Purpose), SourceId: fariKey(r.SourceID), RecordKey: fariKey(r.RecordKey), EvidenceId: fariKey(r.EvidenceID), AccessLabel: fariKey(r.AccessLabel)}
}
func toFariRevocations(revs []Revocation) []farimemory.RevocationInput {
	if len(revs) == 0 {
		return nil
	}
	out := make([]farimemory.RevocationInput, len(revs))
	for i, r := range revs {
		out[i] = toFariRevocation(r)
	}
	return out
}
func toFariSummaryView(sum DerivedSummary) farimemory.SummaryRevView {
	return farimemory.SummaryRevView{Audience: toFariAudience(sum.Audience), SourceIds: fariKeys(sum.SourceIDs), RecordKeys: fariKeys(sum.RecordKeys), EvidenceIds: fariKeys(sum.EvidenceIDs), AccessLabels: fariKeys(sum.AccessLabels)}
}
func toFariSummaryViewForRev(sum DerivedSummary, r Revocation) farimemory.SummaryRevView {
	if len(sum.SourceIDs) <= 256 && len(sum.RecordKeys) <= 256 && len(sum.EvidenceIDs) <= 256 && len(sum.AccessLabels) <= 256 {
		return toFariSummaryView(sum)
	}
	return farimemory.SummaryRevView{Audience: toFariAudience(sum.Audience), SourceIds: sliceHasFariKey(sum.SourceIDs, r.SourceID), RecordKeys: sliceHasFariKey(sum.RecordKeys, r.RecordKey), EvidenceIds: sliceHasFariKey(sum.EvidenceIDs, r.EvidenceID), AccessLabels: sliceHasFariKey(sum.AccessLabels, r.AccessLabel)}
}

// Generation is one immutable rebuild snapshot bound to tenant, subject, and policy.
type Generation struct {
	ID             string           `json:"id"`
	Sequence       uint64           `json:"sequence"`
	Tenant         string           `json:"tenant"`
	Subject        string           `json:"subject"`
	PolicyRevision string           `json:"policyRevision"`
	Pin            string           `json:"pin"`
	Manifest       SourceManifest   `json:"manifest"`
	Report         GenerationReport `json:"report"`
	Evidence       []Evidence       `json:"evidence"`
	Episodes       []Episode        `json:"episodes"`
	Relationships  []Relationship   `json:"relationships"`
	Corrections    []Correction     `json:"corrections"`
	CreatedAt      time.Time        `json:"createdAt,omitempty"`
	ActivatedAt    time.Time        `json:"activatedAt,omitempty"`
}

// Receipt binds one host-verified acknowledgment or review fact to a claim.
type Receipt struct {
	Ref         string    `json:"ref"`
	For         string    `json:"for"`
	Task        string    `json:"task,omitempty"`
	Claimant    string    `json:"claimant,omitempty"`
	OperationID string    `json:"operationId,omitempty"`
	Issuer      string    `json:"issuer,omitempty"`
	Purpose     string    `json:"purpose,omitempty"`
	Verified    bool      `json:"verified,omitempty"`
	IssuedAt    time.Time `json:"issuedAt,omitempty"`
}

// Duty represents an open obligation tracked on the live authoritative ledger.
type Duty struct {
	ID       string    `json:"id"`
	Summary  string    `json:"summary,omitempty"`
	Deadline time.Time `json:"deadline,omitempty"`
	Blocking bool      `json:"blocking,omitempty"`
}

// Ledger holds current operational duties, holds, and verified receipts.
// It is never replaced by a historical rebuild or view rollback.
type Ledger struct {
	Checkpoint        string    `json:"checkpoint"`
	OpenDuty          string    `json:"openDuty,omitempty"`
	OpenDuties        []Duty    `json:"openDuties,omitempty"`
	Holds             []string  `json:"holds,omitempty"`
	PendingOperations []string  `json:"pendingOperations,omitempty"`
	Acceptance        Receipt   `json:"acceptance,omitempty"`
	Review            Receipt   `json:"review,omitempty"`
	UpdatedAt         time.Time `json:"updatedAt,omitempty"`
}

// AttributedExcerpt carries a bounded speaker-attributed snippet in FirstWakeReading.
type AttributedExcerpt struct {
	EvidenceID  string          `json:"evidenceId"`
	RecordKey   string          `json:"recordKey"`
	Author      string          `json:"author"`
	Attribution AttributionKind `json:"attribution"`
	Body        string          `json:"body"`
	Build       int             `json:"build,omitempty"`
	ClaimRef    string          `json:"claimRef,omitempty"`
	Veto        bool            `json:"veto,omitempty"`
	VetoReason  string          `json:"vetoReason,omitempty"`
}

// FirstWakeReading joins live operational duties with an isolated linear correction
// chain and attributed excerpts under budget limits.
type FirstWakeReading struct {
	Audience          Audience            `json:"audience"`
	GenerationID      string              `json:"generationId"`
	Pin               string              `json:"pin"`
	PolicyRevision    string              `json:"policyRevision"`
	Checkpoint        string              `json:"checkpoint"`
	OpenDuty          string              `json:"openDuty,omitempty"`
	OpenDuties        []Duty              `json:"openDuties,omitempty"`
	Holds             []string            `json:"holds,omitempty"`
	PendingOperations []string            `json:"pendingOperations,omitempty"`
	Build             int                 `json:"build"`
	Claim             string              `json:"claim"`
	Author            string              `json:"author"`
	Supersedes        string              `json:"supersedes,omitempty"`
	Corrections       []Correction        `json:"corrections,omitempty"`
	Vetoes            []string            `json:"vetoes,omitempty"`
	Acceptance        string              `json:"acceptance"`
	AcceptanceRef     string              `json:"acceptanceRef,omitempty"`
	Review            string              `json:"review"`
	ReviewRef         string              `json:"reviewRef,omitempty"`
	Excerpts          []AttributedExcerpt `json:"excerpts,omitempty"`
	Disagreement      []AttributedExcerpt `json:"disagreement,omitempty"`
	OpenQuestions     []string            `json:"openQuestions,omitempty"`
	TruncatedOptional bool                `json:"truncatedOptional,omitempty"`
	ByteSize          int                 `json:"byteSize"`
}

// FirstWakeOptions bounds wake synthesis without permitting mandatory omissions.
type FirstWakeOptions struct {
	MaxBytes int `json:"maxBytes,omitempty"`
	MaxItems int `json:"maxItems,omitempty"`
}

// AdvisoryForecast stores domain predictions isolated from observed history.
type AdvisoryForecast struct {
	ID         string    `json:"id"`
	Tenant     string    `json:"tenant"`
	Subject    string    `json:"subject"`
	Domain     string    `json:"domain"`
	Pin        string    `json:"pin"`
	Counts     []int     `json:"counts,omitempty"`
	Prediction string    `json:"prediction,omitempty"`
	Reason     string    `json:"reason,omitempty"`
	Confidence float64   `json:"confidence,omitempty"`
	Source     string    `json:"source,omitempty"`
	Observed   bool      `json:"observed"`
	Promotable bool      `json:"promotable"`
	RecordedAt time.Time `json:"recordedAt,omitempty"`
}

// DerivedSummary stores a cached projection summary with dependency keys for instant purge.
type DerivedSummary struct {
	Key          string    `json:"key"`
	Audience     Audience  `json:"audience"`
	GenerationID string    `json:"generationId"`
	Pin          string    `json:"pin"`
	Summary      string    `json:"summary"`
	SourceIDs    []string  `json:"sourceIds,omitempty"`
	RecordKeys   []string  `json:"recordKeys,omitempty"`
	EvidenceIDs  []string  `json:"evidenceIds,omitempty"`
	AccessLabels []string  `json:"accessLabels,omitempty"`
	CreatedAt    time.Time `json:"createdAt,omitempty"`
}

// Revocation suppresses matching excerpts, episodes, relationships, and cached summaries.
type Revocation struct {
	ID           string    `json:"id"`
	Tenant       string    `json:"tenant"`
	Subject      string    `json:"subject"`
	SourceID     string    `json:"sourceId,omitempty"`
	RecordKey    string    `json:"recordKey,omitempty"`
	EvidenceID   string    `json:"evidenceId,omitempty"`
	Principal    string    `json:"principal,omitempty"`
	Conversation string    `json:"conversation,omitempty"`
	Purpose      string    `json:"purpose,omitempty"`
	AccessLabel  string    `json:"accessLabel,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	RevokedAt    time.Time `json:"revokedAt,omitempty"`
}

// BuildOptions controls bounded import, incremental cursor catch-up, and activation.
type BuildOptions struct {
	PageSize     int       `json:"pageSize,omitempty"`
	Incremental  bool      `json:"incremental,omitempty"`
	AutoActivate bool      `json:"autoActivate,omitempty"`
	Now          time.Time `json:"now,omitempty"`
}

// Engine defines the contract satisfied by both in-memory Store and atomic FileStore.
type Engine interface {
	Identity() (tenant, subject string)
	PolicyRevision() string
	CurrentPin() (string, bool)
	BuildGeneration(ctx context.Context, manifest SourceManifest, sources map[string]PagedSource, opts BuildOptions) (Generation, error)
	ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (Generation, error)
	RollbackGeneration(ctx context.Context, genID string) (Generation, error)
	ActiveGeneration() (Generation, bool)
	GenerationByID(genID string) (Generation, bool)
	UpdateLedger(ledger Ledger) error
	Ledger() (Ledger, bool)
	QueryEvidence(audience Audience, pin string) ([]Evidence, error)
	QueryEpisodes(audience Audience, pin string) ([]Episode, error)
	QueryRelationships(audience Audience, pin string) ([]Relationship, error)
	FirstWake(audience Audience, pin string, opts FirstWakeOptions) (FirstWakeReading, error)
	PutDerivedSummary(summary DerivedSummary) error
	GetDerivedSummary(audience Audience, key, pin string) (DerivedSummary, bool, error)
	Revoke(rev Revocation) error
	Revocations() []Revocation
	RecordForecast(f AdvisoryForecast) error
	Forecasts(domain string) ([]AdvisoryForecast, error)
}

func tupleDigest(tag string, fields ...string) string {
	parts := make([]string, 0, 1+len(fields))
	parts = append(parts, tag)
	parts = append(parts, fields...)
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func sha256String(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
