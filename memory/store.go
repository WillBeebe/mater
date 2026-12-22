package memory

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"
)

var _ Engine = (*Store)(nil)

// Store is an in-memory, race-safe, identity-bound memory engine implementing Engine.
type Store struct {
	mu            sync.RWMutex
	tenant        string
	subject       string
	policyRev     string
	revEpoch      uint64
	nextSeq       uint64
	activeID      string
	generations   map[string]Generation
	genEpoch      map[string]uint64
	hasLedger     bool
	ledger        Ledger
	revocations   []Revocation
	summaries     map[string]DerivedSummary
	forecasts     []AdvisoryForecast
	buildInFlight bool
}

// NewStore creates an identity-bound in-memory Store for a single (tenant, subject).
func NewStore(tenant, subject string) (*Store, error) {
	if tenant == "" || subject == "" {
		return nil, fmt.Errorf("%w: tenant and subject are required", ErrIdentityMismatch)
	}
	return &Store{
		tenant:      tenant,
		subject:     subject,
		policyRev:   "policy-0",
		generations: make(map[string]Generation),
		genEpoch:    make(map[string]uint64),
		summaries:   make(map[string]DerivedSummary),
	}, nil
}

// Identity returns the immutable (tenant, subject) pair bound to this Store.
func (s *Store) Identity() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tenant, s.subject
}

// PolicyRevision returns the current store policy revision string.
func (s *Store) PolicyRevision() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.policyRev
}

// CurrentPin returns the active generation's bound pin if a generation is active.
func (s *Store) CurrentPin() (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.activeID == "" {
		return "", false
	}
	g, ok := s.generations[s.activeID]
	if !ok {
		return "", false
	}
	return g.Pin, true
}

// BuildGeneration stages a deterministic generation without holding locks across I/O
// and activates it only if AutoActivate is true, validation succeeds, and no
// concurrent revocation invalidated the staged build window.
func (s *Store) BuildGeneration(ctx context.Context, manifest SourceManifest, sources map[string]PagedSource, opts BuildOptions) (Generation, error) {
	s.mu.Lock()
	tenant, subject := s.tenant, s.subject
	seq := s.nextSeq + 1
	s.nextSeq = seq
	startRevEpoch := s.revEpoch
	revsSnap := slices.Clone(s.revocations)
	var priorSnap *Generation
	if opts.Incremental && s.activeID != "" {
		if ag, ok := s.generations[s.activeID]; ok {
			cp := cloneGeneration(ag)
			priorSnap = &cp
		}
	}
	s.mu.Unlock()

	gen, buildErr := buildGeneration(ctx, tenant, subject, seq, manifest, sources, priorSnap, revsSnap, opts)
	if gen.ID == "" {
		return Generation{}, buildErr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Re-apply any revocations that landed while paging was running outside the lock.
	if s.revEpoch != startRevEpoch {
		filterGenerationRevocations(&gen, s.revocations)
		if opts.AutoActivate {
			// A concurrent revocation invalidated the pre-revocation activation snapshot.
			if gen.Report.Status == GenerationActive {
				gen.Report.Status = GenerationBlocked
				gen.Report.BlockedReason = "revocation landed during build window"
				gen.ActivatedAt = time.Time{}
				if buildErr == nil {
					buildErr = fmt.Errorf("%w: concurrent revocation during build", ErrRevoked)
				}
			}
		}
	}

	if gen.Report.Status == GenerationActive {
		if s.activeID != "" {
			if prev, ok := s.generations[s.activeID]; ok {
				prev.Report.Status = GenerationSuperseded
				s.generations[s.activeID] = prev
			}
		}
		s.activeID = gen.ID
		s.policyRev = gen.PolicyRevision
	}

	stored := cloneGeneration(gen)
	s.generations[gen.ID] = stored
	s.genEpoch[gen.ID] = s.revEpoch
	return cloneGeneration(stored), buildErr
}

// ActivateGeneration promotes a validated staged generation to active if identity,
// conflict state, and revocation/policy boundaries remain intact.
func (s *Store) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	gen, ok := s.generations[genID]
	if !ok {
		return Generation{}, fmt.Errorf("%w: generation %q not found", ErrGenerationNotReady, genID)
	}
	if len(gen.Report.Conflicts) > 0 {
		return Generation{}, fmt.Errorf("%w: %s", ErrGenerationConflict, gen.Report.BlockedReason)
	}
	if len(gen.Report.MissingSources) > 0 || gen.Report.Status == GenerationFailed || gen.Report.Status == GenerationBlocked || gen.Report.Status == GenerationRevoked {
		return Generation{}, fmt.Errorf("%w: status=%s", ErrGenerationNotReady, gen.Report.Status)
	}
	if expectedPolicyRevision != "" && gen.PolicyRevision != expectedPolicyRevision {
		return Generation{}, fmt.Errorf("%w: generation policy %q != expected %q", ErrAudienceMismatch, gen.PolicyRevision, expectedPolicyRevision)
	}
	if s.genEpoch[genID] != s.revEpoch {
		return Generation{}, fmt.Errorf("%w: generation built before latest revocation", ErrRevoked)
	}

	if s.activeID != "" && s.activeID != genID {
		if prev, ok := s.generations[s.activeID]; ok {
			prev.Report.Status = GenerationSuperseded
			s.generations[s.activeID] = prev
		}
	}
	gen.Report.Status = GenerationActive
	gen.ActivatedAt = time.Now().UTC()
	s.generations[genID] = gen
	s.activeID = genID
	s.policyRev = gen.PolicyRevision
	return cloneGeneration(gen), nil
}

// RollbackGeneration restores an earlier still-authorized generation without altering
// the live operational Ledger or bypassing revocations.
func (s *Store) RollbackGeneration(ctx context.Context, genID string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	gen, ok := s.generations[genID]
	if !ok {
		return Generation{}, fmt.Errorf("%w: generation %q not found", ErrGenerationNotReady, genID)
	}
	if gen.Tenant != s.tenant || gen.Subject != s.subject {
		return Generation{}, ErrIdentityMismatch
	}
	if len(gen.Report.Conflicts) > 0 || gen.Report.Status == GenerationBlocked || gen.Report.Status == GenerationFailed || gen.Report.Status == GenerationRevoked {
		return Generation{}, fmt.Errorf("%w: cannot restore unauthorized or failed generation %q", ErrGenerationNotReady, genID)
	}

	// Re-apply all active revocations so rolling back never restores revoked material.
	filterGenerationRevocations(&gen, s.revocations)

	if s.activeID != "" && s.activeID != genID {
		if prev, ok := s.generations[s.activeID]; ok {
			prev.Report.Status = GenerationSuperseded
			s.generations[s.activeID] = prev
		}
	}
	gen.Report.Status = GenerationActive
	gen.ActivatedAt = time.Now().UTC()
	s.generations[genID] = gen
	s.activeID = genID
	if len(s.revocations) == 0 {
		s.policyRev = gen.PolicyRevision
	}
	s.genEpoch[genID] = s.revEpoch
	return cloneGeneration(gen), nil
}

// ActiveGeneration returns a defensive copy of the currently active generation.
func (s *Store) ActiveGeneration() (Generation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.activeID == "" {
		return Generation{}, false
	}
	g, ok := s.generations[s.activeID]
	if !ok {
		return Generation{}, false
	}
	return cloneGeneration(g), true
}

// GenerationByID returns a defensive copy of any retained generation by ID.
func (s *Store) GenerationByID(genID string) (Generation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.generations[genID]
	if !ok {
		return Generation{}, false
	}
	return cloneGeneration(g), true
}

// UpdateLedger persists live operational duties/receipts independently of history generations.
func (s *Store) UpdateLedger(ledger Ledger) error {
	if ledger.Checkpoint == "" {
		return fmt.Errorf("%w: ledger checkpoint is required", ErrInvalidLedger)
	}
	if ledger.Acceptance.Ref != "" && ledger.Acceptance.Ref == ledger.Review.Ref {
		return fmt.Errorf("%w: delivery receipt cannot match review receipt", ErrInvalidReceipt)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hasLedger = true
	s.ledger = cloneLedger(ledger)
	return nil
}

// Ledger returns a defensive copy of the live operational ledger.
func (s *Store) Ledger() (Ledger, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.hasLedger {
		return Ledger{}, false
	}
	return cloneLedger(s.ledger), true
}

func (s *Store) checkActiveAndPinLocked(a Audience, pin string) (Generation, error) {
	if err := a.Validate(); err != nil {
		return Generation{}, err
	}
	if a.Tenant != s.tenant || a.Subject != s.subject {
		return Generation{}, ErrIdentityMismatch
	}
	if pin == "" {
		return Generation{}, ErrRevoked
	}
	if audienceRevoked(a, s.revocations) {
		return Generation{}, ErrRevoked
	}
	if s.activeID == "" {
		return Generation{}, ErrNoActiveGeneration
	}
	gen, ok := s.generations[s.activeID]
	if !ok {
		return Generation{}, ErrNoActiveGeneration
	}
	if pin != gen.Pin {
		return Generation{}, fmt.Errorf("%w: pin mismatch", ErrAudienceMismatch)
	}
	return gen, nil
}

// QueryEvidence returns attributed evidence strictly isolated to audience and bound pin.
func (s *Store) QueryEvidence(audience Audience, pin string) ([]Evidence, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	var out []Evidence
	for _, ev := range gen.Evidence {
		if audienceScopeMatches(ev, audience) && !recordMatchesRevocations(ev, s.revocations) {
			cp := ev
			cp.AccessLabels = slices.Clone(ev.AccessLabels)
			if ev.Metadata != nil {
				cp.Metadata = maps.Clone(ev.Metadata)
			}
			out = append(out, cp)
		}
	}
	return out, nil
}

// QueryEpisodes returns coherent episodes strictly isolated to audience and bound pin.
func (s *Store) QueryEpisodes(audience Audience, pin string) ([]Episode, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	var out []Episode
	for _, ep := range gen.Episodes {
		if ep.Tenant != audience.Tenant || ep.Subject != audience.Subject ||
			ep.Principal != audience.Principal || ep.Conversation != audience.Conversation {
			continue
		}
		if ep.Purpose != "" && ep.Purpose != audience.Purpose {
			continue
		}
		if audience.Task != "" && ep.Task != "" && ep.Task != audience.Task {
			continue
		}
		cp := ep
		cp.EvidenceIDs = slices.Clone(ep.EvidenceIDs)
		cp.Authors = slices.Clone(ep.Authors)
		cp.OpenQuestions = slices.Clone(ep.OpenQuestions)
		cp.Corrections = slices.Clone(ep.Corrections)
		out = append(out, cp)
	}
	return out, nil
}

// QueryRelationships returns historical-only relationships isolated to audience.
func (s *Store) QueryRelationships(audience Audience, pin string) ([]Relationship, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	var out []Relationship
	for _, rel := range gen.Relationships {
		if rel.Tenant != audience.Tenant || rel.Subject != audience.Subject ||
			rel.Principal != audience.Principal || rel.Conversation != audience.Conversation {
			continue
		}
		if rel.Purpose != "" && rel.Purpose != audience.Purpose {
			continue
		}
		cp := rel
		cp.EvidenceIDs = slices.Clone(rel.EvidenceIDs)
		cp.HistoricalOnly = true
		out = append(out, cp)
	}
	return out, nil
}

// FirstWake composes an authoritative wake reading joining live Ledger duties
// with the isolated, verified linear correction chain and attributed excerpts.
func (s *Store) FirstWake(audience Audience, pin string, opts FirstWakeOptions) (FirstWakeReading, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return FirstWakeReading{}, err
	}
	return synthesizeFirstWake(gen, s.ledger, s.hasLedger, audience, s.revocations, opts)
}

func derivedSummaryMapKey(audience Audience, key string) string {
	return audience.Key() + "::" + key
}

// PutDerivedSummary caches a derived projection summary if its dependencies are unrevoked.
func (s *Store) PutDerivedSummary(summary DerivedSummary) error {
	if summary.Key == "" {
		return fmt.Errorf("%w: summary key is required", ErrAudienceMismatch)
	}
	if err := summary.Audience.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if summary.Audience.Tenant != s.tenant || summary.Audience.Subject != s.subject {
		return ErrIdentityMismatch
	}
	if summary.Pin == "" {
		return ErrRevoked
	}
	for _, rev := range s.revocations {
		if summaryMatchesRevocation(summary, rev) {
			return ErrRevoked
		}
	}
	cp := cloneSummary(summary)
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	s.summaries[derivedSummaryMapKey(summary.Audience, summary.Key)] = cp
	return nil
}

// GetDerivedSummary retrieves a cached derived summary if isolated, bound, and unrevoked.
func (s *Store) GetDerivedSummary(audience Audience, key, pin string) (DerivedSummary, bool, error) {
	if err := audience.Validate(); err != nil {
		return DerivedSummary{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if audience.Tenant != s.tenant || audience.Subject != s.subject {
		return DerivedSummary{}, false, ErrIdentityMismatch
	}
	if pin == "" || audienceRevoked(audience, s.revocations) {
		return DerivedSummary{}, false, ErrRevoked
	}
	sum, ok := s.summaries[derivedSummaryMapKey(audience, key)]
	if !ok {
		return DerivedSummary{}, false, nil
	}
	if sum.Pin != pin {
		return DerivedSummary{}, false, ErrAudienceMismatch
	}
	for _, rev := range s.revocations {
		if summaryMatchesRevocation(sum, rev) {
			return DerivedSummary{}, false, ErrRevoked
		}
	}
	return cloneSummary(sum), true, nil
}

// Revoke instantaneously suppresses matching excerpts, episodes, relationships,
// and cached derived summaries before any refresh runs.
func (s *Store) Revoke(rev Revocation) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := validateRevocation(s.tenant, s.subject, rev); err != nil {
		return err
	}
	if rev.RevokedAt.IsZero() {
		rev.RevokedAt = time.Now().UTC()
	} else {
		rev.RevokedAt = rev.RevokedAt.UTC()
	}
	if rev.ID == "" {
		rev.ID = tupleDigest("rev/v1", s.tenant, s.subject, rev.SourceID, rev.RecordKey, rev.EvidenceID, rev.Principal, rev.Conversation, rev.AccessLabel, strconv.FormatUint(s.revEpoch+1, 10))[:20]
	}

	s.revocations = append(s.revocations, rev)
	s.revEpoch++
	s.policyRev = "rev-" + strconv.FormatUint(s.revEpoch, 10)

	// Immediately purge dependent cached derived summaries before refresh.
	for k, sum := range s.summaries {
		if summaryMatchesRevocation(sum, rev) {
			delete(s.summaries, k)
		}
	}

	// Immediately suppress dependent excerpts and derived episode summaries in active generation.
	if s.activeID != "" {
		if gen, ok := s.generations[s.activeID]; ok {
			filterGenerationRevocations(&gen, s.revocations)
			s.generations[s.activeID] = gen
		}
	}
	return nil
}

// Revocations returns a copy of all active revocation records.
func (s *Store) Revocations() []Revocation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.revocations)
}

// RecordForecast stores an advisory forecast in complete isolation from observed truth.
func (s *Store) RecordForecast(f AdvisoryForecast) error {
	if f.Tenant == "" || f.Subject == "" || f.Domain == "" || f.ID == "" {
		return fmt.Errorf("%w: id, tenant, subject, and domain are required", ErrInvalidForecast)
	}
	if f.Observed {
		return fmt.Errorf("%w: advisory forecast cannot enter observed evidence stream", ErrInvalidForecast)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Tenant != s.tenant || f.Subject != s.subject {
		return ErrIdentityMismatch
	}
	cp := f
	cp.Counts = slices.Clone(f.Counts)
	cp.Observed = false
	cp.Promotable = false
	if cp.RecordedAt.IsZero() {
		cp.RecordedAt = time.Now().UTC()
	}
	s.forecasts = append(s.forecasts, cp)
	return nil
}

// Forecasts returns stored advisory forecasts filtered cleanly by optional domain.
func (s *Store) Forecasts(domain string) ([]AdvisoryForecast, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []AdvisoryForecast
	for _, f := range s.forecasts {
		if domain != "" && f.Domain != domain {
			continue
		}
		cp := f
		cp.Counts = slices.Clone(f.Counts)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Domain != out[j].Domain {
			return out[i].Domain < out[j].Domain
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func cloneLedger(l Ledger) Ledger {
	cp := l
	cp.OpenDuties = slices.Clone(l.OpenDuties)
	cp.Holds = slices.Clone(l.Holds)
	cp.PendingOperations = slices.Clone(l.PendingOperations)
	return cp
}

func cloneSummary(sum DerivedSummary) DerivedSummary {
	cp := sum
	cp.SourceIDs = slices.Clone(sum.SourceIDs)
	cp.RecordKeys = slices.Clone(sum.RecordKeys)
	cp.EvidenceIDs = slices.Clone(sum.EvidenceIDs)
	cp.AccessLabels = slices.Clone(sum.AccessLabels)
	return cp
}
