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

	"github.com/WillBeebe/mater/memory/internal/farimemory"
	"github.com/WillBeebe/mater/memory/internal/faristore"
)

var _ Engine = (*Store)(nil)

// Store is an in-memory, race-safe, identity-bound memory engine implementing Engine.
type Store struct {
	mu          sync.RWMutex
	tenant      string
	subject     string
	policyRev   string
	revEpoch    uint64
	nextSeq     uint64
	activeID    string
	generations map[string]Generation
	genEpoch    map[string]uint64
	hasLedger   bool
	ledger      Ledger
	revocations []Revocation
	summaries   map[string]DerivedSummary
	forecasts   []AdvisoryForecast
	subs        revocationHub
}

// NewStore creates an identity-bound in-memory Store for a single (tenant, subject).
func NewStore(tenant, subject string) (*Store, error) {
	if v, err := faristore.TryValidateStoreIdentity(fariKey(tenant), fariKey(subject)); err != nil || !v.Ok {
		return nil, fmt.Errorf("%w: tenant and subject are required", ErrIdentityMismatch)
	}
	return &Store{
		tenant: tenant, subject: subject, policyRev: "policy-0",
		generations: make(map[string]Generation), genEpoch: make(map[string]uint64), summaries: make(map[string]DerivedSummary),
	}, nil
}

func (s *Store) Identity() (string, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tenant, s.subject
}
func (s *Store) PolicyRevision() string { s.mu.RLock(); defer s.mu.RUnlock(); return s.policyRev }
func (s *Store) Revocations() []Revocation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.revocations)
}

func (s *Store) CurrentPin() (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if g, ok := s.generations[s.activeID]; s.activeID != "" && ok {
		return g.Pin, true
	}
	return "", false
}

func applyConcurrentRevocationBlock(gen *Generation, buildErr error, startRevEpoch, revEpochNow uint64, autoActivate bool, revs []Revocation) error {
	if revEpochNow == startRevEpoch {
		return buildErr
	}
	if ferr := filterGenerationRevocations(gen, revs); ferr != nil {
		gen.Report.Status, gen.Report.BlockedReason, gen.ActivatedAt = GenerationBlocked, "revocation filter failed during build window", time.Time{}
		if buildErr == nil {
			return ferr
		}
		return buildErr
	}
	chk, cerr := faristore.TryCheckConcurrentBuildRevocation(startRevEpoch, revEpochNow, autoActivate, clampEnum(string(gen.Report.Status)))
	if cerr != nil || chk.MustBlock {
		gen.Report.Status, gen.Report.BlockedReason, gen.ActivatedAt = GenerationBlocked, chk.BlockedReason, time.Time{}
		if cerr != nil {
			gen.Report.BlockedReason = "revocation check error during build window"
		} else {
			gen.Report.Status = GenerationStatus(chk.NewStatus)
		}
		if buildErr == nil {
			return fmt.Errorf("%w: concurrent revocation during build", ErrRevoked)
		}
	}
	return buildErr
}

func (s *Store) applyCommitPlanLocked(gen Generation, cp faristore.BuildCommitPlan, setEpoch bool) Generation {
	if cp.SupersedePrev {
		prev := s.generations[s.activeID]
		prev.Report.Status = GenerationSuperseded
		s.generations[s.activeID] = prev
	}
	if cp.ActivateNew {
		s.activeID = gen.ID
		if cp.UseGenPolicyRev {
			s.policyRev = gen.PolicyRevision
		}
	}
	stored := cloneGeneration(gen)
	s.generations[gen.ID] = stored
	if setEpoch {
		s.genEpoch[gen.ID] = s.revEpoch
	}
	return cloneGeneration(stored)
}

func (s *Store) commitGenerationLocked(gen Generation) (Generation, error) {
	_, hasPrev := s.generations[s.activeID]
	cp, err := faristore.TryPlanBuildCommit(fariKey(s.activeID), fariKey(gen.ID), clampEnum(string(gen.Report.Status)), hasPrev)
	if err != nil {
		return Generation{}, err
	}
	return s.applyCommitPlanLocked(gen, cp, true), nil
}

// BuildGeneration stages a deterministic generation without holding locks across I/O.
func (s *Store) BuildGeneration(ctx context.Context, manifest SourceManifest, sources map[string]PagedSource, opts BuildOptions) (Generation, error) {
	s.mu.Lock()
	tenant, subject, seq, startRevEpoch, revsSnap := s.tenant, s.subject, s.nextSeq+1, s.revEpoch, slices.Clone(s.revocations)
	s.nextSeq = seq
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
	buildErr = applyConcurrentRevocationBlock(&gen, buildErr, startRevEpoch, s.revEpoch, opts.AutoActivate, s.revocations)
	out, cerr := s.commitGenerationLocked(gen)
	if cerr != nil {
		return Generation{}, cerr
	}
	return out, buildErr
}

func mapStoreVerdict(v farimemory.MemoryVerdict, fallbackSentinel error, err error) error {
	if err != nil {
		return fmt.Errorf("%w: %v", fallbackSentinel, err)
	}
	if v.Ok {
		return nil
	}
	switch v.Code {
	case "identity_mismatch":
		return ErrIdentityMismatch
	case "revoked", "revoked_epoch":
		return ErrRevoked
	case "no_active":
		return ErrNoActiveGeneration
	case "conflict":
		return fmt.Errorf("%w: %s", ErrGenerationConflict, v.Message)
	case "not_found", "not_ready":
		return fmt.Errorf("%w: %s", ErrGenerationNotReady, v.Message)
	case "receipt_collision":
		return fmt.Errorf("%w: %s", ErrInvalidReceipt, v.Message)
	case "missing_checkpoint":
		return fmt.Errorf("%w: %s", ErrInvalidLedger, v.Message)
	case "invalid_forecast", "observed_forbidden":
		return fmt.Errorf("%w: %s", ErrInvalidForecast, v.Message)
	default:
		return fmt.Errorf("%w: %s", ErrAudienceMismatch, v.Message)
	}
}

func (s *Store) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	gen, ok := s.generations[genID]
	v, verr := farimemory.TryCheckActivateGeneration(ok, clampEnum(string(gen.Report.Status)), int64(len(gen.Report.Conflicts)),
		int64(len(gen.Report.MissingSources)), fariKey(gen.PolicyRevision), fariKey(expectedPolicyRevision), s.genEpoch[genID], s.revEpoch)
	if err := mapStoreVerdict(v, ErrGenerationNotReady, verr); err != nil {
		return Generation{}, err
	}
	_, hasPrev := s.generations[s.activeID]
	ap, err := faristore.TryPlanActivateTransition(fariKey(s.activeID), fariKey(genID), hasPrev)
	if err != nil {
		return Generation{}, err
	}
	gen.Report.Status, gen.ActivatedAt = GenerationActive, time.Now().UTC()
	return s.applyCommitPlanLocked(gen, ap, false), nil
}

func (s *Store) RollbackGeneration(ctx context.Context, genID string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	gen, ok := s.generations[genID]
	v, verr := farimemory.TryCheckRollbackGeneration(ok, fariKey(gen.Tenant), fariKey(gen.Subject),
		fariKey(s.tenant), fariKey(s.subject), clampEnum(string(gen.Report.Status)), int64(len(gen.Report.Conflicts)))
	if err := mapStoreVerdict(v, ErrGenerationNotReady, verr); err != nil {
		return Generation{}, err
	}
	if err := filterGenerationRevocations(&gen, s.revocations); err != nil {
		return Generation{}, err
	}
	_, hasPrev := s.generations[s.activeID]
	rp, err := faristore.TryPlanRollbackTransition(fariKey(s.activeID), fariKey(genID), hasPrev, len(s.revocations) > 0)
	if err != nil {
		return Generation{}, err
	}
	gen.Report.Status, gen.ActivatedAt = GenerationActive, time.Now().UTC()
	return s.applyCommitPlanLocked(gen, rp, true), nil
}

func (s *Store) ActiveGeneration() (Generation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if g, ok := s.generations[s.activeID]; s.activeID != "" && ok {
		return cloneGeneration(g), true
	}
	return Generation{}, false
}

func (s *Store) GenerationByID(genID string) (Generation, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if g, ok := s.generations[genID]; ok {
		return cloneGeneration(g), true
	}
	return Generation{}, false
}

func (s *Store) UpdateLedger(ledger Ledger) error {
	v, err := farimemory.TryValidateLedger(true, fariKey(ledger.Checkpoint), fariKey(ledger.Acceptance.Ref), fariKey(ledger.Review.Ref))
	if err := mapStoreVerdict(v, ErrInvalidLedger, err); err != nil {
		return err
	}
	s.mu.Lock()
	s.hasLedger, s.ledger = true, cloneLedger(ledger)
	s.mu.Unlock()
	return nil
}

func (s *Store) Ledger() (Ledger, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.hasLedger {
		return Ledger{}, false
	}
	return cloneLedger(s.ledger), true
}

func (s *Store) checkActiveAndPinLocked(a Audience, pin string) (Generation, error) {
	gen, hasActive := s.generations[s.activeID]
	v, err := farimemory.TryCheckActiveAndPin(toFariAudience(a), fariKey(s.tenant), fariKey(s.subject),
		fariKey(pin), audienceRevokedChunked(a, s.revocations), s.activeID != "" && hasActive, fariKey(gen.Pin))
	if err := mapStoreVerdict(v, ErrAudienceMismatch, err); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

func toStoreAudience(a Audience) faristore.StoreAudienceInput {
	return faristore.StoreAudienceInput{Tenant: fariKey(a.Tenant), Subject: fariKey(a.Subject), Principal: fariKey(a.Principal), Conversation: fariKey(a.Conversation), Purpose: fariKey(a.Purpose), Task: fariKey(a.Task)}
}

func toStoreRev(r Revocation) faristore.StoreRevInput {
	return faristore.StoreRevInput{Tenant: fariKey(r.Tenant), Subject: fariKey(r.Subject), Principal: fariKey(r.Principal), Conversation: fariKey(r.Conversation), Purpose: fariKey(r.Purpose), SourceId: fariKey(r.SourceID), RecordKey: fariKey(r.RecordKey), EvidenceId: fariKey(r.EvidenceID), AccessLabel: fariKey(r.AccessLabel)}
}

func (s *Store) filterScope(n int, a Audience, checkTask bool, metaAt func(int) faristore.QueryScopeMeta) ([]int64, error) {
	sAud, out := toStoreAudience(a), []int64(nil)
	for start := 0; start < n; start += fariChunkSize {
		end := min(start+fariChunkSize, n)
		metas := make([]faristore.QueryScopeMeta, end-start)
		for i := start; i < end; i++ {
			metas[i-start] = metaAt(i)
		}
		idxs, err := faristore.TryFilterQueryScopesChunk(metas, sAud, checkTask)
		if err != nil {
			return nil, err
		}
		out = append(out, idxs...)
	}
	return out, nil
}

func (s *Store) QueryEvidence(audience Audience, pin string) ([]Evidence, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	sAud, active := toStoreAudience(audience), seqIndices(len(gen.Evidence))
	var inlineRevs []faristore.StoreRevInput
	if len(s.revocations) > fariChunkSize {
		active, _ = filterEvIndicesByRevocations(gen.Evidence, active, s.revocations)
	} else {
		inlineRevs = make([]faristore.StoreRevInput, len(s.revocations))
		for i, r := range s.revocations {
			inlineRevs[i] = toStoreRev(r)
		}
	}
	var out []Evidence
	for start := 0; start < len(active); start += fariChunkSize {
		var metas []faristore.QueryEvMeta
		for _, orig := range active[start:min(start+fariChunkSize, len(active))] {
			ev, labels := gen.Evidence[orig], fariKeys(gen.Evidence[orig].AccessLabels)
			if len(ev.AccessLabels) > 128 {
				if len(inlineRevs) > 0 && recordMatchesRevocations(ev, s.revocations) {
					continue
				}
				labels = nil
			}
			metas = append(metas, faristore.QueryEvMeta{
				OrigIdx: int64(orig), Id: fariKey(ev.ID), Tenant: fariKey(ev.Tenant), Subject: fariKey(ev.Subject),
				Principal: fariKey(ev.Principal), Conversation: fariKey(ev.Conversation), Purpose: fariKey(ev.Purpose),
				Task: fariKey(ev.Task), SourceId: fariKey(ev.SourceID), RecordKey: fariKey(ev.RecordKey), AccessLabels: labels,
			})
		}
		if len(metas) == 0 {
			continue
		}
		idxs, qerr := faristore.TryFilterQueryEvidenceChunk(metas, sAud, inlineRevs)
		if qerr != nil {
			return nil, qerr
		}
		for _, idx := range idxs {
			cp := gen.Evidence[idx]
			cp.AccessLabels = slices.Clone(cp.AccessLabels)
			if cp.Metadata != nil {
				cp.Metadata = maps.Clone(cp.Metadata)
			}
			out = append(out, cp)
		}
	}
	return out, nil
}

func (s *Store) QueryEpisodes(audience Audience, pin string) ([]Episode, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	idxs, err := s.filterScope(len(gen.Episodes), audience, true, func(i int) faristore.QueryScopeMeta {
		ep := gen.Episodes[i]
		return faristore.QueryScopeMeta{OrigIdx: int64(i), Tenant: fariKey(ep.Tenant), Subject: fariKey(ep.Subject), Principal: fariKey(ep.Principal), Conversation: fariKey(ep.Conversation), Purpose: fariKey(ep.Purpose), Task: fariKey(ep.Task)}
	})
	if err != nil {
		return nil, err
	}
	out := make([]Episode, len(idxs))
	for i, idx := range idxs {
		cp := gen.Episodes[idx]
		cp.EvidenceIDs, cp.Authors, cp.OpenQuestions, cp.Corrections = slices.Clone(cp.EvidenceIDs), slices.Clone(cp.Authors), slices.Clone(cp.OpenQuestions), slices.Clone(cp.Corrections)
		out[i] = cp
	}
	return out, nil
}

func (s *Store) QueryRelationships(audience Audience, pin string) ([]Relationship, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	gen, err := s.checkActiveAndPinLocked(audience, pin)
	if err != nil {
		return nil, err
	}
	idxs, err := s.filterScope(len(gen.Relationships), audience, false, func(i int) faristore.QueryScopeMeta {
		r := gen.Relationships[i]
		return faristore.QueryScopeMeta{OrigIdx: int64(i), Tenant: fariKey(r.Tenant), Subject: fariKey(r.Subject), Principal: fariKey(r.Principal), Conversation: fariKey(r.Conversation), Purpose: fariKey(r.Purpose)}
	})
	if err != nil {
		return nil, err
	}
	out := make([]Relationship, len(idxs))
	for i, idx := range idxs {
		cp := gen.Relationships[idx]
		cp.EvidenceIDs, cp.HistoricalOnly = slices.Clone(cp.EvidenceIDs), true
		out[i] = cp
	}
	return out, nil
}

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
	return tupleDigest("summary-key/v1", audience.Key(), key)
}

func (s *Store) PutDerivedSummary(summary DerivedSummary) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, err := farimemory.TryCheckPutDerivedSummary(fariKey(summary.Key), toFariAudience(summary.Audience),
		fariKey(s.tenant), fariKey(s.subject), fariKey(summary.Pin), summaryMatchesRevocationsChunked(summary, s.revocations))
	if err := mapStoreVerdict(v, ErrAudienceMismatch, err); err != nil {
		return err
	}
	cp := cloneSummary(summary)
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	s.summaries[derivedSummaryMapKey(summary.Audience, summary.Key)] = cp
	return nil
}

func (s *Store) GetDerivedSummary(audience Audience, key, pin string) (DerivedSummary, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sum, ok := s.summaries[derivedSummaryMapKey(audience, key)]
	v, err := farimemory.TryCheckGetDerivedSummary(toFariAudience(audience), fariKey(s.tenant), fariKey(s.subject),
		fariKey(pin), audienceRevokedChunked(audience, s.revocations), ok, fariKey(sum.Pin), ok && summaryMatchesRevocationsChunked(sum, s.revocations))
	if err == nil && !v.Ok && v.Code == "miss" {
		return DerivedSummary{}, false, nil
	}
	if err := mapStoreVerdict(v, ErrAudienceMismatch, err); err != nil {
		return DerivedSummary{}, false, err
	}
	return cloneSummary(sum), true, nil
}

func (s *Store) Revoke(rev Revocation) error {
	dispatch, err := s.revokeAndCollect(rev)
	if err != nil {
		return err
	}
	dispatch()
	return nil
}

// revokeAndCollect validates and commits rev at the in-memory mutation boundary
// under s.mu, atomically advancing matching subscriber epochs before releasing
// s.mu. The returned dispatch closure invokes matching invalidation callbacks
// with zero store or hub locks held. Identical non-empty rev.ID retries are
// idempotent (no duplicate revocation or double revEpoch bump); conflicting
// reuse of an existing rev.ID fails closed.
func (s *Store) revokeAndCollect(rev Revocation) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := validateRevocation(s.tenant, s.subject, rev); err != nil {
		return nil, err
	}
	if rev.ID != "" {
		for _, existing := range s.revocations {
			if existing.ID == rev.ID {
				if sameRevocationScope(existing, rev) {
					return func() {}, nil
				}
				return nil, fmt.Errorf("%w: conflicting revocation id %q", ErrAudienceMismatch, rev.ID)
			}
		}
	}
	if s.revEpoch == ^uint64(0) {
		return nil, fmt.Errorf("%w: revocation epoch overflow", ErrRevoked)
	}
	if rev.RevokedAt.IsZero() {
		rev.RevokedAt = time.Now().UTC()
	} else {
		rev.RevokedAt = rev.RevokedAt.UTC()
	}
	if rev.ID == "" {
		rev.ID = tupleDigest("rev/v1", s.tenant, s.subject, rev.SourceID, rev.RecordKey, rev.EvidenceID, rev.Principal, rev.Conversation, rev.AccessLabel, strconv.FormatUint(s.revEpoch+1, 10))[:20]
	}
	polRev, err := faristore.TryRevocationPolicyRevision(s.revEpoch + 1)
	if err != nil {
		return nil, err
	}
	nextRevs := append(slices.Clone(s.revocations), rev)
	gen, hasActive := s.generations[s.activeID]
	if s.activeID != "" && hasActive {
		if err := filterGenerationRevocations(&gen, nextRevs); err != nil {
			return nil, err
		}
	}
	s.revocations, s.revEpoch, s.policyRev = nextRevs, s.revEpoch+1, polRev
	if len(s.summaries) > 0 {
		sumKeys, fRev := make([]string, 0, len(s.summaries)), toStoreRev(rev)
		var chunk []faristore.SummaryPurgeMeta
		flushPurge := func() {
			if len(chunk) == 0 {
				return
			}
			if idxs, perr := faristore.TryFilterSummariesForRevocationChunk(chunk, fRev); perr == nil {
				for _, idx := range idxs {
					delete(s.summaries, sumKeys[idx])
				}
			} else {
				for _, m := range chunk {
					if k := sumKeys[m.OrigIdx]; summaryMatchesRevocation(s.summaries[k], rev) {
						delete(s.summaries, k)
					}
				}
			}
			chunk = chunk[:0]
		}
		for k, sum := range s.summaries {
			if len(sum.SourceIDs) > 256 || len(sum.RecordKeys) > 256 || len(sum.EvidenceIDs) > 256 || len(sum.AccessLabels) > 256 {
				if summaryMatchesRevocation(sum, rev) {
					delete(s.summaries, k)
				}
				continue
			}
			sumKeys = append(sumKeys, k)
			chunk = append(chunk, faristore.SummaryPurgeMeta{
				OrigIdx: int64(len(sumKeys) - 1), Tenant: fariKey(sum.Audience.Tenant), Subject: fariKey(sum.Audience.Subject),
				Principal: fariKey(sum.Audience.Principal), Conversation: fariKey(sum.Audience.Conversation),
				Purpose: fariKey(sum.Audience.Purpose), SourceIds: fariKeys(sum.SourceIDs),
				RecordKeys: fariKeys(sum.RecordKeys), EvidenceIds: fariKeys(sum.EvidenceIDs), AccessLabels: fariKeys(sum.AccessLabels),
			})
			if len(chunk) == fariChunkSize {
				flushPurge()
			}
		}
		flushPurge()
	}
	if s.activeID != "" && hasActive {
		s.generations[s.activeID] = gen
	}
	return s.subs.prepare(matchRevocationScope(rev)), nil
}

func (s *Store) RecordForecast(f AdvisoryForecast) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, err := farimemory.TryValidateForecast(fariKey(f.ID), fariKey(f.Tenant), fariKey(f.Subject), fariKey(f.Domain), f.Observed, fariKey(s.tenant), fariKey(s.subject))
	if err := mapStoreVerdict(v, ErrInvalidForecast, err); err != nil {
		return err
	}
	cp := f
	cp.Counts, cp.Observed, cp.Promotable = slices.Clone(f.Counts), false, false
	if cp.RecordedAt.IsZero() {
		cp.RecordedAt = time.Now().UTC()
	}
	s.forecasts = append(s.forecasts, cp)
	return nil
}

func (s *Store) Forecasts(domain string) ([]AdvisoryForecast, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	domH := fariKey(domain)
	var out []AdvisoryForecast
	for start := 0; start < len(s.forecasts); start += fariChunkSize {
		end := min(start+fariChunkSize, len(s.forecasts))
		metas := make([]faristore.ForecastMeta, end-start)
		for i, f := range s.forecasts[start:end] {
			metas[i] = faristore.ForecastMeta{OrigIdx: int64(start + i), Domain: fariKey(f.Domain)}
		}
		idxs, err := faristore.TryFilterForecastsChunk(metas, domH)
		if err != nil {
			return nil, err
		}
		for _, idx := range idxs {
			cp := s.forecasts[idx]
			cp.Counts = slices.Clone(cp.Counts)
			out = append(out, cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		c, err := faristore.TryCompareForecastOrder(cmpStr(out[i].Domain, out[j].Domain), cmpStr(out[i].ID, out[j].ID))
		return err == nil && c < 0
	})
	return out, nil
}

func cloneLedger(l Ledger) Ledger {
	l.OpenDuties, l.Holds, l.PendingOperations = slices.Clone(l.OpenDuties), slices.Clone(l.Holds), slices.Clone(l.PendingOperations)
	return l
}

func cloneSummary(s DerivedSummary) DerivedSummary {
	s.SourceIDs, s.RecordKeys, s.EvidenceIDs, s.AccessLabels = slices.Clone(s.SourceIDs), slices.Clone(s.RecordKeys), slices.Clone(s.EvidenceIDs), slices.Clone(s.AccessLabels)
	return s
}
