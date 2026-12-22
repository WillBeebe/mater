package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"
)

// StaticSource is a deterministic, in-memory PagedSource supporting mutable open rows
// below the cursor, fault injection, missing/inaccessible toggles, and arbitrary page sizes.
type StaticSource struct {
	mu          sync.RWMutex
	schema      string
	boundary    string
	missing     bool
	inaccess    bool
	err         error
	records     []SourceRecord
	byKey       map[string]int
	cursorMatch bool // only emit <= HighWaterSeq rows if present in cursor.OpenKeys
}

// NewStaticSource creates an in-memory PagedSource pre-populated with records.
func NewStaticSource(records ...SourceRecord) *StaticSource {
	s := &StaticSource{
		schema:      "static/v1",
		boundary:    "snapshot-0",
		byKey:       make(map[string]int),
		cursorMatch: true,
	}
	s.AddOrUpdate(records...)
	return s
}

// SetMissing controls whether ReadPage reports SourceMissing.
func (s *StaticSource) SetMissing(missing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.missing = missing
}

// SetInaccessible controls whether ReadPage reports Inaccessible.
func (s *StaticSource) SetInaccessible(inaccessible bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inaccess = inaccessible
}

// SetError injects a read error returned by ReadPage.
func (s *StaticSource) SetError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// SetBoundary sets the read boundary and schema metadata reported on pages.
func (s *StaticSource) SetBoundary(boundary, schema string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.boundary = boundary
	s.schema = schema
}

// AddOrUpdate appends new records or replaces existing ones matching RecordKey.
// Replacing an earlier row preserves its Seq so late-closure tests can close rows below cursor.
func (s *StaticSource) AddOrUpdate(records ...SourceRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range records {
		rk := effectiveRecordKey(r)
		if idx, ok := s.byKey[rk]; ok && rk != "" {
			s.records[idx] = r
		} else {
			if rk != "" {
				s.byKey[rk] = len(s.records)
			}
			s.records = append(s.records, r)
		}
	}
}

// ReadPage implements PagedSource. When priorCursor.HighWaterSeq > 0, it emits
// both rows with Seq > HighWaterSeq and open rows below cursor listed in OpenKeys.
func (s *StaticSource) ReadPage(ctx context.Context, _ SourceEntry, priorCursor PageCursor, offset int, pageSize int) (SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return SourcePage{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.err != nil {
		return SourcePage{}, s.err
	}
	if s.missing {
		return SourcePage{SourceMissing: true}, nil
	}
	if s.inaccess {
		return SourcePage{Inaccessible: true}, nil
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	openSet := make(map[string]struct{}, len(priorCursor.OpenKeys))
	for _, k := range priorCursor.OpenKeys {
		openSet[k] = struct{}{}
	}

	var matched []SourceRecord
	for _, r := range s.records {
		rk := effectiveRecordKey(r)
		if priorCursor.HighWaterSeq == 0 || r.Seq > priorCursor.HighWaterSeq {
			matched = append(matched, r)
			continue
		}
		if _, isOpen := openSet[rk]; isOpen && s.cursorMatch {
			matched = append(matched, r)
		}
	}

	// Deterministic snapshot order by Seq, RecordKey.
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Seq != matched[j].Seq {
			return matched[i].Seq < matched[j].Seq
		}
		return matched[i].RecordKey < matched[j].RecordKey
	})

	if offset >= len(matched) {
		return SourcePage{
			ReadBoundary: s.boundary,
			Schema:       s.schema,
			NextOffset:   len(matched),
			HasMore:      false,
		}, nil
	}
	end := min(len(matched), offset+pageSize)
	batch := slices.Clone(matched[offset:end])
	return SourcePage{
		Records:      batch,
		NextOffset:   end,
		HasMore:      end < len(matched),
		ReadBoundary: s.boundary,
		Schema:       s.schema,
	}, nil
}

func audienceScopeMatches(ev Evidence, a Audience) bool {
	if ev.Tenant != a.Tenant || ev.Subject != a.Subject {
		return false
	}
	if ev.Principal != a.Principal || ev.Conversation != a.Conversation {
		return false
	}
	if ev.Purpose != "" && ev.Purpose != a.Purpose {
		return false
	}
	if a.Task != "" && ev.Task != "" && ev.Task != a.Task {
		return false
	}
	return true
}

func audienceMatchesRevocation(a Audience, r Revocation) bool {
	if r.Tenant != a.Tenant || r.Subject != a.Subject {
		return false
	}
	if r.Principal != "" && r.Principal != a.Principal {
		return false
	}
	if r.Conversation != "" && r.Conversation != a.Conversation {
		return false
	}
	if r.Purpose != "" && r.Purpose != a.Purpose {
		return false
	}
	// Broad revocation applies when no narrower item selector is specified.
	return r.SourceID == "" && r.RecordKey == "" && r.EvidenceID == "" && r.AccessLabel == ""
}

func audienceRevoked(a Audience, revs []Revocation) bool {
	for _, r := range revs {
		if audienceMatchesRevocation(a, r) {
			return true
		}
	}
	return false
}

func scopePrefixMatchesRevocation(tenant, subject, principal, conversation, purpose string, r Revocation) bool {
	if r.Tenant != tenant || r.Subject != subject {
		return false
	}
	if r.Principal != "" && r.Principal != principal {
		return false
	}
	if r.Conversation != "" && r.Conversation != conversation {
		return false
	}
	if r.Purpose != "" && purpose != "" && r.Purpose != purpose {
		return false
	}
	return true
}

func recordMatchesRevocation(ev Evidence, r Revocation) bool {
	if !scopePrefixMatchesRevocation(ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, r) {
		return false
	}
	if r.SourceID != "" && r.SourceID != ev.SourceID {
		return false
	}
	if r.RecordKey != "" && r.RecordKey != ev.RecordKey {
		return false
	}
	if r.EvidenceID != "" && r.EvidenceID != ev.ID {
		return false
	}
	if r.AccessLabel != "" && !slices.Contains(ev.AccessLabels, r.AccessLabel) {
		return false
	}
	return true
}

func recordMatchesRevocations(ev Evidence, revs []Revocation) bool {
	for _, r := range revs {
		if recordMatchesRevocation(ev, r) {
			return true
		}
	}
	return false
}

func summaryMatchesRevocation(sum DerivedSummary, r Revocation) bool {
	if !scopePrefixMatchesRevocation(sum.Audience.Tenant, sum.Audience.Subject, sum.Audience.Principal, sum.Audience.Conversation, sum.Audience.Purpose, r) {
		return false
	}
	if r.SourceID == "" && r.RecordKey == "" && r.EvidenceID == "" && r.AccessLabel == "" {
		return true
	}
	if r.SourceID != "" && !slices.Contains(sum.SourceIDs, r.SourceID) {
		return false
	}
	if r.RecordKey != "" && !slices.Contains(sum.RecordKeys, r.RecordKey) {
		return false
	}
	if r.EvidenceID != "" && !slices.Contains(sum.EvidenceIDs, r.EvidenceID) {
		return false
	}
	if r.AccessLabel != "" && !slices.Contains(sum.AccessLabels, r.AccessLabel) {
		return false
	}
	return true
}

func validateRevocation(tenant, subject string, rev Revocation) error {
	if rev.Tenant != tenant || rev.Subject != subject {
		return fmt.Errorf("%w: revocation identity (%s,%s) != store (%s,%s)", ErrIdentityMismatch, rev.Tenant, rev.Subject, tenant, subject)
	}
	if rev.SourceID == "" && rev.RecordKey == "" && rev.EvidenceID == "" &&
		rev.Principal == "" && rev.Conversation == "" && rev.Purpose == "" && rev.AccessLabel == "" {
		return fmt.Errorf("%w: empty revocation selector", ErrAudienceMismatch)
	}
	return nil
}

func filterGenerationRevocations(gen *Generation, revs []Revocation) {
	if gen == nil || len(revs) == 0 {
		return
	}
	var keptEv []Evidence
	keptIDs := make(map[string]struct{}, len(gen.Evidence))
	for _, ev := range gen.Evidence {
		if recordMatchesRevocations(ev, revs) {
			continue
		}
		keptEv = append(keptEv, ev)
		keptIDs[ev.ID] = struct{}{}
	}
	if len(keptEv) == len(gen.Evidence) {
		return
	}
	gen.Evidence = keptEv
	gen.Corrections = buildCorrections(keptEv)

	var keptRels []Relationship
	for _, rel := range gen.Relationships {
		var survivors []string
		for _, eid := range rel.EvidenceIDs {
			if _, ok := keptIDs[eid]; ok {
				survivors = append(survivors, eid)
			}
		}
		if len(survivors) > 0 {
			rel.EvidenceIDs = survivors
			keptRels = append(keptRels, rel)
		}
	}
	gen.Relationships = keptRels
	gen.Episodes = buildEpisodes(keptEv, gen.Corrections)
	gen.Report.CorpusSize = len(keptEv)
}

func matchReceipt(rec Receipt, a Audience, headClaim string) bool {
	if rec.Ref == "" || headClaim == "" || rec.For != headClaim {
		return false
	}
	if rec.Task != "" && a.Task != "" && rec.Task != a.Task {
		return false
	}
	if rec.Purpose != "" && rec.Purpose != a.Purpose {
		return false
	}
	return true
}

func synthesizeFirstWake(
	gen Generation,
	ledger Ledger,
	hasLedger bool,
	a Audience,
	revs []Revocation,
	opts FirstWakeOptions,
) (FirstWakeReading, error) {
	if !hasLedger || ledger.Checkpoint == "" {
		return FirstWakeReading{}, fmt.Errorf("%w: missing live ledger checkpoint", ErrInvalidLedger)
	}
	if ledger.Acceptance.Ref != "" && ledger.Acceptance.Ref == ledger.Review.Ref {
		return FirstWakeReading{}, fmt.Errorf("%w: delivery receipt cannot count as review", ErrInvalidReceipt)
	}
	if audienceRevoked(a, revs) {
		return FirstWakeReading{}, ErrRevoked
	}

	var scoped []Evidence
	for _, ev := range gen.Evidence {
		if audienceScopeMatches(ev, a) && !recordMatchesRevocations(ev, revs) {
			scoped = append(scoped, ev)
		}
	}

	// Separate claims into ordered correction chain if present; verify linear chain without forks/gaps/cycles.
	var claimNodes []Evidence
	var nonClaimExcerpts []AttributedExcerpt
	var disagreement []AttributedExcerpt
	var vetoes []string
	var openQuestions []string
	vetoSet := make(map[string]struct{})
	qSet := make(map[string]struct{})

	for _, ev := range scoped {
		if ev.Veto {
			vmsg := ev.VetoReason
			if vmsg == "" {
				vmsg = fmt.Sprintf("veto by %s (%s): %s", ev.Author, ev.RecordKey, ev.Body)
			}
			if _, ok := vetoSet[vmsg]; !ok {
				vetoSet[vmsg] = struct{}{}
				vetoes = append(vetoes, vmsg)
			}
		}
		if ev.OpenQuestion != "" {
			if _, ok := qSet[ev.OpenQuestion]; !ok {
				qSet[ev.OpenQuestion] = struct{}{}
				openQuestions = append(openQuestions, ev.OpenQuestion)
			}
		}
		ex := AttributedExcerpt{
			EvidenceID:  ev.ID,
			RecordKey:   ev.RecordKey,
			Author:      ev.Author,
			Attribution: ev.Attribution,
			Body:        ev.Body,
			Build:       ev.Build,
			ClaimRef:    ev.ClaimRef,
			Veto:        ev.Veto,
			VetoReason:  ev.VetoReason,
		}
		if ev.ClaimRef != "" {
			claimNodes = append(claimNodes, ev)
		} else {
			if ev.Verdict == "disputed" || ev.Verdict == "disagree" {
				disagreement = append(disagreement, ex)
			} else {
				nonClaimExcerpts = append(nonClaimExcerpts, ex)
			}
		}
	}

	sort.Slice(claimNodes, func(i, j int) bool {
		if claimNodes[i].Build != claimNodes[j].Build {
			return claimNodes[i].Build < claimNodes[j].Build
		}
		if claimNodes[i].Seq != claimNodes[j].Seq {
			return claimNodes[i].Seq < claimNodes[j].Seq
		}
		return claimNodes[i].ClaimRef < claimNodes[j].ClaimRef
	})

	var headClaim Evidence
	var corrections []Correction
	if len(claimNodes) > 0 {
		seenRefs := make(map[string]struct{}, len(claimNodes))
		for _, node := range claimNodes {
			if node.ClaimRef == "" || node.Author == "" || node.Build < 1 {
				return FirstWakeReading{}, fmt.Errorf("%w: claim missing ref, author, or build", ErrIncompleteHistory)
			}
			if _, dup := seenRefs[node.ClaimRef]; dup {
				return FirstWakeReading{}, fmt.Errorf("%w: duplicate claim %q", ErrIncompleteHistory, node.ClaimRef)
			}
			if node.Supersedes != headClaim.ClaimRef {
				return FirstWakeReading{}, fmt.Errorf("%w: expected supersedes %q, got %q", ErrIncompleteHistory, headClaim.ClaimRef, node.Supersedes)
			}
			seenRefs[node.ClaimRef] = struct{}{}
			headClaim = node
			if node.Supersedes != "" || len(claimNodes) > 1 {
				corrections = append(corrections, Correction{
					ID:           tupleDigest("corr/v1", node.ID, node.ClaimRef, node.Supersedes),
					Tenant:       node.Tenant,
					Subject:      node.Subject,
					Principal:    node.Principal,
					Conversation: node.Conversation,
					Purpose:      node.Purpose,
					Task:         node.Task,
					ClaimRef:     node.ClaimRef,
					Supersedes:   node.Supersedes,
					Grounds:      node.CorrectionGround,
					Author:       node.Author,
					Attribution:  node.Attribution,
					Build:        node.Build,
					EvidenceID:   node.ID,
					RecordedAt:   node.EventTime,
				})
			}
		}
	}

	sort.Strings(vetoes)
	sort.Strings(openQuestions)

	reading := FirstWakeReading{
		Audience:          a,
		GenerationID:      gen.ID,
		Pin:               gen.Pin,
		PolicyRevision:    gen.PolicyRevision,
		Checkpoint:        ledger.Checkpoint,
		OpenDuty:          ledger.OpenDuty,
		OpenDuties:        slices.Clone(ledger.OpenDuties),
		Holds:             slices.Clone(ledger.Holds),
		PendingOperations: slices.Clone(ledger.PendingOperations),
		Build:             headClaim.Build,
		Claim:             headClaim.ClaimRef,
		Author:            headClaim.Author,
		Supersedes:        headClaim.Supersedes,
		Corrections:       corrections,
		Vetoes:            vetoes,
		Acceptance:        "unknown",
		Review:            "unknown",
	}

	if matchReceipt(ledger.Acceptance, a, headClaim.ClaimRef) {
		reading.Acceptance = "confirmed"
		reading.AcceptanceRef = ledger.Acceptance.Ref
	}
	if matchReceipt(ledger.Review, a, headClaim.ClaimRef) {
		reading.Review = "verified"
		reading.ReviewRef = ledger.Review.Ref
	}

	// Mandatory core cannot be clipped to meet budget (live duties, holds, pending ops, vetoes, corrections).
	coreSize := measureReadingBytes(reading)
	if opts.MaxBytes > 0 && coreSize > opts.MaxBytes {
		return FirstWakeReading{}, fmt.Errorf("%w: mandatory wake items (%d bytes) exceed limit (%d bytes)", ErrBudgetExceeded, coreSize, opts.MaxBytes)
	}
	if opts.MaxItems > 0 && len(corrections) > opts.MaxItems {
		return FirstWakeReading{}, fmt.Errorf("%w: mandatory corrections (%d) exceed item limit (%d)", ErrBudgetExceeded, len(corrections), opts.MaxItems)
	}

	itemCount := len(corrections)
	fits := func(cand FirstWakeReading) bool {
		if opts.MaxItems > 0 && itemCount+len(cand.Excerpts)+len(cand.Disagreement)+len(cand.OpenQuestions) > opts.MaxItems {
			return false
		}
		if opts.MaxBytes > 0 {
			return measureReadingBytes(cand) <= opts.MaxBytes
		}
		return true
	}

	// Check whether all optional context fits intact without setting TruncatedOptional.
	allCand := reading
	allCand.Disagreement = slices.Clone(disagreement)
	allCand.Excerpts = slices.Clone(nonClaimExcerpts)
	allCand.OpenQuestions = slices.Clone(openQuestions)
	if fits(allCand) {
		allCand.ByteSize = measureReadingBytes(allCand)
		return allCand, nil
	}

	// At least one optional item must be omitted, so reserve TruncatedOptional: true before greedy fitting.
	reading.TruncatedOptional = true
	if opts.MaxBytes > 0 {
		if truncCoreSize := measureReadingBytes(reading); truncCoreSize > opts.MaxBytes {
			return FirstWakeReading{}, fmt.Errorf("%w: mandatory wake items (%d bytes) exceed limit (%d bytes)", ErrBudgetExceeded, truncCoreSize, opts.MaxBytes)
		}
	}

	// Append optional context in priority order: attributed disagreement, excerpts, open questions.
	for _, ex := range disagreement {
		cand := reading
		cand.Disagreement = append(slices.Clone(reading.Disagreement), ex)
		if fits(cand) {
			reading = cand
		}
	}
	for _, ex := range nonClaimExcerpts {
		cand := reading
		cand.Excerpts = append(slices.Clone(reading.Excerpts), ex)
		if fits(cand) {
			reading = cand
		}
	}
	for _, q := range openQuestions {
		cand := reading
		cand.OpenQuestions = append(slices.Clone(reading.OpenQuestions), q)
		if fits(cand) {
			reading = cand
		}
	}

	reading.ByteSize = measureReadingBytes(reading)
	if opts.MaxBytes > 0 && reading.ByteSize > opts.MaxBytes {
		return FirstWakeReading{}, fmt.Errorf("%w: wake payload (%d bytes) exceeds limit (%d bytes)", ErrBudgetExceeded, reading.ByteSize, opts.MaxBytes)
	}
	return reading, nil
}

func measureReadingBytes(r FirstWakeReading) int {
	r.ByteSize = 0
	b, _ := json.Marshal(r)
	size := len(b)
	for {
		r.ByteSize = size
		b2, _ := json.Marshal(r)
		if len(b2) == size {
			return size
		}
		size = len(b2)
	}
}
