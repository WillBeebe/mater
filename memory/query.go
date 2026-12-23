package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/WillBeebe/mater/memory/internal/farimemory"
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
	ok, err := farimemory.TryAudienceScopeMatches(farimemory.ScopeView{
		Tenant:       ev.Tenant,
		Subject:      ev.Subject,
		Principal:    ev.Principal,
		Conversation: ev.Conversation,
		Purpose:      ev.Purpose,
		Task:         ev.Task,
	}, toFariAudience(a))
	return err == nil && ok
}

func audienceRevoked(a Audience, revs []Revocation) bool {
	ok, err := farimemory.TryAudienceRevoked(toFariAudience(a), toFariRevocations(revs))
	return err != nil || ok
}

func recordMatchesRevocations(ev Evidence, revs []Revocation) bool {
	if len(revs) == 0 {
		return false
	}
	ok, err := farimemory.TryRecordMatchesRevocations(farimemory.EvidenceRevView{
		Id:           ev.ID,
		Tenant:       ev.Tenant,
		Subject:      ev.Subject,
		Principal:    ev.Principal,
		Conversation: ev.Conversation,
		Purpose:      ev.Purpose,
		SourceId:     ev.SourceID,
		RecordKey:    ev.RecordKey,
		AccessLabels: ev.AccessLabels,
	}, toFariRevocations(revs))
	return err != nil || ok
}

func summaryMatchesRevocation(sum DerivedSummary, r Revocation) bool {
	ok, err := farimemory.TrySummaryMatchesRevocation(toFariSummaryView(sum), toFariRevocation(r))
	return err != nil || ok
}

func validateRevocation(tenant, subject string, rev Revocation) error {
	res, err := farimemory.TryValidateRevocation(tenant, subject, toFariRevocation(rev))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAudienceMismatch, err)
	}
	switch res.Code {
	case "ok":
		return nil
	case "identity_mismatch":
		return fmt.Errorf("%w: revocation identity (%s,%s) != store (%s,%s)", ErrIdentityMismatch, rev.Tenant, rev.Subject, tenant, subject)
	default:
		return fmt.Errorf("%w: empty revocation selector", ErrAudienceMismatch)
	}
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
	ok, err := farimemory.TryMatchReceipt(farimemory.ReceiptInput{
		ReceiptRef: rec.Ref,
		ReceiptFor: rec.For,
		Task:       rec.Task,
		Purpose:    rec.Purpose,
	}, toFariAudience(a), headClaim)
	return err == nil && ok
}

func synthesizeFirstWake(
	gen Generation,
	ledger Ledger,
	hasLedger bool,
	a Audience,
	revs []Revocation,
	opts FirstWakeOptions,
) (FirstWakeReading, error) {
	lres, lerr := farimemory.TryValidateLedger(hasLedger, ledger.Checkpoint, ledger.Acceptance.Ref, ledger.Review.Ref)
	if lerr != nil {
		return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrInvalidLedger, lerr)
	}
	if !lres.Ok {
		if lres.Code == "receipt_collision" {
			return FirstWakeReading{}, fmt.Errorf("%w: delivery receipt cannot count as review", ErrInvalidReceipt)
		}
		return FirstWakeReading{}, fmt.Errorf("%w: missing live ledger checkpoint", ErrInvalidLedger)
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
		inputs := make([]farimemory.ClaimNodeInput, len(claimNodes))
		for i, node := range claimNodes {
			inputs[i] = farimemory.ClaimNodeInput{
				ClaimRef:   node.ClaimRef,
				Supersedes: node.Supersedes,
				Author:     node.Author,
				Build:      int64(node.Build),
			}
		}
		cv, cerr := farimemory.TryValidateCorrectionChain(inputs)
		if cerr != nil {
			return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, cerr)
		}
		if !cv.Ok {
			return FirstWakeReading{}, fmt.Errorf("%w: %s", ErrIncompleteHistory, cv.Message)
		}
		headClaim = claimNodes[len(claimNodes)-1]
		for _, node := range claimNodes {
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
