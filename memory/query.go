package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/WillBeebe/mater/memory/internal/farimemory"
	"github.com/WillBeebe/mater/memory/internal/fariquery"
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
	cursorMatch bool
}

// NewStaticSource creates an in-memory PagedSource pre-populated with records.
func NewStaticSource(records ...SourceRecord) *StaticSource {
	s := &StaticSource{schema: "static/v1", boundary: "snapshot-0", byKey: make(map[string]int), cursorMatch: true}
	s.AddOrUpdate(records...)
	return s
}

func (s *StaticSource) SetMissing(missing bool)    { s.mu.Lock(); s.missing = missing; s.mu.Unlock() }
func (s *StaticSource) SetInaccessible(inacc bool) { s.mu.Lock(); s.inaccess = inacc; s.mu.Unlock() }
func (s *StaticSource) SetError(err error)         { s.mu.Lock(); s.err = err; s.mu.Unlock() }
func (s *StaticSource) SetBoundary(boundary, sc string) {
	s.mu.Lock()
	s.boundary, s.schema = boundary, sc
	s.mu.Unlock()
}

// AddOrUpdate appends new records or replaces existing ones matching RecordKey.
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

// ReadPage implements PagedSource without corpus or key-length caps.
func (s *StaticSource) ReadPage(ctx context.Context, _ SourceEntry, priorCursor PageCursor, offset int, pageSize int) (SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return SourcePage{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta, err := fariquery.TryEvalStaticReadMeta(s.err != nil, s.missing, s.inaccess, int64(pageSize), defaultPageSize)
	if err != nil {
		return SourcePage{}, err
	}
	switch meta.Status {
	case "error":
		return SourcePage{}, s.err
	case "missing":
		return SourcePage{SourceMissing: true}, nil
	case "inaccessible":
		return SourcePage{Inaccessible: true}, nil
	}
	openSet := make(map[string]struct{}, len(priorCursor.OpenKeys))
	for _, k := range priorCursor.OpenKeys {
		openSet[k] = struct{}{}
	}
	var matched []SourceRecord
	for start := 0; start < len(s.records); start += fariChunkSize {
		end := min(start+fariChunkSize, len(s.records))
		chunk := make([]fariquery.StaticRecordMeta, end-start)
		for i, r := range s.records[start:end] {
			_, inOpen := openSet[effectiveRecordKey(r)]
			chunk[i] = fariquery.StaticRecordMeta{OrigIdx: int64(start + i), Seq: r.Seq, InOpenSet: inOpen}
		}
		idxs, ferr := fariquery.TryFilterStaticRecordsChunk(chunk, priorCursor.HighWaterSeq, s.cursorMatch)
		if ferr != nil {
			return SourcePage{}, ferr
		}
		for _, idx := range idxs {
			matched = append(matched, s.records[idx])
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		c, cerr := fariquery.TryCompareStaticRecord(matched[i].Seq, matched[j].Seq, cmpStr(matched[i].RecordKey, matched[j].RecordKey))
		return cerr == nil && c < 0
	})
	win, werr := fariquery.TryComputePageWindow(int64(len(matched)), int64(offset), meta.EffPageSize)
	if werr != nil {
		return SourcePage{}, werr
	}
	return SourcePage{
		Records: slices.Clone(matched[win.StartIdx:win.EndIdx]), NextOffset: int(win.NextOffset),
		HasMore: win.HasMore, ReadBoundary: s.boundary, Schema: s.schema,
	}, nil
}

func labelChunks(labels []string) [][]string {
	if len(labels) <= 128 {
		return [][]string{fariKeys(labels)}
	}
	var out [][]string
	for i := 0; i < len(labels); i += 128 {
		out = append(out, fariKeys(labels[i:min(i+128, len(labels))]))
	}
	return out
}

func audienceRevokedChunked(a Audience, revs []Revocation) bool {
	fa := toFariAudience(a)
	for start := 0; start < len(revs); start += fariChunkSize {
		if ok, err := farimemory.TryAudienceRevokedChunk(fa, toFariRevocations(revs[start:min(start+fariChunkSize, len(revs))])); err != nil || ok {
			return true
		}
	}
	return false
}

func recordMatchesRevocations(ev Evidence, revs []Revocation) bool {
	if len(revs) == 0 {
		return false
	}
	lChunks := labelChunks(ev.AccessLabels)
	for rStart := 0; rStart < len(revs); rStart += fariChunkSize {
		rChunk := toFariRevocations(revs[rStart:min(rStart+fariChunkSize, len(revs))])
		for _, lc := range lChunks {
			if ok, err := farimemory.TryRecordMatchesRevocations(farimemory.EvidenceRevView{
				Id: fariKey(ev.ID), Tenant: fariKey(ev.Tenant), Subject: fariKey(ev.Subject),
				Principal: fariKey(ev.Principal), Conversation: fariKey(ev.Conversation), Purpose: fariKey(ev.Purpose),
				SourceId: fariKey(ev.SourceID), RecordKey: fariKey(ev.RecordKey), AccessLabels: lc,
			}, rChunk); err != nil || ok {
				return true
			}
		}
	}
	return false
}

func summaryMatchesRevocation(sum DerivedSummary, r Revocation) bool {
	ok, err := farimemory.TrySummaryMatchesRevocation(toFariSummaryViewForRev(sum, r), toFariRevocation(r))
	return err != nil || ok
}

func summaryMatchesRevocationsChunked(sum DerivedSummary, revs []Revocation) bool {
	if len(revs) == 0 {
		return false
	}
	if len(sum.SourceIDs) <= 256 && len(sum.RecordKeys) <= 256 && len(sum.EvidenceIDs) <= 256 && len(sum.AccessLabels) <= 256 {
		sv := toFariSummaryView(sum)
		for start := 0; start < len(revs); start += fariChunkSize {
			if ok, err := farimemory.TrySummaryMatchesRevocationsChunk(sv, toFariRevocations(revs[start:min(start+fariChunkSize, len(revs))])); err != nil || ok {
				return true
			}
		}
		return false
	}
	for _, r := range revs {
		if summaryMatchesRevocation(sum, r) {
			return true
		}
	}
	return false
}

func validateRevocation(tenant, subject string, rev Revocation) error {
	res, err := farimemory.TryValidateRevocation(fariKey(tenant), fariKey(subject), toFariRevocation(rev))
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

func toQueryAudience(a Audience) fariquery.AudienceInput {
	return fariquery.AudienceInput{
		Tenant: fariKey(a.Tenant), Subject: fariKey(a.Subject), Principal: fariKey(a.Principal),
		Conversation: fariKey(a.Conversation), Purpose: fariKey(a.Purpose), Task: fariKey(a.Task),
	}
}

func toQueryRevs(revs []Revocation) []fariquery.RevocationInput {
	if len(revs) == 0 {
		return nil
	}
	out := make([]fariquery.RevocationInput, len(revs))
	for i, r := range revs {
		out[i] = fariquery.RevocationInput{
			Tenant: fariKey(r.Tenant), Subject: fariKey(r.Subject), Principal: fariKey(r.Principal),
			Conversation: fariKey(r.Conversation), Purpose: fariKey(r.Purpose), SourceId: fariKey(r.SourceID),
			RecordKey: fariKey(r.RecordKey), EvidenceId: fariKey(r.EvidenceID), AccessLabel: fariKey(r.AccessLabel),
		}
	}
	return out
}

func toQueryRevEv(origIdx int, ev Evidence, labels []string) fariquery.RevFilterEvInput {
	return fariquery.RevFilterEvInput{
		OrigIdx: int64(origIdx), Id: fariKey(ev.ID), Tenant: fariKey(ev.Tenant), Subject: fariKey(ev.Subject),
		Principal: fariKey(ev.Principal), Conversation: fariKey(ev.Conversation), Purpose: fariKey(ev.Purpose),
		SourceId: fariKey(ev.SourceID), RecordKey: fariKey(ev.RecordKey), AccessLabels: labels,
	}
}

func filterEvIndicesByRevocations(evs []Evidence, active []int, revs []Revocation) ([]int, map[string]struct{}) {
	qRevs, revokedIDs := toQueryRevs(revs), make(map[string]struct{})
	for rStart := 0; rStart < len(qRevs); rStart += fariChunkSize {
		rEnd := min(rStart+fariChunkSize, len(qRevs))
		revChunk, rawRevChunk := qRevs[rStart:rEnd], revs[rStart:rEnd]
		nextActive := make([]int, 0, len(active))
		for eStart := 0; eStart < len(active); eStart += fariChunkSize {
			var evChunk []fariquery.RevFilterEvInput
			for _, orig := range active[eStart:min(eStart+fariChunkSize, len(active))] {
				ev := evs[orig]
				if len(ev.AccessLabels) > 128 {
					if recordMatchesRevocations(ev, rawRevChunk) {
						revokedIDs[ev.ID] = struct{}{}
					} else {
						nextActive = append(nextActive, orig)
					}
					continue
				}
				evChunk = append(evChunk, toQueryRevEv(orig, ev, fariKeys(ev.AccessLabels)))
			}
			if len(evChunk) == 0 {
				continue
			}
			out, err := fariquery.TryFilterEvRevocationsChunk(evChunk, revChunk)
			if err != nil {
				for _, item := range evChunk {
					orig := int(item.OrigIdx)
					if recordMatchesRevocations(evs[orig], rawRevChunk) {
						revokedIDs[evs[orig].ID] = struct{}{}
					} else {
						nextActive = append(nextActive, orig)
					}
				}
				continue
			}
			for _, idx := range out.KeptIndices {
				nextActive = append(nextActive, int(idx))
			}
			for _, idx := range out.RevokedIndices {
				revokedIDs[evs[idx].ID] = struct{}{}
			}
		}
		active = nextActive
	}
	return active, revokedIDs
}

func seqIndices(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func filterGenerationRevocations(gen *Generation, revs []Revocation) error {
	if gen == nil || len(revs) == 0 {
		return nil
	}
	active, revokedIDs := filterEvIndicesByRevocations(gen.Evidence, seqIndices(len(gen.Evidence)), revs)
	if len(revokedIDs) == 0 {
		return nil
	}
	keptEv := make([]Evidence, len(active))
	for i, orig := range active {
		keptEv[i] = gen.Evidence[orig]
	}
	corrs, err := buildCorrections(keptEv)
	if err != nil {
		return err
	}
	var keptRels []Relationship
	for _, rel := range gen.Relationships {
		var survivors []string
		for start := 0; start < len(rel.EvidenceIDs); start += fariChunkSize {
			end := min(start+fariChunkSize, len(rel.EvidenceIDs))
			flags := make([]fariquery.RelEvFlag, end-start)
			for j, eid := range rel.EvidenceIDs[start:end] {
				_, isRev := revokedIDs[eid]
				flags[j] = fariquery.RelEvFlag{OrigIdx: int64(start + j), Revoked: isRev}
			}
			idxs, rerr := fariquery.TryFilterRelEvChunk(flags)
			if rerr != nil {
				return rerr
			}
			for _, idx := range idxs {
				survivors = append(survivors, rel.EvidenceIDs[idx])
			}
		}
		if len(survivors) > 0 {
			rel.EvidenceIDs = survivors
			keptRels = append(keptRels, rel)
		}
	}
	eps, err := buildEpisodes(keptEv, corrs)
	if err != nil {
		return err
	}
	gen.Evidence, gen.Corrections, gen.Relationships, gen.Episodes = keptEv, corrs, keptRels, eps
	gen.Report.CorpusSize = len(keptEv)
	return nil
}

func attributedExcerptFrom(ev Evidence) AttributedExcerpt {
	return AttributedExcerpt{
		EvidenceID: ev.ID, RecordKey: ev.RecordKey, Author: ev.Author, Attribution: ev.Attribution,
		Body: ev.Body, Build: ev.Build, ClaimRef: ev.ClaimRef, Veto: ev.Veto, VetoReason: ev.VetoReason,
	}
}

func formatVetoMsg(ev Evidence) string {
	if ev.VetoReason != "" {
		return ev.VetoReason
	}
	return fmt.Sprintf("veto by %s (%s): %s", ev.Author, ev.RecordKey, ev.Body)
}

func collectWakeIdx(dst *[]int, xs []int64) {
	for _, idx := range xs {
		*dst = append(*dst, int(idx))
	}
}

func collectUniqueSorted(xs []int, overflow bool, evs []Evidence, get func(Evidence) string) []string {
	if len(xs) == 0 {
		return nil
	}
	out := make([]string, len(xs))
	for i, idx := range xs {
		out[i] = get(evs[idx])
	}
	sort.Strings(out)
	if overflow {
		out = slices.Compact(out)
	}
	return out
}

func synthesizeFirstWake(gen Generation, ledger Ledger, hasLedger bool, a Audience, revs []Revocation, opts FirstWakeOptions) (FirstWakeReading, error) {
	hdr, err := fariquery.TryCheckWakeHeader(hasLedger, fariKey(ledger.Checkpoint), fariKey(ledger.Acceptance.Ref), fariKey(ledger.Review.Ref))
	if err != nil {
		return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, err)
	}
	if !hdr.Ok {
		if hdr.ErrorKind == "receipt_collision" {
			return FirstWakeReading{}, fmt.Errorf("%w: %s", ErrInvalidReceipt, hdr.ErrorMsg)
		}
		return FirstWakeReading{}, fmt.Errorf("%w: %s", ErrInvalidLedger, hdr.ErrorMsg)
	}
	qAud, qRevs := toQueryAudience(a), toQueryRevs(revs)
	for rStart := 0; rStart < len(qRevs); rStart += fariChunkSize {
		if revoked, rerr := fariquery.TryWakeAudienceRevokedChunk(qAud, qRevs[rStart:min(rStart+fariChunkSize, len(qRevs))]); rerr != nil || revoked {
			return FirstWakeReading{}, ErrRevoked
		}
	}
	active, inlineRevs := seqIndices(len(gen.Evidence)), qRevs
	if len(qRevs) > fariChunkSize {
		active, _ = filterEvIndicesByRevocations(gen.Evidence, active, revs)
		inlineRevs = nil
	}
	dedup, err := fariquery.TryInitWakeDedup()
	if err != nil {
		return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, err)
	}
	var claimIdxs, disIdxs, exIdxs, vetoIdxs, qIdxs []int
	for start := 0; start < len(active); start += fariChunkSize {
		var chunk []fariquery.WakeEvClassifyInput
		for _, orig := range active[start:min(start+fariChunkSize, len(active))] {
			ev, labels := gen.Evidence[orig], fariKeys(gen.Evidence[orig].AccessLabels)
			if len(ev.AccessLabels) > 128 {
				if len(inlineRevs) > 0 && recordMatchesRevocations(ev, revs) {
					continue
				}
				labels = nil
			}
			vHash := ""
			if ev.Veto {
				vHash = fariKey(formatVetoMsg(ev))
			}
			chunk = append(chunk, fariquery.WakeEvClassifyInput{
				Ev: toQueryRevEv(orig, ev, labels), Task: fariKey(ev.Task), HasClaimRef: ev.ClaimRef != "",
				Verdict: clampEnum(ev.Verdict), Veto: ev.Veto, VetoMsgHash: vHash, QuestionHash: fariKey(ev.OpenQuestion),
			})
		}
		if len(chunk) == 0 {
			continue
		}
		out, cerr := fariquery.TryClassifyWakeChunk(chunk, qAud, inlineRevs, dedup)
		if cerr != nil {
			return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, cerr)
		}
		dedup = out.Dedup
		collectWakeIdx(&claimIdxs, out.ClaimIndices)
		collectWakeIdx(&disIdxs, out.DisagreementIndices)
		collectWakeIdx(&exIdxs, out.ExcerptIndices)
		collectWakeIdx(&vetoIdxs, out.VetoIndices)
		collectWakeIdx(&qIdxs, out.QuestionIndices)
	}

	sort.Slice(claimIdxs, func(i, j int) bool {
		aEv, bEv := gen.Evidence[claimIdxs[i]], gen.Evidence[claimIdxs[j]]
		c, cerr := fariquery.TryCompareClaimNodeOrder(int64(aEv.Build), int64(bEv.Build), aEv.Seq, bEv.Seq, cmpStr(aEv.ClaimRef, bEv.ClaimRef))
		return cerr == nil && c < 0
	})
	var headClaim Evidence
	var corrections []Correction
	if len(claimIdxs) > 0 {
		seenClaims, prevClaimH := make(map[string]struct{}, len(claimIdxs)), ""
		for start := 0; start < len(claimIdxs); start += fariChunkSize {
			end := min(start+fariChunkSize, len(claimIdxs))
			steps := make([]fariquery.ClaimChainStepInput, end-start)
			for i, idx := range claimIdxs[start:end] {
				node := gen.Evidence[idx]
				_, dup := seenClaims[node.ClaimRef]
				steps[i] = fariquery.ClaimChainStepInput{
					ClaimRef: fariKey(node.ClaimRef), Supersedes: fariKey(node.Supersedes),
					HasAuthor: node.Author != "", Build: int64(node.Build), DupSeen: dup,
				}
			}
			cc, cerr := fariquery.TryValidateClaimChainChunk(prevClaimH, steps)
			if cerr != nil {
				return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, cerr)
			}
			if !cc.Ok {
				return FirstWakeReading{}, fmt.Errorf("%w: %s", ErrIncompleteHistory, cc.ErrorMsg)
			}
			prevClaimH = cc.LastClaim
			for _, idx := range claimIdxs[start:end] {
				seenClaims[gen.Evidence[idx].ClaimRef] = struct{}{}
			}
		}
		headClaim = gen.Evidence[claimIdxs[len(claimIdxs)-1]]
		for _, idx := range claimIdxs {
			node := gen.Evidence[idx]
			if node.Supersedes != "" || len(claimIdxs) > 1 {
				corrections = append(corrections, Correction{
					ID: tupleDigest("corr/v1", node.ID, node.ClaimRef, node.Supersedes), Tenant: node.Tenant, Subject: node.Subject,
					Principal: node.Principal, Conversation: node.Conversation, Purpose: node.Purpose, Task: node.Task,
					ClaimRef: node.ClaimRef, Supersedes: node.Supersedes, Grounds: node.CorrectionGround,
					Author: node.Author, Attribution: node.Attribution, Build: node.Build, EvidenceID: node.ID, RecordedAt: node.EventTime,
				})
			}
		}
	}

	vetoes := collectUniqueSorted(vetoIdxs, dedup.VetoOverflow, gen.Evidence, formatVetoMsg)
	openQuestions := collectUniqueSorted(qIdxs, dedup.QOverflow, gen.Evidence, func(ev Evidence) string { return ev.OpenQuestion })

	disagreement := make([]AttributedExcerpt, len(disIdxs))
	for i, idx := range disIdxs {
		disagreement[i] = attributedExcerptFrom(gen.Evidence[idx])
	}
	nonClaimExcerpts := make([]AttributedExcerpt, len(exIdxs))
	for i, idx := range exIdxs {
		nonClaimExcerpts[i] = attributedExcerptFrom(gen.Evidence[idx])
	}
	rcOut, rerr := fariquery.TryEvalWakeReceipts(
		fariquery.ReceiptInput{ReceiptRef: fariKey(ledger.Acceptance.Ref), ReceiptFor: fariKey(ledger.Acceptance.For), Task: fariKey(ledger.Acceptance.Task), Purpose: fariKey(ledger.Acceptance.Purpose)},
		fariquery.ReceiptInput{ReceiptRef: fariKey(ledger.Review.Ref), ReceiptFor: fariKey(ledger.Review.For), Task: fariKey(ledger.Review.Task), Purpose: fariKey(ledger.Review.Purpose)},
		qAud, fariKey(headClaim.ClaimRef),
	)
	if rerr != nil {
		return FirstWakeReading{}, fmt.Errorf("%w: %v", ErrIncompleteHistory, rerr)
	}
	reading := FirstWakeReading{
		Audience: a, GenerationID: gen.ID, Pin: gen.Pin, PolicyRevision: gen.PolicyRevision,
		Checkpoint: ledger.Checkpoint, OpenDuty: ledger.OpenDuty, OpenDuties: slices.Clone(ledger.OpenDuties),
		Holds: slices.Clone(ledger.Holds), PendingOperations: slices.Clone(ledger.PendingOperations),
		Build: headClaim.Build, Claim: headClaim.ClaimRef, Author: headClaim.Author, Supersedes: headClaim.Supersedes,
		Corrections: corrections, Vetoes: vetoes, Acceptance: rcOut.AcceptanceStatus, Review: rcOut.ReviewStatus,
	}
	if rcOut.AcceptanceStatus == "confirmed" {
		reading.AcceptanceRef = ledger.Acceptance.Ref
	}
	if rcOut.ReviewStatus == "verified" {
		reading.ReviewRef = ledger.Review.Ref
	}
	coreSize := measureReadingBytes(reading)
	if fit, ferr := fariquery.TryCheckWakeFit(int64(coreSize), int64(opts.MaxBytes), int64(len(corrections)), int64(opts.MaxItems)); ferr != nil || !fit {
		return FirstWakeReading{}, fmt.Errorf("%w: mandatory wake items (%d bytes / %d items) exceed limit (%d / %d)", ErrBudgetExceeded, coreSize, len(corrections), opts.MaxBytes, opts.MaxItems)
	}
	fits := func(cand FirstWakeReading) bool {
		n := len(corrections) + len(cand.Excerpts) + len(cand.Disagreement) + len(cand.OpenQuestions)
		ok, ferr := fariquery.TryCheckWakeFit(int64(measureReadingBytes(cand)), int64(opts.MaxBytes), int64(n), int64(opts.MaxItems))
		return ferr == nil && ok
	}
	allCand := reading
	allCand.Disagreement, allCand.Excerpts, allCand.OpenQuestions = slices.Clone(disagreement), slices.Clone(nonClaimExcerpts), slices.Clone(openQuestions)
	if fits(allCand) {
		allCand.ByteSize = measureReadingBytes(allCand)
		return allCand, nil
	}
	reading.TruncatedOptional = true
	if fit, ferr := fariquery.TryCheckWakeFit(int64(measureReadingBytes(reading)), int64(opts.MaxBytes), 0, 0); ferr != nil || !fit {
		return FirstWakeReading{}, fmt.Errorf("%w: mandatory wake items exceed byte limit %d", ErrBudgetExceeded, opts.MaxBytes)
	}
	for _, ex := range disagreement {
		reading.Disagreement = append(reading.Disagreement, ex)
		if !fits(reading) {
			reading.Disagreement = reading.Disagreement[:len(reading.Disagreement)-1]
		}
	}
	for _, ex := range nonClaimExcerpts {
		reading.Excerpts = append(reading.Excerpts, ex)
		if !fits(reading) {
			reading.Excerpts = reading.Excerpts[:len(reading.Excerpts)-1]
		}
	}
	for _, q := range openQuestions {
		reading.OpenQuestions = append(reading.OpenQuestions, q)
		if !fits(reading) {
			reading.OpenQuestions = reading.OpenQuestions[:len(reading.OpenQuestions)-1]
		}
	}
	reading.ByteSize = measureReadingBytes(reading)
	if fit, ferr := fariquery.TryCheckWakeFit(int64(reading.ByteSize), int64(opts.MaxBytes), 0, 0); ferr != nil || !fit {
		return FirstWakeReading{}, fmt.Errorf("%w: wake payload (%d bytes) exceeds limit (%d bytes)", ErrBudgetExceeded, reading.ByteSize, opts.MaxBytes)
	}
	return reading, nil
}

func measureReadingBytes(r FirstWakeReading) int {
	r.ByteSize = 0
	b, _ := json.Marshal(r)
	for size := len(b); ; {
		r.ByteSize = size
		if b2, _ := json.Marshal(r); len(b2) == size {
			return size
		} else {
			size = len(b2)
		}
	}
}
