package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/mater/memory/internal/faribuilder"
	"github.com/WillBeebe/mater/memory/internal/farimemory"
)

const (
	defaultPageSize    = 64
	fariChunkSize      = 256
	maxCachedGenStates = 4096
)

var maxLegacyScanPages = defaultMaxSnapshotPages

type candidate struct {
	ev       Evidence
	relKind  string
	relTo    string
	srcIdx   int
	entryKey string
	carried  bool
}

type sourceRecKey struct {
	sourceKey string
	recKey    string
}

type candRevHashes struct {
	tenantH       string
	subjectH      string
	principalH    string
	convH         string
	purposeH      string
	sourceIDH     string
	recKeyH       string
	evidenceIDH   string
	accessLabelHs []string
}

type retainedCandMeta struct {
	sourceKey  string
	entryKey   string
	recKey     string
	groupKey   string
	candDigest string
	rev        candRevHashes
}

type retainedSourceMeta struct {
	mode  SourceMode
	epoch string
	role  SourceRole
}

type genBuildState struct {
	candidates     map[sourceRecKey]retainedCandMeta
	shadowedGroups map[string]bool
	winners        map[string]sourceRecKey
	sources        map[string]retainedSourceMeta
}

var genStateStore = struct {
	mu    sync.RWMutex
	byKey map[string]genBuildState
	order []string
}{
	byKey: make(map[string]genBuildState),
}

func genStateKey(g Generation) string {
	b, _ := json.Marshal(struct {
		ID, Pin, Tenant, Subject, Policy string
		Seq                              uint64
		Created                          int64
		T, I, E, D, Q                    int
		Sources                          []SourceCoverage
	}{
		g.ID, g.Pin, g.Tenant, g.Subject, g.PolicyRevision,
		g.Sequence, g.CreatedAt.UTC().UnixNano(),
		g.Report.Total, g.Report.Indexed, g.Report.Excluded, g.Report.Duplicates, g.Report.Quarantined,
		g.Report.Sources,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func cloneGenBuildState(st genBuildState) genBuildState {
	cands := make(map[sourceRecKey]retainedCandMeta, len(st.candidates))
	for k, v := range st.candidates {
		v.rev.accessLabelHs = slices.Clone(v.rev.accessLabelHs)
		cands[k] = v
	}
	return genBuildState{
		candidates:     cands,
		shadowedGroups: maps.Clone(st.shadowedGroups),
		winners:        maps.Clone(st.winners),
		sources:        maps.Clone(st.sources),
	}
}

func evidenceCandDigest(c candidate, gk, skey, rk string) string {
	b, _ := json.Marshal(struct {
		SourceKey, RecKey, EntryKey, GroupKey, RelKind, RelTo string
		Evidence                                              Evidence
	}{skey, rk, c.entryKey, gk, c.relKind, c.relTo, c.ev})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func revHashesFromEvidence(ev Evidence) candRevHashes {
	return candRevHashes{
		tenantH: fariKey(ev.Tenant), subjectH: fariKey(ev.Subject),
		principalH: fariKey(ev.Principal), convH: fariKey(ev.Conversation), purposeH: fariKey(ev.Purpose),
		sourceIDH: fariKey(ev.SourceID), recKeyH: fariKey(ev.RecordKey), evidenceIDH: fariKey(ev.ID),
		accessLabelHs: fariKeys(ev.AccessLabels),
	}
}

func hashesMatchRevocations(h candRevHashes, revs []Revocation) bool {
	if len(revs) == 0 {
		return false
	}
	lChunks := [][]string{h.accessLabelHs}
	if len(h.accessLabelHs) > 128 {
		lChunks = nil
		for i := 0; i < len(h.accessLabelHs); i += 128 {
			lChunks = append(lChunks, h.accessLabelHs[i:min(i+128, len(h.accessLabelHs))])
		}
	}
	for rStart := 0; rStart < len(revs); rStart += fariChunkSize {
		rChunk := toFariRevocations(revs[rStart:min(rStart+fariChunkSize, len(revs))])
		for _, lc := range lChunks {
			ok, err := farimemory.TryRecordMatchesRevocations(farimemory.EvidenceRevView{
				Id: h.evidenceIDH, Tenant: h.tenantH, Subject: h.subjectH,
				Principal: h.principalH, Conversation: h.convH, Purpose: h.purposeH,
				SourceId: h.sourceIDH, RecordKey: h.recKeyH, AccessLabels: lc,
			}, rChunk)
			if err != nil || ok {
				return true
			}
		}
	}
	return false
}

func computeRetainedStateDigest(st genBuildState) string {
	type candEntry struct {
		SourceKey, RecKey, EntryKey, GroupKey, CandDigest string
	}
	type srcMetaEntry struct {
		Key   string
		Mode  SourceMode
		Epoch string
		Role  SourceRole
	}
	cands := make([]candEntry, 0, len(st.candidates))
	for _, pc := range st.candidates {
		cands = append(cands, candEntry{
			SourceKey: pc.sourceKey, RecKey: pc.recKey, EntryKey: pc.entryKey,
			GroupKey: pc.groupKey, CandDigest: pc.candDigest,
		})
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].SourceKey != cands[j].SourceKey {
			return cands[i].SourceKey < cands[j].SourceKey
		}
		return cands[i].RecKey < cands[j].RecKey
	})
	srcs := make([]srcMetaEntry, 0, len(st.sources))
	for k, m := range st.sources {
		srcs = append(srcs, srcMetaEntry{Key: k, Mode: m.mode, Epoch: m.epoch, Role: m.role})
	}
	sort.Slice(srcs, func(i, j int) bool { return srcs[i].Key < srcs[j].Key })
	b, _ := json.Marshal(struct {
		Candidates []candEntry
		Sources    []srcMetaEntry
	}{cands, srcs})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func saveGenBuildState(g Generation, st genBuildState) {
	key := genStateKey(g)
	cp := cloneGenBuildState(st)
	genStateStore.mu.Lock()
	defer genStateStore.mu.Unlock()
	if _, exists := genStateStore.byKey[key]; !exists {
		if len(genStateStore.order) >= maxCachedGenStates {
			evict := genStateStore.order[0]
			genStateStore.order = genStateStore.order[1:]
			delete(genStateStore.byKey, evict)
		}
		genStateStore.order = append(genStateStore.order, key)
	}
	genStateStore.byKey[key] = cp
}

func loadGenBuildState(g Generation) (genBuildState, bool) {
	key := genStateKey(g)
	genStateStore.mu.RLock()
	st, ok := genStateStore.byKey[key]
	if !ok {
		genStateStore.mu.RUnlock()
		return genBuildState{}, false
	}
	cp := cloneGenBuildState(st)
	genStateStore.mu.RUnlock()
	return cp, true
}

func evictGenBuildState(g Generation) {
	key := genStateKey(g)
	genStateStore.mu.Lock()
	delete(genStateStore.byKey, key)
	genStateStore.mu.Unlock()
}

func extractBoundaryEpoch(boundary string) string {
	tokens := strings.FieldsFunc(boundary, func(r rune) bool {
		return r == ':' || r == ';' || r == ',' || r == '/' || r == ' ' || r == '\t'
	})
	for _, tok := range tokens {
		k, v, ok := strings.Cut(tok, "=")
		if ok && strings.EqualFold(strings.TrimSpace(k), "epoch") {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func clonePageCursor(c PageCursor) PageCursor {
	return PageCursor{HighWaterSeq: c.HighWaterSeq, OpenKeys: slices.Clone(c.OpenKeys)}
}

func effectiveRecordKeyFromEv(ev Evidence) string {
	if ev.RecordKey != "" {
		return ev.RecordKey
	}
	return ev.LogicalID
}

// buildGeneration scans sources deterministically by bounded page (preferring
// build-scoped SnapshotSource sessions with compatible PagedSource fallback),
// coalesces same-scan journal updates per (SourceKey, effectiveRecordKey),
// reconciles replacement and carried candidates completely across and within
// placements, and aborts drift/exhaustion/cancellation before activation.
func buildGeneration(
	ctx context.Context,
	tenant, subject string,
	seq uint64,
	manifest SourceManifest,
	sources map[string]PagedSource,
	prior *Generation,
	activeRevocations []Revocation,
	opts BuildOptions,
) (Generation, error) {
	gen, needFullFallback, err := buildGenerationPass(ctx, tenant, subject, seq, manifest, sources, prior, activeRevocations, opts, false)
	if err != nil || !needFullFallback {
		return gen, err
	}
	gen, _, err = buildGenerationPass(ctx, tenant, subject, seq, manifest, sources, prior, activeRevocations, opts, true)
	return gen, err
}

func buildGenerationPass(
	ctx context.Context,
	tenant, subject string,
	seq uint64,
	manifest SourceManifest,
	sources map[string]PagedSource,
	prior *Generation,
	activeRevocations []Revocation,
	opts BuildOptions,
	forceFull bool,
) (Generation, bool, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	if err := manifest.Validate(); err != nil {
		return Generation{}, false, err
	}
	if manifest.Tenant != tenant || manifest.Subject != subject {
		return Generation{}, false, fmt.Errorf("%w: store=(%s,%s) manifest=(%s,%s)", ErrIdentityMismatch, tenant, subject, manifest.Tenant, manifest.Subject)
	}
	now := opts.Now.UTC()
	if opts.Now.IsZero() {
		now = time.Now().UTC()
	}

	sortedEntries := slices.Clone(manifest.Sources)
	sort.Slice(sortedEntries, func(i, j int) bool {
		c, err := faribuilder.TryCompareManifestEntry(cmpStr(sortedEntries[i].SourceID, sortedEntries[j].SourceID), cmpStr(sortedEntries[i].Placement, sortedEntries[j].Placement))
		return err == nil && c < 0
	})
	manifestSet := make(map[string]int, len(sortedEntries))
	covList := make([]*SourceCoverage, len(sortedEntries))
	for i, e := range sortedEntries {
		manifestSet[SourceKey(e.SourceID, e.Placement)] = i
		covList[i] = &SourceCoverage{SourceID: e.SourceID, Placement: e.Placement, Role: e.Role}
	}
	covFor := func(skey string, rec SourceRecord) int {
		if idx, ok := manifestSet[skey]; ok {
			return idx
		}
		idx := len(covList)
		manifestSet[skey] = idx
		covList = append(covList, &SourceCoverage{SourceID: rec.SourceID, Placement: rec.Placement, Role: rec.Role})
		return idx
	}

	report := GenerationReport{
		Tenant: tenant, Subject: subject, ManifestID: manifest.ManifestID,
		PolicyRevision: manifest.PolicyRevision, Status: GenerationStaging, BuiltAt: now,
	}
	if err := checkPrimaryWriterConflicts(sortedEntries, &report); err != nil {
		return Generation{}, false, err
	}

	incremental := opts.Incremental && prior != nil
	policyChanged := incremental && prior.PolicyRevision != manifest.PolicyRevision
	allowCarry := incremental && !policyChanged && !forceFull

	priorCovByKey := make(map[string]SourceCoverage)
	var priorState genBuildState
	hasPriorState := false
	anyPriorSourceRemoved := false
	if incremental {
		for _, sc := range prior.Report.Sources {
			sk := SourceKey(sc.SourceID, sc.Placement)
			priorCovByKey[sk] = sc
			if _, ok := manifestSet[sk]; !ok {
				anyPriorSourceRemoved = true
			}
		}
		if allowCarry {
			priorState, hasPriorState = loadGenBuildState(*prior)
		}
	}

	type scannedItem struct {
		rec      SourceRecord
		entryKey string
	}
	var scanned []scannedItem
	var missingErr, accessErr error
	replacedSources := make(map[string]bool)
	curSourceMeta := make(map[string]retainedSourceMeta, len(sortedEntries))
	anyIncrementalCursorUsed := false

	for entryIdx, entry := range sortedEntries {
		if err := ctx.Err(); err != nil {
			return Generation{}, false, err
		}
		key, cov := SourceKey(entry.SourceID, entry.Placement), covList[entryIdx]
		priorCov, existedInPrior := priorCovByKey[key]
		useCur := PageCursor{}
		if allowCarry {
			pMeta, hasPMeta := priorState.sources[key]
			switch {
			case !existedInPrior || !priorCov.Accessible:
				replacedSources[key] = true
			case priorCov.Role != entry.Role:
				replacedSources[key] = true
			case hasPMeta && pMeta.mode == SourceModeReplacement:
				replacedSources[key] = true
			default:
				useCur = clonePageCursor(priorCov.Cursor)
			}
		}

		reader := lookupPagedSource(sources, entry)
		if reader == nil {
			cov.Cursor = PageCursor{}
			replacedSources[key] = true
			if entry.Required {
				report.MissingSources, cov.Error = append(report.MissingSources, key), "missing required source"
				if missingErr == nil {
					missingErr = fmt.Errorf("%w: %s", ErrMissingRequiredSource, key)
				}
			} else {
				cov.Error = "optional source absent"
			}
			continue
		}

		effPS, perr := faribuilder.TryResolveEffectivePageSize(int64(opts.PageSize), defaultPageSize, int64(entry.MaxPageSize))
		if perr != nil {
			return Generation{}, false, perr
		}

		var sr sourceScanResult
		if snapSrc, isSnap := reader.(SnapshotSource); isSnap {
			sr = scanSnapshotEntry(
				ctx, tenant, subject, key, entry, int(effPS), snapSrc, useCur, cov,
				priorCov, existedInPrior, allowCarry, replacedSources[key], priorState, hasPriorState,
			)
		} else {
			sr = scanLegacyEntry(ctx, tenant, subject, key, entry, int(effPS), reader, useCur, cov)
		}
		if sr.abortErr != nil {
			return Generation{}, false, sr.abortErr
		}
		curSourceMeta[key] = sr.meta
		if sr.replaced {
			replacedSources[key] = true
		}
		if sr.usedIncr {
			anyIncrementalCursorUsed = true
		}
		if sr.missingErr != nil {
			report.MissingSources = append(report.MissingSources, key)
			if missingErr == nil {
				missingErr = sr.missingErr
			}
		}
		if sr.accessErr != nil && accessErr == nil {
			accessErr = sr.accessErr
		}
		if len(sr.recs) > 0 {
			report.Total += len(sr.recs)
			coalesced, supCount, quarCount, seqConfs := coalesceSourceRecords(tenant, subject, key, sr.recs, sr.meta.mode, cov)
			if supCount > 0 {
				cov.Duplicates += supCount
				report.Duplicates += supCount
			}
			if quarCount > 0 {
				cov.Quarantined += quarCount
				report.Quarantined += quarCount
				report.Conflicts = append(report.Conflicts, seqConfs...)
			}
			for _, rec := range coalesced {
				scanned = append(scanned, scannedItem{rec: rec, entryKey: key})
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	sort.Strings(report.MissingSources)

	tenantH, subjectH := fariKey(tenant), fariKey(subject)
	deletedSourceRecs := make(map[sourceRecKey]struct{})
	invalidatedSourceRecs := make(map[sourceRecKey]struct{})
	replacedSourceRecs := make(map[sourceRecKey]struct{})
	touchedGroups := make(map[string]struct{})
	groups := make(map[string][]candidate)
	var groupKeys []string

	for start := 0; start < len(scanned); start += fariChunkSize {
		end := min(start+fariChunkSize, len(scanned))
		chunk := make([]farimemory.ScannedRecordInput, end-start)
		digests := make([]string, end-start)
		srcIdxs := make([]int, end-start)
		acceptedSet := make(map[int]struct{}, end-start)
		for i, item := range scanned[start:end] {
			rec := item.rec
			sidx := covFor(SourceKey(rec.SourceID, rec.Placement), rec)
			srcIdxs[i] = sidx
			dig := sha256String(rec.Body)
			digests[i] = dig
			chunk[i] = farimemory.ScannedRecordInput{
				OrigIdx: int64(start + i), SourceIdx: int64(sidx), Tenant: fariKey(rec.Tenant), Subject: fariKey(rec.Subject),
				Role: clampEnum(string(rec.Role)), HasRecordKey: rec.RecordKey != "", HasPrincipal: rec.Principal != "",
				HasConversation: rec.Conversation != "", HasAuthor: rec.Author != "", Attribution: clampEnum(string(rec.Attribution)),
				Status: clampEnum(string(rec.Status)), ClaimRef: fariKey(rec.ClaimRef), Supersedes: fariKey(rec.Supersedes),
				ContentDigest: fariKey(rec.ContentDigest), ComputedDigest: fariKey(dig),
				Fixture: rec.Fixture, HasCredentials: rec.HasCredentials, RawToolOutput: rec.RawToolOutput, PrivateReasoning: rec.PrivateReasoning,
			}
		}
		res, berr := farimemory.TryClassifyScannedBatch(chunk, tenantH, subjectH)
		if berr != nil {
			return Generation{}, false, berr
		}
		for _, idx := range res.DeletedIndices {
			rec := scanned[idx].rec
			if rec.Tenant == tenant && rec.Subject == subject {
				if erk := effectiveRecordKey(rec); erk != "" {
					srk := sourceRecKey{sourceKey: SourceKey(rec.SourceID, rec.Placement), recKey: erk}
					deletedSourceRecs[srk] = struct{}{}
					invalidatedSourceRecs[srk] = struct{}{}
				}
			}
		}
		for _, sd := range res.SourceDeltas {
			covList[sd.SourceIdx].Excluded += int(sd.Excluded)
			covList[sd.SourceIdx].Quarantined += int(sd.Quarantined)
		}
		report.Excluded += int(res.ExcludedTotal)
		report.Quarantined += int(res.QuarantinedTotal)
		for _, sc := range res.Conflicts {
			rec := scanned[sc.OrigIdx].rec
			cd := ConflictDetail{
				LogicalID: effectiveLogicalID(rec), RecordKey: rec.RecordKey, Version: rec.Version,
				Placements: []string{SourceKey(rec.SourceID, rec.Placement)}, Reason: sc.Reason,
			}
			if sc.HasDigests {
				cd.Digests = []string{rec.ContentDigest, digests[int(sc.OrigIdx)-start]}
			}
			report.Conflicts = append(report.Conflicts, cd)
		}
		for _, idx := range res.AcceptedIndices {
			acceptedSet[int(idx)] = struct{}{}
			item := scanned[idx]
			rec, sidx := item.rec, srcIdxs[int(idx)-start]
			rec.ContentDigest = digests[int(idx)-start]
			if rec.Status == "" {
				rec.Status = RecordClosed
			}
			ev := evidenceFromRecord(rec)
			srk := sourceRecKey{sourceKey: SourceKey(ev.SourceID, ev.Placement), recKey: effectiveRecordKeyFromEv(ev)}
			if len(activeRevocations) > 0 && recordMatchesRevocations(ev, activeRevocations) {
				covList[sidx].Excluded++
				report.Excluded++
				invalidatedSourceRecs[srk] = struct{}{}
				continue
			}
			gk := candidateGroupKey(ev)
			if _, exists := groups[gk]; !exists {
				groupKeys = append(groupKeys, gk)
			}
			touchedGroups[gk] = struct{}{}
			replacedSourceRecs[srk] = struct{}{}
			groups[gk] = append(groups[gk], candidate{
				ev: ev, relKind: rec.RelationKind, relTo: rec.RelationTarget,
				srcIdx: sidx, entryKey: item.entryKey,
			})
		}
		for i, item := range scanned[start:end] {
			if _, ok := acceptedSet[start+i]; ok {
				continue
			}
			rec := item.rec
			if rec.Tenant == tenant && rec.Subject == subject {
				if erk := effectiveRecordKey(rec); erk != "" {
					invalidatedSourceRecs[sourceRecKey{sourceKey: SourceKey(rec.SourceID, rec.Placement), recKey: erk}] = struct{}{}
				}
			}
		}
	}

	// Cold-reopen fallback (Option (b) of r_generation_v3): when prior loser state
	// is unavailable in memory (e.g., FileStore reopened from disk or cache eviction)
	// and any group changed, a source was replaced/removed, or active revocations exist
	// while at least one source used an incremental cursor (which could hide unrevoked
	// shadowed losers below cursor after filterGenerationRevocations stripped the winner
	// from prior.Evidence), rescan sources from HighWaterSeq=0.
	if allowCarry && !hasPriorState && anyIncrementalCursorUsed && missingErr == nil && accessErr == nil {
		if len(scanned) > 0 || len(replacedSources) > 0 || anyPriorSourceRemoved || len(activeRevocations) > 0 {
			return Generation{}, true, nil
		}
	}

	// Reconcile retained metadata (winners in prior.Evidence + shadowed-group triggers).
	priorEvByKey := make(map[sourceRecKey]int)
	relsByEv := make(map[string][]Relationship)
	if allowCarry {
		priorEvByKey = make(map[sourceRecKey]int, len(prior.Evidence))
		for i, prev := range prior.Evidence {
			priorEvByKey[sourceRecKey{sourceKey: SourceKey(prev.SourceID, prev.Placement), recKey: effectiveRecordKeyFromEv(prev)}] = i
		}
		relsByEv = make(map[string][]Relationship, len(prior.Relationships))
		for _, r := range prior.Relationships {
			for _, eid := range r.EvidenceIDs {
				relsByEv[eid] = append(relsByEv[eid], r)
			}
		}
	}

	var untouchedCarried []retainedCandMeta
	if allowCarry && hasPriorState {
		shadowedTouched := false
		for gk := range touchedGroups {
			if priorState.shadowedGroups[gk] {
				shadowedTouched = true
				break
			}
		}
		for gk, winSRK := range priorState.winners {
			if _, ok := priorEvByKey[winSRK]; !ok {
				// Winner disappeared from prior.Evidence (e.g., stripped synchronously by Revoke).
				touchedGroups[gk] = struct{}{}
				if priorState.shadowedGroups[gk] {
					shadowedTouched = true
				}
			}
		}
		for srk, pc := range priorState.candidates {
			_, inM := manifestSet[pc.sourceKey]
			_, inReplacedRec := replacedSourceRecs[srk]
			_, inInvalidated := invalidatedSourceRecs[srk]
			revoked := len(activeRevocations) > 0 && hashesMatchRevocations(pc.rev, activeRevocations)
			srcReplaced := replacedSources[pc.sourceKey] || (pc.entryKey != "" && replacedSources[pc.entryKey])
			if !inM || srcReplaced || inReplacedRec || inInvalidated || revoked {
				touchedGroups[pc.groupKey] = struct{}{}
				if priorState.shadowedGroups[pc.groupKey] {
					shadowedTouched = true
				}
				continue
			}
			untouchedCarried = append(untouchedCarried, pc)
		}
		if shadowedTouched && anyIncrementalCursorUsed && missingErr == nil && accessErr == nil && len(report.Conflicts) == 0 {
			return Generation{}, true, nil
		}
		// Inject surviving prior winners from prior.Evidence for touched groups
		// (forward precedence & cross-placement conflict checks).
		for i, prev := range prior.Evidence {
			gk := candidateGroupKey(prev)
			if _, touched := touchedGroups[gk]; !touched {
				continue
			}
			skey := SourceKey(prev.SourceID, prev.Placement)
			srk := sourceRecKey{sourceKey: skey, recKey: effectiveRecordKeyFromEv(prev)}
			_, inM := manifestSet[skey]
			_, inReplacedRec := replacedSourceRecs[srk]
			_, inInvalidated := invalidatedSourceRecs[srk]
			revoked := len(activeRevocations) > 0 && recordMatchesRevocations(prev, activeRevocations)
			if !inM || replacedSources[skey] || inReplacedRec || inInvalidated || revoked {
				continue
			}
			rk, rt := "", ""
			if rs := relsByEv[prev.ID]; len(rs) > 0 {
				rk, rt = rs[0].Kind, rs[0].To
			}
			if _, exists := groups[gk]; !exists {
				groupKeys = append(groupKeys, gk)
			}
			groups[gk] = append(groups[gk], candidate{
				ev: prev, relKind: rk, relTo: rt, srcIdx: manifestSet[skey], entryKey: skey, carried: true,
			})
			_ = i
		}
	}
	sort.Strings(groupKeys)

	priorByGroup := make(map[string]int)
	var priorFlags []faribuilder.PriorCarryFlags
	if incremental {
		priorFlags = make([]faribuilder.PriorCarryFlags, len(prior.Evidence))
		for i, prev := range prior.Evidence {
			skey := SourceKey(prev.SourceID, prev.Placement)
			_, inM := manifestSet[skey]
			srk := sourceRecKey{sourceKey: skey, recKey: effectiveRecordKeyFromEv(prev)}
			_, del := deletedSourceRecs[srk]
			_, inv := invalidatedSourceRecs[srk]
			_, reappeared := replacedSourceRecs[srk]
			dropped := del || inv || (replacedSources[skey] && !reappeared)
			// On cold-reopen full fallback, skip closed-version checking for an unchanged
			// prior group whose candidates are all pre-existing below-cursor rows.
			if forceFull && !dropped && inM && prev.Status == RecordClosed {
				gk := candidateGroupKey(prev)
				if !groupHasIncrementalMutation(groups[gk], prev, priorCovByKey, replacedSources) {
					dropped = true
				}
			}
			priorFlags[i] = faribuilder.PriorCarryFlags{
				OrigIdx: int64(i), InManifest: inM, Deleted: dropped,
				Revoked: len(activeRevocations) > 0 && recordMatchesRevocations(prev, activeRevocations),
			}
		}
		for start := 0; start < len(priorFlags); start += fariChunkSize {
			idxs, err := faribuilder.TryPlanPriorGroupsChunk(priorFlags[start:min(start+fariChunkSize, len(priorFlags))])
			if err != nil {
				return Generation{}, false, err
			}
			for _, idx := range idxs {
				priorByGroup[candidateGroupKey(prior.Evidence[idx])] = int(idx)
			}
		}
	}

	resolvedEvidence, relSpecs, retainedGroups, err := resolveAllCandidateGroups(groupKeys, groups, prior, priorByGroup, covList, &report)
	if err != nil {
		return Generation{}, false, err
	}

	if allowCarry && len(priorFlags) > 0 {
		for i, prev := range prior.Evidence {
			gk := candidateGroupKey(prev)
			skey := SourceKey(prev.SourceID, prev.Placement)
			srk := sourceRecKey{sourceKey: skey, recKey: effectiveRecordKeyFromEv(prev)}
			_, priorFlags[i].InRetained = retainedGroups[gk]
			_, isTouched := touchedGroups[gk]
			_, isInvalidated := invalidatedSourceRecs[srk]
			priorFlags[i].InUpdated = isTouched || isInvalidated || replacedSources[skey]
		}
		for start := 0; start < len(priorFlags); start += fariChunkSize {
			carryIdxs, cerr := faribuilder.TryPlanIncrementalCarryChunk(priorFlags[start:min(start+fariChunkSize, len(priorFlags))])
			if cerr != nil {
				return Generation{}, false, cerr
			}
			for _, idx := range carryIdxs {
				prev := prior.Evidence[idx]
				resolvedEvidence = append(resolvedEvidence, prev)
				for _, prevRel := range relsByEv[prev.ID] {
					relSpecs = append(relSpecs, candidate{ev: prev, relKind: prevRel.Kind, relTo: prevRel.To})
				}
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}

	sortEvidenceCanonical(resolvedEvidence)
	corrections, err := buildCorrections(resolvedEvidence)
	if err != nil {
		return Generation{}, false, err
	}
	relationships, err := buildRelationships(relSpecs)
	if err != nil {
		return Generation{}, false, err
	}
	episodes, err := buildEpisodes(resolvedEvidence, corrections)
	if err != nil {
		return Generation{}, false, err
	}

	report.Sources = make([]SourceCoverage, len(sortedEntries))
	for i := range sortedEntries {
		report.Sources[i] = *covList[i]
	}
	report.CorpusSize = len(resolvedEvidence)
	logicalDigest := computeLogicalDigest(tenant, subject, manifest.PolicyRevision, resolvedEvidence, episodes, relationships, corrections, report.Conflicts)
	report.LogicalDigest = logicalDigest

	var nextState genBuildState
	hasNextState := !allowCarry || hasPriorState
	retainedDigest := ""
	if hasNextState {
		nextCands := make(map[sourceRecKey]retainedCandMeta, len(untouchedCarried)+len(resolvedEvidence))
		nextShadowed := make(map[string]bool)
		nextWinners := make(map[string]sourceRecKey, len(resolvedEvidence))
		for _, pc := range untouchedCarried {
			srk := sourceRecKey{sourceKey: pc.sourceKey, recKey: pc.recKey}
			nextCands[srk] = pc
			if hasPriorState && priorState.shadowedGroups[pc.groupKey] {
				if _, touched := touchedGroups[pc.groupKey]; !touched {
					nextShadowed[pc.groupKey] = true
				}
			}
		}
		for _, ev := range resolvedEvidence {
			gk := candidateGroupKey(ev)
			nextWinners[gk] = sourceRecKey{sourceKey: SourceKey(ev.SourceID, ev.Placement), recKey: effectiveRecordKeyFromEv(ev)}
		}
		for gk := range retainedGroups {
			batch := groups[gk]
			if len(batch) > 1 {
				nextShadowed[gk] = true
			}
			for _, c := range batch {
				skey := SourceKey(c.ev.SourceID, c.ev.Placement)
				rk := effectiveRecordKeyFromEv(c.ev)
				srk := sourceRecKey{sourceKey: skey, recKey: rk}
				nextCands[srk] = retainedCandMeta{
					sourceKey:  skey,
					entryKey:   c.entryKey,
					recKey:     rk,
					groupKey:   gk,
					candDigest: evidenceCandDigest(c, gk, skey, rk),
					rev:        revHashesFromEvidence(c.ev),
				}
			}
		}
		nextState = genBuildState{
			candidates:     nextCands,
			shadowedGroups: nextShadowed,
			winners:        nextWinners,
			sources:        curSourceMeta,
		}
		retainedDigest = computeRetainedStateDigest(nextState)
	}

	genID := tupleDigest("gen-id/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, retainedDigest, strconv.FormatUint(seq, 10))[:24]
	report.GenerationID = genID
	pin := tupleDigest("pin/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, genID)

	gen := Generation{
		ID: genID, Sequence: seq, Tenant: tenant, Subject: subject, PolicyRevision: manifest.PolicyRevision, Pin: pin,
		Manifest: cloneManifest(manifest), Report: report, Evidence: resolvedEvidence, Episodes: episodes,
		Relationships: relationships, Corrections: corrections, CreatedAt: now,
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, false, err
	}
	fin, finErr := farimemory.TryFinalizeGenerationOutcome(missingErr != nil, accessErr != nil, int64(len(gen.Report.Conflicts)), opts.AutoActivate)
	if finErr != nil {
		return Generation{}, false, finErr
	}
	gen.Report.Status = GenerationStatus(fin.Status)
	switch fin.ErrKind {
	case "missing":
		gen.Report.BlockedReason = missingErr.Error()
		return gen, false, missingErr
	case "access":
		gen.Report.BlockedReason = accessErr.Error()
		return gen, false, accessErr
	case "conflict":
		gen.Report.BlockedReason = fmt.Sprintf("%d conflict(s) detected across placements", len(gen.Report.Conflicts))
		return gen, false, fmt.Errorf("%w: %s", ErrGenerationConflict, gen.Report.BlockedReason)
	}
	if fin.SetActivatedAt {
		gen.ActivatedAt = now
	}
	if hasNextState {
		saveGenBuildState(gen, nextState)
	}
	return gen, false, nil
}

func groupHasIncrementalMutation(batch []candidate, prev Evidence, priorCov map[string]SourceCoverage, replaced map[string]bool) bool {
	prevKey := SourceKey(prev.SourceID, prev.Placement)
	for _, c := range batch {
		skey := SourceKey(c.ev.SourceID, c.ev.Placement)
		pc, existed := priorCov[skey]
		if !existed || !pc.Accessible || replaced[skey] || pc.Role != c.ev.Role {
			return true
		}
		if c.ev.Seq > pc.Cursor.HighWaterSeq || slices.Contains(pc.Cursor.OpenKeys, effectiveRecordKeyFromEv(c.ev)) {
			return true
		}
		if skey == prevKey && (c.ev.ContentDigest != prev.ContentDigest || c.ev.Status != prev.Status || c.ev.Version != prev.Version) {
			return true
		}
	}
	return false
}

type sourceScanResult struct {
	recs       []SourceRecord
	meta       retainedSourceMeta
	replaced   bool
	usedIncr   bool
	missingErr error
	accessErr  error
	abortErr   error
}

func markOptionalAbsent(cov *SourceCoverage) {
	cov.Accessible, cov.Cursor, cov.ReadBoundary, cov.Schema, cov.Error = false, PageCursor{}, "", "", "optional source absent"
}

func scanSnapshotEntry(
	ctx context.Context, tenant, subject, key string, entry SourceEntry, effPS int,
	snapSrc SnapshotSource, useCur PageCursor, cov *SourceCoverage, priorCov SourceCoverage,
	existedInPrior, allowCarry, alreadyReplaced bool, priorState genBuildState, hasPriorState bool,
) sourceScanResult {
	limits := SnapshotLimits{PageSize: effPS, ExpectedTenant: tenant, ExpectedSubject: subject}
	runOne := func(cur PageCursor) (SnapshotScanResult, bool, sourceScanResult) {
		res, err := ScanSnapshotWithBudget(ctx, snapSrc, entry, cur, limits, nil)
		if err != nil {
			out := sourceScanResult{meta: retainedSourceMeta{role: entry.Role}, replaced: true}
			switch {
			case ctx.Err() != nil:
				out.abortErr = ctx.Err()
			case errors.Is(err, ErrMissingRequiredSource):
				cov.Error, cov.Cursor, out.missingErr = "missing required source", PageCursor{}, err
			case errors.Is(err, ErrInvalidSnapshot) || errors.Is(err, ErrSnapshotDrift) ||
				errors.Is(err, ErrSnapshotLimitExceeded) || errors.Is(err, ErrBudgetExceeded):
				out.abortErr = err
			case errors.Is(err, ErrSourceInaccessible):
				cov.Error, cov.Cursor, out.accessErr = err.Error(), PageCursor{}, err
			default:
				out.abortErr = err
			}
			return SnapshotScanResult{}, false, out
		}
		if res.SourceMissing {
			markOptionalAbsent(cov)
			return res, true, sourceScanResult{meta: retainedSourceMeta{mode: res.Meta.Mode, role: entry.Role}, replaced: true}
		}
		return res, false, sourceScanResult{}
	}

	curUsed := useCur
	res, optMissing, fail := runOne(curUsed)
	if optMissing || fail.missingErr != nil || fail.accessErr != nil || fail.abortErr != nil {
		return fail
	}

	replaced, needFullRescan := false, false
	if res.Meta.Mode == SourceModeReplacement {
		replaced = true
		needFullRescan = curUsed.HighWaterSeq > 0 || len(curUsed.OpenKeys) > 0
	} else if allowCarry && existedInPrior && priorCov.Accessible && !alreadyReplaced {
		priorEpoch := extractBoundaryEpoch(priorCov.ReadBoundary)
		if hasPriorState {
			priorEpoch = priorState.sources[key].epoch
		}
		if (res.Meta.Epoch != "" || priorEpoch != "") && res.Meta.Epoch != priorEpoch {
			replaced = true
			needFullRescan = curUsed.HighWaterSeq > 0 || len(curUsed.OpenKeys) > 0
		}
	}
	if needFullRescan {
		curUsed = PageCursor{}
		res, optMissing, fail = runOne(curUsed)
		if optMissing || fail.missingErr != nil || fail.accessErr != nil || fail.abortErr != nil {
			return fail
		}
	}

	cov.Accessible, cov.ReadBoundary, cov.Schema, cov.Cursor = true, res.Meta.Boundary, res.Meta.Schema, res.NextCursor
	cov.Total, cov.Empty = len(res.Records), len(res.Records) == 0
	return sourceScanResult{
		recs: res.Records, meta: retainedSourceMeta{mode: res.Meta.Mode, epoch: res.Meta.Epoch, role: entry.Role},
		replaced: replaced, usedIncr: curUsed.HighWaterSeq > 0 || len(curUsed.OpenKeys) > 0,
	}
}

func scanLegacyEntry(
	ctx context.Context, tenant, subject, key string, entry SourceEntry, effPS int,
	reader PagedSource, useCur PageCursor, cov *SourceCoverage,
) sourceScanResult {
	meta := retainedSourceMeta{mode: SourceModeDurableJournal, role: entry.Role}
	failAbort := func(err error) sourceScanResult { return sourceScanResult{meta: meta, replaced: true, abortErr: err} }
	var recs []SourceRecord
	var openSet map[string]struct{}
	pinnedBoundary, pinnedSchema := "", ""
	maxPages := maxLegacyScanPages
	if maxPages <= 0 {
		maxPages = defaultMaxSnapshotPages
	}

	for offset, pages := 0, 0; ; pages++ {
		if err := ctx.Err(); err != nil {
			return failAbort(err)
		}
		page, err := reader.ReadPage(ctx, entry, useCur, offset, effPS)
		if ctx.Err() != nil {
			return failAbort(ctx.Err())
		}
		step, stErr := faribuilder.TryEvalPageStep(err != nil, page.SourceMissing, page.Inaccessible, entry.Required, page.HasMore, int64(page.NextOffset), int64(offset))
		if stErr != nil {
			return failAbort(stErr)
		}
		if step.Action == "read_err" || step.Action == "inaccessible" {
			cov.Error, cov.Cursor = step.ErrorMsg, PageCursor{}
			accErr := fmt.Errorf("%w: %s", ErrSourceInaccessible, key)
			if err != nil {
				cov.Error = err.Error()
				accErr = fmt.Errorf("%w: %s: %v", ErrSourceInaccessible, key, err)
			}
			return sourceScanResult{meta: meta, replaced: true, accessErr: accErr}
		}
		if step.Action == "missing" {
			if pages > 0 {
				return failAbort(fmt.Errorf("%w: %w: source %s disappeared mid-scan at page %d", ErrSourceInaccessible, ErrSnapshotDrift, key, pages+1))
			}
			if step.MarkMissing {
				cov.Cursor, cov.ReadBoundary, cov.Schema, cov.Error = PageCursor{}, "", "", step.ErrorMsg
				return sourceScanResult{meta: meta, replaced: true, missingErr: fmt.Errorf("%w: %s", ErrMissingRequiredSource, key)}
			}
			markOptionalAbsent(cov)
			return sourceScanResult{meta: meta, replaced: true}
		}
		if page.ReadBoundary != "" {
			if pinnedBoundary == "" {
				pinnedBoundary = page.ReadBoundary
			} else if page.ReadBoundary != pinnedBoundary {
				return failAbort(fmt.Errorf("%w: %w: %s boundary drifted on page %d (%q -> %q)", ErrSourceInaccessible, ErrSnapshotDrift, key, pages+1, pinnedBoundary, page.ReadBoundary))
			}
		}
		if page.Schema != "" {
			if entry.SchemaFingerprint != "" && page.Schema != entry.SchemaFingerprint {
				return failAbort(fmt.Errorf("%w: %w: %s page %d schema %q != expected %q", ErrSourceInaccessible, ErrSnapshotDrift, key, pages+1, page.Schema, entry.SchemaFingerprint))
			}
			if pinnedSchema == "" {
				pinnedSchema = page.Schema
			} else if page.Schema != pinnedSchema {
				return failAbort(fmt.Errorf("%w: %w: %s schema drifted on page %d (%q -> %q)", ErrSourceInaccessible, ErrSnapshotDrift, key, pages+1, pinnedSchema, page.Schema))
			}
		}
		if step.Action == "non_advancing" {
			cov.Error, cov.Cursor = step.ErrorMsg, PageCursor{}
			return sourceScanResult{meta: meta, replaced: true, accessErr: fmt.Errorf("%w: %s: non-advancing page offset", ErrSourceInaccessible, key)}
		}
		if pages == 0 {
			cov.Accessible, cov.Cursor.HighWaterSeq = true, useCur.HighWaterSeq
			openSet = make(map[string]struct{}, len(useCur.OpenKeys))
			for _, k := range useCur.OpenKeys {
				openSet[k] = struct{}{}
			}
		}
		for start := 0; start < len(page.Records); start += fariChunkSize {
			end := min(start+fariChunkSize, len(page.Records))
			metas := make([]faribuilder.PageRecordMeta, end-start)
			for i, rec := range page.Records[start:end] {
				inScope := rec.Tenant == tenant && rec.Subject == subject
				recSeq, hasEffKey := rec.Seq, effectiveRecordKey(rec) != ""
				if !inScope {
					recSeq, hasEffKey = 0, false
				}
				metas[i] = faribuilder.PageRecordMeta{
					OrigIdx: int64(start + i), HasSourceId: rec.SourceID != "", HasPlacement: rec.Placement != "",
					HasLineage: rec.Lineage != "", HasRole: rec.Role != "", HasEffectiveKey: hasEffKey,
					Seq: recSeq, Status: clampEnum(string(rec.Status)),
				}
			}
			out, bErr := faribuilder.TryBindAndTrackPageChunk(cov.Cursor.HighWaterSeq, metas)
			if bErr != nil {
				return failAbort(bErr)
			}
			cov.Cursor.HighWaterSeq = out.HighWaterSeq
			for _, act := range out.Actions {
				rec := page.Records[act.OrigIdx]
				if act.BindSourceId {
					rec.SourceID = entry.SourceID
				}
				if act.BindPlacement {
					rec.Placement = entry.Placement
				}
				if act.BindLineage {
					rec.Lineage = entry.Lineage
				}
				if act.BindRole {
					rec.Role = entry.Role
				}
				if rec.Tenant == tenant && rec.Subject == subject {
					if rk := effectiveRecordKey(rec); rk != "" {
						if act.OpenKeyAction > 0 {
							openSet[rk] = struct{}{}
						} else if act.OpenKeyAction < 0 {
							delete(openSet, rk)
						}
					}
				}
				recs = append(recs, rec)
				cov.Total++
			}
		}
		if step.ShouldBreak {
			break
		}
		if pages+1 >= maxPages {
			return failAbort(fmt.Errorf("%w: %w: %s page count reached ceiling %d with HasMore=true", ErrBudgetExceeded, ErrSnapshotLimitExceeded, key, maxPages))
		}
		offset = page.NextOffset
	}
	if cov.Accessible {
		if entry.SchemaFingerprint != "" && pinnedSchema != entry.SchemaFingerprint {
			return failAbort(fmt.Errorf("%w: %w: %s missing or mismatched schema %q != expected %q", ErrSourceInaccessible, ErrSnapshotDrift, key, pinnedSchema, entry.SchemaFingerprint))
		}
		cov.ReadBoundary, cov.Schema, cov.Empty = pinnedBoundary, pinnedSchema, cov.Total == 0
		for k := range openSet {
			cov.Cursor.OpenKeys = append(cov.Cursor.OpenKeys, k)
		}
		sort.Strings(cov.Cursor.OpenKeys)
	}
	return sourceScanResult{recs: recs, meta: meta, usedIncr: useCur.HighWaterSeq > 0 || len(useCur.OpenKeys) > 0}
}

func recordsEquivalentAtSameSeq(a, b SourceRecord) bool {
	effStatus := func(s RecordStatus) RecordStatus {
		if s == "" {
			return RecordClosed
		}
		return s
	}
	if effStatus(a.Status) != effStatus(b.Status) || a.Version != b.Version ||
		effectiveLogicalID(a) != effectiveLogicalID(b) || a.Role != b.Role ||
		a.Lineage != b.Lineage || a.HistoricalRole != b.HistoricalRole || a.Locator != b.Locator ||
		!a.EventTime.Equal(b.EventTime) || !a.RecordedTime.Equal(b.RecordedTime) ||
		a.Body != b.Body || a.Title != b.Title || a.ClaimRef != b.ClaimRef || a.Supersedes != b.Supersedes ||
		a.CorrectionGround != b.CorrectionGround || a.Build != b.Build || a.Verifier != b.Verifier ||
		a.Verdict != b.Verdict || a.RelationTarget != b.RelationTarget || a.RelationKind != b.RelationKind ||
		a.Veto != b.Veto || a.VetoReason != b.VetoReason || a.OpenQuestion != b.OpenQuestion ||
		a.Principal != b.Principal || a.Conversation != b.Conversation || a.Purpose != b.Purpose || a.Task != b.Task ||
		a.Author != b.Author || a.Attribution != b.Attribution || a.Lossy != b.Lossy ||
		a.Fixture != b.Fixture || a.HasCredentials != b.HasCredentials || a.RawToolOutput != b.RawToolOutput || a.PrivateReasoning != b.PrivateReasoning {
		return false
	}
	if a.ContentDigest != "" && b.ContentDigest != "" && a.ContentDigest != b.ContentDigest {
		return false
	}
	la, lb := slices.Clone(a.AccessLabels), slices.Clone(b.AccessLabels)
	sort.Strings(la)
	sort.Strings(lb)
	return slices.Equal(la, lb) && maps.Equal(a.Metadata, b.Metadata)
}

func coalesceSourceRecords(tenant, subject, entryKey string, recs []SourceRecord, mode SourceMode, cov *SourceCoverage) ([]SourceRecord, int, int, []ConflictDetail) {
	if len(recs) <= 1 {
		return recs, 0, 0, nil
	}
	bestIdx := make(map[sourceRecKey]int, len(recs))
	superseded := make([]bool, len(recs))
	supCount := 0
	for i, rec := range recs {
		if rec.Tenant != tenant || rec.Subject != subject {
			continue
		}
		erk := effectiveRecordKey(rec)
		if erk == "" {
			continue
		}
		srk := sourceRecKey{sourceKey: SourceKey(rec.SourceID, rec.Placement), recKey: erk}
		if prevIdx, exists := bestIdx[srk]; exists {
			if rec.Seq >= recs[prevIdx].Seq {
				superseded[prevIdx] = true
				bestIdx[srk] = i
			} else {
				superseded[i] = true
			}
			supCount++
		} else {
			bestIdx[srk] = i
		}
	}
	if supCount == 0 {
		return recs, 0, 0, nil
	}
	// Detect differing records tied at the winning max Seq so ambiguous ties never
	// resolve silently by scan order, while older ties already superseded by a higher
	// Seq remain coalesced (preserving full == incremental parity).
	conflictedSRK := make(map[sourceRecKey]bool)
	for i, rec := range recs {
		if !superseded[i] || rec.Tenant != tenant || rec.Subject != subject {
			continue
		}
		erk := effectiveRecordKey(rec)
		if erk == "" {
			continue
		}
		srk := sourceRecKey{sourceKey: SourceKey(rec.SourceID, rec.Placement), recKey: erk}
		win := recs[bestIdx[srk]]
		if rec.Seq == win.Seq && !recordsEquivalentAtSameSeq(win, rec) {
			conflictedSRK[srk] = true
		}
	}
	var seqConflicts []ConflictDetail
	quarCount := 0
	if len(conflictedSRK) > 0 {
		confKeys := make([]sourceRecKey, 0, len(conflictedSRK))
		for srk := range conflictedSRK {
			confKeys = append(confKeys, srk)
		}
		sort.Slice(confKeys, func(i, j int) bool {
			if confKeys[i].sourceKey != confKeys[j].sourceKey {
				return confKeys[i].sourceKey < confKeys[j].sourceKey
			}
			return confKeys[i].recKey < confKeys[j].recKey
		})
		for _, srk := range confKeys {
			digSet := make(map[string]struct{})
			var rep SourceRecord
			haveRep := false
			for i, rec := range recs {
				if rec.Tenant != tenant || rec.Subject != subject || SourceKey(rec.SourceID, rec.Placement) != srk.sourceKey || effectiveRecordKey(rec) != srk.recKey {
					continue
				}
				if !superseded[i] {
					superseded[i] = true
				} else {
					supCount--
				}
				quarCount++
				if !haveRep {
					rep, haveRep = rec, true
				}
				digSet[sha256String(rec.Body)] = struct{}{}
			}
			plc := srk.sourceKey
			if plc == "" {
				plc = entryKey
			}
			seqConflicts = append(seqConflicts, ConflictDetail{
				LogicalID:  effectiveLogicalID(rep),
				RecordKey:  rep.RecordKey,
				Version:    rep.Version,
				Placements: []string{plc},
				Digests:    appendUniqueSorted(nil, digSet),
				Reason:     "conflicting records with equal seq in source",
			})
		}
	}
	if supCount == 0 && quarCount == 0 {
		return recs, 0, 0, nil
	}
	out := make([]SourceRecord, 0, len(recs)-supCount-quarCount)
	for i, rec := range recs {
		if !superseded[i] {
			out = append(out, rec)
		}
	}
	if mode.AllowsIncrementalCursor() {
		openSet := make(map[string]struct{}, len(cov.Cursor.OpenKeys))
		for _, k := range cov.Cursor.OpenKeys {
			openSet[k] = struct{}{}
		}
		for srk, winIdx := range bestIdx {
			if conflictedSRK[srk] {
				delete(openSet, srk.recKey)
				continue
			}
			if recs[winIdx].Status == RecordOpen {
				openSet[srk.recKey] = struct{}{}
			} else {
				delete(openSet, srk.recKey)
			}
		}
		if len(openSet) == 0 {
			cov.Cursor.OpenKeys = nil
		} else {
			cov.Cursor.OpenKeys = make([]string, 0, len(openSet))
			for k := range openSet {
				cov.Cursor.OpenKeys = append(cov.Cursor.OpenKeys, k)
			}
			sort.Strings(cov.Cursor.OpenKeys)
		}
	}
	return out, supCount, quarCount, seqConflicts
}

func entryToFariInput(idx int, e SourceEntry) farimemory.SourceEntryInput {
	return farimemory.SourceEntryInput{
		OrigIdx: int64(idx), SourceId: fariKey(e.SourceID), Placement: fariKey(e.Placement),
		SourceKey: fariKey(SourceKey(e.SourceID, e.Placement)), Lineage: fariKey(e.Lineage),
		Role: clampEnum(string(e.Role)), Writer: fariKey(e.Writer),
	}
}

func checkPrimaryWriterConflicts(sortedEntries []SourceEntry, report *GenerationReport) error {
	byLin := make(map[string][]int)
	var lins []string
	for i, e := range sortedEntries {
		if _, ok := byLin[e.Lineage]; !ok {
			lins = append(lins, e.Lineage)
		}
		byLin[e.Lineage] = append(byLin[e.Lineage], i)
	}
	sort.Strings(lins)
	var batch []farimemory.SourceEntryInput
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		lcs, err := farimemory.TryCheckPrimaryWriterConflictsChunk(batch)
		batch = batch[:0]
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
		}
		for _, lc := range lcs {
			pls := make([]string, len(lc.MemberIndices))
			for i, idx := range lc.MemberIndices {
				pls[i] = SourceKey(sortedEntries[idx].SourceID, sortedEntries[idx].Placement)
			}
			sort.Strings(pls)
			report.Conflicts = append(report.Conflicts, ConflictDetail{LogicalID: "lineage:" + sortedEntries[lc.MemberIndices[0]].Lineage, Placements: pls, Reason: lc.Reason})
		}
		return nil
	}
	for _, lin := range lins {
		idxs := byLin[lin]
		if len(idxs) > fariChunkSize {
			if err := flush(); err != nil {
				return err
			}
			if err := checkOversizeLineageConflict(sortedEntries, idxs, report); err != nil {
				return err
			}
			continue
		}
		if len(batch)+len(idxs) > fariChunkSize && len(batch) > 0 {
			if err := flush(); err != nil {
				return err
			}
		}
		for _, idx := range idxs {
			batch = append(batch, entryToFariInput(idx, sortedEntries[idx]))
		}
	}
	return flush()
}

func checkOversizeLineageConflict(sortedEntries []SourceEntry, idxs []int, report *GenerationReport) error {
	var repPrimary *farimemory.SourceEntryInput
	var pls []string
	conflictReason, step := "", fariChunkSize-1
	for _, idx := range idxs {
		if sortedEntries[idx].Role == RolePrimary {
			pls = append(pls, SourceKey(sortedEntries[idx].SourceID, sortedEntries[idx].Placement))
		}
	}
	for start := 0; start < len(idxs); start += step {
		sub := make([]farimemory.SourceEntryInput, 0, 1+min(step, len(idxs)-start))
		if repPrimary != nil {
			sub = append(sub, *repPrimary)
		}
		for _, idx := range idxs[start:min(start+step, len(idxs))] {
			in := entryToFariInput(idx, sortedEntries[idx])
			if repPrimary == nil && sortedEntries[idx].Role == RolePrimary {
				cp := in
				repPrimary = &cp
			}
			sub = append(sub, in)
		}
		lcs, err := farimemory.TryCheckPrimaryWriterConflictsChunk(sub)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidManifest, err)
		}
		if len(lcs) > 0 && conflictReason == "" {
			conflictReason = lcs[0].Reason
		}
	}
	if conflictReason != "" && len(pls) > 0 {
		sort.Strings(pls)
		report.Conflicts = append(report.Conflicts, ConflictDetail{LogicalID: "lineage:" + sortedEntries[idxs[0]].Lineage, Placements: pls, Reason: conflictReason})
	}
	return nil
}

func appendUniqueSorted(dst []string, seen map[string]struct{}) []string {
	for k := range seen {
		dst = append(dst, k)
	}
	sort.Strings(dst)
	return dst
}

func computeTieRanks(batch []candidate) []int64 {
	ranks := make([]int64, len(batch))
	if len(batch) <= 1 {
		return ranks
	}
	ord := make([]int, len(batch))
	for i := range batch {
		ord[i] = i
	}
	cmp := func(a, b Evidence) int8 {
		for _, c := range []int8{cmpStr(a.SourceID, b.SourceID), cmpStr(a.Placement, b.Placement), cmpStr(a.RecordKey, b.RecordKey), cmpStr(a.ContentDigest, b.ContentDigest)} {
			if c != 0 {
				return c
			}
		}
		return 0
	}
	sort.Slice(ord, func(i, j int) bool { return cmp(batch[ord[i]].ev, batch[ord[j]].ev) < 0 })
	for i, r := 0, int64(0); i < len(ord); i++ {
		if i > 0 && cmp(batch[ord[i-1]].ev, batch[ord[i]].ev) != 0 {
			r++
		}
		ranks[ord[i]] = r
	}
	return ranks
}

func sourceRecDigest(ev Evidence) string {
	return tupleDigest("srk/v1", SourceKey(ev.SourceID, ev.Placement), effectiveRecordKeyFromEv(ev))
}

func priorGroupMeta(gk string, pIdx int, prev Evidence) faribuilder.PriorGroupMeta {
	return faribuilder.PriorGroupMeta{
		GroupKey:      gk,
		PriorIdx:      int64(pIdx),
		Version:       prev.Version,
		Role:          clampEnum(string(prev.Role)),
		Lossy:         prev.Lossy,
		SourceRecKey:  sourceRecDigest(prev),
		ContentDigest: fariKey(prev.ContentDigest),
		Status:        clampEnum(string(prev.Status)),
	}
}

func candidateToMeta(origIdx int, c candidate, gk string, tieRank int64) faribuilder.CandidateMeta {
	ev := c.ev
	return faribuilder.CandidateMeta{
		OrigIdx: int64(origIdx), SourceIdx: int64(c.srcIdx), GroupKey: gk, Version: ev.Version,
		Role: clampEnum(string(ev.Role)), Lossy: ev.Lossy, TieRank: tieRank, SourceRecKey: sourceRecDigest(ev), ContentDigest: fariKey(ev.ContentDigest),
		ClaimRef: fariKey(ev.ClaimRef), Supersedes: fariKey(ev.Supersedes), Build: int64(ev.Build), Verdict: fariKey(ev.Verdict), Status: clampEnum(string(ev.Status)),
		Carried: c.carried,
	}
}

func resolveAllCandidateGroups(
	groupKeys []string, groups map[string][]candidate, prior *Generation, priorByGroup map[string]int,
	covList []*SourceCoverage, report *GenerationReport,
) ([]Evidence, []candidate, map[string]struct{}, error) {
	var resolvedEvidence []Evidence
	var relSpecs []candidate
	retainedGroups := make(map[string]struct{}, len(groupKeys))
	var chunkCands []candidate
	var chunkMetas []faribuilder.CandidateMeta
	var chunkPriors []faribuilder.PriorGroupMeta
	seenPriors := make(map[string]struct{})
	flush := func() error {
		if len(chunkMetas) == 0 {
			return nil
		}
		res, err := faribuilder.TryResolveCandidateGroupsChunk(chunkMetas, chunkPriors)
		if err != nil {
			return err
		}
		for _, conf := range res.Conflicts {
			rep := chunkCands[conf.RepOrigIdx].ev
			if conf.IsClosedConflict && prior != nil && conf.PriorIdx >= 0 {
				prev := prior.Evidence[conf.PriorIdx]
				report.Conflicts = append(report.Conflicts, ConflictDetail{
					LogicalID: rep.LogicalID, RecordKey: rep.RecordKey, Version: rep.Version,
					Placements: []string{SourceKey(prev.SourceID, prev.Placement), SourceKey(rep.SourceID, rep.Placement)},
					Digests:    []string{prev.ContentDigest, rep.ContentDigest}, Reason: conf.Reason,
				})
				continue
			}
			plcs := make([]string, len(conf.PlacementSourceIdxs))
			for i, sIdx := range conf.PlacementSourceIdxs {
				plcs[i] = SourceKey(covList[sIdx].SourceID, covList[sIdx].Placement)
			}
			digs := make([]string, len(conf.DigestOrigIdxs))
			for i, oIdx := range conf.DigestOrigIdxs {
				digs[i] = chunkCands[oIdx].ev.ContentDigest
			}
			sort.Strings(plcs)
			sort.Strings(digs)
			report.Conflicts = append(report.Conflicts, ConflictDetail{
				LogicalID: rep.LogicalID, RecordKey: rep.RecordKey, Version: rep.Version, Placements: plcs, Digests: digs, Reason: conf.Reason,
			})
		}
		for _, d := range res.SourceDeltas {
			covList[d.SourceIdx].Indexed += int(d.Indexed)
			covList[d.SourceIdx].Duplicates += int(d.Duplicates)
			covList[d.SourceIdx].Quarantined += int(d.Quarantined)
		}
		report.Indexed += int(res.IndexedTotal)
		report.Duplicates += int(res.DuplicatesTotal)
		report.Quarantined += int(res.QuarantinedTotal)
		for _, wIdx := range res.WinnerIndices {
			top := chunkCands[wIdx]
			resolvedEvidence = append(resolvedEvidence, top.ev)
			if top.relKind != "" && top.relTo != "" {
				relSpecs = append(relSpecs, top)
			}
		}
		for _, rk := range res.RetainedGroupKeys {
			retainedGroups[rk] = struct{}{}
		}
		chunkCands, chunkMetas, chunkPriors = chunkCands[:0], chunkMetas[:0], chunkPriors[:0]
		clear(seenPriors)
		return nil
	}
	for _, gk := range groupKeys {
		batch := groups[gk]
		if len(batch) > fariChunkSize {
			if err := flush(); err != nil {
				return nil, nil, nil, err
			}
			w, rel, ret, oerr := resolveOversizeCandidateGroup(gk, batch, prior, priorByGroup, covList, report)
			if oerr != nil {
				return nil, nil, nil, oerr
			}
			if ret {
				retainedGroups[gk] = struct{}{}
			}
			if w != nil {
				resolvedEvidence = append(resolvedEvidence, *w)
				if rel != nil {
					relSpecs = append(relSpecs, *rel)
				}
			}
			continue
		}
		if len(chunkMetas)+len(batch) > fariChunkSize && len(chunkMetas) > 0 {
			if err := flush(); err != nil {
				return nil, nil, nil, err
			}
		}
		ranks := computeTieRanks(batch)
		if pIdx, hasPrior := priorByGroup[gk]; hasPrior && prior != nil {
			if _, ok := seenPriors[gk]; !ok {
				prev := prior.Evidence[pIdx]
				seenPriors[gk] = struct{}{}
				chunkPriors = append(chunkPriors, priorGroupMeta(gk, pIdx, prev))
			}
		}
		for i, c := range batch {
			localIdx := len(chunkCands)
			chunkCands = append(chunkCands, c)
			chunkMetas = append(chunkMetas, candidateToMeta(localIdx, c, gk, ranks[i]))
		}
	}
	return resolvedEvidence, relSpecs, retainedGroups, flush()
}

func resolveOversizeCandidateGroup(
	gk string, batch []candidate, prior *Generation, priorByGroup map[string]int,
	covList []*SourceCoverage, report *GenerationReport,
) (*Evidence, *candidate, bool, error) {
	ranks, step := computeTieRanks(batch), fariChunkSize-1
	quarantineAll := func() (*Evidence, *candidate, bool, error) {
		for _, c := range batch {
			if c.carried {
				continue
			}
			covList[c.srcIdx].Quarantined++
			report.Quarantined++
		}
		return nil, nil, false, nil
	}
	toSubMetas := func(head int, sl []int, from, to int) []faribuilder.CandidateMeta {
		sub := make([]faribuilder.CandidateMeta, 0, 1+to-from)
		if head >= 0 {
			sub = append(sub, candidateToMeta(head, batch[head], gk, ranks[head]))
		}
		for i := from; i < to; i++ {
			idx := i
			if sl != nil {
				idx = sl[i]
			}
			sub = append(sub, candidateToMeta(idx, batch[idx], gk, ranks[idx]))
		}
		return sub
	}
	var priors []faribuilder.PriorGroupMeta
	hasClosedPrior := false
	if pIdx, hasPrior := priorByGroup[gk]; hasPrior && prior != nil {
		prev := prior.Evidence[pIdx]
		hasClosedPrior = prev.Status == RecordClosed
		priors = []faribuilder.PriorGroupMeta{priorGroupMeta(gk, pIdx, prev)}
	}
	// Pass 1: fold 255-entry chunks with priors=nil to find global priority topIdx.
	topIdx := 0
	for start := 1; start < len(batch); start += step {
		res, err := faribuilder.TryResolveCandidateGroupsChunk(toSubMetas(topIdx, nil, start, min(start+step, len(batch))), nil)
		if err != nil {
			return nil, nil, false, err
		}
		if len(res.Conflicts) > 0 {
			topIdx = int(res.Conflicts[0].RepOrigIdx)
		} else if len(res.WinnerIndices) > 0 {
			topIdx = int(res.WinnerIndices[0])
		}
	}
	// Partition non-top candidates into the global auth tier via exported Fari helper.
	topRole, topLossy := clampEnum(string(batch[topIdx].ev.Role)), batch[topIdx].ev.Lossy
	var authOthers []int
	for i, c := range batch {
		if i == topIdx {
			continue
		}
		if inAuth, err := faribuilder.TryCandidateInAuthTier(clampEnum(string(c.ev.Role)), c.ev.Lossy, topRole, topLossy); err != nil {
			return nil, nil, false, err
		} else if inAuth {
			authOthers = append(authOthers, i)
		}
	}
	// Pass 2: check closed-prior modification ONLY over authoritative-tier candidates
	// so lower-tier/lossy shadowed losers rescanned on fallback never raise spurious conflicts.
	if hasClosedPrior {
		authIdxs := make([]int, 0, 1+len(authOthers))
		authIdxs = append(authIdxs, topIdx)
		authIdxs = append(authIdxs, authOthers...)
		for start := 0; start < len(authIdxs); start += fariChunkSize {
			res, err := faribuilder.TryResolveCandidateGroupsChunk(toSubMetas(-1, authIdxs, start, min(start+fariChunkSize, len(authIdxs))), priors)
			if err != nil {
				return nil, nil, false, err
			}
			if len(res.Conflicts) > 0 && res.Conflicts[0].IsClosedConflict && res.Conflicts[0].PriorIdx >= 0 {
				conf := res.Conflicts[0]
				prev := prior.Evidence[conf.PriorIdx]
				prevSRK := sourceRecDigest(prev)
				rep := batch[conf.RepOrigIdx].ev
				for _, c := range batch {
					if c.carried || c.ev.Lossy {
						continue
					}
					cSRK := sourceRecDigest(c.ev)
					sameRec := cSRK != "" && cSRK == prevSRK
					hit, cerr := faribuilder.TryClosedVersionConflict(c.ev.Version, prev.Version, fariKey(c.ev.ContentDigest), fariKey(prev.ContentDigest), clampEnum(string(c.ev.Status)), clampEnum(string(prev.Status)), sameRec)
					if cerr != nil {
						return nil, nil, false, cerr
					}
					if hit {
						rep = c.ev
						break
					}
				}
				report.Conflicts = append(report.Conflicts, ConflictDetail{
					LogicalID: rep.LogicalID, RecordKey: rep.RecordKey, Version: rep.Version,
					Placements: []string{SourceKey(prev.SourceID, prev.Placement), SourceKey(rep.SourceID, rep.Placement)},
					Digests:    []string{prev.ContentDigest, rep.ContentDigest}, Reason: conf.Reason,
				})
				return quarantineAll()
			}
		}
	}
	// Pass 3: fold authOthers in 255-entry chunks with topIdx ALWAYS prepended.
	hadConflict, retained, conflictReason := false, false, ""
	for start := 0; start == 0 || start < len(authOthers); start += step {
		res, err := faribuilder.TryResolveCandidateGroupsChunk(toSubMetas(topIdx, authOthers, start, min(start+step, len(authOthers))), nil)
		if err != nil {
			return nil, nil, false, err
		}
		if len(res.Conflicts) > 0 {
			hadConflict = true
			if conflictReason == "" {
				conflictReason = res.Conflicts[0].Reason
			}
		} else {
			retained = retained || len(res.RetainedGroupKeys) > 0
		}
	}
	if hadConflict {
		plcSet, digSet := make(map[string]struct{}), make(map[string]struct{})
		for _, idx := range append([]int{topIdx}, authOthers...) {
			c := batch[idx]
			plcSet[SourceKey(covList[c.srcIdx].SourceID, covList[c.srcIdx].Placement)] = struct{}{}
			digSet[c.ev.ContentDigest] = struct{}{}
		}
		rep := batch[topIdx].ev
		report.Conflicts = append(report.Conflicts, ConflictDetail{
			LogicalID: rep.LogicalID, RecordKey: rep.RecordKey, Version: rep.Version,
			Placements: appendUniqueSorted(nil, plcSet), Digests: appendUniqueSorted(nil, digSet), Reason: conflictReason,
		})
		return quarantineAll()
	}
	for i, c := range batch {
		if c.carried {
			continue
		}
		if i == topIdx {
			covList[c.srcIdx].Indexed++
			report.Indexed++
		} else {
			covList[c.srcIdx].Duplicates++
			report.Duplicates++
		}
	}
	top := batch[topIdx]
	if top.relKind != "" && top.relTo != "" {
		return &top.ev, &top, retained, nil
	}
	return &top.ev, nil, retained, nil
}

func lookupPagedSource(sources map[string]PagedSource, entry SourceEntry) PagedSource {
	if s := sources[SourceKey(entry.SourceID, entry.Placement)]; s != nil {
		return s
	}
	return sources[entry.SourceID]
}

func effectiveRecordKey(r SourceRecord) string {
	if r.RecordKey != "" {
		return r.RecordKey
	}
	return r.LogicalID
}

func effectiveLogicalID(r SourceRecord) string {
	if r.LogicalID != "" {
		return r.LogicalID
	}
	return r.RecordKey
}

func candidateGroupKey(ev Evidence) string {
	return tupleDigest("cand/v1", ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, ev.Task, ev.LogicalID, ev.Author, string(ev.Attribution))
}

func evidenceFromRecord(r SourceRecord) Evidence {
	lid, labels := effectiveLogicalID(r), slices.Clone(r.AccessLabels)
	sort.Strings(labels)
	var meta map[string]string
	if len(r.Metadata) > 0 {
		meta = maps.Clone(r.Metadata)
	}
	id := tupleDigest("ev/v1", r.Tenant, r.Subject, r.Principal, r.Conversation, r.Purpose, r.Task,
		r.Lineage, r.RecordKey, lid, strconv.FormatUint(r.Version, 10), r.Author, string(r.Attribution), r.ContentDigest)
	return Evidence{
		ID: id, Tenant: r.Tenant, Subject: r.Subject, Principal: r.Principal, Conversation: r.Conversation,
		Purpose: r.Purpose, Task: r.Task, SourceID: r.SourceID, Placement: r.Placement, Lineage: r.Lineage,
		Role: r.Role, RecordKey: r.RecordKey, LogicalID: lid, Version: r.Version, Seq: r.Seq,
		ContentDigest: r.ContentDigest, Author: r.Author, Attribution: r.Attribution, HistoricalRole: r.HistoricalRole,
		Locator: r.Locator, AccessLabels: labels, Title: r.Title, Body: r.Body, ClaimRef: r.ClaimRef,
		Supersedes: r.Supersedes, CorrectionGround: r.CorrectionGround, Build: r.Build, Verifier: r.Verifier,
		Verdict: r.Verdict, Veto: r.Veto, VetoReason: r.VetoReason, OpenQuestion: r.OpenQuestion,
		EventTime: r.EventTime.UTC(), RecordedTime: r.RecordedTime.UTC(), Status: r.Status, Lossy: r.Lossy, Metadata: meta,
	}
}

func sortEvidenceCanonical(evs []Evidence) {
	if len(evs) <= 1 {
		return
	}
	sort.Slice(evs, func(i, j int) bool {
		a, b := evs[i], evs[j]
		c, err := farimemory.TryCompareEvidenceKeyOrder(
			cmpStr(a.Principal, b.Principal), cmpStr(a.Conversation, b.Conversation), cmpStr(a.Purpose, b.Purpose),
			cmpStr(a.Task, b.Task), a.Seq, b.Seq, a.EventTime.Unix(), b.EventTime.Unix(),
			int64(a.EventTime.Nanosecond()), int64(b.EventTime.Nanosecond()),
			cmpStr(a.RecordKey, b.RecordKey), cmpStr(a.Author, b.Author),
			cmpStr(string(a.Attribution), string(b.Attribution)), cmpStr(a.ID, b.ID),
		)
		return err == nil && c < 0
	})
}

func buildCorrections(evs []Evidence) ([]Correction, error) {
	var out []Correction
	for start := 0; start < len(evs); start += fariChunkSize {
		end := min(start+fariChunkSize, len(evs))
		flags := make([]faribuilder.CorrectionFlag, end-start)
		for i, ev := range evs[start:end] {
			flags[i] = faribuilder.CorrectionFlag{OrigIdx: int64(start + i), HasClaimRef: ev.ClaimRef != ""}
		}
		idxs, err := faribuilder.TryFilterCorrectionIndicesChunk(flags)
		if err != nil {
			return nil, err
		}
		for _, idx := range idxs {
			ev := evs[idx]
			out = append(out, Correction{
				ID: tupleDigest("corr/v1", ev.ID, ev.ClaimRef, ev.Supersedes), Tenant: ev.Tenant, Subject: ev.Subject,
				Principal: ev.Principal, Conversation: ev.Conversation, Purpose: ev.Purpose, Task: ev.Task,
				ClaimRef: ev.ClaimRef, Supersedes: ev.Supersedes, Grounds: ev.CorrectionGround,
				Author: ev.Author, Attribution: ev.Attribution, Build: ev.Build, EvidenceID: ev.ID, RecordedAt: ev.EventTime.UTC(),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		c, err := faribuilder.TryCompareCorrectionOrder(int64(out[i].Build), int64(out[j].Build), cmpStr(out[i].ClaimRef, out[j].ClaimRef), cmpStr(out[i].ID, out[j].ID))
		return err == nil && c < 0
	})
	return out, nil
}

func buildRelationships(specs []candidate) ([]Relationship, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	type relAgg struct {
		rel Relationship
		ids map[string]struct{}
	}
	agg := make(map[string]*relAgg)
	for start := 0; start < len(specs); start += fariChunkSize {
		end := min(start+fariChunkSize, len(specs))
		in := make([]faribuilder.RelSpecInput, end-start)
		for i, s := range specs[start:end] {
			ev, valid := s.ev, s.relKind != "" && s.relTo != ""
			rk := ""
			if valid {
				rk = tupleDigest("rel/v1", ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, ev.Author, s.relTo, s.relKind, string(ev.Attribution))
			}
			in[i] = faribuilder.RelSpecInput{OrigIdx: int64(start + i), RelId: rk, EvId: ev.ID, Valid: valid}
		}
		groups, err := faribuilder.TryPlanRelationshipsChunk(in)
		if err != nil {
			return nil, err
		}
		for _, g := range groups {
			cur, ok := agg[g.RelId]
			if !ok {
				s := specs[g.FirstSpecIdx]
				ev := s.ev
				cur = &relAgg{
					rel: Relationship{
						ID: g.RelId, Tenant: ev.Tenant, Subject: ev.Subject, Principal: ev.Principal,
						Conversation: ev.Conversation, Purpose: ev.Purpose, From: ev.Author, To: s.relTo,
						Kind: s.relKind, Attribution: ev.Attribution, HistoricalOnly: true,
					},
					ids: make(map[string]struct{}),
				}
				agg[g.RelId] = cur
			}
			for _, oIdx := range g.EvOrigIdxs {
				cur.ids[specs[oIdx].ev.ID] = struct{}{}
			}
		}
	}
	if len(agg) == 0 {
		return nil, nil
	}
	out := make([]Relationship, 0, len(agg))
	for _, item := range agg {
		for id := range item.ids {
			item.rel.EvidenceIDs = append(item.rel.EvidenceIDs, id)
		}
		sort.Strings(item.rel.EvidenceIDs)
		out = append(out, item.rel)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func buildEpisodes(evs []Evidence, corrections []Correction) ([]Episode, error) {
	if len(evs) == 0 {
		return nil, nil
	}
	groups := make(map[string][]int)
	var order []string
	for i, ev := range evs {
		k := tupleDigest("ep/v1", ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, ev.Task)
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], i)
	}
	sort.Strings(order)
	corrByScope := make(map[string][]Correction)
	for _, c := range corrections {
		k := tupleDigest("ep/v1", c.Tenant, c.Subject, c.Principal, c.Conversation, c.Purpose, c.Task)
		corrByScope[k] = append(corrByScope[k], c)
	}
	out := make([]Episode, len(order))
	for i, k := range order {
		idxs := groups[k]
		st, err := faribuilder.TryInitEpisodeFold()
		if err != nil {
			return nil, err
		}
		evIDs, summaries := make([]string, len(idxs)), make([]string, len(idxs))
		for start := 0; start < len(idxs); start += fariChunkSize {
			end := min(start+fariChunkSize, len(idxs))
			chunk := make([]faribuilder.EpisodeEvInput, end-start)
			for j, idx := range idxs[start:end] {
				ev := evs[idx]
				evIDs[start+j] = ev.ID
				summaries[start+j] = fmt.Sprintf("%s(%s): %s", ev.Author, ev.Attribution, ev.Body)
				chunk[j] = faribuilder.EpisodeEvInput{
					OrigIdx: int64(idx), AuthorHash: fariKey(ev.Author), QuestionHash: fariKey(ev.OpenQuestion),
					IsOpen: ev.Status == RecordOpen, HasTitle: ev.Title != "", Veto: ev.Veto, HasVetoReason: ev.VetoReason != "",
					Build: int64(ev.Build), HasClaimRef: ev.ClaimRef != "", EventSec: ev.EventTime.Unix(),
					EventNsec: int64(ev.EventTime.Nanosecond()), HasEventTime: !ev.EventTime.IsZero(),
				}
			}
			if st, err = faribuilder.TryStepEpisodeChunk(st, chunk); err != nil {
				return nil, err
			}
		}
		authors := collectEpStrings(evs, idxs, st.AuthorIdxs, st.AuthorOverflow, func(ev Evidence) string { return ev.Author })
		questions := collectEpStrings(evs, idxs, st.QIdxs, st.QOverflow, func(ev Evidence) string { return ev.OpenQuestion })
		first := evs[st.FirstIdx]
		ep := Episode{
			ID: k, Tenant: first.Tenant, Subject: first.Subject, Principal: first.Principal,
			Conversation: first.Conversation, Purpose: first.Purpose, Task: first.Task,
			Summary: strings.Join(summaries, " | "), EvidenceIDs: evIDs, Authors: authors,
			Closed: st.Closed, HasVeto: st.HasVeto, OpenQuestions: questions,
			Corrections: slices.Clone(corrByScope[k]), LatestBuild: int(st.LatestBuild),
		}
		if st.TitleIdx >= 0 {
			ep.Title = evs[st.TitleIdx].Title
		}
		if st.VetoReasonIdx >= 0 {
			ep.VetoReason = evs[st.VetoReasonIdx].VetoReason
		}
		if st.LatestClaimIdx >= 0 {
			ep.LatestClaim = evs[st.LatestClaimIdx].ClaimRef
		}
		if st.LastEvIdx >= 0 {
			ep.LastEventAt = evs[st.LastEvIdx].EventTime
		}
		out[i] = ep
	}
	return out, nil
}

func collectEpStrings(evs []Evidence, idxs []int, pick []int64, overflow bool, get func(Evidence) string) []string {
	var out []string
	if !overflow {
		for _, idx := range pick {
			out = append(out, get(evs[idx]))
		}
	} else {
		seen := make(map[string]struct{})
		for _, idx := range idxs {
			if s := get(evs[idx]); s != "" {
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					out = append(out, s)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func computeLogicalDigest(tenant, subject, policyRevision string, evs []Evidence, eps []Episode, rels []Relationship, corrs []Correction, conflicts []ConflictDetail) string {
	b, _ := json.Marshal(struct {
		Tenant         string           `json:"tenant"`
		Subject        string           `json:"subject"`
		PolicyRevision string           `json:"policyRevision"`
		Evidence       []Evidence       `json:"evidence"`
		Episodes       []Episode        `json:"episodes"`
		Relationships  []Relationship   `json:"relationships"`
		Corrections    []Correction     `json:"corrections"`
		Conflicts      []ConflictDetail `json:"conflicts"`
	}{tenant, subject, policyRevision, evs, eps, rels, corrs, conflicts})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func cloneManifest(m SourceManifest) SourceManifest { m.Sources = slices.Clone(m.Sources); return m }

func cloneGeneration(g Generation) Generation {
	out := g
	out.Manifest = cloneManifest(g.Manifest)
	out.Report.Conflicts, out.Report.MissingSources = slices.Clone(g.Report.Conflicts), slices.Clone(g.Report.MissingSources)
	out.Report.Sources = slices.Clone(g.Report.Sources)
	for i := range out.Report.Sources {
		out.Report.Sources[i].Cursor.OpenKeys = slices.Clone(out.Report.Sources[i].Cursor.OpenKeys)
	}
	out.Evidence = slices.Clone(g.Evidence)
	for i := range out.Evidence {
		out.Evidence[i].AccessLabels = slices.Clone(out.Evidence[i].AccessLabels)
		out.Evidence[i].Metadata = maps.Clone(out.Evidence[i].Metadata)
	}
	out.Episodes = slices.Clone(g.Episodes)
	for i := range out.Episodes {
		e := &out.Episodes[i]
		e.EvidenceIDs, e.Authors, e.OpenQuestions, e.Corrections = slices.Clone(e.EvidenceIDs), slices.Clone(e.Authors), slices.Clone(e.OpenQuestions), slices.Clone(e.Corrections)
	}
	out.Relationships = slices.Clone(g.Relationships)
	for i := range out.Relationships {
		out.Relationships[i].EvidenceIDs = slices.Clone(out.Relationships[i].EvidenceIDs)
	}
	out.Corrections = slices.Clone(g.Corrections)
	return out
}
