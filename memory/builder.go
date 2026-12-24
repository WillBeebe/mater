package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/mater/memory/internal/faribuilder"
	"github.com/WillBeebe/mater/memory/internal/farimemory"
)

const (
	defaultPageSize = 64
	fariChunkSize   = 256
)

type candidate struct {
	ev      Evidence
	relKind string
	relTo   string
	srcIdx  int
}

// buildGeneration scans sources deterministically by bounded page, classifies every
// candidate exactly once, detects cross-placement conflicts, honors local precedence
// over lossy exports, catches up open rows below cursor, and synthesizes normalized views.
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
	if err := manifest.Validate(); err != nil {
		return Generation{}, err
	}
	if manifest.Tenant != tenant || manifest.Subject != subject {
		return Generation{}, fmt.Errorf("%w: store=(%s,%s) manifest=(%s,%s)", ErrIdentityMismatch, tenant, subject, manifest.Tenant, manifest.Subject)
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
		return Generation{}, err
	}

	priorCursors := make(map[string]PageCursor)
	if opts.Incremental && prior != nil {
		for _, sc := range prior.Report.Sources {
			priorCursors[SourceKey(sc.SourceID, sc.Placement)] = sc.Cursor
		}
	}

	var scanned []SourceRecord
	var missingErr, accessErr error
	for entryIdx, entry := range sortedEntries {
		key, priorCur, cov := SourceKey(entry.SourceID, entry.Placement), priorCursors[SourceKey(entry.SourceID, entry.Placement)], covList[entryIdx]
		cov.Cursor.HighWaterSeq = priorCur.HighWaterSeq
		openSet := make(map[string]struct{}, len(priorCur.OpenKeys))
		for _, k := range priorCur.OpenKeys {
			openSet[k] = struct{}{}
		}
		reader := lookupPagedSource(sources, entry)
		if reader == nil {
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
			return Generation{}, perr
		}
		for offset, pages := 0, 0; pages < 100000; pages++ {
			if err := ctx.Err(); err != nil {
				return Generation{}, err
			}
			page, err := reader.ReadPage(ctx, entry, priorCur, offset, int(effPS))
			step, stErr := faribuilder.TryEvalPageStep(err != nil, page.SourceMissing, page.Inaccessible, entry.Required, page.HasMore, int64(page.NextOffset), int64(offset))
			if stErr != nil {
				return Generation{}, stErr
			}
			if step.Action == "read_err" || step.Action == "inaccessible" {
				cov.Error = step.ErrorMsg
				if err != nil {
					cov.Error = err.Error()
				}
				if accessErr == nil {
					if err != nil {
						accessErr = fmt.Errorf("%w: %s: %v", ErrSourceInaccessible, key, err)
					} else {
						accessErr = fmt.Errorf("%w: %s", ErrSourceInaccessible, key)
					}
				}
				break
			}
			if step.Action == "missing" {
				if step.MarkMissing {
					report.MissingSources, cov.Error = append(report.MissingSources, key), step.ErrorMsg
					if missingErr == nil {
						missingErr = fmt.Errorf("%w: %s", ErrMissingRequiredSource, key)
					}
				}
				break
			}
			cov.Accessible = true
			if page.ReadBoundary != "" {
				cov.ReadBoundary = page.ReadBoundary
			}
			if page.Schema != "" {
				cov.Schema = page.Schema
			}
			for start := 0; start < len(page.Records); start += fariChunkSize {
				end := min(start+fariChunkSize, len(page.Records))
				metas := make([]faribuilder.PageRecordMeta, end-start)
				for i, rec := range page.Records[start:end] {
					metas[i] = faribuilder.PageRecordMeta{
						OrigIdx: int64(start + i), HasSourceId: rec.SourceID != "", HasPlacement: rec.Placement != "",
						HasLineage: rec.Lineage != "", HasRole: rec.Role != "", HasEffectiveKey: effectiveRecordKey(rec) != "",
						Seq: rec.Seq, Status: clampEnum(string(rec.Status)),
					}
				}
				out, bErr := faribuilder.TryBindAndTrackPageChunk(cov.Cursor.HighWaterSeq, metas)
				if bErr != nil {
					return Generation{}, bErr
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
					if rk := effectiveRecordKey(rec); act.OpenKeyAction > 0 {
						openSet[rk] = struct{}{}
					} else if act.OpenKeyAction < 0 {
						delete(openSet, rk)
					}
					scanned = append(scanned, rec)
					cov.Total++
				}
			}
			if step.Action == "non_advancing" {
				cov.Error = step.ErrorMsg
				if accessErr == nil {
					accessErr = fmt.Errorf("%w: %s: non-advancing page offset", ErrSourceInaccessible, key)
				}
				break
			}
			if step.ShouldBreak {
				break
			}
			offset = page.NextOffset
		}
		if cov.Accessible && cov.Total == 0 {
			cov.Empty = true
		}
		for k := range openSet {
			cov.Cursor.OpenKeys = append(cov.Cursor.OpenKeys, k)
		}
		sort.Strings(cov.Cursor.OpenKeys)
	}

	report.Total = len(scanned)
	sort.Strings(report.MissingSources)

	tenantH, subjectH := fariKey(tenant), fariKey(subject)
	deletedKeys, updatedGroups := make(map[string]struct{}), make(map[string]struct{})
	groups := make(map[string][]candidate)
	var groupKeys []string
	for start := 0; start < len(scanned); start += fariChunkSize {
		end := min(start+fariChunkSize, len(scanned))
		chunk := make([]farimemory.ScannedRecordInput, end-start)
		digests := make([]string, end-start)
		srcIdxs := make([]int, end-start)
		for i, rec := range scanned[start:end] {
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
			return Generation{}, berr
		}
		for _, idx := range res.DeletedIndices {
			deletedKeys[recordIdentityKey(scanned[idx])] = struct{}{}
		}
		for _, sd := range res.SourceDeltas {
			covList[sd.SourceIdx].Excluded += int(sd.Excluded)
			covList[sd.SourceIdx].Quarantined += int(sd.Quarantined)
		}
		report.Excluded += int(res.ExcludedTotal)
		report.Quarantined += int(res.QuarantinedTotal)
		for _, sc := range res.Conflicts {
			rec := scanned[sc.OrigIdx]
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
			rec, sidx := scanned[idx], srcIdxs[int(idx)-start]
			rec.ContentDigest = digests[int(idx)-start]
			if rec.Status == "" {
				rec.Status = RecordClosed
			}
			ev := evidenceFromRecord(rec)
			if len(activeRevocations) > 0 && recordMatchesRevocations(ev, activeRevocations) {
				covList[sidx].Excluded++
				report.Excluded++
				continue
			}
			gk := candidateGroupKey(ev)
			if _, exists := groups[gk]; !exists {
				groupKeys = append(groupKeys, gk)
			}
			updatedGroups[gk] = struct{}{}
			groups[gk] = append(groups[gk], candidate{ev: ev, relKind: rec.RelationKind, relTo: rec.RelationTarget, srcIdx: sidx})
		}
	}
	sort.Strings(groupKeys)

	priorByGroup := make(map[string]int)
	var priorFlags []faribuilder.PriorCarryFlags
	if opts.Incremental && prior != nil {
		priorFlags = make([]faribuilder.PriorCarryFlags, len(prior.Evidence))
		for i, prev := range prior.Evidence {
			_, inM := manifestSet[SourceKey(prev.SourceID, prev.Placement)]
			_, del1 := deletedKeys[prev.RecordKey+"|"+prev.Author+"|"+string(prev.Attribution)+"|"+prev.Principal+"|"+prev.Conversation]
			_, del2 := deletedKeys[prev.LogicalID+"|"+prev.Author+"|"+string(prev.Attribution)+"|"+prev.Principal+"|"+prev.Conversation]
			priorFlags[i] = faribuilder.PriorCarryFlags{
				OrigIdx: int64(i), InManifest: inM, Deleted: del1 || del2,
				Revoked: len(activeRevocations) > 0 && recordMatchesRevocations(prev, activeRevocations),
			}
		}
		for start := 0; start < len(priorFlags); start += fariChunkSize {
			idxs, err := faribuilder.TryPlanPriorGroupsChunk(priorFlags[start:min(start+fariChunkSize, len(priorFlags))])
			if err != nil {
				return Generation{}, err
			}
			for _, idx := range idxs {
				priorByGroup[candidateGroupKey(prior.Evidence[idx])] = int(idx)
			}
		}
	}

	resolvedEvidence, relSpecs, retainedGroups, err := resolveAllCandidateGroups(groupKeys, groups, prior, priorByGroup, covList, &report)
	if err != nil {
		return Generation{}, err
	}

	if opts.Incremental && prior != nil && len(priorFlags) > 0 {
		relsByEv := make(map[string][]Relationship, len(prior.Relationships))
		for _, r := range prior.Relationships {
			for _, eid := range r.EvidenceIDs {
				relsByEv[eid] = append(relsByEv[eid], r)
			}
		}
		for i, prev := range prior.Evidence {
			gk := candidateGroupKey(prev)
			_, priorFlags[i].InRetained = retainedGroups[gk]
			_, priorFlags[i].InUpdated = updatedGroups[gk]
		}
		for start := 0; start < len(priorFlags); start += fariChunkSize {
			carryIdxs, cerr := faribuilder.TryPlanIncrementalCarryChunk(priorFlags[start:min(start+fariChunkSize, len(priorFlags))])
			if cerr != nil {
				return Generation{}, cerr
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

	sortEvidenceCanonical(resolvedEvidence)
	corrections, err := buildCorrections(resolvedEvidence)
	if err != nil {
		return Generation{}, err
	}
	relationships, err := buildRelationships(relSpecs)
	if err != nil {
		return Generation{}, err
	}
	episodes, err := buildEpisodes(resolvedEvidence, corrections)
	if err != nil {
		return Generation{}, err
	}

	report.Sources = make([]SourceCoverage, len(sortedEntries))
	for i := range sortedEntries {
		report.Sources[i] = *covList[i]
	}
	report.CorpusSize = len(resolvedEvidence)
	logicalDigest := computeLogicalDigest(tenant, subject, manifest.PolicyRevision, resolvedEvidence, episodes, relationships, corrections, report.Conflicts)
	report.LogicalDigest = logicalDigest
	genID := tupleDigest("gen-id/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, strconv.FormatUint(seq, 10))[:24]
	report.GenerationID = genID
	pin := tupleDigest("pin/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, genID)

	gen := Generation{
		ID: genID, Sequence: seq, Tenant: tenant, Subject: subject, PolicyRevision: manifest.PolicyRevision, Pin: pin,
		Manifest: cloneManifest(manifest), Report: report, Evidence: resolvedEvidence, Episodes: episodes,
		Relationships: relationships, Corrections: corrections, CreatedAt: now,
	}
	fin, finErr := farimemory.TryFinalizeGenerationOutcome(missingErr != nil, accessErr != nil, int64(len(gen.Report.Conflicts)), opts.AutoActivate)
	if finErr != nil {
		return Generation{}, finErr
	}
	gen.Report.Status = GenerationStatus(fin.Status)
	switch fin.ErrKind {
	case "missing":
		gen.Report.BlockedReason = missingErr.Error()
		return gen, missingErr
	case "access":
		gen.Report.BlockedReason = accessErr.Error()
		return gen, accessErr
	case "conflict":
		gen.Report.BlockedReason = fmt.Sprintf("%d conflict(s) detected across placements", len(gen.Report.Conflicts))
		return gen, fmt.Errorf("%w: %s", ErrGenerationConflict, gen.Report.BlockedReason)
	}
	if fin.SetActivatedAt {
		gen.ActivatedAt = now
	}
	return gen, nil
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

func candidateToMeta(origIdx int, c candidate, gk string, tieRank int64) faribuilder.CandidateMeta {
	ev := c.ev
	return faribuilder.CandidateMeta{
		OrigIdx: int64(origIdx), SourceIdx: int64(c.srcIdx), GroupKey: gk, Version: ev.Version,
		Role: clampEnum(string(ev.Role)), Lossy: ev.Lossy, TieRank: tieRank, ContentDigest: fariKey(ev.ContentDigest),
		ClaimRef: fariKey(ev.ClaimRef), Supersedes: fariKey(ev.Supersedes), Build: int64(ev.Build), Verdict: fariKey(ev.Verdict), Status: clampEnum(string(ev.Status)),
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
				chunkPriors = append(chunkPriors, faribuilder.PriorGroupMeta{GroupKey: gk, PriorIdx: int64(pIdx), Version: prev.Version, ContentDigest: fariKey(prev.ContentDigest), Status: clampEnum(string(prev.Status))})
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
		priors = []faribuilder.PriorGroupMeta{{GroupKey: gk, PriorIdx: int64(pIdx), Version: prev.Version, ContentDigest: fariKey(prev.ContentDigest), Status: clampEnum(string(prev.Status))}}
	}
	// Pass 1: scan exact scan order for closed-prior modification conflicts.
	if hasClosedPrior {
		for start := 0; start < len(batch); start += fariChunkSize {
			res, err := faribuilder.TryResolveCandidateGroupsChunk(toSubMetas(-1, nil, start, min(start+fariChunkSize, len(batch))), priors)
			if err != nil {
				return nil, nil, false, err
			}
			if len(res.Conflicts) > 0 && res.Conflicts[0].IsClosedConflict && res.Conflicts[0].PriorIdx >= 0 {
				conf := res.Conflicts[0]
				prev, rep := prior.Evidence[conf.PriorIdx], batch[conf.RepOrigIdx].ev
				report.Conflicts = append(report.Conflicts, ConflictDetail{
					LogicalID: rep.LogicalID, RecordKey: rep.RecordKey, Version: rep.Version,
					Placements: []string{SourceKey(prev.SourceID, prev.Placement), SourceKey(rep.SourceID, rep.Placement)},
					Digests:    []string{prev.ContentDigest, rep.ContentDigest}, Reason: conf.Reason,
				})
				return quarantineAll()
			}
		}
	}
	// Pass 2: fold 255-entry chunks with priors=nil to find global priority topIdx.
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

func recordIdentityKey(r SourceRecord) string {
	return effectiveLogicalID(r) + "|" + r.Author + "|" + string(r.Attribution) + "|" + r.Principal + "|" + r.Conversation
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
