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
)

const defaultPageSize = 64

type candidate struct {
	ev       Evidence
	relKind  string
	relTo    string
	srcOrder int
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

	pageSize := opts.PageSize
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	sortedEntries := slices.Clone(manifest.Sources)
	sort.Slice(sortedEntries, func(i, j int) bool {
		if sortedEntries[i].SourceID != sortedEntries[j].SourceID {
			return sortedEntries[i].SourceID < sortedEntries[j].SourceID
		}
		return sortedEntries[i].Placement < sortedEntries[j].Placement
	})

	manifestSet := make(map[string]SourceEntry, len(sortedEntries))
	for _, e := range sortedEntries {
		manifestSet[SourceKey(e.SourceID, e.Placement)] = e
	}

	report := GenerationReport{
		Tenant:         tenant,
		Subject:        subject,
		ManifestID:     manifest.ManifestID,
		PolicyRevision: manifest.PolicyRevision,
		Status:         GenerationStaging,
		BuiltAt:        now,
	}

	// M02: Require a single primary writer per lineage; competing primary writers
	// across placements conflict regardless of wall clock.
	primaryWriters := make(map[string][]SourceEntry)
	for _, e := range sortedEntries {
		if e.Role == RolePrimary {
			primaryWriters[e.Lineage] = append(primaryWriters[e.Lineage], e)
		}
	}
	for lineage, writers := range primaryWriters {
		if len(writers) > 1 {
			distinctWriters := make(map[string]struct{})
			placements := make([]string, 0, len(writers))
			for _, w := range writers {
				distinctWriters[w.Writer] = struct{}{}
				placements = append(placements, SourceKey(w.SourceID, w.Placement))
			}
			if len(distinctWriters) > 1 || len(writers) > 1 {
				sort.Strings(placements)
				report.Conflicts = append(report.Conflicts, ConflictDetail{
					LogicalID:  "lineage:" + lineage,
					Placements: placements,
					Reason:     "multiple primary writers declared for lineage",
				})
			}
		}
	}

	priorCursors := make(map[string]PageCursor)
	if opts.Incremental && prior != nil {
		for _, sc := range prior.Report.Sources {
			priorCursors[SourceKey(sc.SourceID, sc.Placement)] = sc.Cursor
		}
	}

	var scanned []SourceRecord
	covMap := make(map[string]*SourceCoverage, len(sortedEntries))
	openKeysBySource := make(map[string]map[string]struct{}, len(sortedEntries))
	var missingErr, accessErr error

	for _, entry := range sortedEntries {
		key := SourceKey(entry.SourceID, entry.Placement)
		cov := &SourceCoverage{
			SourceID:  entry.SourceID,
			Placement: entry.Placement,
			Role:      entry.Role,
		}
		covMap[key] = cov
		openSet := make(map[string]struct{})
		openKeysBySource[key] = openSet

		priorCur := priorCursors[key]
		for _, k := range priorCur.OpenKeys {
			openSet[k] = struct{}{}
		}
		cov.Cursor.HighWaterSeq = priorCur.HighWaterSeq

		reader := lookupPagedSource(sources, entry)
		if reader == nil {
			if entry.Required {
				report.MissingSources = append(report.MissingSources, key)
				cov.Error = "missing required source"
				if missingErr == nil {
					missingErr = fmt.Errorf("%w: %s", ErrMissingRequiredSource, key)
				}
			} else {
				cov.Error = "optional source absent"
			}
			continue
		}

		effPageSize := pageSize
		if entry.MaxPageSize > 0 && entry.MaxPageSize < effPageSize {
			effPageSize = entry.MaxPageSize
		}

		offset := 0
		pages := 0
		maxPages := 100000
		for pages < maxPages {
			if err := ctx.Err(); err != nil {
				return Generation{}, err
			}
			pages++
			page, err := reader.ReadPage(ctx, entry, priorCur, offset, effPageSize)
			if err != nil {
				cov.Error = err.Error()
				if accessErr == nil {
					accessErr = fmt.Errorf("%w: %s: %v", ErrSourceInaccessible, key, err)
				}
				break
			}
			if page.SourceMissing {
				if entry.Required {
					report.MissingSources = append(report.MissingSources, key)
					cov.Error = "missing required source"
					if missingErr == nil {
						missingErr = fmt.Errorf("%w: %s", ErrMissingRequiredSource, key)
					}
				}
				break
			}
			if page.Inaccessible {
				cov.Error = "source inaccessible"
				if accessErr == nil {
					accessErr = fmt.Errorf("%w: %s", ErrSourceInaccessible, key)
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
			for _, rec := range page.Records {
				// Bind source defaults when record leaves source/placement/role implicit.
				if rec.SourceID == "" {
					rec.SourceID = entry.SourceID
				}
				if rec.Placement == "" {
					rec.Placement = entry.Placement
				}
				if rec.Lineage == "" {
					rec.Lineage = entry.Lineage
				}
				if rec.Role == "" {
					rec.Role = entry.Role
				}
				if rec.Seq > cov.Cursor.HighWaterSeq {
					cov.Cursor.HighWaterSeq = rec.Seq
				}
				rk := effectiveRecordKey(rec)
				switch rec.Status {
				case RecordOpen:
					if rk != "" {
						openSet[rk] = struct{}{}
					}
				case RecordClosed, RecordDeleted:
					delete(openSet, rk)
				}
				scanned = append(scanned, rec)
				cov.Total++
			}
			if !page.HasMore {
				break
			}
			if page.NextOffset <= offset {
				cov.Error = "non-advancing page cursor"
				if accessErr == nil {
					accessErr = fmt.Errorf("%w: %s: non-advancing page offset", ErrSourceInaccessible, key)
				}
				break
			}
			offset = page.NextOffset
		}
		if cov.Accessible && cov.Total == 0 {
			cov.Empty = true
		}
		openSlice := make([]string, 0, len(openSet))
		for k := range openSet {
			openSlice = append(openSlice, k)
		}
		sort.Strings(openSlice)
		cov.Cursor.OpenKeys = openSlice
	}

	report.Total = len(scanned)
	sort.Strings(report.MissingSources)

	// Carry forward valid records from prior generation only for sources still present
	// in the current manifest when performing an incremental catch-up.
	replayedKeys := make(map[string]struct{}, len(scanned))
	deletedKeys := make(map[string]struct{})
	for _, rec := range scanned {
		skey := SourceKey(rec.SourceID, rec.Placement)
		lkey := recordIdentityKey(rec)
		replayedKeys[skey+"|"+lkey] = struct{}{}
		if rec.Status == RecordDeleted {
			deletedKeys[lkey] = struct{}{}
		}
	}

	// Classify every newly scanned record once before grouping.
	groups := make(map[string][]candidate)
	var groupKeys []string

	addToGroup := func(c candidate) {
		k := candidateGroupKey(c.ev)
		if _, exists := groups[k]; !exists {
			groupKeys = append(groupKeys, k)
		}
		groups[k] = append(groups[k], c)
	}

	for _, rec := range scanned {
		skey := SourceKey(rec.SourceID, rec.Placement)
		cov := covMap[skey]
		if cov == nil {
			cov = &SourceCoverage{SourceID: rec.SourceID, Placement: rec.Placement, Role: rec.Role}
			covMap[skey] = cov
		}

		// Step 1: Exclusions (fixtures, credentials, raw tools, private reasoning, deletions).
		if rec.Fixture || rec.HasCredentials || rec.RawToolOutput || rec.PrivateReasoning || rec.Status == RecordDeleted {
			cov.Excluded++
			report.Excluded++
			continue
		}

		// Step 2: Quarantine checks (tenant/subject mismatch, unresolved role, missing provenance, tampered digest, revocation).
		if rec.Tenant != tenant || rec.Subject != subject || rec.Role == RoleUnresolved || !rec.Role.Valid() {
			cov.Quarantined++
			report.Quarantined++
			continue
		}
		if rec.RecordKey == "" || rec.Principal == "" || rec.Conversation == "" || rec.Author == "" || !rec.Attribution.Valid() {
			cov.Quarantined++
			report.Quarantined++
			continue
		}
		if rec.ClaimRef != "" && rec.Supersedes == rec.ClaimRef {
			cov.Quarantined++
			report.Quarantined++
			report.Conflicts = append(report.Conflicts, ConflictDetail{
				LogicalID:  effectiveLogicalID(rec),
				RecordKey:  rec.RecordKey,
				Version:    rec.Version,
				Placements: []string{skey},
				Reason:     "self-referential correction cycle",
			})
			continue
		}
		computedDigest := sha256String(rec.Body)
		if rec.ContentDigest != "" && rec.ContentDigest != computedDigest {
			cov.Quarantined++
			report.Quarantined++
			report.Conflicts = append(report.Conflicts, ConflictDetail{
				LogicalID:  effectiveLogicalID(rec),
				RecordKey:  rec.RecordKey,
				Version:    rec.Version,
				Placements: []string{skey},
				Digests:    []string{rec.ContentDigest, computedDigest},
				Reason:     "content digest mismatch",
			})
			continue
		}
		rec.ContentDigest = computedDigest
		if rec.Status == "" {
			rec.Status = RecordClosed
		}

		ev := evidenceFromRecord(rec)
		if recordMatchesRevocations(ev, activeRevocations) {
			cov.Excluded++
			report.Excluded++
			continue
		}
		addToGroup(candidate{ev: ev, relKind: rec.RelationKind, relTo: rec.RelationTarget})
	}

	sort.Strings(groupKeys)

	priorByGroup := make(map[string]Evidence)
	if opts.Incremental && prior != nil {
		for _, prev := range prior.Evidence {
			skey := SourceKey(prev.SourceID, prev.Placement)
			if _, ok := manifestSet[skey]; !ok {
				continue
			}
			lkey := prev.RecordKey + "|" + prev.Author + "|" + string(prev.Attribution) + "|" + prev.Principal + "|" + prev.Conversation
			if _, deleted := deletedKeys[lkey]; deleted {
				continue
			}
			if _, deletedByRec := deletedKeys[prev.LogicalID+"|"+prev.Author+"|"+string(prev.Attribution)+"|"+prev.Principal+"|"+prev.Conversation]; deletedByRec {
				continue
			}
			if recordMatchesRevocations(prev, activeRevocations) {
				continue
			}
			gk := candidateGroupKey(prev)
			priorByGroup[gk] = prev
			if _, scannedAlready := groups[gk]; !scannedAlready {
				// Retained unchanged item from prior generation; not re-counted in pass delta.
				continue
			}
		}
	}

	var resolvedEvidence []Evidence
	retainedKeys := make(map[string]struct{})
	var relSpecs []candidate

	// Resolve every scanned group once so Indexed + Excluded + Duplicates + Quarantined == Total.
	for _, gk := range groupKeys {
		batch := groups[gk]
		// Verify immutable closed records cannot be silently rewritten or reopened without version advance.
		var closedConflict *ConflictDetail
		if prev, hasPrev := priorByGroup[gk]; hasPrev && prev.Status == RecordClosed {
			for _, cur := range batch {
				if cur.ev.Version <= prev.Version && (cur.ev.ContentDigest != prev.ContentDigest || cur.ev.Status != prev.Status) {
					skey := SourceKey(cur.ev.SourceID, cur.ev.Placement)
					closedConflict = &ConflictDetail{
						LogicalID:  cur.ev.LogicalID,
						RecordKey:  cur.ev.RecordKey,
						Version:    cur.ev.Version,
						Placements: []string{SourceKey(prev.SourceID, prev.Placement), skey},
						Digests:    []string{prev.ContentDigest, cur.ev.ContentDigest},
						Reason:     "closed record modified without version advance",
					}
					break
				}
			}
		}
		if closedConflict != nil {
			report.Conflicts = append(report.Conflicts, *closedConflict)
			for _, c := range batch {
				skey := SourceKey(c.ev.SourceID, c.ev.Placement)
				covMap[skey].Quarantined++
				report.Quarantined++
			}
			continue
		}

		// Rank candidates by RolePrecedence descending, then non-lossy before lossy.
		// Wall-clock timestamps (UpdatedAt) are NEVER used to break ties or pick winners.
		sort.SliceStable(batch, func(i, j int) bool {
			ri := batch[i].ev.Role.Precedence()
			rj := batch[j].ev.Role.Precedence()
			if ri != rj {
				return ri > rj
			}
			if batch[i].ev.Lossy != batch[j].ev.Lossy {
				return !batch[i].ev.Lossy
			}
			if batch[i].ev.SourceID != batch[j].ev.SourceID {
				return batch[i].ev.SourceID < batch[j].ev.SourceID
			}
			if batch[i].ev.Placement != batch[j].ev.Placement {
				return batch[i].ev.Placement < batch[j].ev.Placement
			}
			if batch[i].ev.RecordKey != batch[j].ev.RecordKey {
				return batch[i].ev.RecordKey < batch[j].ev.RecordKey
			}
			return batch[i].ev.ContentDigest < batch[j].ev.ContentDigest
		})

		top := batch[0]
		topRank := top.ev.Role.Precedence()
		topLossy := top.ev.Lossy

		var topTier []candidate
		var lowerTier []candidate
		for _, c := range batch {
			if c.ev.Role.Precedence() == topRank && c.ev.Lossy == topLossy {
				topTier = append(topTier, c)
			} else {
				lowerTier = append(lowerTier, c)
			}
		}

		// Detect equal-tier conflicts AND non-lossy divergent replicas regardless of timestamp.
		// Local authoritative records cleanly outrank lossy/export copies (M03), whereas
		// divergent non-export authoritative/replica bodies conflict across placements (M02).
		var authoritativeTier []candidate
		var lossyExportTier []candidate
		if top.ev.Role != RoleExport && !top.ev.Lossy {
			for _, c := range batch {
				if c.ev.Role != RoleExport && !c.ev.Lossy {
					authoritativeTier = append(authoritativeTier, c)
				} else {
					lossyExportTier = append(lossyExportTier, c)
				}
			}
		} else {
			authoritativeTier = topTier
			lossyExportTier = lowerTier
		}

		digests := make(map[string]struct{})
		placements := make([]string, 0, len(authoritativeTier))
		placementSet := make(map[string]struct{})
		conflict := false
		for _, c := range authoritativeTier {
			digests[c.ev.ContentDigest] = struct{}{}
			p := SourceKey(c.ev.SourceID, c.ev.Placement)
			if _, seen := placementSet[p]; !seen {
				placementSet[p] = struct{}{}
				placements = append(placements, p)
			}
			if c.ev.ContentDigest != top.ev.ContentDigest ||
				c.ev.ClaimRef != top.ev.ClaimRef ||
				c.ev.Supersedes != top.ev.Supersedes ||
				c.ev.Build != top.ev.Build ||
				c.ev.Verdict != top.ev.Verdict {
				conflict = true
			}
		}

		if conflict {
			digestList := make([]string, 0, len(digests))
			for d := range digests {
				digestList = append(digestList, d)
			}
			sort.Strings(digestList)
			sort.Strings(placements)
			report.Conflicts = append(report.Conflicts, ConflictDetail{
				LogicalID:  top.ev.LogicalID,
				RecordKey:  top.ev.RecordKey,
				Version:    top.ev.Version,
				Placements: placements,
				Digests:    digestList,
				Reason:     "conflicting record bodies across placements",
			})
			for _, c := range batch {
				skey := SourceKey(c.ev.SourceID, c.ev.Placement)
				covMap[skey].Quarantined++
				report.Quarantined++
			}
			continue
		}

		// Authoritative tier is consistent; winner is indexed, remaining identical copies
		// and superseded lossy/export records are accounted cleanly as Duplicates.
		winner := top.ev
		wskey := SourceKey(winner.SourceID, winner.Placement)
		covMap[wskey].Indexed++
		report.Indexed++
		resolvedEvidence = append(resolvedEvidence, winner)
		retainedKeys[gk] = struct{}{}
		if top.relKind != "" && top.relTo != "" {
			relSpecs = append(relSpecs, top)
		}

		for _, dup := range authoritativeTier[1:] {
			dskey := SourceKey(dup.ev.SourceID, dup.ev.Placement)
			covMap[dskey].Duplicates++
			report.Duplicates++
		}
		for _, sub := range lossyExportTier {
			sskey := SourceKey(sub.ev.SourceID, sub.ev.Placement)
			covMap[sskey].Duplicates++
			report.Duplicates++
		}
	}

	// Merge carried-forward prior records for incremental passes when not superseded/deleted.
	if opts.Incremental && prior != nil {
		for _, prev := range prior.Evidence {
			skey := SourceKey(prev.SourceID, prev.Placement)
			if _, ok := manifestSet[skey]; !ok {
				continue
			}
			gk := candidateGroupKey(prev)
			if _, replaced := retainedKeys[gk]; replaced {
				continue
			}
			lkey := prev.RecordKey + "|" + prev.Author + "|" + string(prev.Attribution) + "|" + prev.Principal + "|" + prev.Conversation
			lkeyAlt := prev.LogicalID + "|" + prev.Author + "|" + string(prev.Attribution) + "|" + prev.Principal + "|" + prev.Conversation
			if _, del := deletedKeys[lkey]; del {
				continue
			}
			if _, delAlt := deletedKeys[lkeyAlt]; delAlt {
				continue
			}
			if _, updated := groups[gk]; updated {
				// Current group quarantined or replaced this item.
				continue
			}
			if recordMatchesRevocations(prev, activeRevocations) {
				continue
			}
			resolvedEvidence = append(resolvedEvidence, prev)
			for _, prevRel := range priorRelsForEvidence(prior.Relationships, prev.ID) {
				relSpecs = append(relSpecs, candidate{ev: prev, relKind: prevRel.Kind, relTo: prevRel.To})
			}
		}
	}

	sortEvidenceCanonical(resolvedEvidence)
	corrections := buildCorrections(resolvedEvidence)
	relationships := buildRelationships(relSpecs)
	episodes := buildEpisodes(resolvedEvidence, corrections)

	// Sort coverage deterministically by source key.
	report.Sources = make([]SourceCoverage, 0, len(sortedEntries))
	for _, entry := range sortedEntries {
		cov := covMap[SourceKey(entry.SourceID, entry.Placement)]
		report.Sources = append(report.Sources, *cov)
	}
	report.CorpusSize = len(resolvedEvidence)

	// Compute deterministic logical digest across canonical corpus and conflicts
	// excluding ephemeral timestamps or build run IDs.
	logicalDigest := computeLogicalDigest(tenant, subject, manifest.PolicyRevision, resolvedEvidence, episodes, relationships, corrections, report.Conflicts)
	report.LogicalDigest = logicalDigest

	genID := tupleDigest("gen-id/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, strconv.FormatUint(seq, 10))[:24]
	report.GenerationID = genID
	pin := tupleDigest("pin/v1", tenant, subject, manifest.ManifestID, manifest.PolicyRevision, logicalDigest, genID)

	gen := Generation{
		ID:             genID,
		Sequence:       seq,
		Tenant:         tenant,
		Subject:        subject,
		PolicyRevision: manifest.PolicyRevision,
		Pin:            pin,
		Manifest:       cloneManifest(manifest),
		Report:         report,
		Evidence:       resolvedEvidence,
		Episodes:       episodes,
		Relationships:  relationships,
		Corrections:    corrections,
		CreatedAt:      now,
	}

	if missingErr != nil {
		gen.Report.Status = GenerationFailed
		gen.Report.BlockedReason = missingErr.Error()
		return gen, missingErr
	}
	if accessErr != nil {
		gen.Report.Status = GenerationFailed
		gen.Report.BlockedReason = accessErr.Error()
		return gen, accessErr
	}
	if len(gen.Report.Conflicts) > 0 {
		gen.Report.Status = GenerationBlocked
		gen.Report.BlockedReason = fmt.Sprintf("%d conflict(s) detected across placements", len(gen.Report.Conflicts))
		return gen, fmt.Errorf("%w: %s", ErrGenerationConflict, gen.Report.BlockedReason)
	}

	gen.Report.Status = GenerationValidated
	if opts.AutoActivate {
		gen.Report.Status = GenerationActive
		gen.ActivatedAt = now
	}
	return gen, nil
}

func lookupPagedSource(sources map[string]PagedSource, entry SourceEntry) PagedSource {
	if sources == nil {
		return nil
	}
	if s, ok := sources[SourceKey(entry.SourceID, entry.Placement)]; ok && s != nil {
		return s
	}
	// Convenience fallback when a manifest maps one placement per sourceID.
	if s, ok := sources[entry.SourceID]; ok && s != nil {
		return s
	}
	return nil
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
	return tupleDigest("cand/v1",
		ev.Tenant,
		ev.Subject,
		ev.Principal,
		ev.Conversation,
		ev.Purpose,
		ev.Task,
		ev.LogicalID,
		ev.Author,
		string(ev.Attribution),
	)
}

func evidenceFromRecord(r SourceRecord) Evidence {
	lid := effectiveLogicalID(r)
	labels := slices.Clone(r.AccessLabels)
	sort.Strings(labels)
	var meta map[string]string
	if len(r.Metadata) > 0 {
		meta = maps.Clone(r.Metadata)
	}
	id := tupleDigest("ev/v1",
		r.Tenant,
		r.Subject,
		r.Principal,
		r.Conversation,
		r.Purpose,
		r.Task,
		r.Lineage,
		r.RecordKey,
		lid,
		strconv.FormatUint(r.Version, 10),
		r.Author,
		string(r.Attribution),
		r.ContentDigest,
	)
	return Evidence{
		ID:               id,
		Tenant:           r.Tenant,
		Subject:          r.Subject,
		Principal:        r.Principal,
		Conversation:     r.Conversation,
		Purpose:          r.Purpose,
		Task:             r.Task,
		SourceID:         r.SourceID,
		Placement:        r.Placement,
		Lineage:          r.Lineage,
		Role:             r.Role,
		RecordKey:        r.RecordKey,
		LogicalID:        lid,
		Version:          r.Version,
		Seq:              r.Seq,
		ContentDigest:    r.ContentDigest,
		Author:           r.Author,
		Attribution:      r.Attribution,
		HistoricalRole:   r.HistoricalRole,
		Locator:          r.Locator,
		AccessLabels:     labels,
		Title:            r.Title,
		Body:             r.Body,
		ClaimRef:         r.ClaimRef,
		Supersedes:       r.Supersedes,
		CorrectionGround: r.CorrectionGround,
		Build:            r.Build,
		Verifier:         r.Verifier,
		Verdict:          r.Verdict,
		Veto:             r.Veto,
		VetoReason:       r.VetoReason,
		OpenQuestion:     r.OpenQuestion,
		EventTime:        r.EventTime.UTC(),
		RecordedTime:     r.RecordedTime.UTC(),
		Status:           r.Status,
		Lossy:            r.Lossy,
		Metadata:         meta,
	}
}

func sortEvidenceCanonical(evs []Evidence) {
	sort.Slice(evs, func(i, j int) bool {
		a, b := evs[i], evs[j]
		if a.Principal != b.Principal {
			return a.Principal < b.Principal
		}
		if a.Conversation != b.Conversation {
			return a.Conversation < b.Conversation
		}
		if a.Purpose != b.Purpose {
			return a.Purpose < b.Purpose
		}
		if a.Task != b.Task {
			return a.Task < b.Task
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		if !a.EventTime.Equal(b.EventTime) {
			return a.EventTime.Before(b.EventTime)
		}
		if a.RecordKey != b.RecordKey {
			return a.RecordKey < b.RecordKey
		}
		if a.Author != b.Author {
			return a.Author < b.Author
		}
		if a.Attribution != b.Attribution {
			return a.Attribution < b.Attribution
		}
		return a.ID < b.ID
	})
}

func buildCorrections(evs []Evidence) []Correction {
	var out []Correction
	for _, ev := range evs {
		if ev.ClaimRef == "" {
			continue
		}
		out = append(out, Correction{
			ID:           tupleDigest("corr/v1", ev.ID, ev.ClaimRef, ev.Supersedes),
			Tenant:       ev.Tenant,
			Subject:      ev.Subject,
			Principal:    ev.Principal,
			Conversation: ev.Conversation,
			Purpose:      ev.Purpose,
			Task:         ev.Task,
			ClaimRef:     ev.ClaimRef,
			Supersedes:   ev.Supersedes,
			Grounds:      ev.CorrectionGround,
			Author:       ev.Author,
			Attribution:  ev.Attribution,
			Build:        ev.Build,
			EvidenceID:   ev.ID,
			RecordedAt:   ev.EventTime.UTC(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Build != out[j].Build {
			return out[i].Build < out[j].Build
		}
		if out[i].ClaimRef != out[j].ClaimRef {
			return out[i].ClaimRef < out[j].ClaimRef
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func buildRelationships(specs []candidate) []Relationship {
	if len(specs) == 0 {
		return nil
	}
	type relAgg struct {
		rel Relationship
		ids map[string]struct{}
	}
	agg := make(map[string]*relAgg)
	for _, s := range specs {
		ev := s.ev
		if s.relKind == "" || s.relTo == "" {
			continue
		}
		rk := tupleDigest("rel/v1", ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, ev.Author, s.relTo, s.relKind, string(ev.Attribution))
		cur, ok := agg[rk]
		if !ok {
			cur = &relAgg{
				rel: Relationship{
					ID:             rk,
					Tenant:         ev.Tenant,
					Subject:        ev.Subject,
					Principal:      ev.Principal,
					Conversation:   ev.Conversation,
					Purpose:        ev.Purpose,
					From:           ev.Author,
					To:             s.relTo,
					Kind:           s.relKind,
					Attribution:    ev.Attribution,
					HistoricalOnly: true,
				},
				ids: make(map[string]struct{}),
			}
			agg[rk] = cur
		}
		cur.ids[ev.ID] = struct{}{}
	}
	out := make([]Relationship, 0, len(agg))
	for _, item := range agg {
		eids := make([]string, 0, len(item.ids))
		for id := range item.ids {
			eids = append(eids, id)
		}
		sort.Strings(eids)
		item.rel.EvidenceIDs = eids
		out = append(out, item.rel)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func priorRelsForEvidence(rels []Relationship, evidenceID string) []Relationship {
	var out []Relationship
	for _, r := range rels {
		if slices.Contains(r.EvidenceIDs, evidenceID) {
			out = append(out, r)
		}
	}
	return out
}

func buildEpisodes(evs []Evidence, corrections []Correction) []Episode {
	if len(evs) == 0 {
		return nil
	}
	type epGroup struct {
		key   string
		first Evidence
		evs   []Evidence
	}
	groups := make(map[string]*epGroup)
	var order []string
	for _, ev := range evs {
		k := tupleDigest("ep/v1", ev.Tenant, ev.Subject, ev.Principal, ev.Conversation, ev.Purpose, ev.Task)
		g, ok := groups[k]
		if !ok {
			g = &epGroup{key: k, first: ev}
			groups[k] = g
			order = append(order, k)
		}
		g.evs = append(g.evs, ev)
	}
	sort.Strings(order)

	corrByScope := make(map[string][]Correction)
	for _, c := range corrections {
		k := tupleDigest("ep/v1", c.Tenant, c.Subject, c.Principal, c.Conversation, c.Purpose, c.Task)
		corrByScope[k] = append(corrByScope[k], c)
	}

	out := make([]Episode, 0, len(order))
	for _, k := range order {
		g := groups[k]
		ep := Episode{
			ID:           k,
			Tenant:       g.first.Tenant,
			Subject:      g.first.Subject,
			Principal:    g.first.Principal,
			Conversation: g.first.Conversation,
			Purpose:      g.first.Purpose,
			Task:         g.first.Task,
			Closed:       true,
			Corrections:  slices.Clone(corrByScope[k]),
		}
		authorSet := make(map[string]struct{})
		qSet := make(map[string]struct{})
		var summaries []string
		for _, ev := range g.evs {
			ep.EvidenceIDs = append(ep.EvidenceIDs, ev.ID)
			authorSet[ev.Author] = struct{}{}
			if ev.Status == RecordOpen {
				ep.Closed = false
			}
			if ev.Title != "" && ep.Title == "" {
				ep.Title = ev.Title
			}
			if ev.Veto {
				ep.HasVeto = true
				if ev.VetoReason != "" {
					ep.VetoReason = ev.VetoReason
				}
			}
			if ev.OpenQuestion != "" {
				qSet[ev.OpenQuestion] = struct{}{}
			}
			if ev.Build > ep.LatestBuild && ev.ClaimRef != "" {
				ep.LatestBuild = ev.Build
				ep.LatestClaim = ev.ClaimRef
			}
			if ev.EventTime.After(ep.LastEventAt) {
				ep.LastEventAt = ev.EventTime
			}
			summaries = append(summaries, fmt.Sprintf("%s(%s): %s", ev.Author, ev.Attribution, ev.Body))
		}
		for a := range authorSet {
			ep.Authors = append(ep.Authors, a)
		}
		sort.Strings(ep.Authors)
		for q := range qSet {
			ep.OpenQuestions = append(ep.OpenQuestions, q)
		}
		sort.Strings(ep.OpenQuestions)
		ep.Summary = strings.Join(summaries, " | ")
		out = append(out, ep)
	}
	return out
}

func computeLogicalDigest(
	tenant, subject, policyRevision string,
	evs []Evidence,
	eps []Episode,
	rels []Relationship,
	corrs []Correction,
	conflicts []ConflictDetail,
) string {
	type canonicalPayload struct {
		Tenant         string           `json:"tenant"`
		Subject        string           `json:"subject"`
		PolicyRevision string           `json:"policyRevision"`
		Evidence       []Evidence       `json:"evidence"`
		Episodes       []Episode        `json:"episodes"`
		Relationships  []Relationship   `json:"relationships"`
		Corrections    []Correction     `json:"corrections"`
		Conflicts      []ConflictDetail `json:"conflicts"`
	}
	payload := canonicalPayload{
		Tenant:         tenant,
		Subject:        subject,
		PolicyRevision: policyRevision,
		Evidence:       evs,
		Episodes:       eps,
		Relationships:  rels,
		Corrections:    corrs,
		Conflicts:      conflicts,
	}
	b, _ := json.Marshal(payload)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func cloneManifest(m SourceManifest) SourceManifest {
	out := m
	out.Sources = slices.Clone(m.Sources)
	return out
}

func cloneGeneration(g Generation) Generation {
	out := g
	out.Manifest = cloneManifest(g.Manifest)
	out.Report.Conflicts = slices.Clone(g.Report.Conflicts)
	out.Report.MissingSources = slices.Clone(g.Report.MissingSources)
	out.Report.Sources = make([]SourceCoverage, len(g.Report.Sources))
	for i, s := range g.Report.Sources {
		s.Cursor.OpenKeys = slices.Clone(s.Cursor.OpenKeys)
		out.Report.Sources[i] = s
	}
	out.Evidence = make([]Evidence, len(g.Evidence))
	for i, e := range g.Evidence {
		e.AccessLabels = slices.Clone(e.AccessLabels)
		if e.Metadata != nil {
			e.Metadata = maps.Clone(e.Metadata)
		}
		out.Evidence[i] = e
	}
	out.Episodes = make([]Episode, len(g.Episodes))
	for i, ep := range g.Episodes {
		ep.EvidenceIDs = slices.Clone(ep.EvidenceIDs)
		ep.Authors = slices.Clone(ep.Authors)
		ep.OpenQuestions = slices.Clone(ep.OpenQuestions)
		ep.Corrections = slices.Clone(ep.Corrections)
		out.Episodes[i] = ep
	}
	out.Relationships = make([]Relationship, len(g.Relationships))
	for i, rel := range g.Relationships {
		rel.EvidenceIDs = slices.Clone(rel.EvidenceIDs)
		out.Relationships[i] = rel
	}
	out.Corrections = slices.Clone(g.Corrections)
	return out
}
