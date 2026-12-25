package memory

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var builderBaseTime = time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

func forEachBuilderEngine(t *testing.T, fn func(t *testing.T, eng Engine)) {
	t.Helper()
	t.Run("store", func(t *testing.T) {
		st, err := NewStore("demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		fn(t, st)
	})
	t.Run("filestore", func(t *testing.T) {
		fs, err := OpenFileStore(t.TempDir(), "demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		fn(t, fs)
	})
}

func makeBuilderManifest(id, policy string, entries ...SourceEntry) SourceManifest {
	return SourceManifest{
		ManifestID:     id,
		Tenant:         "demo",
		Subject:        "obs",
		PolicyRevision: policy,
		CreatedAt:      builderBaseTime,
		Sources:        entries,
	}
}

func makeBuilderRec(seq uint64, rk, lid, body string) SourceRecord {
	return SourceRecord{
		RecordKey:    rk,
		LogicalID:    lid,
		Version:      1,
		Seq:          seq,
		Status:       RecordClosed,
		EventTime:    builderBaseTime.Add(time.Duration(seq) * time.Second),
		Tenant:       "demo",
		Subject:      "obs",
		Principal:    "op",
		Conversation: "conv-1",
		Purpose:      "review",
		Task:         "task-1",
		Author:       "editor",
		Attribution:  AttributionSelf,
		Body:         body,
	}
}

func canonicalizeConflicts(in []ConflictDetail) []ConflictDetail {
	out := make([]ConflictDetail, len(in))
	for i, c := range in {
		cp := c
		cp.Placements = slices.Clone(c.Placements)
		cp.Digests = slices.Clone(c.Digests)
		sort.Strings(cp.Placements)
		sort.Strings(cp.Digests)
		out[i] = cp
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Reason != b.Reason {
			return a.Reason < b.Reason
		}
		if a.LogicalID != b.LogicalID {
			return a.LogicalID < b.LogicalID
		}
		if a.RecordKey != b.RecordKey {
			return a.RecordKey < b.RecordKey
		}
		if a.Version != b.Version {
			return a.Version < b.Version
		}
		if pa, pb := fmt.Sprint(a.Placements), fmt.Sprint(b.Placements); pa != pb {
			return pa < pb
		}
		return fmt.Sprint(a.Digests) < fmt.Sprint(b.Digests)
	})
	return out
}

func assertBalancedReport(t *testing.T, label string, r GenerationReport) {
	t.Helper()
	if !r.AccountingBalanced() {
		t.Fatalf("%s: report accounting unbalanced: total=%d idx=%d excl=%d dup=%d quar=%d",
			label, r.Total, r.Indexed, r.Excluded, r.Duplicates, r.Quarantined)
	}
	for _, sc := range r.Sources {
		sum := sc.Indexed + sc.Excluded + sc.Duplicates + sc.Quarantined
		if sc.Total != sum {
			t.Fatalf("%s: source %s accounting unbalanced: total=%d sum=%d (%+v)",
				label, SourceKey(sc.SourceID, sc.Placement), sc.Total, sum, sc)
		}
	}
}

// assertEqualLogicalGeneration implements the exact EqualLogicalGeneration comparator
// from r_generation_v3 §3 (comparing normalized outputs, canonicalized conflicts,
// missing sources, and per-SourceKey metadata/cursors while excluding ephemeral IDs/deltas).
func assertEqualLogicalGeneration(t *testing.T, label string, inc, full Generation) {
	t.Helper()
	assertBalancedReport(t, label+"/inc", inc.Report)
	assertBalancedReport(t, label+"/full", full.Report)

	if inc.Tenant != full.Tenant || inc.Subject != full.Subject || inc.PolicyRevision != full.PolicyRevision {
		t.Fatalf("%s: identity/policy mismatch: inc=(%s,%s,%s) full=(%s,%s,%s)",
			label, inc.Tenant, inc.Subject, inc.PolicyRevision, full.Tenant, full.Subject, full.PolicyRevision)
	}
	if inc.Report.Status != full.Report.Status || inc.Report.CorpusSize != full.Report.CorpusSize {
		t.Fatalf("%s: status/corpus mismatch: inc=(%s,%d) full=(%s,%d)",
			label, inc.Report.Status, inc.Report.CorpusSize, full.Report.Status, full.Report.CorpusSize)
	}
	if inc.Report.LogicalDigest != full.Report.LogicalDigest {
		t.Fatalf("%s: LogicalDigest mismatch:\n inc=%s (ev=%d conflicts=%+v)\nfull=%s (ev=%d conflicts=%+v)",
			label, inc.Report.LogicalDigest, len(inc.Evidence), inc.Report.Conflicts,
			full.Report.LogicalDigest, len(full.Evidence), full.Report.Conflicts)
	}
	if !reflect.DeepEqual(inc.Evidence, full.Evidence) {
		t.Fatalf("%s: Evidence mismatch:\n inc=%+v\nfull=%+v", label, inc.Evidence, full.Evidence)
	}
	if !reflect.DeepEqual(inc.Episodes, full.Episodes) {
		t.Fatalf("%s: Episodes mismatch:\n inc=%+v\nfull=%+v", label, inc.Episodes, full.Episodes)
	}
	if !reflect.DeepEqual(inc.Relationships, full.Relationships) {
		t.Fatalf("%s: Relationships mismatch:\n inc=%+v\nfull=%+v", label, inc.Relationships, full.Relationships)
	}
	if !reflect.DeepEqual(inc.Corrections, full.Corrections) {
		t.Fatalf("%s: Corrections mismatch:\n inc=%+v\nfull=%+v", label, inc.Corrections, full.Corrections)
	}
	if !reflect.DeepEqual(canonicalizeConflicts(inc.Report.Conflicts), canonicalizeConflicts(full.Report.Conflicts)) {
		t.Fatalf("%s: Conflicts mismatch:\n inc=%+v\nfull=%+v", label, inc.Report.Conflicts, full.Report.Conflicts)
	}
	if !slices.Equal(inc.Report.MissingSources, full.Report.MissingSources) {
		t.Fatalf("%s: MissingSources mismatch: inc=%v full=%v", label, inc.Report.MissingSources, full.Report.MissingSources)
	}
	if len(inc.Report.Sources) != len(full.Report.Sources) {
		t.Fatalf("%s: Sources len mismatch: inc=%d full=%d", label, len(inc.Report.Sources), len(full.Report.Sources))
	}
	for i := range inc.Report.Sources {
		a, b := inc.Report.Sources[i], full.Report.Sources[i]
		if a.SourceID != b.SourceID || a.Placement != b.Placement || a.Role != b.Role ||
			a.Accessible != b.Accessible || a.Schema != b.Schema ||
			a.Cursor.HighWaterSeq != b.Cursor.HighWaterSeq || !slices.Equal(a.Cursor.OpenKeys, b.Cursor.OpenKeys) {
			t.Fatalf("%s: source[%d] mismatch:\n inc=%+v\nfull=%+v", label, i, a, b)
		}
	}
}

func buildFreshFull(t *testing.T, manifest SourceManifest, sources map[string]PagedSource, revs []Revocation, opts BuildOptions) (Generation, error) {
	t.Helper()
	st, err := NewStore(manifest.Tenant, manifest.Subject)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range revs {
		if err := st.Revoke(r); err != nil {
			t.Fatal(err)
		}
	}
	opts.Incremental = false
	return st.BuildGeneration(t.Context(), manifest, sources, opts)
}

func TestBuilderSnapshotEquivalenceReplacementDeletesReordering(t *testing.T) {
	forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
		ctx := t.Context()
		entry := SourceEntry{SourceID: "rep", Placement: "local", Lineage: "lin-rep", Role: RolePrimary, Writer: "w1", Required: true}
		m1 := makeBuilderManifest("m-rep-1", "pol-1", entry)
		r1 := makeBuilderRec(1, "rk-b", "rk-b", "body-b-v1")
		r2 := makeBuilderRec(2, "rk-c", "rk-c", "body-c-v1")
		r2.Status = RecordOpen
		src := NewStaticSnapshotSource(SourceModeReplacement, r1, r2)
		srcs := map[string]PagedSource{SourceKey("rep", "local"): src}

		g1, err := eng.BuildGeneration(ctx, m1, srcs, BuildOptions{PageSize: 1, AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("g1: %v", err)
		}
		if src.OpenCount() != 1 || src.CloseCount() != 1 {
			t.Fatalf("expected 1 open/close on g1, got open=%d close=%d", src.OpenCount(), src.CloseCount())
		}
		if g1.Report.Sources[0].Cursor.HighWaterSeq != 0 || len(g1.Report.Sources[0].Cursor.OpenKeys) != 0 {
			t.Fatalf("replacement source must zero cursor, got %+v", g1.Report.Sources[0].Cursor)
		}

		// Delete rk-b without tombstone, insert earlier key rk-a (reordering), and update open rk-c.
		src.Delete("rk-b")
		rEarly := makeBuilderRec(1, "rk-a", "rk-a", "inserted-earlier")
		r2Updated := makeBuilderRec(2, "rk-c", "rk-c", "body-c-v2-same-count")
		r2Updated.Status = RecordClosed
		src.AddOrUpdate(rEarly, r2Updated)

		m2 := makeBuilderManifest("m-rep-2", "pol-1", entry)
		g2, err := eng.BuildGeneration(ctx, m2, srcs, BuildOptions{PageSize: 1, Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("g2: %v", err)
		}
		if src.OpenCount() != 2 || src.CloseCount() != 2 {
			t.Fatalf("expected exactly 1 open/close for g2, got open=%d close=%d", src.OpenCount(), src.CloseCount())
		}
		full2, err := buildFreshFull(t, m2, srcs, nil, BuildOptions{PageSize: 2, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "replacement-delete-reorder", g2, full2)
		for _, ev := range g2.Evidence {
			if ev.RecordKey == "rk-b" {
				t.Fatalf("stale deleted replacement record rk-b survived: %+v", g2.Evidence)
			}
		}

		// PolicyRevision change on durable source forces full rescan with zero stale carry.
		durEntry := SourceEntry{SourceID: "dur", Placement: "main", Lineage: "lin-dur", Role: RolePrimary, Writer: "w1", Required: true}
		durSrc := NewStaticSnapshotSource(SourceModeDurableJournal,
			makeBuilderRec(1, "dk-1", "dk-1", "dur-1"),
			makeBuilderRec(2, "dk-2", "dk-2", "dur-2"),
		)
		mPol1 := makeBuilderManifest("m-pol-1", "pol-1", durEntry)
		if _, err := eng.BuildGeneration(ctx, mPol1, map[string]PagedSource{SourceKey("dur", "main"): durSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
			t.Fatalf("mPol1: %v", err)
		}
		durSrc.Delete("dk-1") // removed without tombstone; policy revision change must force full rescan
		mPol2 := makeBuilderManifest("m-pol-2", "pol-2", durEntry)
		gPol2, err := eng.BuildGeneration(ctx, mPol2, map[string]PagedSource{SourceKey("dur", "main"): durSrc}, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
		if err != nil {
			t.Fatalf("gPol2: %v", err)
		}
		fullPol2, err := buildFreshFull(t, mPol2, map[string]PagedSource{SourceKey("dur", "main"): durSrc}, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
		if err != nil {
			t.Fatalf("fullPol2: %v", err)
		}
		assertEqualLogicalGeneration(t, "policy-revision-change", gPol2, fullPol2)
		if len(gPol2.Evidence) != 1 || gPol2.Evidence[0].RecordKey != "dk-2" {
			t.Fatalf("expected only dk-2 after policy revision change, got %+v", gPol2.Evidence)
		}
	})
}

func TestBuilderSnapshotMixedSourcesPrecedenceAndInverseFallback(t *testing.T) {
	ctx := t.Context()

	t.Run("control_1a_1b_1c_rename_and_role_swap", func(t *testing.T) {
		st, _ := NewStore("demo", "obs")
		// 1b: Role swap on same SourceKey where record has Role == "".
		recNoRole := makeBuilderRec(1, "rk-role", "rk-role", "body-role")
		recNoRole.Role = ""
		src := NewStaticSnapshotSource(SourceModeDurableJournal, recNoRole)
		ePri := SourceEntry{SourceID: "src", Placement: "east", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
		m1 := makeBuilderManifest("m-1b-1", "pol-1", ePri)
		g1, err := st.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "east"): src}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil || len(g1.Evidence) != 1 || g1.Evidence[0].Role != RolePrimary {
			t.Fatalf("g1 role bind failed: err=%v ev=%+v", err, g1.Evidence)
		}
		eExp := SourceEntry{SourceID: "src", Placement: "east", Lineage: "lin-1", Role: RoleExport, Writer: "w1", Required: true}
		m2 := makeBuilderManifest("m-1b-2", "pol-1", eExp)
		g2, err := st.BuildGeneration(ctx, m2, map[string]PagedSource{SourceKey("src", "east"): src}, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("g2 role swap: %v", err)
		}
		full2, err := buildFreshFull(t, m2, map[string]PagedSource{SourceKey("src", "east"): src}, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "control-1b-role-swap", g2, full2)
		if g2.Evidence[0].Role != RoleExport {
			t.Fatalf("stale RolePrimary carried after role swap: %+v", g2.Evidence[0])
		}

		// 1a + 1c: Multi-source placement rename (replica@east -> replica@west) while primary@main is unchanged below cursor.
		st2, _ := NewStore("demo", "obs")
		priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
		repEast := SourceEntry{SourceID: "replica", Placement: "east", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
		repWest := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
		rPri := makeBuilderRec(1, "rk-1", "L1", "authoritative")
		rRep := makeBuilderRec(1, "rk-1", "L1", "authoritative")
		priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rPri)
		repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rRep)
		mC1 := makeBuilderManifest("m-1c-1", "pol-1", priE, repEast)
		if _, err := st2.BuildGeneration(ctx, mC1, map[string]PagedSource{
			SourceKey("primary", "main"): priSrc,
			SourceKey("replica", "east"): repSrc,
		}, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
			t.Fatalf("mC1: %v", err)
		}
		mC2 := makeBuilderManifest("m-1c-2", "pol-1", priE, repWest)
		srcsC2 := map[string]PagedSource{
			SourceKey("primary", "main"): priSrc,
			SourceKey("replica", "west"): repSrc,
		}
		gC2, err := st2.BuildGeneration(ctx, mC2, srcsC2, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("gC2: %v", err)
		}
		fullC2, err := buildFreshFull(t, mC2, srcsC2, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("fullC2: %v", err)
		}
		assertEqualLogicalGeneration(t, "control-1c-multi-rename", gC2, fullC2)
		if len(gC2.Evidence) != 1 || gC2.Evidence[0].SourceID != "primary" {
			t.Fatalf("replica@west displaced unchanged primary@main: %+v", gC2.Evidence)
		}
	})

	t.Run("control_2a_forward_precedence_and_auth_conflict", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			legE := SourceEntry{SourceID: "legacy", Placement: "side", Lineage: "lin-l", Role: RoleSegment, Writer: "wl", Required: true}

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk-1", "L1", "auth-body"))
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
			legSrc := NewStaticSource(makeBuilderRec(1, "rk-leg", "L-leg", "legacy-body"))
			m := makeBuilderManifest("m-2a", "pol-1", priE, expE, legE)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("export", "archive"): expSrc,
				SourceKey("legacy", "side"):    legSrc,
			}
			if _, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
				t.Fatalf("gen1: %v", err)
			}
			// Gen 2: primary unchanged below cursor; export adds lossy v2 copy of L1.
			lossyExp := makeBuilderRec(2, "rk-1", "L1", "lossy-truncated")
			lossyExp.Version = 2
			lossyExp.Lossy = true
			expSrc.AddOrUpdate(lossyExp)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("gen2 forward precedence: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "control-2a-forward-precedence", g2, full2)
			if g2.Report.Duplicates != 1 || g2.Report.Indexed != 0 {
				t.Fatalf("expected export counted as 1 duplicate and carried primary 0 indexed delta: %+v", g2.Report)
			}

			// 2a(ii): Unchanged primary below cursor vs newly scanned diverging replica at ver+1 -> cross-placement conflict!
			repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
			repSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
			divRep := makeBuilderRec(3, "rk-1", "L1", "diverging-replica-body")
			divRep.Version = 2
			repSrc.AddOrUpdate(divRep)
			mConf := makeBuilderManifest("m-2a-conf", "pol-1", priE, expE, legE, repE)
			srcsConf := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("export", "archive"): expSrc,
				SourceKey("legacy", "side"):    legSrc,
				SourceKey("replica", "west"):   repSrc,
			}
			gConf, confErr := eng.BuildGeneration(ctx, mConf, srcsConf, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if !errors.Is(confErr, ErrGenerationConflict) {
				t.Fatalf("expected ErrGenerationConflict against unchanged carried primary, got %v", confErr)
			}
			fullConf, fullConfErr := buildFreshFull(t, mConf, srcsConf, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if !errors.Is(fullConfErr, ErrGenerationConflict) {
				t.Fatalf("expected full build conflict too, got %v", fullConfErr)
			}
			assertEqualLogicalGeneration(t, "control-2a-cross-placement-conflict", gConf, fullConf)
			active, ok := eng.ActiveGeneration()
			if !ok || active.ID != g2.ID {
				t.Fatalf("conflicted gen activated! active=%s want=%s", active.ID, g2.ID)
			}
		})
	})

	t.Run("control_2b_mixed_source_inverse_shadowed_fallback", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}

			rPri := makeBuilderRec(1, "rk-1", "L1", "agreed-body")
			rPri.RelationKind, rPri.RelationTarget = "cited", "peer-pri"
			rRep := makeBuilderRec(1, "rk-1", "L1", "agreed-body")
			rRep.RelationKind, rRep.RelationTarget = "cited", "peer-rep"
			rPri2 := makeBuilderRec(2, "rk-2", "L2", "full-local-body")
			rExp2 := makeBuilderRec(2, "rk-2", "L2", "lossy-fallback-body")
			rExp2.Lossy = true
			rExp2.RelationKind, rExp2.RelationTarget = "referenced", "peer-exp"

			priSrc := NewStaticSnapshotSource(SourceModeReplacement, rPri, rPri2)
			repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rRep)
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rExp2)
			m := makeBuilderManifest("m-2b", "pol-1", priE, repE, expE)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("replica", "west"):   repSrc,
				SourceKey("export", "archive"): expSrc,
			}
			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}
			if len(g1.Evidence) != 2 || g1.Evidence[0].SourceID != "primary" || g1.Evidence[1].SourceID != "primary" {
				t.Fatalf("expected primary winners on g1, got %+v", g1.Evidence)
			}

			// Gen 2: replacement primary drops BOTH rk-1 and rk-2; durable replica & lossy export unchanged below cursor.
			priSrc.Delete("rk-1")
			priSrc.Delete("rk-2")
			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("g2 inverse fallback failed: %v", err)
			}
			if repSrc.OpenCount() != repSrc.CloseCount() || expSrc.OpenCount() != expSrc.CloseCount() || repSrc.OpenCount() < 2 {
				t.Fatalf("leaked or missing session on inverse fallback: rep=(%d,%d) exp=(%d,%d)",
					repSrc.OpenCount(), repSrc.CloseCount(), expSrc.OpenCount(), expSrc.CloseCount())
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "control-2b-inverse-fallback", g2, full2)
			if len(g2.Evidence) != 2 {
				t.Fatalf("expected both shadowed losers promoted, got %+v", g2.Evidence)
			}
		})
	})
}

type uncompactedJournalSource struct {
	mu       sync.RWMutex
	epoch    string
	boundary string
	records  []SourceRecord
	opens    atomic.Int64
	closes   atomic.Int64
}

func (u *uncompactedJournalSource) OpenSnapshot(ctx context.Context, entry SourceEntry, cursor PageCursor) (SnapshotSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u.mu.RLock()
	recs := slices.Clone(u.records)
	ep, bnd := u.epoch, u.boundary
	u.mu.RUnlock()
	openSet := make(map[string]struct{}, len(cursor.OpenKeys))
	for _, k := range cursor.OpenKeys {
		openSet[k] = struct{}{}
	}
	var filtered []SourceRecord
	for _, r := range recs {
		if cursor.HighWaterSeq == 0 && len(openSet) == 0 {
			filtered = append(filtered, r)
			continue
		}
		if r.Seq > cursor.HighWaterSeq {
			filtered = append(filtered, r)
			continue
		}
		if _, ok := openSet[effectiveRecordKey(r)]; ok {
			filtered = append(filtered, r)
		}
	}
	u.opens.Add(1)
	return &uncompactedSession{
		parent:  u,
		meta:    SnapshotMeta{SourceID: entry.SourceID, Placement: entry.Placement, Mode: SourceModeDurableJournal, Boundary: bnd, Epoch: ep, Schema: "journal/v1"},
		records: filtered,
	}, nil
}

func (u *uncompactedJournalSource) ReadPage(ctx context.Context, entry SourceEntry, cursor PageCursor, offset, pageSize int) (SourcePage, error) {
	sess, err := u.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return SourcePage{}, err
	}
	defer sess.Close()
	return sess.ReadPage(ctx, offset, pageSize)
}

type uncompactedSession struct {
	parent  *uncompactedJournalSource
	meta    SnapshotMeta
	records []SourceRecord
	closed  atomic.Bool
}

func (s *uncompactedSession) Meta() SnapshotMeta { return s.meta }
func (s *uncompactedSession) ReadPage(ctx context.Context, offset, pageSize int) (SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return SourcePage{}, err
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	if offset >= len(s.records) {
		return SourcePage{NextOffset: offset, HasMore: false, ReadBoundary: s.meta.Boundary, Schema: s.meta.Schema}, nil
	}
	end := min(offset+pageSize, len(s.records))
	return SourcePage{
		Records:      slices.Clone(s.records[offset:end]),
		NextOffset:   end,
		HasMore:      end < len(s.records),
		ReadBoundary: s.meta.Boundary,
		Schema:       s.meta.Schema,
	}, nil
}
func (s *uncompactedSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		s.parent.closes.Add(1)
	}
	return nil
}

func TestBuilderSnapshotSinglePlacementShadowedFallbackAndCoalescing(t *testing.T) {
	ctx := t.Context()

	// Control 2f (Warm 3-generation chain + tombstone omitting LogicalID/Purpose/Task).
	t.Run("warm_3gen_and_minimal_tombstone", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			entry := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
			m := makeBuilderManifest("m-2f", "pol-1", entry)

			recA := makeBuilderRec(1, "rk1", "L1", "shared-body")
			recA.Version = 2
			recA.RelationKind, recA.RelationTarget = "cited", "peer-1"
			recB := makeBuilderRec(2, "rk2", "L1", "shared-body")
			recB.Version = 1
			recB.RelationKind, recB.RelationTarget = "cited", "peer-2"
			recC := makeBuilderRec(3, "rk3", "L1", "shared-body")
			recC.Version = 1
			recC.RelationKind, recC.RelationTarget = "cited", "peer-3"

			src := NewStaticSnapshotSource(SourceModeDurableJournal, recA, recB, recC)
			srcs := map[string]PagedSource{SourceKey("primary", "main"): src}

			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}
			if len(g1.Evidence) != 1 || g1.Evidence[0].RecordKey != "rk1" || g1.Report.Duplicates != 2 {
				t.Fatalf("expected rk1 winner + 2 duplicates on g1, got ev=%+v rep=%+v", g1.Evidence, g1.Report)
			}

			// Gen 2: replace rk1 with tombstone at Seq=4 while rk2/rk3 stay unchanged below cursor.
			tomb1 := makeBuilderRec(4, "rk1", "L1", "")
			tomb1.Status = RecordDeleted
			src.AddOrUpdate(tomb1)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("g2: %v", err)
			}
			if src.OpenCount() != src.CloseCount() || src.OpenCount() < 2 {
				t.Fatalf("leaked or missing session on single-placement fallback: open=%d close=%d", src.OpenCount(), src.CloseCount())
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "control-2f-gen2", g2, full2)
			if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "rk2" || len(g2.Relationships) != 1 || g2.Relationships[0].To != "peer-2" {
				t.Fatalf("expected rk2 + peer-2 promoted on g2, got ev=%+v rel=%+v", g2.Evidence, g2.Relationships)
			}

			// Gen 3: tombstone rk2 OMITTING LogicalID, Purpose, Task, Author -> (SourceKey, effectiveRecordKey) recovers L1 and promotes rk3!
			tomb2 := SourceRecord{
				RecordKey: "rk2", Seq: 5, Status: RecordDeleted,
				Tenant: "demo", Subject: "obs",
			}
			src.AddOrUpdate(tomb2)
			g3, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if err != nil {
				t.Fatalf("g3: %v", err)
			}
			full3, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if err != nil {
				t.Fatalf("full3: %v", err)
			}
			assertEqualLogicalGeneration(t, "control-2f-gen3-minimal-tombstone", g3, full3)
			if len(g3.Evidence) != 1 || g3.Evidence[0].RecordKey != "rk3" || len(g3.Relationships) != 1 || g3.Relationships[0].To != "peer-3" {
				t.Fatalf("expected rk3 + peer-3 promoted on g3, got ev=%+v rel=%+v", g3.Evidence, g3.Relationships)
			}
		})
	})

	// Control 2f (Cold FileStore reopen fallback Option (b) when in-memory cache is empty).
	t.Run("cold_filestore_reopen_fallback", func(t *testing.T) {
		dir := t.TempDir()
		fs1, err := OpenFileStore(dir, "demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		entry := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
		m := makeBuilderManifest("m-2f-cold", "pol-1", entry)

		recA := makeBuilderRec(1, "rk1", "L1", "shared-body")
		recA.Version = 2
		recB := makeBuilderRec(2, "rk2", "L1", "shared-body")
		src := NewStaticSnapshotSource(SourceModeDurableJournal, recA, recB)
		srcs := map[string]PagedSource{SourceKey("primary", "main"): src}

		g1, err := fs1.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("g1: %v", err)
		}
		// Simulate cold process restart: evict in-memory candidate cache & reopen FileStore from disk.
		evictGenBuildState(g1)
		fs2, err := OpenFileStore(dir, "demo", "obs")
		if err != nil {
			t.Fatalf("reopen FileStore: %v", err)
		}

		tomb1 := makeBuilderRec(3, "rk1", "L1", "")
		tomb1.Status = RecordDeleted
		src.AddOrUpdate(tomb1)

		g2, err := fs2.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("cold incremental g2: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "control-2f-cold-reopen", g2, full2)
		if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "rk2" {
			t.Fatalf("cold reopen failed to recover shadowed rk2: %+v", g2.Evidence)
		}
		if src.OpenCount() != src.CloseCount() {
			t.Fatalf("leaked snapshot sessions on cold fallback: open=%d close=%d", src.OpenCount(), src.CloseCount())
		}
	})

	// Same-scan uncompacted append-only journal coalescing (including out-of-order open/delete).
	t.Run("same_scan_uncompacted_coalescing", func(t *testing.T) {
		entry := SourceEntry{SourceID: "journal", Placement: "main", Lineage: "lin-j", Role: RolePrimary, Writer: "w1", Required: true}
		m := makeBuilderManifest("m-coal", "pol-1", entry)

		r1Open := makeBuilderRec(1, "rk1", "L1", "body-shared")
		r1Open.Status = RecordOpen
		r2 := makeBuilderRec(2, "rk2", "L1", "body-shared")
		r1Del := makeBuilderRec(3, "rk1", "L1", "")
		r1Del.Status = RecordDeleted

		// Emit out-of-order: r1Del(Seq=3) BEFORE r1Open(Seq=1) to verify max-Seq coalescing AND OpenKeys cleanup!
		journal := &uncompactedJournalSource{
			epoch:    "ep-1",
			boundary: "journal:epoch=ep-1:lsn=3",
			records:  []SourceRecord{r1Del, r2, r1Open},
		}
		st, _ := NewStore("demo", "obs")
		gFull, err := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("journal", "main"): journal}, BuildOptions{PageSize: 1, AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("coalesced full build: %v", err)
		}
		assertBalancedReport(t, "coalesced-full", gFull.Report)
		if len(gFull.Evidence) != 1 || gFull.Evidence[0].RecordKey != "rk2" {
			t.Fatalf("expected rk2 after same-scan coalescing, got %+v", gFull.Evidence)
		}
		if len(gFull.Report.Sources[0].Cursor.OpenKeys) != 0 || gFull.Report.Sources[0].Cursor.HighWaterSeq != 3 {
			t.Fatalf("stale open key or cursor after out-of-order coalescing: %+v", gFull.Report.Sources[0].Cursor)
		}
		if journal.opens.Load() != 1 || journal.closes.Load() != 1 {
			t.Fatalf("expected 1 open/close, got %d/%d", journal.opens.Load(), journal.closes.Load())
		}
	})
}

func TestBuilderSnapshotNonAcceptedTombstoneScopeAbsentOptionalAndEpoch(t *testing.T) {
	ctx := t.Context()

	// Control 2c: Non-accepted updates (HasCredentials, RoleUnresolved, revoked AccessLabel) suppress stale carry.
	t.Run("control_2c_non_accepted_updates", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			entry := SourceEntry{SourceID: "dur", Placement: "main", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
			m := makeBuilderManifest("m-2c", "pol-1", entry)
			src := NewStaticSnapshotSource(SourceModeDurableJournal,
				makeBuilderRec(1, "r1", "L1", "clean-1"),
				makeBuilderRec(2, "r2", "L2", "clean-2"),
				makeBuilderRec(3, "r3", "L3", "clean-3"),
			)
			srcs := map[string]PagedSource{SourceKey("dur", "main"): src}
			if _, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
				t.Fatalf("g1: %v", err)
			}
			rev := Revocation{ID: "rev-sec", Tenant: "demo", Subject: "obs", AccessLabel: "secret"}
			if err := eng.Revoke(rev); err != nil {
				t.Fatal(err)
			}
			u1 := makeBuilderRec(4, "r1", "L1", "leaked-cred")
			u1.HasCredentials = true
			u2 := makeBuilderRec(5, "r2", "L2", "unresolved-role")
			u2.Role = RoleUnresolved
			u3 := makeBuilderRec(6, "r3", "L3", "newly-revoked")
			u3.AccessLabels = []string{"secret"}
			src.AddOrUpdate(u1, u2, u3)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("g2: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, []Revocation{rev}, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "control-2c-non-accepted", g2, full2)
			if len(g2.Evidence) != 0 {
				t.Fatalf("stale carry survived non-accepted updates: %+v", g2.Evidence)
			}
		})
	})

	// Control 2d(ii): Tombstone keyed by (SourceKey, effectiveRecordKey) never deletes other Purpose/Task or sibling placements.
	t.Run("control_2d_ii_tombstone_scope_isolation", func(t *testing.T) {
		st, _ := NewStore("demo", "obs")
		priE := SourceEntry{SourceID: "pri", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
		repE := SourceEntry{SourceID: "rep", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
		m := makeBuilderManifest("m-2d-ii", "pol-1", priE, repE)

		rPurpA := makeBuilderRec(1, "rk-a", "L1", "purpose-a")
		rPurpA.Purpose, rPurpA.Task = "A", "t1"
		rPurpB := makeBuilderRec(2, "rk-b", "L1", "purpose-b")
		rPurpB.Purpose, rPurpB.Task = "B", "t2"
		rRepA := makeBuilderRec(1, "rk-a", "L1", "purpose-a")
		rRepA.Purpose, rRepA.Task = "A", "t1"

		priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rPurpA, rPurpB)
		repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rRepA)
		srcs := map[string]PagedSource{
			SourceKey("pri", "main"): priSrc,
			SourceKey("rep", "west"): repSrc,
		}
		if _, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
			t.Fatalf("g1: %v", err)
		}
		tombA := rPurpA
		tombA.Seq, tombA.Status = 3, RecordDeleted
		priSrc.AddOrUpdate(tombA)

		g2, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("g2: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "control-2d-ii-tombstone-isolation", g2, full2)
		if len(g2.Evidence) != 2 {
			t.Fatalf("expected Purpose=B and sibling replica Purpose=A to survive, got %+v", g2.Evidence)
		}
	})

	// Control 2d(iii) + Defect D: absent optional source omits carry, resets cursor, and rescans on return;
	// foreign-scope rows do not pollute cursor; empty Status=="" clears openSet.
	t.Run("control_2d_iii_absent_optional_cursor_and_status_default", func(t *testing.T) {
		for _, missingViaFlag := range []bool{false, true} {
			name := "nil_reader"
			if missingViaFlag {
				name = "source_missing_flag"
			}
			t.Run(name, func(t *testing.T) {
				st, _ := NewStore("demo", "obs")
				priE := SourceEntry{SourceID: "pri", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				optE := SourceEntry{SourceID: "opt", Placement: "aux", Lineage: "lin-o", Role: RoleSegment, Writer: "wo", Required: false}
				m := makeBuilderManifest("m-opt", "pol-1", priE, optE)

				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "pk-1", "pk-1", "pri-1"))
				optClosed := makeBuilderRec(1, "ok-1", "ok-1", "opt-closed-1")
				optOpen := makeBuilderRec(2, "ok-2", "ok-2", "opt-open-draft")
				optOpen.Status = RecordOpen
				optAlien := makeBuilderRec(999, "alien", "alien", "wrong-tenant")
				optAlien.Tenant = "other-tenant"
				optSrc := NewStaticSnapshotSource(SourceModeDurableJournal, optClosed, optOpen, optAlien)

				srcs1 := map[string]PagedSource{
					SourceKey("pri", "main"): priSrc,
					SourceKey("opt", "aux"):  optSrc,
				}
				g1, err := st.BuildGeneration(ctx, m, srcs1, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				var optCov1 SourceCoverage
				for _, sc := range g1.Report.Sources {
					if sc.SourceID == "opt" {
						optCov1 = sc
					}
				}
				if optCov1.Cursor.HighWaterSeq != 2 || !slices.Equal(optCov1.Cursor.OpenKeys, []string{"ok-2"}) {
					t.Fatalf("foreign-tenant row polluted opt cursor or open key missing: %+v", optCov1.Cursor)
				}

				// Gen 2: optional source disappears.
				srcs2 := map[string]PagedSource{SourceKey("pri", "main"): priSrc}
				if missingViaFlag {
					optSrc.SetMissing(true)
					srcs2[SourceKey("opt", "aux")] = optSrc
				}
				g2, err := st.BuildGeneration(ctx, m, srcs2, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("g2 absent optional: %v", err)
				}
				full2, err := buildFreshFull(t, m, srcs2, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("full2: %v", err)
				}
				assertEqualLogicalGeneration(t, "absent-optional-g2", g2, full2)
				if len(g2.Evidence) != 1 || g2.Evidence[0].SourceID != "pri" {
					t.Fatalf("absent optional evidence leaked into g2: %+v", g2.Evidence)
				}

				// While absent, ok-2 closes with Status=="" (default closed) at same Seq=2.
				optSrc.SetMissing(false)
				optClosed2 := makeBuilderRec(2, "ok-2", "ok-2", "opt-now-closed")
				optClosed2.Status = ""
				optSrc.AddOrUpdate(optClosed2)

				// Gen 3: optional source returns -> cursor was reset to 0 so BOTH ok-1 (Seq=1) and closed ok-2 (Seq=2) are recovered!
				g3, err := st.BuildGeneration(ctx, m, srcs1, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("g3 optional returned: %v", err)
				}
				full3, err := buildFreshFull(t, m, srcs1, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("full3: %v", err)
				}
				assertEqualLogicalGeneration(t, "returned-optional-g3", g3, full3)
				if len(g3.Evidence) != 3 {
					t.Fatalf("expected all 3 records after optional return, got %+v", g3.Evidence)
				}
				for _, sc := range g3.Report.Sources {
					if sc.SourceID == "opt" && len(sc.Cursor.OpenKeys) != 0 {
						t.Fatalf("Status==\"\" default leaked in OpenKeys: %+v", sc.Cursor)
					}
				}
			})
		}
	})

	// Epoch bump on durable SnapshotSource forces full placement rescan and suppresses stale carry.
	t.Run("epoch_change_forces_full_rescan", func(t *testing.T) {
		st, _ := NewStore("demo", "obs")
		entry := SourceEntry{SourceID: "dur", Placement: "main", Lineage: "lin-e", Role: RolePrimary, Writer: "w1", Required: true}
		m := makeBuilderManifest("m-ep", "pol-1", entry)
		src := NewStaticSnapshotSource(SourceModeDurableJournal,
			makeBuilderRec(1, "k1", "k1", "ep1-old"),
			makeBuilderRec(2, "k2", "k2", "ep1-keep"),
		)
		srcs := map[string]PagedSource{SourceKey("dur", "main"): src}
		if _, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
			t.Fatalf("g1: %v", err)
		}
		// Compact/reset journal into epoch-2: k1 vanished and seq restarted at 1.
		src.Delete("k1")
		src.AddOrUpdate(makeBuilderRec(1, "k2", "k2", "ep1-keep"))
		src.SetEpoch("epoch-2")

		g2, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("g2 epoch change: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "epoch-change", g2, full2)
		if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "k2" {
			t.Fatalf("stale epoch-1 row k1 carried into epoch-2: %+v", g2.Evidence)
		}
		if src.OpenCount() != src.CloseCount() {
			t.Fatalf("leaked snapshot sessions on epoch rescan: open=%d close=%d", src.OpenCount(), src.CloseCount())
		}
	})

	// Control 2e: History-dependent closed-version violation blocks activation on both durable and replacement SnapshotSource.
	t.Run("control_2e_closed_version_conflict", func(t *testing.T) {
		for _, mode := range []SourceMode{SourceModeDurableJournal, SourceModeReplacement} {
			t.Run(string(mode), func(t *testing.T) {
				st, _ := NewStore("demo", "obs")
				entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-c", Role: RolePrimary, Writer: "w1", Required: true}
				m := makeBuilderManifest("m-2e", "pol-1", entry)
				src := NewStaticSnapshotSource(mode, makeBuilderRec(1, "k1", "k1", "immutable-v1"))
				srcs := map[string]PagedSource{SourceKey("src", "main"): src}
				g1, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatal(err)
				}
				tampered := makeBuilderRec(2, "k1", "k1", "mutated-without-version-bump")
				tampered.Version = 1
				src.AddOrUpdate(tampered)
				g2, err := st.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(err, ErrGenerationConflict) || g2.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked, got err=%v status=%s", err, g2.Report.Status)
				}
				active, ok := st.ActiveGeneration()
				if !ok || active.ID != g1.ID {
					t.Fatalf("active gen mutated on closed conflict: got=%s want=%s", active.ID, g1.ID)
				}
			})
		}
	})
}

type faultSnapshotSource struct {
	meta   SnapshotMeta
	pages  []SourcePage
	onPage func(ctx context.Context, pageIdx int) error
	opens  atomic.Int64
	closes atomic.Int64
}

func (f *faultSnapshotSource) OpenSnapshot(ctx context.Context, _ SourceEntry, _ PageCursor) (SnapshotSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.opens.Add(1)
	return &faultSnapshotSession{parent: f}, nil
}

func (f *faultSnapshotSource) ReadPage(ctx context.Context, entry SourceEntry, cursor PageCursor, offset, pageSize int) (SourcePage, error) {
	sess, err := f.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return SourcePage{}, err
	}
	defer sess.Close()
	return sess.ReadPage(ctx, offset, pageSize)
}

type faultSnapshotSession struct {
	parent *faultSnapshotSource
	closed atomic.Bool
}

func (s *faultSnapshotSession) Meta() SnapshotMeta { return s.parent.meta }
func (s *faultSnapshotSession) ReadPage(ctx context.Context, offset, _ int) (SourcePage, error) {
	if s.parent.onPage != nil {
		if err := s.parent.onPage(ctx, offset); err != nil {
			return SourcePage{}, err
		}
	}
	if offset < len(s.parent.pages) {
		return s.parent.pages[offset], nil
	}
	return SourcePage{NextOffset: offset, HasMore: false, ReadBoundary: s.parent.meta.Boundary, Schema: s.parent.meta.Schema}, nil
}
func (s *faultSnapshotSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		s.parent.closes.Add(1)
	}
	return nil
}

type faultLegacySource struct {
	pages  []SourcePage
	onPage func(ctx context.Context, pageIdx int) error
}

func (f *faultLegacySource) ReadPage(ctx context.Context, _ SourceEntry, _ PageCursor, offset, _ int) (SourcePage, error) {
	if f.onPage != nil {
		if err := f.onPage(ctx, offset); err != nil {
			return SourcePage{}, err
		}
	}
	if offset < len(f.pages) {
		return f.pages[offset], nil
	}
	return SourcePage{NextOffset: offset, HasMore: false}, nil
}

func TestBuilderSnapshotAbortsBeforeActivationPreservesActiveAndLedger(t *testing.T) {
	forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
		ctx := t.Context()
		entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
		m1 := makeBuilderManifest("m-init", "pol-1", entry)
		baseSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "k-live", "k-live", "original-active-body"))
		g1, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): baseSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("g1: %v", err)
		}
		liveLedger := Ledger{Checkpoint: "cp-live-1", OpenDuty: "duty-keep"}
		if err := eng.UpdateLedger(liveLedger); err != nil {
			t.Fatal(err)
		}
		aud := Audience{Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "conv-1", Purpose: "review", Task: "task-1"}

		assertIntact := func(t *testing.T, label string) {
			t.Helper()
			ag, ok := eng.ActiveGeneration()
			if !ok || ag.ID != g1.ID || ag.Pin != g1.Pin {
				t.Fatalf("%s: active gen altered: got=(%v,%s,%s) want=(true,%s,%s)", label, ok, ag.ID, ag.Pin, g1.ID, g1.Pin)
			}
			evs, qerr := eng.QueryEvidence(aud, g1.Pin)
			if qerr != nil || len(evs) != 1 || evs[0].Body != "original-active-body" {
				t.Fatalf("%s: active evidence altered: evs=%+v err=%v", label, evs, qerr)
			}
			ld, lok := eng.Ledger()
			if !lok || ld.Checkpoint != liveLedger.Checkpoint || ld.OpenDuty != liveLedger.OpenDuty {
				t.Fatalf("%s: live ledger altered: %+v ok=%v", label, ld, lok)
			}
		}

		// 1. SnapshotSource boundary drift on page 2.
		driftSnap := &faultSnapshotSource{
			meta: SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=10", Schema: "v1"},
			pages: []SourcePage{
				{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "snap:tx=10", Schema: "v1"},
				{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "snap:tx=11", Schema: "v1"},
			},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): driftSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) || !errors.Is(err, ErrSourceInaccessible) {
			t.Fatalf("boundary drift err=%v, want ErrSnapshotDrift+ErrSourceInaccessible", err)
		}
		if driftSnap.opens.Load() != 1 || driftSnap.closes.Load() != 1 {
			t.Fatalf("driftSnap session leaked: %d/%d", driftSnap.opens.Load(), driftSnap.closes.Load())
		}
		assertIntact(t, "snapshot-boundary-drift")

		// 2. SnapshotSource count-only boundary rejected.
		countSnap := &faultSnapshotSource{
			meta:  SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "eventum:reviewwatch:total=12", Schema: "v1"},
			pages: []SourcePage{{NextOffset: 0, HasMore: false}},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): countSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrInvalidSnapshot) {
			t.Fatalf("count-only boundary err=%v, want ErrInvalidSnapshot", err)
		}
		if countSnap.opens.Load() != 1 || countSnap.closes.Load() != 1 {
			t.Fatalf("countSnap session leaked: %d/%d", countSnap.opens.Load(), countSnap.closes.Load())
		}
		assertIntact(t, "count-only-boundary")

		// 3. SnapshotSource schema drift & SchemaFingerprint mismatch.
		schemaDrift := &faultSnapshotSource{
			meta: SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=20", Schema: "v1"},
			pages: []SourcePage{
				{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "snap:tx=20", Schema: "v1"},
				{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "snap:tx=20", Schema: "v2"},
			},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): schemaDrift}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("schema drift err=%v, want ErrSnapshotDrift", err)
		}
		fpEntry := entry
		fpEntry.SchemaFingerprint = "expected-schema/v9"
		if _, err := eng.BuildGeneration(ctx, makeBuilderManifest("m-fp", "pol-1", fpEntry), map[string]PagedSource{SourceKey("src", "main"): baseSrc}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("schema fingerprint mismatch err=%v, want ErrSnapshotDrift", err)
		}
		assertIntact(t, "schema-drift-and-fp")

		// 4. SnapshotSource page/item/byte ceiling exhaustion.
		pageCapSnap := &faultSnapshotSource{
			meta: SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=30", Schema: "v1", MaxPages: 2},
			pages: []SourcePage{
				{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "snap:tx=30", Schema: "v1"},
				{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: true, ReadBoundary: "snap:tx=30", Schema: "v1"},
				{Records: []SourceRecord{makeBuilderRec(3, "k3", "k3", "b3")}, NextOffset: 3, HasMore: false, ReadBoundary: "snap:tx=30", Schema: "v1"},
			},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): pageCapSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotLimitExceeded) || !errors.Is(err, ErrBudgetExceeded) {
			t.Fatalf("page exhaustion err=%v, want ErrSnapshotLimitExceeded+ErrBudgetExceeded", err)
		}
		itemCapSnap := &faultSnapshotSource{
			meta:  SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=31", Schema: "v1", MaxItems: 1},
			pages: []SourcePage{{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1"), makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "snap:tx=31", Schema: "v1"}},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): itemCapSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotLimitExceeded) || !errors.Is(err, ErrBudgetExceeded) {
			t.Fatalf("item exhaustion err=%v, want ErrSnapshotLimitExceeded+ErrBudgetExceeded", err)
		}
		byteCapSnap := &faultSnapshotSource{
			meta:  SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=32", Schema: "v1", MaxBytes: 16},
			pages: []SourcePage{{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "body-exceeds-16-bytes")}, NextOffset: 1, HasMore: false, ReadBoundary: "snap:tx=32", Schema: "v1"}},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): byteCapSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotLimitExceeded) || !errors.Is(err, ErrBudgetExceeded) {
			t.Fatalf("byte exhaustion err=%v, want ErrSnapshotLimitExceeded+ErrBudgetExceeded", err)
		}
		assertIntact(t, "snapshot-exhaustion")

		// 5. SnapshotSource mid-scan disappearance (SourceMissing on page 2).
		midDisappear := &faultSnapshotSource{
			meta: SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=40", Schema: "v1"},
			pages: []SourcePage{
				{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "snap:tx=40", Schema: "v1"},
				{SourceMissing: true},
			},
		}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): midDisappear}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("mid-scan disappearance err=%v, want ErrSnapshotDrift", err)
		}
		assertIntact(t, "mid-scan-disappearance")

		// 6. Legacy PagedSource: boundary drift, schema drift, mid-scan disappearance, and loop exhaustion.
		legDrift := &faultLegacySource{pages: []SourcePage{
			{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "b1", Schema: "s1"},
			{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "b2", Schema: "s1"},
		}}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): legDrift}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("legacy boundary drift err=%v, want ErrSnapshotDrift", err)
		}
		legSchemaDrift := &faultLegacySource{pages: []SourcePage{
			{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "b1", Schema: "s1"},
			{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "b1", Schema: "s2"},
		}}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): legSchemaDrift}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("legacy schema drift err=%v, want ErrSnapshotDrift", err)
		}
		legMidMissing := &faultLegacySource{pages: []SourcePage{
			{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "b1", Schema: "s1"},
			{SourceMissing: true},
		}}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): legMidMissing}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotDrift) {
			t.Fatalf("legacy mid-scan missing err=%v, want ErrSnapshotDrift", err)
		}
		origMax := maxLegacyScanPages
		maxLegacyScanPages = 3
		t.Cleanup(func() { maxLegacyScanPages = origMax })
		legLoop := &faultLegacySource{pages: []SourcePage{
			{NextOffset: 1, HasMore: true},
			{NextOffset: 2, HasMore: true},
			{NextOffset: 3, HasMore: true},
		}}
		if _, err := eng.BuildGeneration(ctx, m1, map[string]PagedSource{SourceKey("src", "main"): legLoop}, BuildOptions{AutoActivate: true}); !errors.Is(err, ErrSnapshotLimitExceeded) || !errors.Is(err, ErrBudgetExceeded) {
			t.Fatalf("legacy loop exhaustion err=%v, want ErrSnapshotLimitExceeded+ErrBudgetExceeded", err)
		}
		maxLegacyScanPages = origMax
		assertIntact(t, "legacy-guards")

		// 7. Context cancellation: pre-open, mid-ReadPage (SnapshotSource & legacy), and post-scan -> pure context.Canceled, NO GenerationFailed commit!
		preCtx, preCancel := context.WithCancel(ctx)
		preCancel()
		if g, err := eng.BuildGeneration(preCtx, m1, map[string]PagedSource{SourceKey("src", "main"): baseSrc}, BuildOptions{AutoActivate: true}); !errors.Is(err, context.Canceled) || g.ID != "" {
			t.Fatalf("pre-cancel err=%v genID=%q, want context.Canceled with empty gen", err, g.ID)
		}

		midCtx, midCancel := context.WithCancel(ctx)
		midSnap := &faultSnapshotSource{
			meta: SnapshotMeta{SourceID: "src", Placement: "main", Mode: SourceModeReplacement, Boundary: "snap:tx=50", Schema: "v1"},
			pages: []SourcePage{
				{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: true, ReadBoundary: "snap:tx=50", Schema: "v1"},
				{Records: []SourceRecord{makeBuilderRec(2, "k2", "k2", "b2")}, NextOffset: 2, HasMore: false, ReadBoundary: "snap:tx=50", Schema: "v1"},
			},
			onPage: func(_ context.Context, pageIdx int) error {
				if pageIdx == 1 {
					midCancel()
					return context.Canceled
				}
				return nil
			},
		}
		if g, err := eng.BuildGeneration(midCtx, m1, map[string]PagedSource{SourceKey("src", "main"): midSnap}, BuildOptions{AutoActivate: true}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrSourceInaccessible) || g.ID != "" {
			t.Fatalf("mid-read snap cancel err=%v genID=%q, want pure context.Canceled", err, g.ID)
		}
		if midSnap.opens.Load() != 1 || midSnap.closes.Load() != 1 {
			t.Fatalf("midSnap session leaked on cancel: %d/%d", midSnap.opens.Load(), midSnap.closes.Load())
		}

		// Post-scan cancel on legacy PagedSource (cancel happens inside the last page before returning nil!).
		postCtx, postCancel := context.WithCancel(ctx)
		postLeg := &faultLegacySource{
			pages: []SourcePage{{Records: []SourceRecord{makeBuilderRec(1, "k1", "k1", "b1")}, NextOffset: 1, HasMore: false}},
			onPage: func(_ context.Context, _ int) error {
				postCancel()
				return nil
			},
		}
		if g, err := eng.BuildGeneration(postCtx, m1, map[string]PagedSource{SourceKey("src", "main"): postLeg}, BuildOptions{AutoActivate: true}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrSourceInaccessible) || g.ID != "" {
			t.Fatalf("post-scan cancel err=%v genID=%q, want pure context.Canceled", err, g.ID)
		}
		assertIntact(t, "cancellation")
	})
}

func TestBuilderSnapshotSessionCountsAndPageSizeMatrix(t *testing.T) {
	ctx := t.Context()
	entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-m", Role: RolePrimary, Writer: "w1", Required: true}
	m := makeBuilderManifest("m-mat", "pol-1", entry)

	for _, mode := range []SourceMode{SourceModeDurableJournal, SourceModeReplacement} {
		for _, rows := range []int{0, 1, 501} {
			recs := make([]SourceRecord, rows)
			for i := range rows {
				recs[i] = makeBuilderRec(uint64(i+1), fmt.Sprintf("rk-%04d", i), fmt.Sprintf("rk-%04d", i), fmt.Sprintf("body-%04d", i))
			}
			var refDigest string
			for _, ps := range []int{1, 32, 256} {
				src := NewStaticSnapshotSource(mode, recs...)
				st, err := NewStore("demo", "obs")
				if err != nil {
					t.Fatal(err)
				}
				g, err := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): src}, BuildOptions{PageSize: ps, AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("mode=%s rows=%d ps=%d: %v", mode, rows, ps, err)
				}
				assertBalancedReport(t, fmt.Sprintf("%s-%d-%d", mode, rows, ps), g.Report)
				if src.OpenCount() != 1 || src.CloseCount() != 1 {
					t.Fatalf("mode=%s rows=%d ps=%d: open=%d close=%d, want 1/1", mode, rows, ps, src.OpenCount(), src.CloseCount())
				}
				if len(g.Evidence) != rows {
					t.Fatalf("mode=%s rows=%d ps=%d: evidence=%d, want %d", mode, rows, ps, len(g.Evidence), rows)
				}
				if refDigest == "" {
					refDigest = g.Report.LogicalDigest
				} else if g.Report.LogicalDigest != refDigest {
					t.Fatalf("mode=%s rows=%d ps=%d: digest mismatch %s != %s", mode, rows, ps, g.Report.LogicalDigest, refDigest)
				}
			}
		}
	}
}

func TestBuilderSnapshotTwoStoreHiddenLoserIsolation(t *testing.T) {
	ctx := t.Context()
	entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-two", Role: RolePrimary, Writer: "w1", Required: true}
	m := makeBuilderManifest("m-two", "pol-1", entry)

	newPair := func(t *testing.T, useFileStore bool) (Engine, Engine) {
		t.Helper()
		if useFileStore {
			a, err := OpenFileStore(t.TempDir(), "demo", "obs")
			if err != nil {
				t.Fatal(err)
			}
			b, err := OpenFileStore(t.TempDir(), "demo", "obs")
			if err != nil {
				t.Fatal(err)
			}
			return a, b
		}
		a, err := NewStore("demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		b, err := NewStore("demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		return a, b
	}

	for _, useFS := range []bool{false, true} {
		label := "store"
		if useFS {
			label = "filestore"
		}
		t.Run(label+"/legacy_identical_count_boundary", func(t *testing.T) {
			engA, engB := newPair(t, useFS)

			// Identical winners (rk1@Version=2) and equal-length distinct hidden losers (rk2@Version=1),
			// both served by legacy PagedSource reporting identical count boundaries ("count=2").
			win := makeBuilderRec(1, "rk1", "L1", "identical-winner-body")
			win.Version = 2
			loserA := makeBuilderRec(2, "rk2", "L1", "loser-body-AAAA")
			loserA.Lossy = true
			loserB := makeBuilderRec(2, "rk2", "L1", "loser-body-BBBB")
			loserB.Lossy = true
			if len(loserA.Body) != len(loserB.Body) {
				t.Fatalf("test setup error: equal-length loser bodies required")
			}

			srcA := NewStaticSource(win, loserA)
			srcA.SetBoundary("count=2", "static/v1")
			srcB := NewStaticSource(win, loserB)
			srcB.SetBoundary("count=2", "static/v1")

			opts1 := BuildOptions{AutoActivate: true, Now: builderBaseTime}
			gA1, err := engA.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcA}, opts1)
			if err != nil {
				t.Fatalf("gA1: %v", err)
			}
			gB1, err := engB.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcB}, opts1)
			if err != nil {
				t.Fatalf("gB1: %v", err)
			}
			if gA1.Report.LogicalDigest != gB1.Report.LogicalDigest {
				t.Fatalf("expected identical winner LogicalDigest, got %s vs %s", gA1.Report.LogicalDigest, gB1.Report.LogicalDigest)
			}
			if gA1.ID == gB1.ID || gA1.Pin == gB1.Pin {
				t.Fatalf("distinct hidden losers collided in generation identity: id=%s pin=%s", gA1.ID, gA1.Pin)
			}

			// Revealing loser in store A MUST recover loserA, never B's overwritten shadow!
			tombWin := makeBuilderRec(3, "rk1", "L1", "")
			tombWin.Status = RecordDeleted
			srcA.AddOrUpdate(tombWin)
			srcA.SetBoundary("count=3", "static/v1")

			opts2 := BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)}
			gA2, err := engA.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcA}, opts2)
			if err != nil {
				t.Fatalf("gA2: %v", err)
			}
			fullA2, err := buildFreshFull(t, m, map[string]PagedSource{SourceKey("src", "main"): srcA}, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("fullA2: %v", err)
			}
			assertEqualLogicalGeneration(t, "two-store-A", gA2, fullA2)
			if len(gA2.Evidence) != 1 || gA2.Evidence[0].Body != loserA.Body {
				t.Fatalf("store A carried wrong loser body: got=%+v want=%q", gA2.Evidence, loserA.Body)
			}

			// Revealing loser in store B MUST likewise recover loserB.
			srcB.AddOrUpdate(tombWin)
			srcB.SetBoundary("count=3", "static/v1")
			gB2, err := engB.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcB}, opts2)
			if err != nil {
				t.Fatalf("gB2: %v", err)
			}
			fullB2, err := buildFreshFull(t, m, map[string]PagedSource{SourceKey("src", "main"): srcB}, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("fullB2: %v", err)
			}
			assertEqualLogicalGeneration(t, "two-store-B", gB2, fullB2)
			if len(gB2.Evidence) != 1 || gB2.Evidence[0].Body != loserB.Body {
				t.Fatalf("store B carried wrong loser body: got=%+v want=%q", gB2.Evidence, loserB.Body)
			}
		})

		t.Run(label+"/nearest_exception_identical_stores", func(t *testing.T) {
			engA, engB := newPair(t, useFS)
			win := makeBuilderRec(1, "rk1", "L1", "same-winner")
			win.Version = 2
			loserSame := makeBuilderRec(2, "rk2", "L1", "same-loser-body")
			loserSame.Lossy = true

			srcA := NewStaticSource(win, loserSame)
			srcA.SetBoundary("count=2", "static/v1")
			srcB := NewStaticSource(win, loserSame)
			srcB.SetBoundary("count=2", "static/v1")

			opts1 := BuildOptions{AutoActivate: true, Now: builderBaseTime}
			gA1, err := engA.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcA}, opts1)
			if err != nil {
				t.Fatal(err)
			}
			gB1, err := engB.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcB}, opts1)
			if err != nil {
				t.Fatal(err)
			}
			if gA1.ID != gB1.ID {
				t.Fatalf("identical stores produced non-deterministic gen IDs: %s vs %s", gA1.ID, gB1.ID)
			}
			tomb := makeBuilderRec(3, "rk1", "L1", "")
			tomb.Status = RecordDeleted
			srcA.AddOrUpdate(tomb)
			gA2, err := engA.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): srcA}, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil || len(gA2.Evidence) != 1 || gA2.Evidence[0].Body != loserSame.Body {
				t.Fatalf("identical-store loser promotion failed: err=%v ev=%+v", err, gA2.Evidence)
			}
		})
	}
}

func TestBuilderSnapshotRevokeNoRetainedBodiesAndLoserPromotion(t *testing.T) {
	ctx := t.Context()
	forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
		entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-rev", Role: RolePrimary, Writer: "w1", Required: true}
		m := makeBuilderManifest("m-rev-zero", "pol-1", entry)

		const (
			secretWinnerBody = "TOP-SECRET-WINNER-PAYLOAD-987654"
			secretLoserBody  = "TOP-SECRET-LOSER-PAYLOAD-123456"
			safeLoserBody    = "SAFE-FALLBACK-LOSER-PAYLOAD-555"
		)
		w1 := makeBuilderRec(1, "rk-win", "L1", secretWinnerBody)
		w1.Version = 3
		w1.AccessLabels = []string{"lbl-win"}
		l1 := makeBuilderRec(2, "rk-safe-loser", "L1", safeLoserBody)
		l1.Version = 1
		l1.Lossy = true

		w2 := makeBuilderRec(3, "rk-keep", "L2", "safe-l2-winner")
		w2.Version = 2
		l2 := makeBuilderRec(4, "rk-sec-loser", "L2", secretLoserBody)
		l2.Version = 1
		l2.Lossy = true
		l2.AccessLabels = []string{"lbl-sec-loser"}

		src := NewStaticSnapshotSource(SourceModeDurableJournal, w1, l1, w2, l2)
		srcs := map[string]PagedSource{SourceKey("src", "main"): src}

		g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("g1: %v", err)
		}

		// Verify retained state for g1 contains ZERO candidate plaintext bodies at all.
		assertNoRetainedBody := func(stage string) {
			t.Helper()
			genStateStore.mu.RLock()
			defer genStateStore.mu.RUnlock()
			st, ok := genStateStore.byKey[genStateKey(g1)]
			if !ok {
				t.Fatalf("%s: expected zero-body retained metadata entry for g1", stage)
			}
			raw := fmt.Sprintf("%+v", st)
			for _, forbidden := range []string{secretWinnerBody, secretLoserBody, safeLoserBody, "safe-l2-winner", "lbl-win", "lbl-sec-loser"} {
				if strings.Contains(raw, forbidden) {
					t.Fatalf("%s: retained state leaked plaintext %q in %s", stage, forbidden, raw)
				}
			}
		}
		assertNoRetainedBody("after_build_before_revoke")

		// Revoke winner of L1 and loser of L2.
		if err := eng.Revoke(Revocation{ID: "rev-w1", Tenant: "demo", Subject: "obs", AccessLabel: "lbl-win"}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Revoke(Revocation{ID: "rev-l2", Tenant: "demo", Subject: "obs", AccessLabel: "lbl-sec-loser"}); err != nil {
			t.Fatal(err)
		}
		assertNoRetainedBody("after_revoke")

		ag, ok := eng.ActiveGeneration()
		if !ok {
			t.Fatal("missing active generation")
		}
		for _, ev := range ag.Evidence {
			if ev.RecordKey == "rk-win" || ev.Body == secretWinnerBody {
				t.Fatalf("revoked winner survived in ActiveGeneration: %+v", ev)
			}
		}

		// Incremental build after revoking rk-win promotes safeLoserBody for L1, and tombstone of rk-keep does NOT serve revoked l2!
		tombKeep := makeBuilderRec(5, "rk-keep", "L2", "")
		tombKeep.Status = RecordDeleted
		src.AddOrUpdate(tombKeep)
		g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("g2: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, eng.Revocations(), BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "revoke-loser-promotion", g2, full2)
		if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "rk-safe-loser" || g2.Evidence[0].Body != safeLoserBody {
			t.Fatalf("expected only safeLoserBody promoted after revokes, got %+v", g2.Evidence)
		}
	})
}

func TestBuilderSnapshotColdRevokeFallbackRecovery(t *testing.T) {
	ctx := t.Context()
	entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-cold-rev", Role: RolePrimary, Writer: "w1", Required: true}
	m := makeBuilderManifest("m-cold-rev", "pol-1", entry)

	buildInitial := func(t *testing.T, eng Engine) (Generation, *StaticSnapshotSource, map[string]PagedSource) {
		t.Helper()
		win := makeBuilderRec(1, "rk-win", "L1", "revoked-winner-body")
		win.Version = 2
		win.AccessLabels = []string{"lbl-win"}

		safeLoser := makeBuilderRec(2, "rk-safe-loser", "L1", "unrevoked-shadowed-loser")
		safeLoser.Version = 1
		safeLoser.Lossy = true

		src := NewStaticSnapshotSource(SourceModeDurableJournal, win, safeLoser)
		srcs := map[string]PagedSource{SourceKey("src", "main"): src}
		g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("g1: %v", err)
		}
		if len(g1.Evidence) != 1 || g1.Evidence[0].RecordKey != "rk-win" {
			t.Fatalf("expected rk-win active on g1, got %+v", g1.Evidence)
		}
		if err := eng.Revoke(Revocation{ID: "rev-lbl-win", Tenant: "demo", Subject: "obs", AccessLabel: "lbl-win"}); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		return g1, src, srcs
	}

	// 1. Cold FileStore restart after revoking winner, with source completely unchanged.
	t.Run("filestore_cold_reopen_after_revoke", func(t *testing.T) {
		dir := t.TempDir()
		fs1, err := OpenFileStore(dir, "demo", "obs")
		if err != nil {
			t.Fatal(err)
		}
		g1, src, srcs := buildInitial(t, fs1)

		// Simulate process restart: evict retained state cache and reopen FileStore from disk.
		evictGenBuildState(g1)
		fs2, err := OpenFileStore(dir, "demo", "obs")
		if err != nil {
			t.Fatalf("OpenFileStore reopen: %v", err)
		}

		// Source unchanged, cursor already past both rows -> quiet Incremental build MUST still recover rk-safe-loser!
		g2, err := fs2.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("fs2 incremental g2: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, fs2.Revocations(), BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "cold-reopen-after-revoke", g2, full2)
		if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "rk-safe-loser" {
			t.Fatalf("cold reopen lost shadowed rk-safe-loser: %+v", g2.Evidence)
		}

		// Subsequent quiet incremental build stays warm (1 open, state saved on fallback full pass) and keeps rk-safe-loser.
		opensBefore := src.OpenCount()
		g3, err := fs2.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
		if err != nil {
			t.Fatalf("fs2 quiet g3: %v", err)
		}
		if src.OpenCount() != opensBefore+1 || src.OpenCount() != src.CloseCount() {
			t.Fatalf("expected single warm scan on g3 after cold fallback saved state, opens=%d->%d close=%d", opensBefore, src.OpenCount(), src.CloseCount())
		}
		if len(g3.Evidence) != 1 || g3.Evidence[0].RecordKey != "rk-safe-loser" {
			t.Fatalf("quiet g3 lost rk-safe-loser: %+v", g3.Evidence)
		}
	})

	// 2. In-process eviction variant with NO reopen (Store + FileStore).
	forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
		g1, _, srcs := buildInitial(t, eng)
		evictGenBuildState(g1)

		g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("in-process evicted incremental g2: %v", err)
		}
		full2, err := buildFreshFull(t, m, srcs, eng.Revocations(), BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("full2: %v", err)
		}
		assertEqualLogicalGeneration(t, "in-process-evict-after-revoke", g2, full2)
		if len(g2.Evidence) != 1 || g2.Evidence[0].RecordKey != "rk-safe-loser" {
			t.Fatalf("in-process eviction lost rk-safe-loser: %+v", g2.Evidence)
		}
	})
}

func TestBuilderSnapshotEqualSeqConflictNotSilentlyDropped(t *testing.T) {
	ctx := t.Context()
	entry := SourceEntry{SourceID: "src", Placement: "main", Lineage: "lin-seq", Role: RolePrimary, Writer: "w1", Required: true}
	m := makeBuilderManifest("m-eqseq", "pol-1", entry)

	// Negative control 1 & 2: SnapshotSource and legacy PagedSource emitting equal-Seq differing closed bodies.
	for _, useLegacy := range []bool{false, true} {
		name := "snapshot_source"
		if useLegacy {
			name = "legacy_paged_source"
		}
		t.Run(name+"/differing_bodies_fail_closed", func(t *testing.T) {
			st, err := NewStore("demo", "obs")
			if err != nil {
				t.Fatal(err)
			}
			initSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk-live", "L-live", "keep-active"))
			gInit, err := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): initSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatal(err)
			}

			r1 := makeBuilderRec(1, "rk-tie", "L-tie", "body-alpha-len16")
			r2 := makeBuilderRec(1, "rk-tie", "L-tie", "body-bravo-len16")
			rClean := makeBuilderRec(2, "rk-ok", "L-ok", "clean-row")

			var badSrc PagedSource
			if useLegacy {
				badSrc = &faultLegacySource{pages: []SourcePage{{Records: []SourceRecord{r1, r2, rClean}, NextOffset: 3, HasMore: false}}}
			} else {
				badSrc = &uncompactedJournalSource{
					epoch:    "ep-seq",
					boundary: "journal:epoch=ep-seq:lsn=2",
					records:  []SourceRecord{r1, r2, rClean},
				}
			}

			gConf, cerr := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): badSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
				t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on equal-Seq tie, got err=%v status=%s", cerr, gConf.Report.Status)
			}
			assertBalancedReport(t, name, gConf.Report)
			if len(gConf.Report.Conflicts) != 1 || gConf.Report.Conflicts[0].Reason != "conflicting records with equal seq in source" {
				t.Fatalf("unexpected conflicts on equal-Seq tie: %+v", gConf.Report.Conflicts)
			}
			wantDigs := []string{sha256String(r1.Body), sha256String(r2.Body)}
			sort.Strings(wantDigs)
			if !slices.Equal(gConf.Report.Conflicts[0].Digests, wantDigs) {
				t.Fatalf("equal-Seq conflict digests=%v, want %v", gConf.Report.Conflicts[0].Digests, wantDigs)
			}
			if gConf.Report.Quarantined != 2 || gConf.Report.Indexed != 1 {
				t.Fatalf("unexpected accounting on equal-Seq tie: %+v", gConf.Report)
			}
			active, ok := st.ActiveGeneration()
			if !ok || active.ID != gInit.ID {
				t.Fatalf("active generation overwritten by equal-Seq conflict: got=%s want=%s", active.ID, gInit.ID)
			}
		})
	}

	// Nearest exception: equal-Seq IDENTICAL content coalesces cleanly as Duplicates == 1, no conflict.
	t.Run("identical_equal_seq_coalesces_cleanly", func(t *testing.T) {
		st, _ := NewStore("demo", "obs")
		r1 := makeBuilderRec(1, "rk-dup", "L-dup", "identical-payload")
		r2 := makeBuilderRec(1, "rk-dup", "L-dup", "identical-payload")
		src := &uncompactedJournalSource{
			epoch:    "ep-dup",
			boundary: "journal:epoch=ep-dup:lsn=1",
			records:  []SourceRecord{r1, r2},
		}
		g, err := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): src}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("identical equal-Seq replay should not fail: %v", err)
		}
		assertBalancedReport(t, "identical-equal-seq", g.Report)
		if g.Report.Indexed != 1 || g.Report.Duplicates != 1 || len(g.Report.Conflicts) != 0 {
			t.Fatalf("unexpected accounting on identical equal-Seq replay: %+v", g.Report)
		}
	})

	// Full == incremental parity: an older equal-Seq tie at Seq=1 superseded cleanly by later Seq coalesces without blocking.
	t.Run("superseded_old_seq_tie_full_matches_incremental", func(t *testing.T) {
		oldA := makeBuilderRec(1, "rk-hist", "L-hist", "old-tied-a")
		oldA.Status = RecordOpen
		oldB := makeBuilderRec(1, "rk-hist", "L-hist", "old-tied-b")
		oldB.Status = RecordOpen
		mid := makeBuilderRec(2, "rk-hist", "L-hist", "mid-open-seq2")
		mid.Status = RecordOpen
		latest := makeBuilderRec(3, "rk-hist", "L-hist", "clean-latest-seq3")

		fullSrc := &uncompactedJournalSource{
			epoch:    "ep-hist",
			boundary: "journal:epoch=ep-hist:lsn=3",
			records:  []SourceRecord{oldA, oldB, mid, latest},
		}
		stFull, _ := NewStore("demo", "obs")
		gFull, err := stFull.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): fullSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("superseded old tie full build failed: %v", err)
		}

		// Incremental path: first build at HighWaterSeq=2 with mid superseding the Seq=1 tie, then append Seq=3 and scan incrementally.
		incSrc := &uncompactedJournalSource{
			epoch:    "ep-hist",
			boundary: "journal:epoch=ep-hist:lsn=2",
			records:  []SourceRecord{oldA, oldB, mid},
		}
		stInc, _ := NewStore("demo", "obs")
		if _, err := stInc.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): incSrc}, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
			t.Fatalf("incremental seed build failed: %v", err)
		}
		incSrc.boundary = "journal:epoch=ep-hist:lsn=3"
		incSrc.records = append(incSrc.records, latest)
		gInc, err := stInc.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): incSrc}, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("incremental build failed: %v", err)
		}
		assertEqualLogicalGeneration(t, "superseded_old_seq_tie", gFull, gInc)
		if len(gFull.Evidence) != 1 || gFull.Evidence[0].Body != "clean-latest-seq3" {
			t.Fatalf("unexpected evidence after superseded old tie: full=%+v", gFull.Evidence)
		}

		// Closed historical Seq=1 tie superseded directly by Seq=3 in a fresh journal scan also coalesces identically.
		oldClosedA := makeBuilderRec(1, "rk-hist", "L-hist", "old-tied-a")
		oldClosedB := makeBuilderRec(1, "rk-hist", "L-hist", "old-tied-b")
		stClosedFull, _ := NewStore("demo", "obs")
		gClosedFull, err := stClosedFull.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): &uncompactedJournalSource{
			epoch:    "ep-hist",
			boundary: "journal:epoch=ep-hist:lsn=3",
			records:  []SourceRecord{oldClosedA, oldClosedB, latest},
		}}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if err != nil {
			t.Fatalf("closed superseded old tie full build failed: %v", err)
		}
		assertEqualLogicalGeneration(t, "superseded_closed_old_seq_tie", gClosedFull, gInc)
	})

	t.Run("equal_seq_structural_fields_fail_closed", func(t *testing.T) {
		rA := makeBuilderRec(1, "rk-meta", "L-meta", "same-body")
		rA.Locator = "loc-a"
		rB := makeBuilderRec(1, "rk-meta", "L-meta", "same-body")
		rB.Locator = "loc-b"
		st, _ := NewStore("demo", "obs")
		src := &uncompactedJournalSource{
			epoch:    "ep-meta",
			boundary: "journal:epoch=ep-meta:lsn=1",
			records:  []SourceRecord{rA, rB},
		}
		gConf, err := st.BuildGeneration(ctx, m, map[string]PagedSource{SourceKey("src", "main"): src}, BuildOptions{AutoActivate: true, Now: builderBaseTime})
		if !errors.Is(err, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
			t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on differing Locator at equal Seq, got err=%v status=%s", err, gConf.Report.Status)
		}
		assertBalancedReport(t, "equal-seq-structural-diff", gConf.Report)
		if gConf.Report.Quarantined != 2 || len(gConf.Report.Conflicts) != 1 || gConf.Report.Conflicts[0].Reason != "conflicting records with equal seq in source" {
			t.Fatalf("unexpected conflict details: %+v", gConf.Report)
		}
	})
}

func TestBuilderSnapshotAuthTierClosedVersionScoping(t *testing.T) {
	ctx := t.Context()

	// Case 1: Zero-mutation incremental rebuild with durable primary + replacement lossy export.
	t.Run("case1_zero_mutation_mixed_durable_and_replacement_shadowed_export", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			m := makeBuilderManifest("m-case1", "pol-1", priE, expE)

			rPri := makeBuilderRec(1, "rk1", "L1", "auth")
			rExp := makeBuilderRec(1, "rk1", "L1", "lossy")
			rExp.Lossy = true

			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   NewStaticSnapshotSource(SourceModeDurableJournal, rPri),
				SourceKey("export", "archive"): NewStaticSnapshotSource(SourceModeReplacement, rExp),
			}
			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("zero-mutation incremental mixed durable+replacement failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "case1-mixed-zero-mutation", g2, full2)
			assertBalancedReport(t, "case1-mixed-zero-mutation", g2.Report)
			if len(g2.Evidence) != 1 || g2.Evidence[0].SourceID != "primary" || g2.Evidence[0].Body != "auth" {
				t.Fatalf("expected primary winner after zero-mutation rebuild, got %+v (g1=%s)", g2.Evidence, g1.ID)
			}
		})
	})

	// Case 2a: Single-placement durable primary Ver=2->3 bump alongside unchanged shadowed Ver=1 lossy loser below cursor.
	t.Run("case2_single_placement_primary_bump_with_shadowed_lossy_loser", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			entry := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-sp", Role: RolePrimary, Writer: "wp", Required: true}
			m := makeBuilderManifest("m-case2-sp", "pol-1", entry)

			rAuth := makeBuilderRec(1, "rk1", "L1", "auth-v2")
			rAuth.Version = 2
			rLossy := makeBuilderRec(2, "rk2", "L1", "lossy-v1")
			rLossy.Version = 1
			rLossy.Lossy = true

			src := NewStaticSnapshotSource(SourceModeDurableJournal, rAuth, rLossy)
			srcs := map[string]PagedSource{SourceKey("primary", "main"): src}
			if _, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
				t.Fatalf("g1: %v", err)
			}

			rAuth3 := makeBuilderRec(3, "rk1", "L1", "auth-v3")
			rAuth3.Version = 3
			src.AddOrUpdate(rAuth3)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("single-placement primary bump with shadowed lossy loser failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "case2-single-placement", g2, full2)
			assertBalancedReport(t, "case2-single-placement", g2.Report)
			if len(g2.Evidence) != 1 || g2.Evidence[0].Version != 3 || g2.Evidence[0].Body != "auth-v3" {
				t.Fatalf("expected Ver=3 auth-v3 winner, got %+v", g2.Evidence)
			}
		})
	})

	// Case 2b: Multi-source durable primary Ver=2->3 bump alongside unchanged shadowed Ver=1 lossy export below cursor.
	t.Run("case2_multi_source_primary_bump_with_shadowed_lossy_export", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			m := makeBuilderManifest("m-case2-ms", "pol-1", priE, expE)

			rPri := makeBuilderRec(1, "rk1", "L1", "auth-v2")
			rPri.Version = 2
			rExp := makeBuilderRec(1, "rk1", "L1", "lossy-v1")
			rExp.Version = 1
			rExp.Lossy = true

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rPri)
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rExp)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("export", "archive"): expSrc,
			}
			if _, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
				t.Fatalf("g1: %v", err)
			}

			rPri3 := makeBuilderRec(2, "rk1", "L1", "auth-v3")
			rPri3.Version = 3
			priSrc.AddOrUpdate(rPri3)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("multi-source primary bump with shadowed export loser failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "case2-multi-source", g2, full2)
			assertBalancedReport(t, "case2-multi-source", g2.Report)
			if len(g2.Evidence) != 1 || g2.Evidence[0].Version != 3 || g2.Evidence[0].Body != "auth-v3" {
				t.Fatalf("expected Ver=3 auth-v3 winner, got %+v", g2.Evidence)
			}
		})
	})

	// Case 3: Pass 1 same-version (Version=1) lossy export arriving against unchanged carried closed primary.
	t.Run("case3_pass1_same_version_lossy_export_with_carried_primary", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			m := makeBuilderManifest("m-case3", "pol-1", priE, expE)

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk-1", "L1", "auth-body"))
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("export", "archive"): expSrc,
			}
			if _, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime}); err != nil {
				t.Fatalf("g1: %v", err)
			}

			lossySameVer := makeBuilderRec(1, "rk-1", "L1", "lossy-truncated-v1")
			lossySameVer.Lossy = true
			expSrc.AddOrUpdate(lossySameVer)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("same-version lossy export Pass 1 failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "case3-same-version-lossy", g2, full2)
			assertBalancedReport(t, "case3-same-version-lossy", g2.Report)
			if g2.Report.Duplicates != 1 || g2.Report.Indexed != 0 || len(g2.Evidence) != 1 || g2.Evidence[0].Body != "auth-body" {
				t.Fatalf("expected carried primary + 1 export duplicate, got report=%+v ev=%+v", g2.Report, g2.Evidence)
			}
		})
	})

	// Oversize group (>256 candidates) parity in resolveOversizeCandidateGroup.
	t.Run("oversize_group_primary_bump_with_shadowed_lossy_losers", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			entry := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-big", Role: RolePrimary, Writer: "wp", Required: true}
			m := makeBuilderManifest("m-oversize-scope", "pol-1", entry)

			recs := make([]SourceRecord, 0, 261)
			rAuth := makeBuilderRec(1, "rk-win", "L-big", "auth-v2")
			rAuth.Version = 2
			recs = append(recs, rAuth)
			for i := 0; i < 260; i++ {
				rl := makeBuilderRec(uint64(i+2), fmt.Sprintf("rk-lossy-%03d", i), "L-big", fmt.Sprintf("lossy-%03d", i))
				rl.Version = 1
				rl.Lossy = true
				recs = append(recs, rl)
			}

			src := NewStaticSnapshotSource(SourceModeDurableJournal, recs...)
			srcs := map[string]PagedSource{SourceKey("primary", "main"): src}
			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}

			rAuth3 := makeBuilderRec(300, "rk-win", "L-big", "auth-v3")
			rAuth3.Version = 3
			src.AddOrUpdate(rAuth3)

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("oversize primary bump failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "oversize-primary-bump", g2, full2)
			if len(g2.Evidence) != 1 || g2.Evidence[0].Version != 3 {
				t.Fatalf("expected Ver=3 winner in oversize group, got %+v", g2.Evidence)
			}

			// Nearest negative control on oversize group: same-version (Ver=3) primary mutation must fail closed.
			rBad := makeBuilderRec(301, "rk-win", "L-big", "auth-v3-tampered")
			rBad.Version = 3
			src.AddOrUpdate(rBad)
			gBad, berr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if !errors.Is(berr, ErrGenerationConflict) || len(gBad.Report.Conflicts) != 1 || gBad.Report.Conflicts[0].Reason != "closed record modified without version advance" {
				t.Fatalf("expected closed-version conflict on oversize primary mutation, got err=%v conflicts=%+v (g1=%s)", berr, gBad.Report.Conflicts, g1.ID)
			}
		})
	})

	// Negative controls: same-version closed mutation in the winning/sole tier MUST still fail closed.
	t.Run("negative_controls_same_version_closed_mutation_fails_closed", func(t *testing.T) {
		t.Run("closed_primary_same_version_mutation", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
				m := makeBuilderManifest("m-neg-pri", "pol-1", priE, expE)

				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk1", "L1", "auth-v1"))
				expR := makeBuilderRec(1, "rk1", "L1", "lossy-v1")
				expR.Lossy = true
				expSrc := NewStaticSnapshotSource(SourceModeReplacement, expR)
				srcs := map[string]PagedSource{
					SourceKey("primary", "main"):   priSrc,
					SourceKey("export", "archive"): expSrc,
				}
				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}

				priSrc.AddOrUpdate(makeBuilderRec(2, "rk1", "L1", "auth-v1-tampered"))
				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on same-version primary mutation, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-closed-primary", gConf.Report)
				if len(gConf.Report.Conflicts) != 1 || gConf.Report.Conflicts[0].Reason != "closed record modified without version advance" {
					t.Fatalf("unexpected conflicts: %+v", gConf.Report.Conflicts)
				}
				active, ok := eng.ActiveGeneration()
				if !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}
			})
		})

		t.Run("sole_tier_lossy_export_same_version_mutation", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
				m := makeBuilderManifest("m-neg-exp", "pol-1", expE)

				rExp := makeBuilderRec(1, "rk-exp", "L-exp", "lossy-v1")
				rExp.Lossy = true
				expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rExp)
				srcs := map[string]PagedSource{SourceKey("export", "archive"): expSrc}
				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}

				rExpTamper := makeBuilderRec(2, "rk-exp", "L-exp", "lossy-v1-tampered")
				rExpTamper.Lossy = true
				expSrc.AddOrUpdate(rExpTamper)

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on sole-tier export mutation, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-sole-export", gConf.Report)
				if len(gConf.Report.Conflicts) != 1 || gConf.Report.Conflicts[0].Reason != "closed record modified without version advance" {
					t.Fatalf("unexpected conflicts: %+v", gConf.Report.Conflicts)
				}
				active, ok := eng.ActiveGeneration()
				if !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}
			})
		})
	})
}

func TestBuilderSnapshotPriorTierAndSameRecordClosedVersionChecks(t *testing.T) {
	ctx := t.Context()

	// BLOCKING A (#1328): zero-change incremental rebuild with an open same-body replica
	// succeeds, matches buildFreshFull, and a third build after the replica closes also succeeds.
	t.Run("blockingA_open_replica_zero_change_then_close", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
			m := makeBuilderManifest("m-blkA", "pol-1", priE, repE)

			rPri := makeBuilderRec(1, "rk1", "L1", "X")
			rRepOpen := makeBuilderRec(1, "rk1", "L1", "X")
			rRepOpen.Status = RecordOpen

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rPri)
			repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rRepOpen)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"): priSrc,
				SourceKey("replica", "west"): repSrc,
			}

			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}
			if len(g1.Evidence) != 1 || g1.Evidence[0].SourceID != "primary" || g1.Evidence[0].Body != "X" {
				t.Fatalf("g1 unexpected winner: %+v", g1.Evidence)
			}

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("g2 zero-change incremental with open replica failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "blockingA-g2", g2, full2)
			assertBalancedReport(t, "blockingA-g2", g2.Report)

			rRepClosed := makeBuilderRec(2, "rk1", "L1", "X")
			rRepClosed.Status = RecordClosed
			repSrc.AddOrUpdate(rRepClosed)

			g3, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if err != nil {
				t.Fatalf("g3 incremental after replica closes failed: %v", err)
			}
			full3, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
			if err != nil {
				t.Fatalf("full3: %v", err)
			}
			assertEqualLogicalGeneration(t, "blockingA-g3", g3, full3)
			assertBalancedReport(t, "blockingA-g3", g3.Report)
		})
	})

	// BLOCKING B (#1328): authoritative primary replaces prior lossy export at the same version,
	// matches buildFreshFull, and primary/"auth" wins.
	t.Run("blockingB_primary_replaces_lossy_export_same_version", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			m := makeBuilderManifest("m-blkB", "pol-1", priE, expE)

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
			rExp := makeBuilderRec(1, "rk1", "L1", "lossy")
			rExp.Lossy = true
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rExp)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("export", "archive"): expSrc,
			}

			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}
			if len(g1.Evidence) != 1 || g1.Evidence[0].SourceID != "export" || g1.Evidence[0].Body != "lossy" {
				t.Fatalf("g1 expected lossy export winner, got %+v", g1.Evidence)
			}

			priSrc.AddOrUpdate(makeBuilderRec(1, "rk1", "L1", "auth"))

			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("g2 incremental primary replacing lossy export failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "blockingB-g2", g2, full2)
			assertBalancedReport(t, "blockingB-g2", g2.Report)
			if len(g2.Evidence) != 1 || g2.Evidence[0].SourceID != "primary" || g2.Evidence[0].Body != "auth" {
				t.Fatalf("expected primary/\"auth\" winner, got %+v", g2.Evidence)
			}
		})
	})

	// Oversize (>256 candidates) parity for Blocking A + Blocking B.
	t.Run("oversize_group_blockingA_and_blockingB_parity", func(t *testing.T) {
		forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
			priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
			repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
			expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
			m := makeBuilderManifest("m-blk-big", "pol-1", priE, repE, expE)

			priSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
			repOpen := makeBuilderRec(1, "rk-open", "L-big", "X")
			repOpen.Status = RecordOpen
			repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, repOpen)
			expRecs := make([]SourceRecord, 0, 260)
			for i := 0; i < 260; i++ {
				rl := makeBuilderRec(uint64(i+1), fmt.Sprintf("rk-exp-%03d", i), "L-big", "lossy")
				rl.Lossy = true
				expRecs = append(expRecs, rl)
			}
			expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, expRecs...)
			srcs := map[string]PagedSource{
				SourceKey("primary", "main"):   priSrc,
				SourceKey("replica", "west"):   repSrc,
				SourceKey("export", "archive"): expSrc,
			}

			g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
			if err != nil {
				t.Fatalf("g1: %v", err)
			}
			if len(g1.Evidence) != 1 || g1.Evidence[0].SourceID != "replica" {
				t.Fatalf("g1 expected open replica winner over lossy exports, got %+v", g1.Evidence)
			}

			// Now primary adds closed record with body "X" (same tier as replica, different source record).
			priSrc.AddOrUpdate(makeBuilderRec(1, "rk-pri", "L-big", "X"))
			g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("oversize g2 primary+open replica failed: %v", err)
			}
			full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
			if err != nil {
				t.Fatalf("full2: %v", err)
			}
			assertEqualLogicalGeneration(t, "oversize-blockingAB-g2", g2, full2)
			if len(g2.Evidence) != 1 || g2.Evidence[0].SourceID != "primary" || g2.Evidence[0].Body != "X" {
				t.Fatalf("expected primary winner in oversize group, got %+v", g2.Evidence)
			}
		})
	})

	// Negative controls (#1328): same-record reopen, same-record body mutation, and same-tier different body must still block.
	t.Run("negative_controls_same_record_and_same_tier_must_block", func(t *testing.T) {
		t.Run("same_record_reopened_at_same_version", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				m := makeBuilderManifest("m-neg-reopen", "pol-1", priE)
				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk1", "L1", "X"))
				srcs := map[string]PagedSource{SourceKey("primary", "main"): priSrc}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				reopened := makeBuilderRec(2, "rk1", "L1", "X")
				reopened.Status = RecordOpen
				priSrc.AddOrUpdate(reopened)

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on same-record reopen, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-reopen", gConf.Report)
				if active, ok := eng.ActiveGeneration(); !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}
			})
		})

		t.Run("same_record_body_change_at_same_version", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				m := makeBuilderManifest("m-neg-body", "pol-1", priE)
				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk1", "L1", "X"))
				srcs := map[string]PagedSource{SourceKey("primary", "main"): priSrc}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				priSrc.AddOrUpdate(makeBuilderRec(2, "rk1", "L1", "Y"))

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on same-record body change, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-body", gConf.Report)
				if active, ok := eng.ActiveGeneration(); !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}
			})
		})

		t.Run("same_tier_replica_different_body_at_same_version", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
				m := makeBuilderManifest("m-neg-repdiff", "pol-1", priE, repE)
				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk1", "L1", "X"))
				repSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
				srcs := map[string]PagedSource{
					SourceKey("primary", "main"): priSrc,
					SourceKey("replica", "west"): repSrc,
				}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				rRepDiff := makeBuilderRec(1, "rk1", "L1", "Y")
				rRepDiff.Status = RecordOpen
				repSrc.AddOrUpdate(rRepDiff)

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on same-tier differing body, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-rep-diff", gConf.Report)
				if active, ok := eng.ActiveGeneration(); !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}
			})
		})

		t.Run("same_record_nonlossy_to_lossy_mutation_at_same_version_and_v2_exception", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				m := makeBuilderManifest("m-neg-n2l", "pol-1", priE)
				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk1", "L1", "auth"))
				srcs := map[string]PagedSource{SourceKey("primary", "main"): priSrc}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				lossySameVer := makeBuilderRec(2, "rk1", "L1", "truncated")
				lossySameVer.Lossy = true
				priSrc.AddOrUpdate(lossySameVer)

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on non-lossy->lossy same-version edit, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-nonlossy-to-lossy", gConf.Report)
				if active, ok := eng.ActiveGeneration(); !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}

				// Nearest exception: advancing Version to 2 succeeds cleanly.
				lossyV2 := makeBuilderRec(3, "rk1", "L1", "truncated")
				lossyV2.Lossy = true
				lossyV2.Version = 2
				priSrc.AddOrUpdate(lossyV2)
				g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("nearest exception Version=2 non-lossy->lossy failed: %v", err)
				}
				full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("full2: %v", err)
				}
				assertEqualLogicalGeneration(t, "n2l-v2", g2, full2)
				assertBalancedReport(t, "n2l-v2", g2.Report)
				if len(g2.Evidence) != 1 || g2.Evidence[0].Version != 2 || g2.Evidence[0].Body != "truncated" {
					t.Fatalf("expected Version=2 truncated winner, got %+v", g2.Evidence)
				}
			})
		})

		t.Run("same_record_lossy_to_nonlossy_mutation_at_same_version_and_v2_exception", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				m := makeBuilderManifest("m-neg-l2n", "pol-1", priE)
				rInit := makeBuilderRec(1, "rk1", "L1", "lossy")
				rInit.Lossy = true
				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, rInit)
				srcs := map[string]PagedSource{SourceKey("primary", "main"): priSrc}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				priSrc.AddOrUpdate(makeBuilderRec(2, "rk1", "L1", "auth"))

				gConf, cerr := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if !errors.Is(cerr, ErrGenerationConflict) || gConf.Report.Status != GenerationBlocked {
					t.Fatalf("expected ErrGenerationConflict/GenerationBlocked on lossy->non-lossy same-version edit, got err=%v status=%s", cerr, gConf.Report.Status)
				}
				assertBalancedReport(t, "neg-lossy-to-nonlossy", gConf.Report)
				if active, ok := eng.ActiveGeneration(); !ok || active.ID != g1.ID {
					t.Fatalf("active generation overwritten: got=%s want=%s", active.ID, g1.ID)
				}

				// Nearest exception: advancing Version to 2 succeeds cleanly.
				authV2 := makeBuilderRec(3, "rk1", "L1", "auth")
				authV2.Version = 2
				priSrc.AddOrUpdate(authV2)
				g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("nearest exception Version=2 lossy->non-lossy failed: %v", err)
				}
				full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("full2: %v", err)
				}
				assertEqualLogicalGeneration(t, "l2n-v2", g2, full2)
				assertBalancedReport(t, "l2n-v2", g2.Report)
				if len(g2.Evidence) != 1 || g2.Evidence[0].Version != 2 || g2.Evidence[0].Body != "auth" {
					t.Fatalf("expected Version=2 auth winner, got %+v", g2.Evidence)
				}
			})
		})
	})

	// Non-blocking oversize (>256 candidates) cases with hasClosedPrior == true so Pass 2 actually executes.
	t.Run("oversize_closed_prior_blockingA_and_blockingB", func(t *testing.T) {
		t.Run("oversize_closed_primary_plus_open_replica_blockingA", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				repE := SourceEntry{SourceID: "replica", Placement: "west", Lineage: "lin-r", Role: RoleReplica, Writer: "wr", Required: true}
				expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
				m := makeBuilderManifest("m-ov-blkA", "pol-1", priE, repE, expE)

				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal, makeBuilderRec(1, "rk-pri", "L-big", "X"))
				repOpen := makeBuilderRec(1, "rk-rep", "L-big", "X")
				repOpen.Status = RecordOpen
				repSrc := NewStaticSnapshotSource(SourceModeDurableJournal, repOpen)
				expRecs := make([]SourceRecord, 0, 260)
				for i := 0; i < 260; i++ {
					rl := makeBuilderRec(uint64(i+1), fmt.Sprintf("rk-exp-%03d", i), "L-big", "X")
					rl.Lossy = true
					expRecs = append(expRecs, rl)
				}
				expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, expRecs...)
				srcs := map[string]PagedSource{
					SourceKey("primary", "main"):   priSrc,
					SourceKey("replica", "west"):   repSrc,
					SourceKey("export", "archive"): expSrc,
				}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				if len(g1.Evidence) != 1 || g1.Evidence[0].SourceID != "primary" || g1.Evidence[0].Status != RecordClosed {
					t.Fatalf("g1 expected closed primary winner, got %+v", g1.Evidence)
				}

				g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("oversize A g2 failed: %v", err)
				}
				full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("full2: %v", err)
				}
				assertEqualLogicalGeneration(t, "oversize-closed-A-g2", g2, full2)

				repClosed := makeBuilderRec(2, "rk-rep", "L-big", "X")
				repClosed.Status = RecordClosed
				repSrc.AddOrUpdate(repClosed)
				g3, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("oversize A g3 failed: %v", err)
				}
				full3, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(2 * time.Minute)})
				if err != nil {
					t.Fatalf("full3: %v", err)
				}
				assertEqualLogicalGeneration(t, "oversize-closed-A-g3", g3, full3)
			})
		})

		t.Run("oversize_closed_lossy_export_replaced_by_primary_blockingB", func(t *testing.T) {
			forEachBuilderEngine(t, func(t *testing.T, eng Engine) {
				priE := SourceEntry{SourceID: "primary", Placement: "main", Lineage: "lin-p", Role: RolePrimary, Writer: "wp", Required: true}
				expE := SourceEntry{SourceID: "export", Placement: "archive", Lineage: "lin-e", Role: RoleExport, Writer: "we", Required: true}
				m := makeBuilderManifest("m-ov-blkB", "pol-1", priE, expE)

				priSrc := NewStaticSnapshotSource(SourceModeDurableJournal)
				expRecs := make([]SourceRecord, 0, 260)
				for i := 0; i < 260; i++ {
					rl := makeBuilderRec(uint64(i+1), fmt.Sprintf("rk-exp-%03d", i), "L-big", "lossy")
					rl.Lossy = true
					expRecs = append(expRecs, rl)
				}
				expSrc := NewStaticSnapshotSource(SourceModeDurableJournal, expRecs...)
				srcs := map[string]PagedSource{
					SourceKey("primary", "main"):   priSrc,
					SourceKey("export", "archive"): expSrc,
				}

				g1, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{AutoActivate: true, Now: builderBaseTime})
				if err != nil {
					t.Fatalf("g1: %v", err)
				}
				if len(g1.Evidence) != 1 || g1.Evidence[0].SourceID != "export" || !g1.Evidence[0].Lossy || g1.Evidence[0].Status != RecordClosed {
					t.Fatalf("g1 expected closed lossy export winner, got %+v", g1.Evidence)
				}

				priSrc.AddOrUpdate(makeBuilderRec(1, "rk-pri", "L-big", "auth"))
				g2, err := eng.BuildGeneration(ctx, m, srcs, BuildOptions{Incremental: true, AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("oversize B g2 primary replacing closed lossy exports failed: %v", err)
				}
				full2, err := buildFreshFull(t, m, srcs, nil, BuildOptions{AutoActivate: true, Now: builderBaseTime.Add(time.Minute)})
				if err != nil {
					t.Fatalf("full2: %v", err)
				}
				assertEqualLogicalGeneration(t, "oversize-closed-B-g2", g2, full2)
				if len(g2.Evidence) != 1 || g2.Evidence[0].SourceID != "primary" || g2.Evidence[0].Body != "auth" {
					t.Fatalf("expected primary/\"auth\" winner in oversize B, got %+v", g2.Evidence)
				}
			})
		})
	})
}
