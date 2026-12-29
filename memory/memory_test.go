package memory_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater/memory"
)

func forEachEngine(t *testing.T, fn func(t *testing.T, eng memory.Engine)) {
	t.Helper()
	t.Run("in-memory", func(t *testing.T) {
		st, err := memory.NewStore("demo", "observer")
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		fn(t, st)
	})
	t.Run("filestore", func(t *testing.T) {
		fs, err := memory.OpenFileStore(t.TempDir(), "demo", "observer")
		if err != nil {
			t.Fatalf("OpenFileStore: %v", err)
		}
		fn(t, fs)
	})
}

func baseManifest(id, policy string, sources ...memory.SourceEntry) memory.SourceManifest {
	return memory.SourceManifest{
		ManifestID:     id,
		Tenant:         "demo",
		Subject:        "observer",
		PolicyRevision: policy,
		CreatedAt:      time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC),
		Sources:        sources,
	}
}

func sampleRec(seq uint64, key, principal, conv, body string) memory.SourceRecord {
	return memory.SourceRecord{
		RecordKey:    key,
		LogicalID:    key,
		Version:      1,
		Seq:          seq,
		Status:       memory.RecordClosed,
		EventTime:    time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC).Add(time.Duration(seq) * time.Second),
		Tenant:       "demo",
		Subject:      "observer",
		Principal:    principal,
		Conversation: conv,
		Purpose:      "release",
		Task:         "review-1",
		Author:       "editor",
		Attribution:  memory.AttributionSelf,
		Body:         body,
	}
}

func TestM01IdentityAndManifestBinding(t *testing.T) {
	if _, err := memory.NewStore("", "observer"); !errors.Is(err, memory.ErrIdentityMismatch) {
		t.Fatalf("expected ErrIdentityMismatch on empty tenant, got %v", err)
	}
	if _, err := memory.OpenFileStore(t.TempDir(), "demo", ""); !errors.Is(err, memory.ErrIdentityMismatch) {
		t.Fatalf("expected ErrIdentityMismatch on empty subject, got %v", err)
	}

	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		badManifest := baseManifest("m-bad", "p1", memory.SourceEntry{
			SourceID: "src-a", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		badManifest.Subject = "other-subject"
		if _, err := eng.BuildGeneration(ctx, badManifest, map[string]memory.PagedSource{"src-a": memory.NewStaticSource()}, memory.BuildOptions{AutoActivate: true}); !errors.Is(err, memory.ErrIdentityMismatch) {
			t.Fatalf("expected ErrIdentityMismatch on wrong manifest subject, got %v", err)
		}

		// Record inside source belonging to wrong tenant must be quarantined cleanly, never indexed.
		goodManifest := baseManifest("m-1", "p1", memory.SourceEntry{
			SourceID: "src-a", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		alien := sampleRec(1, "alien-1", "seat-a", "conv-1", "cross-tenant data")
		alien.Tenant = "beta"
		own := sampleRec(2, "own-1", "seat-a", "conv-1", "bound record")

		gen, err := eng.BuildGeneration(ctx, goodManifest, map[string]memory.PagedSource{
			"src-a": memory.NewStaticSource(alien, own),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("BuildGeneration: %v", err)
		}
		if gen.Report.Indexed != 1 || gen.Report.Quarantined != 1 || !gen.Report.AccountingBalanced() {
			t.Fatalf("unexpected accounting: %+v", gen.Report)
		}

		foreignAud := memory.Audience{Tenant: "beta", Subject: "observer", Principal: "seat-a", Conversation: "conv-1", Purpose: "release"}
		if _, err := eng.QueryEvidence(foreignAud, gen.Pin); !errors.Is(err, memory.ErrIdentityMismatch) {
			t.Fatalf("expected ErrIdentityMismatch for foreign tenant read, got %v", err)
		}
	})
}

func TestM02MissingAndInaccessibleSourcesFailClosed(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		mGood := baseManifest("m-good", "p1", memory.SourceEntry{
			SourceID: "src-req", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		goodSrc := memory.NewStaticSource(sampleRec(1, "r1", "seat-a", "conv-1", "initial"))
		gen1, err := eng.BuildGeneration(ctx, mGood, map[string]memory.PagedSource{"src-req": goodSrc}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("initial build: %v", err)
		}

		// Missing required source fails closed without disturbing active gen1.
		mMiss := baseManifest("m-miss", "p2",
			memory.SourceEntry{SourceID: "src-req", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true},
			memory.SourceEntry{SourceID: "src-absent", Placement: "east", Lineage: "seg", Role: memory.RoleSegment, Writer: "writer-b", Required: true},
		)
		genMiss, err := eng.BuildGeneration(ctx, mMiss, map[string]memory.PagedSource{"src-req": goodSrc}, memory.BuildOptions{AutoActivate: true})
		if !errors.Is(err, memory.ErrMissingRequiredSource) {
			t.Fatalf("expected ErrMissingRequiredSource, got %v", err)
		}
		if genMiss.Report.Status != memory.GenerationFailed || len(genMiss.Report.MissingSources) != 1 {
			t.Fatalf("expected failed report with missing source, got %+v", genMiss.Report)
		}
		if active, ok := eng.ActiveGeneration(); !ok || active.ID != gen1.ID {
			t.Fatalf("active generation should remain %s, got %+v (ok=%v)", gen1.ID, active, ok)
		}

		// Inaccessible required source fails closed vs genuinely empty source.
		inaccSrc := memory.NewStaticSource()
		inaccSrc.SetInaccessible(true)
		genInacc, err := eng.BuildGeneration(ctx, mGood, map[string]memory.PagedSource{"src-req": inaccSrc}, memory.BuildOptions{AutoActivate: true})
		if !errors.Is(err, memory.ErrSourceInaccessible) {
			t.Fatalf("expected ErrSourceInaccessible, got %v", err)
		}
		if genInacc.Report.Status != memory.GenerationFailed {
			t.Fatalf("expected failed status, got %s", genInacc.Report.Status)
		}

		emptySrc := memory.NewStaticSource()
		genEmpty, err := eng.BuildGeneration(ctx, mGood, map[string]memory.PagedSource{"src-req": emptySrc}, memory.BuildOptions{})
		if err != nil {
			t.Fatalf("genuinely empty source should succeed cleanly, got %v", err)
		}
		if len(genEmpty.Report.Sources) != 1 || !genEmpty.Report.Sources[0].Accessible || !genEmpty.Report.Sources[0].Empty {
			t.Fatalf("empty source not distinguished cleanly: %+v", genEmpty.Report.Sources)
		}
	})
}

func TestM02ConflictDetectionAcrossPlacementsIgnoresWallClock(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		mClean := baseManifest("m-clean", "p1", memory.SourceEntry{
			SourceID: "journal", Placement: "east", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		base := sampleRec(1, "k1", "seat-a", "conv-1", "agreed spec")
		gen1, err := eng.BuildGeneration(ctx, mClean, map[string]memory.PagedSource{"journal@east": memory.NewStaticSource(base)}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("clean build: %v", err)
		}

		// Conflicting equal-tier replicas where west has a much NEWER wall-clock timestamp.
		// Conflict detection MUST still block auto-activation regardless of wall clock.
		mConflict := baseManifest("m-conflict", "p2",
			memory.SourceEntry{SourceID: "journal", Placement: "east", Lineage: "rep-a", Role: memory.RoleReplica, Writer: "writer-east", Required: true},
			memory.SourceEntry{SourceID: "journal", Placement: "west", Lineage: "rep-b", Role: memory.RoleReplica, Writer: "writer-west", Required: true},
		)
		recEast := sampleRec(1, "k1", "seat-a", "conv-1", "east version")
		recEast.UpdatedAt = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

		recWest := sampleRec(1, "k1", "seat-a", "conv-1", "west conflicting version")
		recWest.UpdatedAt = time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC) // 30 days newer!

		genConf, err := eng.BuildGeneration(ctx, mConflict, map[string]memory.PagedSource{
			memory.SourceKey("journal", "east"): memory.NewStaticSource(recEast),
			memory.SourceKey("journal", "west"): memory.NewStaticSource(recWest),
		}, memory.BuildOptions{AutoActivate: true})
		if !errors.Is(err, memory.ErrGenerationConflict) {
			t.Fatalf("expected ErrGenerationConflict, got %v", err)
		}
		if genConf.Report.Status != memory.GenerationBlocked || len(genConf.Report.Conflicts) == 0 {
			t.Fatalf("expected GenerationBlocked with conflicts, got %+v", genConf.Report)
		}
		if genConf.Report.Quarantined != 2 || genConf.Report.Indexed != 0 || !genConf.Report.AccountingBalanced() {
			t.Fatalf("conflicting copies must quarantine cleanly: %+v", genConf.Report)
		}
		if active, ok := eng.ActiveGeneration(); !ok || active.ID != gen1.ID {
			t.Fatalf("auto-activation must be blocked on conflict; expected %s, got %+v", gen1.ID, active)
		}
		if _, err := eng.ActivateGeneration(ctx, genConf.ID, "p2"); !errors.Is(err, memory.ErrGenerationConflict) {
			t.Fatalf("manual activation of conflicted generation must fail: got %v", err)
		}
	})
}

func TestM03LocalRecordPrecedenceOverLossyExport(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		manifest := baseManifest("m-prec", "p1",
			memory.SourceEntry{SourceID: "aaa-export", Placement: "archive", Lineage: "exp", Role: memory.RoleExport, Writer: "exporter", Required: true},
			memory.SourceEntry{SourceID: "zzz-local", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "owner", Required: true},
		)

		exportRec := sampleRec(1, "k1", "seat-a", "conv-1", "lossy truncated summary")
		exportRec.Lossy = true
		exportRec.UpdatedAt = time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC) // newer wall clock!

		localRec := sampleRec(1, "k1", "seat-a", "conv-1", "authoritative complete local record")
		localRec.Lossy = false
		localRec.AccessLabels = []string{"restricted-local"}
		localRec.UpdatedAt = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)

		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
			memory.SourceKey("aaa-export", "archive"): memory.NewStaticSource(exportRec),
			memory.SourceKey("zzz-local", "local"):    memory.NewStaticSource(localRec),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("local precedence should resolve without conflict: %v", err)
		}
		if gen.Report.Indexed != 1 || gen.Report.Duplicates != 1 || gen.Report.Quarantined != 0 || !gen.Report.AccountingBalanced() {
			t.Fatalf("unexpected accounting: %+v", gen.Report)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-1", Purpose: "release", Task: "review-1"}
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 1 {
			t.Fatalf("QueryEvidence: %v len=%d", err, len(evs))
		}
		if evs[0].Body != "authoritative complete local record" || evs[0].Role != memory.RolePrimary || evs[0].Lossy {
			t.Fatalf("lossy export improperly overwrote local record: %+v", evs[0])
		}
	})
}

func TestM04DeterministicPagedImportOver500RowsAndRebuildDigest(t *testing.T) {
	ctx := t.Context()

	var primaryRecs []memory.SourceRecord
	var replicaRecs []memory.SourceRecord
	// Total 640 candidates across two sources:
	// - 520 unique indexed records in primary (seq 1..520)
	// - 60 identical duplicate copies in replica (matching seq 1..60 -> Duplicates)
	// - 40 excluded records in primary (10 Fixture, 10 HasCredentials, 10 RawToolOutput, 10 PrivateReasoning)
	// - 20 quarantined records in replica (missing Author or RoleUnresolved)
	for i := 1; i <= 520; i++ {
		r := sampleRec(uint64(i), fmt.Sprintf("rec-%04d", i), "seat-a", "conv-bulk", fmt.Sprintf("entry-%04d", i))
		primaryRecs = append(primaryRecs, r)
		if i <= 60 {
			dup := r
			replicaRecs = append(replicaRecs, dup)
		}
	}
	for i := 1; i <= 40; i++ {
		r := sampleRec(uint64(520+i), fmt.Sprintf("excl-%04d", i), "seat-a", "conv-bulk", "noisy")
		switch i % 4 {
		case 0:
			r.Fixture = true
		case 1:
			r.HasCredentials = true
		case 2:
			r.RawToolOutput = true
		case 3:
			r.PrivateReasoning = true
		}
		primaryRecs = append(primaryRecs, r)
	}
	for i := 1; i <= 20; i++ {
		r := sampleRec(uint64(1000+i), fmt.Sprintf("quar-%04d", i), "seat-a", "conv-bulk", "unverified")
		r.Role = memory.RoleUnresolved
		replicaRecs = append(replicaRecs, r)
	}

	manifest := baseManifest("m-bulk", "p1",
		memory.SourceEntry{SourceID: "primary", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true},
		memory.SourceEntry{SourceID: "replica", Placement: "east", Lineage: "rep", Role: memory.RoleReplica, Writer: "writer-b", Required: true},
	)
	sources := map[string]memory.PagedSource{
		memory.SourceKey("primary", "local"): memory.NewStaticSource(primaryRecs...),
		memory.SourceKey("replica", "east"):  memory.NewStaticSource(replicaRecs...),
	}

	stA, _ := memory.NewStore("demo", "observer")
	genA, err := stA.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{
		PageSize:     19,
		AutoActivate: true,
		Now:          time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("genA: %v", err)
	}
	if genA.Report.Total != 640 || genA.Report.Indexed != 520 || genA.Report.Excluded != 40 ||
		genA.Report.Duplicates != 60 || genA.Report.Quarantined != 20 || !genA.Report.AccountingBalanced() {
		t.Fatalf("exact accounting mismatch: %+v", genA.Report)
	}

	fsB, _ := memory.OpenFileStore(t.TempDir(), "demo", "observer")
	genB, err := fsB.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{
		PageSize:     137,
		AutoActivate: true,
		Now:          time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("genB: %v", err)
	}
	if genA.Report.LogicalDigest != genB.Report.LogicalDigest {
		t.Fatalf("rebuild digest differed across page sizes/stores: %s vs %s", genA.Report.LogicalDigest, genB.Report.LogicalDigest)
	}
}

func TestM05LateClosureCatchUpBelowCursor(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		src := memory.NewStaticSource()
		for i := 1; i <= 540; i++ {
			r := sampleRec(uint64(i), fmt.Sprintf("k-%04d", i), "seat-a", "conv-late", fmt.Sprintf("msg-%04d", i))
			if i == 17 {
				r.Status = memory.RecordOpen
				r.Body = "draft body before closure"
			}
			src.AddOrUpdate(r)
		}
		manifest := baseManifest("m-late", "p1", memory.SourceEntry{
			SourceID: "journal", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		sources := map[string]memory.PagedSource{"journal@local": src}

		gen1, err := eng.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{PageSize: 64, AutoActivate: true})
		if err != nil {
			t.Fatalf("pass 1: %v", err)
		}
		if gen1.Report.Sources[0].Cursor.HighWaterSeq != 540 || !slices.Contains(gen1.Report.Sources[0].Cursor.OpenKeys, "k-0017") {
			t.Fatalf("expected open key k-0017 below cursor 540, got %+v", gen1.Report.Sources[0].Cursor)
		}

		// Close seq 17 strictly below high-water cursor 540 and add 5 new closed rows (541..545).
		closed17 := sampleRec(17, "k-0017", "seat-a", "conv-late", "finalized late closure body")
		closed17.Status = memory.RecordClosed
		src.AddOrUpdate(closed17)
		for i := 541; i <= 545; i++ {
			src.AddOrUpdate(sampleRec(uint64(i), fmt.Sprintf("k-%04d", i), "seat-a", "conv-late", fmt.Sprintf("msg-%04d", i)))
		}

		gen2, err := eng.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{
			PageSize:     4,
			Incremental:  true,
			AutoActivate: true,
		})
		if err != nil {
			t.Fatalf("incremental catch-up: %v", err)
		}
		if gen2.Report.Total != 6 || gen2.Report.Indexed != 6 || !gen2.Report.AccountingBalanced() {
			t.Fatalf("expected 6 updated rows scanned (1 late closure + 5 new), got %+v", gen2.Report)
		}
		if len(gen2.Report.Sources[0].Cursor.OpenKeys) != 0 {
			t.Fatalf("expected all open keys closed, got %v", gen2.Report.Sources[0].Cursor.OpenKeys)
		}

		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-late", Purpose: "release", Task: "review-1"}
		evs, err := eng.QueryEvidence(aud, gen2.Pin)
		if err != nil || len(evs) != 545 {
			t.Fatalf("QueryEvidence: %v len=%d", err, len(evs))
		}
		var foundClosed bool
		for _, ev := range evs {
			if ev.RecordKey == "k-0017" {
				if ev.Body != "finalized late closure body" || ev.Status != memory.RecordClosed {
					t.Fatalf("late closure not updated: %+v", ev)
				}
				foundClosed = true
			}
		}
		if !foundClosed {
			t.Fatal("missing late-closed record k-0017")
		}

		// Clean full rebuild from cursor zero must match incremental catch-up logical digest identically.
		fresh, _ := memory.NewStore("demo", "observer")
		genClean, err := fresh.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{PageSize: 128, AutoActivate: true})
		if err != nil {
			t.Fatalf("clean rebuild: %v", err)
		}
		if gen2.Report.LogicalDigest != genClean.Report.LogicalDigest {
			t.Fatalf("incremental digest %s != clean rebuild digest %s", gen2.Report.LogicalDigest, genClean.Report.LogicalDigest)
		}

		// Nearest exception: silently mutating an already-closed record at same version must fail closed.
		tamperedClosed := sampleRec(10, "k-0010", "seat-a", "conv-late", "altered immutable closed record")
		tamperedClosed.Status = memory.RecordClosed
		tamperedSrc := forcePageSource{records: []memory.SourceRecord{tamperedClosed}}
		genBlocked, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"journal@local": tamperedSrc}, memory.BuildOptions{
			Incremental:  true,
			AutoActivate: true,
		})
		if !errors.Is(err, memory.ErrGenerationConflict) {
			t.Fatalf("expected ErrGenerationConflict when mutating closed row without version bump, got %v", err)
		}
		if genBlocked.Report.Status != memory.GenerationBlocked {
			t.Fatalf("expected GenerationBlocked, got %s", genBlocked.Report.Status)
		}
	})
}

type forcePageSource struct {
	records []memory.SourceRecord
}

func (s forcePageSource) ReadPage(_ context.Context, _ memory.SourceEntry, _ memory.PageCursor, offset, _ int) (memory.SourcePage, error) {
	if offset > 0 {
		return memory.SourcePage{HasMore: false}, nil
	}
	return memory.SourcePage{Records: slices.Clone(s.records), NextOffset: len(s.records)}, nil
}

func TestM05IncrementalLateClosureVersionBumpEquivalence(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		src := memory.NewStaticSource()
		draft := sampleRec(17, "k-17", "seat-a", "conv-vbump", "draft")
		draft.Version = 1
		draft.Status = memory.RecordOpen
		src.AddOrUpdate(draft)

		manifest := baseManifest("m-vbump", "p1", memory.SourceEntry{
			SourceID: "journal", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		sources := map[string]memory.PagedSource{"journal@local": src}

		gen1, err := eng.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("gen1: %v", err)
		}
		if len(gen1.Episodes) != 1 || gen1.Episodes[0].Closed {
			t.Fatalf("expected open episode on gen1, got %+v", gen1.Episodes)
		}

		// Close and bump version below/at cursor.
		final := sampleRec(17, "k-17", "seat-a", "conv-vbump", "final")
		final.Version = 2
		final.Status = memory.RecordClosed
		src.AddOrUpdate(final)

		gen2, err := eng.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{Incremental: true, AutoActivate: true})
		if err != nil {
			t.Fatalf("gen2 incremental: %v", err)
		}
		if len(gen2.Evidence) != 1 || gen2.Evidence[0].Version != 2 || gen2.Evidence[0].Body != "final" || gen2.Evidence[0].Status != memory.RecordClosed {
			t.Fatalf("expected single v2 closed evidence without stale v1 carry-forward, got %+v", gen2.Evidence)
		}
		if len(gen2.Episodes) != 1 || !gen2.Episodes[0].Closed {
			t.Fatalf("expected closed episode on gen2, got %+v", gen2.Episodes)
		}

		fresh, _ := memory.NewStore("demo", "observer")
		genClean, err := fresh.BuildGeneration(ctx, manifest, sources, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("clean rebuild: %v", err)
		}
		if gen2.Report.LogicalDigest != genClean.Report.LogicalDigest {
			t.Fatalf("incremental digest %s != clean rebuild digest %s", gen2.Report.LogicalDigest, genClean.Report.LogicalDigest)
		}
	})
}

func TestM04MultiPlacementClosedConflictAccounting(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		m1 := baseManifest("m-closed-base", "p1",
			memory.SourceEntry{SourceID: "journal", Placement: "east", Lineage: "rep-a", Role: memory.RoleReplica, Writer: "w-east", Required: true},
			memory.SourceEntry{SourceID: "journal", Placement: "west", Lineage: "rep-b", Role: memory.RoleReplica, Writer: "w-west", Required: true},
		)
		orig := sampleRec(1, "k-closed", "seat-a", "conv-acc", "immutable body")
		orig.Version = 1
		orig.Status = memory.RecordClosed

		if _, err := eng.BuildGeneration(ctx, m1, map[string]memory.PagedSource{
			memory.SourceKey("journal", "east"): memory.NewStaticSource(orig),
			memory.SourceKey("journal", "west"): memory.NewStaticSource(orig),
		}, memory.BuildOptions{AutoActivate: true}); err != nil {
			t.Fatalf("base build: %v", err)
		}

		altered := orig
		altered.Body = "tampered body at same version"
		genBlocked, err := eng.BuildGeneration(ctx, m1, map[string]memory.PagedSource{
			memory.SourceKey("journal", "east"): forcePageSource{records: []memory.SourceRecord{altered}},
			memory.SourceKey("journal", "west"): forcePageSource{records: []memory.SourceRecord{altered}},
		}, memory.BuildOptions{Incremental: true, AutoActivate: true})
		if !errors.Is(err, memory.ErrGenerationConflict) {
			t.Fatalf("expected ErrGenerationConflict, got %v", err)
		}
		if genBlocked.Report.Total != 2 || genBlocked.Report.Quarantined != 2 || !genBlocked.Report.AccountingBalanced() {
			t.Fatalf("multi-placement closed conflict violated accounting: %+v", genBlocked.Report)
		}
	})
}

func TestM06AttributionAndRelationshipsNoGrant(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		rSelf := sampleRec(1, "k-self", "seat-a", "conv-attr", "ship build 18")
		rSelf.Author = "seat-a"
		rSelf.Attribution = memory.AttributionSelf
		rSelf.RelationKind = "collaborated"
		rSelf.RelationTarget = "peer-a"

		rPeer := sampleRec(2, "k-peer", "seat-a", "conv-attr", "ship build 18")
		rPeer.Author = "peer-a"
		rPeer.Attribution = memory.AttributionPeer

		rShared := sampleRec(3, "k-shared", "seat-a", "conv-attr", "shared checklist")
		rShared.Author = "shared-notes"
		rShared.Attribution = memory.AttributionSharedDoc
		rShared.HistoricalRole = "archivist"

		rFix := sampleRec(4, "k-fix", "seat-a", "conv-attr", "installer default")
		rFix.Fixture = true

		manifest := baseManifest("m-attr", "p1", memory.SourceEntry{
			SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": memory.NewStaticSource(rSelf, rPeer, rShared, rFix)}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		if gen.Report.Indexed != 3 || gen.Report.Excluded != 1 || gen.Report.Duplicates != 0 {
			t.Fatalf("identical wording from different speakers must stay distinct and fixture excluded: %+v", gen.Report)
		}

		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-attr", Purpose: "release", Task: "review-1"}
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 3 {
			t.Fatalf("QueryEvidence: %v len=%d", err, len(evs))
		}
		rels, err := eng.QueryRelationships(aud, gen.Pin)
		if err != nil || len(rels) != 1 || !rels[0].HistoricalOnly || rels[0].GrantsAuthority() {
			t.Fatalf("expected 1 historical-only non-granting relationship, got %+v err=%v", rels, err)
		}
	})
}

func TestM08PrincipalAndConversationIsolation(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		rA1 := sampleRec(1, "k-a1", "alice", "conv-1", "alice private c1")
		rB1 := sampleRec(2, "k-b1", "bob", "conv-1", "bob private c1")
		rA2 := sampleRec(3, "k-a2", "alice", "conv-2", "alice private c2")
		rAudit := sampleRec(4, "k-audit", "alice", "conv-1", "alice audit purpose")
		rAudit.Purpose = "audit"

		manifest := baseManifest("m-iso", "p1", memory.SourceEntry{
			SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": memory.NewStaticSource(rA1, rB1, rA2, rAudit)}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}

		audA := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "conv-1", Purpose: "release", Task: "review-1"}
		evs, err := eng.QueryEvidence(audA, gen.Pin)
		if err != nil || len(evs) != 1 || evs[0].RecordKey != "k-a1" {
			t.Fatalf("isolation breach in QueryEvidence: %+v err=%v", evs, err)
		}
		// Defensive copy check: mutating returned slice cannot alter store state.
		evs[0].Body = "mutated-by-caller"
		evs2, _ := eng.QueryEvidence(audA, gen.Pin)
		if evs2[0].Body != "alice private c1" {
			t.Fatalf("caller mutation leaked into store: %+v", evs2[0])
		}
		if _, err := eng.QueryEvidence(audA, "wrong-pin"); !errors.Is(err, memory.ErrAudienceMismatch) {
			t.Fatalf("expected ErrAudienceMismatch for wrong pin, got %v", err)
		}
		if _, err := eng.QueryEvidence(audA, ""); !errors.Is(err, memory.ErrRevoked) {
			t.Fatalf("expected ErrRevoked for empty pin, got %v", err)
		}
	})
}

func TestM07M09FirstWakeWithAndWithoutReceiptsAndBudget(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		c1 := sampleRec(1, "claim-17", "seat-a", "conv-wake", "build 17 proposal")
		c1.ClaimRef, c1.Build = "proposal-17", 17
		c2 := sampleRec(2, "claim-18", "seat-a", "conv-wake", "build 18 amendment")
		c2.ClaimRef, c2.Supersedes, c2.Build, c2.CorrectionGround = "amendment-18", "proposal-17", 18, "fixed safety gate"
		c2.Veto, c2.VetoReason = true, "hold pending security signoff"
		q := sampleRec(3, "q-1", "seat-a", "conv-wake", "optional peer commentary that can be shed under tight context budget")
		q.Author, q.Attribution = "peer-a", memory.AttributionPeer
		q.OpenQuestion = "which canary window?"

		manifest := baseManifest("m-wake", "p1", memory.SourceEntry{
			SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": memory.NewStaticSource(c1, c2, q)}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}

		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-wake", Purpose: "release", Task: "review-1"}

		// 1. Without receipt -> unknown acceptance & unknown review, corrected build 18 + veto preserved.
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "review-1", Holds: []string{"hold-1"}}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}
		wNoAck, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{})
		if err != nil {
			t.Fatalf("FirstWake without receipt: %v", err)
		}
		if wNoAck.Build != 18 || wNoAck.Claim != "amendment-18" || wNoAck.Supersedes != "proposal-17" ||
			wNoAck.Acceptance != "unknown" || wNoAck.Review != "unknown" || wNoAck.OpenDuty != "review-1" ||
			len(wNoAck.Vetoes) != 1 || len(wNoAck.Corrections) != 2 {
			t.Fatalf("unexpected FirstWake without receipt: %+v", wNoAck)
		}

		// 2. Old claim receipt -> still unknown for current claim.
		if err := eng.UpdateLedger(memory.Ledger{
			Checkpoint: "cp-2",
			OpenDuty:   "review-1",
			Acceptance: memory.Receipt{Ref: "ack-old", For: "proposal-17"},
		}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}
		wOldAck, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{})
		if err != nil || wOldAck.Acceptance != "unknown" {
			t.Fatalf("old receipt must not confirm amended claim: %+v err=%v", wOldAck, err)
		}

		// 3. Valid receipt for current claim -> confirmed acceptance, review still unknown.
		if err := eng.UpdateLedger(memory.Ledger{
			Checkpoint: "cp-3",
			OpenDuty:   "review-1",
			Acceptance: memory.Receipt{Ref: "ack-18", For: "amendment-18", Task: "review-1", Purpose: "release"},
		}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}
		wAck, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{})
		if err != nil || wAck.Acceptance != "confirmed" || wAck.AcceptanceRef != "ack-18" || wAck.Review != "unknown" {
			t.Fatalf("valid receipt not reflected cleanly: %+v err=%v", wAck, err)
		}

		if len(wAck.Excerpts) != 1 || len(wAck.OpenQuestions) != 1 {
			t.Fatalf("expected optional excerpt and question populated before shedding, got %+v", wAck)
		}

		// 4. Budget ceiling trims optional excerpts/questions first without dropping veto or corrections;
		// below core size returns ErrBudgetExceeded instead of clipping veto/correction.
		wTight, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: wAck.ByteSize - 50})
		if err != nil {
			t.Fatalf("tight budget failing before dropping optional items: %v", err)
		}
		if !wTight.TruncatedOptional || len(wTight.Vetoes) != 1 || len(wTight.Corrections) != 2 || len(wTight.Excerpts) != 0 {
			t.Fatalf("mandatory vetoes/corrections must survive optional shedding: %+v", wTight)
		}
		if _, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 32}); !errors.Is(err, memory.ErrBudgetExceeded) {
			t.Fatalf("expected ErrBudgetExceeded when mandatory items exceed budget, got %v", err)
		}

		// 5. Delivery receipt posing as review fails closed.
		if err := eng.UpdateLedger(memory.Ledger{
			Checkpoint: "cp-4",
			Acceptance: memory.Receipt{Ref: "same", For: "amendment-18"},
			Review:     memory.Receipt{Ref: "same", For: "amendment-18"},
		}); !errors.Is(err, memory.ErrInvalidReceipt) {
			t.Fatalf("expected ErrInvalidReceipt when acceptance==review, got %v", err)
		}

		// 6. Forked correction chain fails closed on FirstWake.
		fork := sampleRec(4, "claim-fork", "seat-a", "conv-wake", "forked head")
		fork.ClaimRef, fork.Supersedes, fork.Build = "fork-19", "proposal-17", 19
		genFork, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
			"src": memory.NewStaticSource(c1, c2, fork),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build fork gen: %v", err)
		}
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-5", OpenDuty: "review-1"}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}
		if _, err := eng.FirstWake(aud, genFork.Pin, memory.FirstWakeOptions{}); !errors.Is(err, memory.ErrIncompleteHistory) {
			t.Fatalf("expected ErrIncompleteHistory on forked chain, got %v", err)
		}
	})
}

func TestM09FirstWakeBudgetCeilingAccountsForTruncatedFlagAndByteSize(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		c1 := sampleRec(1, "claim-1", "seat-a", "conv-budget", "mandatory claim")
		c1.ClaimRef, c1.Build = "claim-1", 1
		ex1 := sampleRec(2, "ex-1", "seat-a", "conv-budget", "first optional excerpt with moderate payload length")
		ex1.Author, ex1.Attribution = "peer-a", memory.AttributionPeer
		ex2 := sampleRec(3, "ex-2", "seat-a", "conv-budget", "second larger optional excerpt exceeding small ceiling slack easily with extra padding text")
		ex2.Author, ex2.Attribution = "peer-b", memory.AttributionPeer

		manifest := baseManifest("m-budget", "p1", memory.SourceEntry{
			SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
			"src": memory.NewStaticSource(c1, ex1, ex2),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-budget", OpenDuty: "duty-1"}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-budget", Purpose: "release", Task: "review-1"}

		full, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{})
		if err != nil || len(full.Excerpts) != 2 || full.TruncatedOptional {
			t.Fatalf("unexpected full FirstWake: %+v err=%v", full, err)
		}

		// Compute exact serialized byte sizes of core (no optional excerpts, TruncatedOptional=false)
		// and core + ex1 (TruncatedOptional=false) to test exact boundary cliffs.
		core := full
		core.Excerpts = nil
		core.TruncatedOptional = false
		coreRaw, _ := json.Marshal(core)
		coreLen := len(coreRaw)

		// 1. MaxBytes == len(coreBytes): optional items exist so TruncatedOptional=true would be required,
		// pushing serialized JSON past coreLen -> MUST fail closed with ErrBudgetExceeded, never exceed MaxBytes.
		if w, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: coreLen}); !errors.Is(err, memory.ErrBudgetExceeded) {
			t.Fatalf("expected ErrBudgetExceeded when MaxBytes==len(coreBytes) (%d) cannot hold TruncatedOptional:true, got w=%+v err=%v", coreLen, w, err)
		}

		// 2. MaxBytes == len(coreBytes) + small slack (30 bytes covers `"truncatedOptional":true,` + ByteSize digit growth):
		// succeeds with TruncatedOptional=true and w.ByteSize <= maxBytes.
		smallSlackMax := coreLen + 30
		wSlack, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: smallSlackMax})
		if err != nil {
			t.Fatalf("expected small slack (%d) above core (%d) to succeed: %v", smallSlackMax, coreLen, err)
		}
		rawSlack, _ := json.Marshal(wSlack)
		if !wSlack.TruncatedOptional || wSlack.ByteSize != len(rawSlack) || wSlack.ByteSize > smallSlackMax {
			t.Fatalf("budget ceiling violated at core+slack (%d): byteSize=%d actualLen=%d truncated=%v", smallSlackMax, wSlack.ByteSize, len(rawSlack), wSlack.TruncatedOptional)
		}

		// 3. MaxBytes just fits core+ex1 WITHOUT TruncatedOptional, but ex2 forces TruncatedOptional=true:
		// must NOT overflow MaxBytes by appending `"truncatedOptional":true,`.
		oneEx := core
		oneEx.Excerpts = full.Excerpts[:1]
		oneExRaw, _ := json.Marshal(oneEx)
		cliffMax := len(oneExRaw) + 2
		wCliff, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: cliffMax})
		if err != nil {
			t.Fatalf("expected cliffMax (%d) to succeed after shedding ex1: %v", cliffMax, err)
		}
		rawCliff, _ := json.Marshal(wCliff)
		if !wCliff.TruncatedOptional || wCliff.ByteSize != len(rawCliff) || wCliff.ByteSize > cliffMax {
			t.Fatalf("budget ceiling violated at cliffMax (%d): byteSize=%d actualLen=%d truncated=%v", cliffMax, wCliff.ByteSize, len(rawCliff), wCliff.TruncatedOptional)
		}

		// 4. MaxBytes == full.ByteSize fits all optional items with TruncatedOptional=false.
		wExact, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: full.ByteSize})
		if err != nil {
			t.Fatalf("expected exact full.ByteSize (%d) to succeed: %v", full.ByteSize, err)
		}
		if wExact.TruncatedOptional || wExact.ByteSize != full.ByteSize {
			t.Fatalf("unexpected exact fit state: truncated=%v byteSize=%d want=%d", wExact.TruncatedOptional, wExact.ByteSize, full.ByteSize)
		}
	})
}

func TestM10InstantRevocationBeforeRefresh(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		rSecret := sampleRec(1, "k-sec", "seat-a", "conv-rev", "secret excerpt should vanish immediately")
		rSecret.SourceID = "src-sec"
		rSecret.AccessLabels = []string{"label-sec"}
		rKeep := sampleRec(2, "k-open", "seat-a", "conv-rev", "authorized excerpt survives")
		rKeep.SourceID = "src-open"

		manifest := baseManifest("m-rev", "p1",
			memory.SourceEntry{SourceID: "src-sec", Placement: "local", Lineage: "sec", Role: memory.RolePrimary, Writer: "writer-a", Required: true},
			memory.SourceEntry{SourceID: "src-open", Placement: "local", Lineage: "open", Role: memory.RolePrimary, Writer: "writer-a", Required: true},
		)
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
			"src-sec":  memory.NewStaticSource(rSecret),
			"src-open": memory.NewStaticSource(rKeep),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}

		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-rev", Purpose: "release", Task: "review-1"}
		if err := eng.PutDerivedSummary(memory.DerivedSummary{
			Key:          "summary-sec",
			Audience:     aud,
			GenerationID: gen.ID,
			Pin:          gen.Pin,
			Summary:      "derived view including secret excerpt",
			SourceIDs:    []string{"src-sec"},
			AccessLabels: []string{"label-sec"},
		}); err != nil {
			t.Fatalf("PutDerivedSummary: %v", err)
		}
		if _, hit, err := eng.GetDerivedSummary(aud, "summary-sec", gen.Pin); err != nil || !hit {
			t.Fatalf("expected cache hit before revocation, hit=%v err=%v", hit, err)
		}

		// Revoke src-sec BEFORE any rebuild/refresh.
		if err := eng.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", SourceID: "src-sec"}); err != nil {
			t.Fatalf("Revoke: %v", err)
		}

		// Cached derived summary MUST vanish immediately before refresh.
		if _, hit, err := eng.GetDerivedSummary(aud, "summary-sec", gen.Pin); hit || err != nil {
			t.Fatalf("cached derived summary MUST be purged immediately before refresh, got hit=%v err=%v", hit, err)
		}

		// Excerpts and Episode.Summary MUST immediately omit revoked content before refresh.
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 1 || evs[0].RecordKey != "k-open" {
			t.Fatalf("revoked excerpt leaked before refresh: %+v err=%v", evs, err)
		}
		eps, err := eng.QueryEpisodes(aud, gen.Pin)
		if err != nil || len(eps) != 1 || eps[0].Summary != "editor(self): authorized excerpt survives" {
			t.Fatalf("revoked excerpt survived in episode summary before refresh: %+v err=%v", eps, err)
		}

		// Broad principal revocation blocks all queries synchronously.
		if err := eng.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", Principal: "seat-a"}); err != nil {
			t.Fatalf("Revoke principal: %v", err)
		}
		if _, err := eng.QueryEvidence(aud, gen.Pin); !errors.Is(err, memory.ErrRevoked) {
			t.Fatalf("expected ErrRevoked after principal revocation, got %v", err)
		}

		// Nearest exception: revocation landing mid-refresh blocks stale AutoActivate.
		// ReadPage signals without blocking. Retain its first notification
		// even when the builder runs before the test begins waiting.
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		slowSrc := blockingSource{
			inner:   memory.NewStaticSource(rKeep),
			started: started,
			release: release,
		}
		mNext := baseManifest("m-rev-race", "p2", memory.SourceEntry{
			SourceID: "src-open", Placement: "local", Lineage: "open", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		doneCh := make(chan error, 1)
		go func() {
			_, berr := eng.BuildGeneration(ctx, mNext, map[string]memory.PagedSource{"src-open": slowSrc}, memory.BuildOptions{AutoActivate: true})
			doneCh <- berr
		}()
		select {
		case <-started:
		case err := <-doneCh:
			t.Fatalf("build returned before reading the blocked source: %v", err)
		}
		if err := eng.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", RecordKey: "k-open"}); err != nil {
			t.Fatalf("mid-refresh Revoke: %v", err)
		}
		close(release)
		if berr := <-doneCh; !errors.Is(berr, memory.ErrRevoked) {
			t.Fatalf("expected ErrRevoked blocking mid-refresh activation, got %v", berr)
		}
	})
}

type blockingSource struct {
	inner   memory.PagedSource
	started chan struct{}
	release chan struct{}
}

func (b blockingSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset, pageSize int) (memory.SourcePage, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-b.release
	return b.inner.ReadPage(ctx, entry, cursor, offset, pageSize)
}

func TestM10ScopedPurposeRevocationSuppressesEmptyPurpose(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		rEmpty := sampleRec(1, "k-sec-empty", "seat-a", "conv-purp", "unscoped secret visible to release")
		rEmpty.SourceID = "src-sec"
		rEmpty.Purpose = ""

		rAudit := sampleRec(2, "k-sec-audit", "seat-a", "conv-purp", "audit-only secret")
		rAudit.SourceID = "src-sec"
		rAudit.Purpose = "audit"

		rOpen := sampleRec(3, "k-open", "seat-a", "conv-purp", "safe release excerpt")
		rOpen.SourceID = "src-open"
		rOpen.Purpose = "release"

		manifest := baseManifest("m-purp-rev", "p1",
			memory.SourceEntry{SourceID: "src-sec", Placement: "local", Lineage: "sec", Role: memory.RolePrimary, Writer: "w-a", Required: true},
			memory.SourceEntry{SourceID: "src-open", Placement: "local", Lineage: "open", Role: memory.RolePrimary, Writer: "w-b", Required: true},
		)
		gen, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
			"src-sec":  memory.NewStaticSource(rEmpty, rAudit),
			"src-open": memory.NewStaticSource(rOpen),
		}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		_ = eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-purp"})

		audRelease := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-purp", Purpose: "release", Task: "review-1"}
		audAudit := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "conv-purp", Purpose: "audit", Task: "review-1"}

		beforeRel, err := eng.QueryEvidence(audRelease, gen.Pin)
		if err != nil || len(beforeRel) != 2 {
			t.Fatalf("expected empty-purpose record visible before revocation, got %+v err=%v", beforeRel, err)
		}

		if err := eng.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", Purpose: "release", SourceID: "src-sec"}); err != nil {
			t.Fatalf("Revoke: %v", err)
		}

		afterRel, err := eng.QueryEvidence(audRelease, gen.Pin)
		if err != nil || len(afterRel) != 1 || afterRel[0].RecordKey != "k-open" {
			t.Fatalf("empty-purpose src-sec record escaped purpose-scoped revocation: %+v err=%v", afterRel, err)
		}
		wake, err := eng.FirstWake(audRelease, gen.Pin, memory.FirstWakeOptions{})
		if err != nil || len(wake.Excerpts) != 1 || wake.Excerpts[0].RecordKey != "k-open" {
			t.Fatalf("empty-purpose src-sec excerpt leaked in FirstWake: %+v err=%v", wake, err)
		}
		afterAudit, err := eng.QueryEvidence(audAudit, gen.Pin)
		if err != nil || len(afterAudit) != 1 || afterAudit[0].RecordKey != "k-sec-audit" {
			t.Fatalf("explicit audit record should remain accessible to audit audience: %+v err=%v", afterAudit, err)
		}
	})
}

func TestM11AdvisoryForecastIsolation(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		manifest := baseManifest("m-adv", "p1", memory.SourceEntry{
			SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
		})
		src := memory.NewStaticSource(sampleRec(1, "k1", "seat-a", "conv-1", "observed fact"))
		gen1, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build 1: %v", err)
		}

		// Attempt to inject observed=true into advisory forecast must fail closed.
		if err := eng.RecordForecast(memory.AdvisoryForecast{
			ID: "fc-bad", Tenant: "demo", Subject: "observer", Domain: "release", Observed: true,
		}); !errors.Is(err, memory.ErrInvalidForecast) {
			t.Fatalf("expected ErrInvalidForecast for Observed=true, got %v", err)
		}

		if err := eng.RecordForecast(memory.AdvisoryForecast{
			ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "release", Pin: gen1.Pin, Counts: []int{0, 12, 12}, Reason: "tie",
		}); err != nil {
			t.Fatalf("RecordForecast: %v", err)
		}

		// Forecasts do NOT leak into history rebuilds or alter LogicalDigest.
		gen2, err := eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("build 2: %v", err)
		}
		if gen1.Report.LogicalDigest != gen2.Report.LogicalDigest {
			t.Fatalf("advisory forecast altered history logical digest: %s vs %s", gen1.Report.LogicalDigest, gen2.Report.LogicalDigest)
		}
		fcs, err := eng.Forecasts("release")
		if err != nil || len(fcs) != 1 || fcs[0].Observed || fcs[0].Promotable {
			t.Fatalf("unexpected forecast state: %+v err=%v", fcs, err)
		}
	})
}

func TestM13RollbackPreservesLiveLedger(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		m1 := baseManifest("m1", "p1", memory.SourceEntry{SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "w", Required: true})
		gen1, err := eng.BuildGeneration(ctx, m1, map[string]memory.PagedSource{"src": memory.NewStaticSource(sampleRec(1, "k1", "seat-a", "c1", "v1"))}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("gen1: %v", err)
		}
		m2 := baseManifest("m2", "p1", memory.SourceEntry{SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "w", Required: true})
		gen2, err := eng.BuildGeneration(ctx, m2, map[string]memory.PagedSource{"src": memory.NewStaticSource(sampleRec(2, "k2", "seat-a", "c1", "v2"))}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("gen2: %v", err)
		}
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "live-cp-99", OpenDuty: "duty-99"}); err != nil {
			t.Fatalf("UpdateLedger: %v", err)
		}

		rolled, err := eng.RollbackGeneration(ctx, gen1.ID)
		if err != nil || rolled.ID != gen1.ID || rolled.ID == gen2.ID {
			t.Fatalf("RollbackGeneration failed: %+v err=%v", rolled, err)
		}
		l, ok := eng.Ledger()
		if !ok || l.Checkpoint != "live-cp-99" || l.OpenDuty != "duty-99" {
			t.Fatalf("rollback must never revert operational ledger, got %+v ok=%v", l, ok)
		}
	})
}

func TestM13RollbackUpdatesPolicyRevisionAndEpoch(t *testing.T) {
	forEachEngine(t, func(t *testing.T, eng memory.Engine) {
		ctx := t.Context()

		m1 := baseManifest("m1", "p1", memory.SourceEntry{SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "w", Required: true})
		gen1, err := eng.BuildGeneration(ctx, m1, map[string]memory.PagedSource{"src": memory.NewStaticSource(sampleRec(1, "k1", "seat-a", "c1", "v1"))}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("gen1: %v", err)
		}
		m2 := baseManifest("m2", "p2", memory.SourceEntry{SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "w", Required: true})
		gen2, err := eng.BuildGeneration(ctx, m2, map[string]memory.PagedSource{"src": memory.NewStaticSource(sampleRec(2, "k2", "seat-a", "c1", "v2"))}, memory.BuildOptions{AutoActivate: true})
		if err != nil {
			t.Fatalf("gen2: %v", err)
		}
		if eng.PolicyRevision() != "p2" {
			t.Fatalf("expected policy revision p2, got %s", eng.PolicyRevision())
		}

		// Rolling back without revocations restores gen1.PolicyRevision.
		if _, err := eng.RollbackGeneration(ctx, gen1.ID); err != nil {
			t.Fatalf("RollbackGeneration: %v", err)
		}
		if eng.PolicyRevision() != "p1" {
			t.Fatalf("expected PolicyRevision restored to p1 after rollback, got %s", eng.PolicyRevision())
		}

		// Activate gen2, revoke a record, rollback to gen1 -> gen1 keeps rev-1 policy and syncs genEpoch.
		if _, err := eng.ActivateGeneration(ctx, gen2.ID, "p2"); err != nil {
			t.Fatalf("ActivateGeneration gen2: %v", err)
		}
		if err := eng.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", RecordKey: "k1"}); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		if _, err := eng.RollbackGeneration(ctx, gen1.ID); err != nil {
			t.Fatalf("RollbackGeneration after revoke: %v", err)
		}
		if eng.PolicyRevision() != "rev-1" {
			t.Fatalf("expected rev-1 policy preserved after rollback under active revocation, got %s", eng.PolicyRevision())
		}
		// gen1 had revocations applied during rollback and its epoch updated, so switching back after another activation succeeds.
		if _, err := eng.BuildGeneration(ctx, m2, map[string]memory.PagedSource{"src": memory.NewStaticSource(sampleRec(3, "k3", "seat-a", "c1", "v3"))}, memory.BuildOptions{AutoActivate: true}); err != nil {
			t.Fatalf("build gen3: %v", err)
		}
		if _, err := eng.ActivateGeneration(ctx, gen1.ID, ""); err != nil {
			t.Fatalf("expected ActivateGeneration(gen1) to succeed with synced epoch after rollback, got %v", err)
		}
	})
}

func TestM14ConcurrentReadersRevokerBuilderRace(t *testing.T) {
	ctx := t.Context()
	st, err := memory.NewStore("demo", "observer")
	if err != nil {
		t.Fatal(err)
	}
	manifest := baseManifest("m-race", "p1", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "w", Required: true,
	})
	src := memory.NewStaticSource(
		sampleRec(1, "k1", "seat-a", "c1", "c1 message"),
		sampleRec(2, "k2", "seat-a", "c2", "c2 message"),
	)
	if _, err := st.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{AutoActivate: true}); err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateLedger(memory.Ledger{Checkpoint: "cp-race", OpenDuty: "duty-1"})

	aud1 := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "c1", Purpose: "release", Task: "review-1"}
	aud2 := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "c2", Purpose: "release", Task: "review-1"}

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				pin, ok := st.CurrentPin()
				if ok {
					_, _ = st.QueryEvidence(aud1, pin)
					_, _ = st.QueryEpisodes(aud1, pin)
					_, _ = st.FirstWake(aud1, pin, memory.FirstWakeOptions{})
					_ = st.PutDerivedSummary(memory.DerivedSummary{
						Key: fmt.Sprintf("sum-%d", id), Audience: aud1, Pin: pin, Summary: "ok", SourceIDs: []string{"src"},
					})
					_, _, _ = st.GetDerivedSummary(aud1, fmt.Sprintf("sum-%d", id), pin)
					_, _ = st.QueryEvidence(aud2, pin)
				}
				switch i % 4 {
				case 0:
					_, _ = st.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{PageSize: 1, AutoActivate: true})
				case 1:
					_ = st.UpdateLedger(memory.Ledger{Checkpoint: fmt.Sprintf("cp-%d-%d", id, i), OpenDuty: "duty-1"})
				case 2:
					_ = st.RecordForecast(memory.AdvisoryForecast{ID: fmt.Sprintf("fc-%d-%d", id, i), Tenant: "demo", Subject: "observer", Domain: "d"})
				case 3:
					if id == 0 && i == 15 {
						_ = st.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", RecordKey: "k2"})
					}
				}
			}
		}(g)
	}
	wg.Wait()
}
