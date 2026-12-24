package memory

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/mater/memory/internal/faribuilder"
	"github.com/WillBeebe/mater/memory/internal/farimemory"
	"github.com/WillBeebe/mater/memory/internal/fariquery"
	"github.com/WillBeebe/mater/memory/internal/faristore"
)

func TestWave4MemoryChunkedRevocationAndCapBoundaries(t *testing.T) {
	// 1. Chunked filterGenerationRevocations strictly above single-chunk cap (2048 -> 2055 records).
	gen := Generation{
		ID:       "gen-chunk",
		Tenant:   "demo",
		Subject:  "obs",
		Evidence: make([]Evidence, 2055),
	}
	for i := range 2055 {
		labels := []string{"public"}
		if i == 0 || i == 1000 || i == 2047 || i == 2048 || i == 2054 {
			labels = []string{"secret"}
		}
		gen.Evidence[i] = Evidence{
			ID: fmt.Sprintf("ev-%04d", i), Tenant: "demo", Subject: "obs",
			Principal: "op", Conversation: "c1", Purpose: "inspect",
			SourceID: "journal", RecordKey: fmt.Sprintf("rk-%04d", i),
			LogicalID: fmt.Sprintf("log-%04d", i), Author: "editor",
			Attribution: AttributionSelf, Body: "ok", Status: RecordClosed,
			AccessLabels: labels, Seq: uint64(i + 1),
		}
	}
	gen.Relationships = []Relationship{
		{ID: "rel-mixed", EvidenceIDs: []string{"ev-2048", "ev-2049"}},
		{ID: "rel-all-revoked", EvidenceIDs: []string{"ev-0000", "ev-2054"}},
	}
	if err := filterGenerationRevocations(&gen, []Revocation{{Tenant: "demo", Subject: "obs", AccessLabel: "secret"}}); err != nil {
		t.Fatal(err)
	}
	if len(gen.Evidence) != 2050 {
		t.Fatalf("chunked revocation kept %d evidences, want 2050", len(gen.Evidence))
	}
	if len(gen.Relationships) != 1 || gen.Relationships[0].ID != "rel-mixed" || len(gen.Relationships[0].EvidenceIDs) != 1 || gen.Relationships[0].EvidenceIDs[0] != "ev-2049" {
		t.Fatalf("chunked relationship filter mismatch: %+v", gen.Relationships)
	}

	// 2. Store.Revoke chunked summary purge > 512 summaries (520 summaries).
	st, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	aud := Audience{Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect"}
	for i := range 520 {
		lbl := "keep"
		if i%10 == 0 {
			lbl = "purge"
		}
		if err := st.PutDerivedSummary(DerivedSummary{
			Key: fmt.Sprintf("sum-%03d", i), Audience: aud, GenerationID: "g1", Pin: "pin-1",
			Summary: "s", AccessLabels: []string{lbl},
		}); err != nil {
			t.Fatalf("PutDerivedSummary %d: %v", i, err)
		}
	}
	if err := st.Revoke(Revocation{ID: "rev-sum", Tenant: "demo", Subject: "obs", AccessLabel: "purge"}); err != nil {
		t.Fatalf("Revoke summaries: %v", err)
	}
	if len(st.summaries) != 468 {
		t.Fatalf("expected 468 surviving summaries after revoking 52 of 520, got %d", len(st.summaries))
	}

	// 3. StaticSource.ReadPage unbounded 5,000-record parity (#177.2).
	const scaleN = 5000
	recs5000 := make([]SourceRecord, scaleN)
	for i := range scaleN {
		recs5000[i] = SourceRecord{RecordKey: fmt.Sprintf("k-%04d", i), Seq: uint64(i + 1)}
	}
	src5000 := NewStaticSource(recs5000...)
	pg, err := src5000.ReadPage(t.Context(), SourceEntry{}, PageCursor{}, 4990, 20)
	if err != nil || len(pg.Records) != 10 || pg.HasMore {
		t.Fatalf("ReadPage at 5000 records failed: len=%d more=%v err=%v", len(pg.Records), pg.HasMore, err)
	}

	// 4. Store.Forecasts & FileStore.Forecasts unbounded 5,000-forecast parity (#177.2).
	stFc, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	for i := range scaleN {
		if err := stFc.RecordForecast(AdvisoryForecast{ID: fmt.Sprintf("fc-%04d", i), Tenant: "demo", Subject: "obs", Domain: "d1", Pin: "p1"}); err != nil {
			t.Fatalf("RecordForecast %d: %v", i, err)
		}
	}
	if got, err := stFc.Forecasts("d1"); err != nil || len(got) != scaleN {
		t.Fatalf("Forecasts at 5000 failed: len=%d err=%v", len(got), err)
	}
	fsFcDir := t.TempDir()
	fsFc, err := OpenFileStore(fsFcDir, "demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	all5000, err := stFc.Forecasts("d1")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSONAtomic(fsFcDir, fileForecasts, all5000); err != nil {
		t.Fatal(err)
	}
	if fsFc, err = OpenFileStore(fsFcDir, "demo", "obs"); err != nil {
		t.Fatal(err)
	}
	if err := fsFc.RecordForecast(AdvisoryForecast{ID: "fs-extra", Tenant: "demo", Subject: "obs", Domain: "d1", Pin: "p1"}); err != nil {
		t.Fatalf("FileStore.RecordForecast failed: %v", err)
	}
	if got, err := fsFc.Forecasts("d1"); err != nil || len(got) != scaleN+1 {
		t.Fatalf("FileStore.Forecasts at 5001 failed: len=%d err=%v", len(got), err)
	}

	// 4b. Unbounded 5,000-record BuildGeneration + QueryEvidence + QueryEpisodes + QueryRelationships + FirstWake (#177.2).
	man5k := SourceManifest{
		ManifestID: "m-5k", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0",
		Sources: []SourceEntry{{SourceID: "journal", Placement: "local", Lineage: "lin", Role: RolePrimary, Writer: "w1", Required: true}},
	}
	bigRecs := make([]SourceRecord, scaleN)
	for i := range scaleN {
		bigRecs[i] = SourceRecord{
			RecordKey: fmt.Sprintf("r-%04d", i), LogicalID: fmt.Sprintf("r-%04d", i), Version: 1, Seq: uint64(i + 1),
			Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "b", RelationTarget: "peer", RelationKind: "cited",
		}
	}
	bigRecs[scaleN-1].ClaimRef, bigRecs[scaleN-1].Build = "c-5k", 1
	stBig, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	g5k, err := stBig.BuildGeneration(t.Context(), man5k, map[string]PagedSource{SourceKey("journal", "local"): NewStaticSource(bigRecs...)}, BuildOptions{AutoActivate: true, PageSize: 1000})
	if err != nil || len(g5k.Evidence) != scaleN {
		t.Fatalf("5000-record BuildGeneration failed: len=%d err=%v", len(g5k.Evidence), err)
	}
	if evs5k, err := stBig.QueryEvidence(aud, g5k.Pin); err != nil || len(evs5k) != scaleN {
		t.Fatalf("5000-record QueryEvidence: len=%d err=%v", len(evs5k), err)
	}
	if eps5k, err := stBig.QueryEpisodes(aud, g5k.Pin); err != nil || len(eps5k) != 1 || len(eps5k[0].EvidenceIDs) != scaleN {
		t.Fatalf("5000-record QueryEpisodes: len=%d err=%v", len(eps5k), err)
	}
	if rels5k, err := stBig.QueryRelationships(aud, g5k.Pin); err != nil || len(rels5k) != 1 || len(rels5k[0].EvidenceIDs) != scaleN {
		t.Fatalf("5000-record QueryRelationships: len=%d err=%v", len(rels5k), err)
	}
	if err := stBig.UpdateLedger(Ledger{Checkpoint: "cp-5k"}); err != nil {
		t.Fatal(err)
	}
	if wk5k, err := stBig.FirstWake(aud, g5k.Pin, FirstWakeOptions{MaxBytes: 4 << 20, MaxItems: scaleN}); err != nil || wk5k.Claim != "c-5k" {
		t.Fatalf("5000-record FirstWake failed: err=%v claim=%q", err, wk5k.Claim)
	}

	// 5. #177.4: 2,055-record revocation WITH ClaimRef claims -> both Episodes AND Corrections survive!
	// Also verify a 600B-key record in the corpus does not drop innocent neighbors (#177.3).
	key600 := strings.Repeat("k", 600)
	genClaims := Generation{ID: "gen-claims", Tenant: "demo", Subject: "obs", Evidence: make([]Evidence, 2055)}
	for i := range 2055 {
		rk := fmt.Sprintf("rk-%04d", i)
		if i == 10 {
			rk = key600
		}
		labels := []string{"pub"}
		if i%500 == 0 {
			labels = []string{"cut"}
		}
		claim, sup := "", ""
		if i < 10 || i == 2050 {
			claim = fmt.Sprintf("c-%d", i)
			if i > 0 && i < 10 {
				sup = fmt.Sprintf("c-%d", i-1)
			}
		}
		genClaims.Evidence[i] = Evidence{
			ID: fmt.Sprintf("evc-%04d", i), Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1",
			Purpose: "inspect", SourceID: "journal", RecordKey: rk, LogicalID: rk, Author: "ed", Attribution: AttributionSelf,
			Body: "ok", Status: RecordClosed, AccessLabels: labels, ClaimRef: claim, Supersedes: sup, Build: i + 1, Seq: uint64(i + 1),
		}
	}
	genClaims.Corrections, err = buildCorrections(genClaims.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	genClaims.Episodes, err = buildEpisodes(genClaims.Evidence, genClaims.Corrections)
	if err != nil {
		t.Fatal(err)
	}
	if err := filterGenerationRevocations(&genClaims, []Revocation{{Tenant: "demo", Subject: "obs", AccessLabel: "cut"}}); err != nil {
		t.Fatal(err)
	}
	if len(genClaims.Evidence) != 2050 || len(genClaims.Episodes) != 1 || len(genClaims.Corrections) != 10 {
		t.Fatalf("2055-claim revocation mismatch: ev=%d ep=%d corr=%d", len(genClaims.Evidence), len(genClaims.Episodes), len(genClaims.Corrections))
	}

	// 6. #175.12: >512 revocations (600 revocations) across BuildGeneration, QueryEvidence, FirstWake, and DerivedSummary.
	stRev, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	manRev := SourceManifest{
		ManifestID: "m-rev", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0",
		Sources: []SourceEntry{{SourceID: "journal", Placement: "local", Lineage: "lin", Role: RolePrimary, Writer: "w1", Required: true}},
	}
	srcRev := NewStaticSource(
		SourceRecord{RecordKey: "keep-1", LogicalID: "keep-1", Version: 1, Seq: 1, Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect", Author: "ed", Attribution: AttributionSelf, Body: "visible", AccessLabels: []string{"lbl-keep"}, ClaimRef: "c-keep", Build: 1},
		SourceRecord{RecordKey: "drop-599", LogicalID: "drop-599", Version: 1, Seq: 2, Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect", Author: "ed", Attribution: AttributionSelf, Body: "hidden", AccessLabels: []string{"lbl-599"}, Build: 2},
	)
	gRev, err := stRev.BuildGeneration(t.Context(), manRev, map[string]PagedSource{SourceKey("journal", "local"): srcRev}, BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 600 {
		if err := stRev.Revoke(Revocation{ID: fmt.Sprintf("r-%03d", i), Tenant: "demo", Subject: "obs", AccessLabel: fmt.Sprintf("lbl-%d", i)}); err != nil {
			t.Fatalf("Revoke %d: %v", i, err)
		}
	}
	if gotEv, err := stRev.QueryEvidence(aud, gRev.Pin); err != nil || len(gotEv) != 1 || gotEv[0].RecordKey != "keep-1" {
		t.Fatalf("600-revocation QueryEvidence: len=%d err=%v", len(gotEv), err)
	}
	if err := stRev.UpdateLedger(Ledger{Checkpoint: "cp-1"}); err != nil {
		t.Fatal(err)
	}
	if wake, err := stRev.FirstWake(aud, gRev.Pin, FirstWakeOptions{MaxBytes: 64 * 1024, MaxItems: 128}); err != nil || len(wake.Excerpts) != 0 || wake.Claim != "c-keep" {
		t.Fatalf("600-revocation FirstWake mismatch: %+v err=%v", wake, err)
	}
	if err := stRev.PutDerivedSummary(DerivedSummary{Key: "sum-cut", Audience: aud, GenerationID: gRev.ID, Pin: gRev.Pin, Summary: "x", AccessLabels: []string{"lbl-599"}}); !errors.Is(err, ErrRevoked) {
		t.Fatalf("600-revocation PutDerivedSummary err=%v, want ErrRevoked", err)
	}
}

func TestWave4MemoryUnboundedTextKeysAndDiagnostics(t *testing.T) {
	// 1. #177.1: 1,500B OpenQuestion + 5,000B VetoReason + isolation between Audiences A and B.
	q1500 := "question-" + strings.Repeat("?", 1491)
	veto5000 := "veto-" + strings.Repeat("!", 4995)
	st, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	longSid, longPl := strings.Repeat("s", 300), strings.Repeat("p", 300) // SourceID@Placement = 601B (#175.3)
	key600 := strings.Repeat("k", 600)
	man := SourceManifest{
		ManifestID: "m-long", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-1",
		Sources: []SourceEntry{
			{SourceID: longSid, Placement: longPl, Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true},
		},
	}
	src := NewStaticSource(
		// Valid 600B key/logicalID + 1500B question in Audience A.
		SourceRecord{
			RecordKey: key600, LogicalID: key600, Version: 1, Seq: 1, Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "aud-a", Conversation: "c-a", Purpose: "p-a",
			Author: "ed-a", Attribution: AttributionSelf, Body: "body-a", OpenQuestion: q1500, ClaimRef: "ca", Build: 1,
		},
		// Valid record with 5000B VetoReason in Audience B (must NOT break Audience A).
		SourceRecord{
			RecordKey: "rk-b", LogicalID: "rk-b", Version: 1, Seq: 2, Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "aud-b", Conversation: "c-b", Purpose: "p-b",
			Author: "ed-b", Attribution: AttributionPeer, Body: "body-b", Veto: true, VetoReason: veto5000, Build: 1,
		},
		// Malformed 600B-key record (missing Author + 600B invalid Role) -> quarantine ONLY this record (#177.3).
		SourceRecord{
			RecordKey: key600 + "-bad", LogicalID: key600 + "-bad", Version: 1, Seq: 3, Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "aud-a", Conversation: "c-a", Purpose: "p-a",
			Role: SourceRole(strings.Repeat("r", 600)), Author: "", Attribution: AttributionSelf, Body: "bad",
		},
	)
	gen, err := st.BuildGeneration(t.Context(), man, map[string]PagedSource{SourceKey(longSid, longPl): src}, BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatalf("unbounded long build failed: %v", err)
	}
	if gen.Report.Quarantined != 1 || gen.Report.Indexed != 2 || !gen.Report.AccountingBalanced() {
		t.Fatalf("unexpected accounting: %+v", gen.Report)
	}
	if err := st.UpdateLedger(Ledger{Checkpoint: "cp-long"}); err != nil {
		t.Fatal(err)
	}
	audA := Audience{Tenant: "demo", Subject: "obs", Principal: "aud-a", Conversation: "c-a", Purpose: "p-a"}
	audB := Audience{Tenant: "demo", Subject: "obs", Principal: "aud-b", Conversation: "c-b", Purpose: "p-b"}
	wA, err := st.FirstWake(audA, gen.Pin, FirstWakeOptions{MaxBytes: 64 * 1024, MaxItems: 64})
	if err != nil || len(wA.OpenQuestions) != 1 || len(wA.OpenQuestions[0]) != 1500 {
		t.Fatalf("Audience A 1500B question wake failed: err=%v wA=%+v", err, wA)
	}
	wB, err := st.FirstWake(audB, gen.Pin, FirstWakeOptions{MaxBytes: 64 * 1024, MaxItems: 64})
	if err != nil || len(wB.Vetoes) != 1 || len(wB.Vetoes[0]) != 5000 {
		t.Fatalf("Audience B 5000B veto wake failed: err=%v wB=%+v", err, wB)
	}

	// 2. #175.8: Shared Go revocation parity table across farimemory, fariquery, and faristore.
	baseEv := Evidence{
		ID: "ev-p", Tenant: "t1", Subject: "s1", Principal: "p1", Conversation: "c1",
		Purpose: "purp1", SourceID: "src1", RecordKey: "rk1", AccessLabels: []string{"sec", "pub"},
	}
	parityCases := []struct {
		name string
		rev  Revocation
		want bool
	}{
		{"tenant_no_selector", Revocation{Tenant: "t1"}, false},
		{"subject_selector", Revocation{Tenant: "t1", Subject: "s1"}, true},
		{"miss_tenant", Revocation{Tenant: "t2", Subject: "s1", Principal: "p1"}, false},
		{"principal", Revocation{Tenant: "t1", Subject: "s1", Principal: "p1"}, true},
		{"conversation", Revocation{Tenant: "t1", Subject: "s1", Conversation: "c1"}, true},
		{"purpose", Revocation{Tenant: "t1", Subject: "s1", Purpose: "purp1"}, true},
		{"source", Revocation{Tenant: "t1", Subject: "s1", SourceID: "src1"}, true},
		{"record_key", Revocation{Tenant: "t1", Subject: "s1", RecordKey: "rk1"}, true},
		{"evidence_id", Revocation{Tenant: "t1", Subject: "s1", EvidenceID: "ev-p"}, true},
		{"label", Revocation{Tenant: "t1", Subject: "s1", AccessLabel: "sec"}, true},
		{"miss_label", Revocation{Tenant: "t1", Subject: "s1", AccessLabel: "other"}, false},
		{"miss_principal", Revocation{Tenant: "t1", Subject: "s1", Principal: "p2"}, false},
	}
	qAud := fariquery.AudienceInput{Tenant: fariKey("t1"), Subject: fariKey("s1"), Principal: fariKey("p1"), Conversation: fariKey("c1"), Purpose: fariKey("purp1")}
	sAud := faristore.StoreAudienceInput{Tenant: fariKey("t1"), Subject: fariKey("s1"), Principal: fariKey("p1"), Conversation: fariKey("c1"), Purpose: fariKey("purp1")}
	for _, tc := range parityCases {
		gotMem := recordMatchesRevocations(baseEv, []Revocation{tc.rev})
		qOut, qerr := fariquery.TryFilterEvRevocationsChunk([]fariquery.RevFilterEvInput{toQueryRevEv(0, baseEv, fariKeys(baseEv.AccessLabels))}, toQueryRevs([]Revocation{tc.rev}))
		if qerr != nil {
			t.Fatalf("parity %s fariquery err: %v", tc.name, qerr)
		}
		gotQuery := len(qOut.RevokedIndices) == 1
		sOut, serr := faristore.TryFilterQueryEvidenceChunk([]faristore.QueryEvMeta{{
			OrigIdx: 0, Id: fariKey(baseEv.ID), Tenant: fariKey(baseEv.Tenant), Subject: fariKey(baseEv.Subject),
			Principal: fariKey(baseEv.Principal), Conversation: fariKey(baseEv.Conversation), Purpose: fariKey(baseEv.Purpose),
			SourceId: fariKey(baseEv.SourceID), RecordKey: fariKey(baseEv.RecordKey), AccessLabels: fariKeys(baseEv.AccessLabels),
		}}, sAud, []faristore.StoreRevInput{{
			Tenant: fariKey(tc.rev.Tenant), Subject: fariKey(tc.rev.Subject), Principal: fariKey(tc.rev.Principal),
			Conversation: fariKey(tc.rev.Conversation), Purpose: fariKey(tc.rev.Purpose), SourceId: fariKey(tc.rev.SourceID),
			RecordKey: fariKey(tc.rev.RecordKey), EvidenceId: fariKey(tc.rev.EvidenceID), AccessLabel: fariKey(tc.rev.AccessLabel),
		}})
		if serr != nil {
			t.Fatalf("parity %s faristore err: %v", tc.name, serr)
		}
		gotStore := len(sOut) == 0
		if gotMem != tc.want || gotQuery != tc.want || gotStore != tc.want {
			t.Fatalf("revocation parity mismatch %s: mem=%v query=%v store=%v want=%v (qAud=%v)", tc.name, gotMem, gotQuery, gotStore, tc.want, qAud.Tenant != "")
		}
	}

	// 3. #175.9: Role-rank parity between farimemory and faribuilder.
	for _, r := range []SourceRole{RolePrimary, RoleSegment, RoleReplica, RoleExport, RoleUnresolved, SourceRole("bogus")} {
		pMem, err1 := farimemory.TrySourceRolePrecedence(clampEnum(string(r)))
		pBld, err2 := faribuilder.TryRolePrecedenceRank(clampEnum(string(r)))
		if err1 != nil || err2 != nil || pMem != pBld {
			t.Fatalf("role precedence mismatch %q: mem=(%d,%v) bld=(%d,%v)", r, pMem, err1, pBld, err2)
		}
	}

	// 4. #175.10: Closed-record conflict scan order: export placement scanned before primary must report export placement!
	stOrd, err := NewStore("demo", "obs")
	if err != nil {
		t.Fatal(err)
	}
	srcPri := NewStaticSource(SourceRecord{RecordKey: "rk-ord", LogicalID: "rk-ord", Version: 1, Seq: 1, Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect", Author: "ed", Attribution: AttributionSelf, Body: "v1"})
	manPri := SourceManifest{ManifestID: "m1", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: []SourceEntry{{SourceID: "a-src", Placement: "primary", Lineage: "l1", Role: RolePrimary, Writer: "w1", Required: true}}}
	if _, err := stOrd.BuildGeneration(t.Context(), manPri, map[string]PagedSource{SourceKey("a-src", "primary"): srcPri}, BuildOptions{AutoActivate: true}); err != nil {
		t.Fatal(err)
	}
	srcExp := NewStaticSource(SourceRecord{RecordKey: "rk-ord", LogicalID: "rk-ord", Version: 1, Seq: 2, Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect", Author: "ed", Attribution: AttributionSelf, Body: "v1-modified"})
	srcPri2 := NewStaticSource(SourceRecord{RecordKey: "rk-ord", LogicalID: "rk-ord", Version: 1, Seq: 3, Status: RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect", Author: "ed", Attribution: AttributionSelf, Body: "v1-modified-2"})
	manBoth := SourceManifest{
		ManifestID: "m2", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-1",
		Sources: []SourceEntry{
			{SourceID: "0-export", Placement: "export", Lineage: "l2", Role: RoleExport, Writer: "w2", Required: true},
			{SourceID: "a-src", Placement: "primary", Lineage: "l1", Role: RolePrimary, Writer: "w1", Required: true},
		},
	}
	genConf, confErr := stOrd.BuildGeneration(t.Context(), manBoth, map[string]PagedSource{
		SourceKey("0-export", "export"): srcExp,
		SourceKey("a-src", "primary"):   srcPri2,
	}, BuildOptions{Incremental: true, AutoActivate: true})
	if !errors.Is(confErr, ErrGenerationConflict) || len(genConf.Report.Conflicts) != 1 ||
		!strings.Contains(strings.Join(genConf.Report.Conflicts[0].Placements, ","), "0-export@export") {
		t.Fatalf("closed conflict scan-order mismatch: err=%v conflicts=%+v", confErr, genConf.Report.Conflicts)
	}

	// 5. #175.11: FileStore symlink/dir/file diagnostic messages.
	dir := t.TempDir()
	symTarget := filepath.Join(dir, "target.txt")
	symLink := filepath.Join(dir, "sym")
	if err := os.WriteFile(symTarget, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(symTarget, symLink); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFileStore(symLink, "demo", "obs"); !errors.Is(err, ErrPathViolation) || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("symlink root err=%v, want ErrPathViolation with symlink", err)
	}
	if _, err := OpenFileStore(symTarget, "demo", "obs"); !errors.Is(err, ErrPathViolation) || !strings.Contains(err.Error(), "expected directory") {
		t.Fatalf("file-as-dir root err=%v, want expected directory", err)
	}
	infoFile, err := os.Lstat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNodeSafe(dir, infoFile, false); !errors.Is(err, ErrPathViolation) || !strings.Contains(err.Error(), "expected file") {
		t.Fatalf("dir-as-file err=%v, want expected file", err)
	}

	// 6. #267.1: short invalid UTF-8 in Role/Status/Attribution quarantines ONLY that record; invalid UTF-8 Verdict does not break FirstWake.
	srcBadEnum := NewStaticSource(
		SourceRecord{
			RecordKey: "good-utf8", LogicalID: "good-utf8", Version: 1, Seq: 1, Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "ok", Verdict: "\xff",
		},
		SourceRecord{
			RecordKey: "bad-short-enum", LogicalID: "bad-short-enum", Version: 1, Seq: 2, Status: RecordStatus("\xff"),
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Role: SourceRole("\xfe"), Author: "ed", Attribution: AttributionKind("\xfd"), Body: "bad",
		},
	)
	manEnum := SourceManifest{
		ManifestID: "m-enum", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0",
		Sources: []SourceEntry{{SourceID: "j", Placement: "local", Lineage: "lin", Role: RolePrimary, Writer: "w1", Required: true}},
	}
	stEnum, _ := NewStore("demo", "obs")
	gEnum, err := stEnum.BuildGeneration(t.Context(), manEnum, map[string]PagedSource{SourceKey("j", "local"): srcBadEnum}, BuildOptions{AutoActivate: true})
	if err != nil || gEnum.Report.Indexed != 1 || gEnum.Report.Quarantined != 1 {
		t.Fatalf("short invalid UTF-8 enum should quarantine only bad record: err=%v rep=%+v", err, gEnum.Report)
	}
	_ = stEnum.UpdateLedger(Ledger{Checkpoint: "cp-enum"})
	if _, werr := stEnum.FirstWake(Audience{Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect"}, gEnum.Pin, FirstWakeOptions{MaxBytes: 64 * 1024, MaxItems: 16}); werr != nil {
		t.Fatalf("short invalid UTF-8 Verdict broke FirstWake: %v", werr)
	}

	// 7. #267.2: >256 entries in single lineage (258 replicas between 2 primaries -> detects primary-writer conflict!)
	// AND >256 candidates in single LogicalID group (260 replicas + conflicting v1 digest across chunk boundary!).
	var bigLin []SourceEntry
	bigSrcMap := make(map[string]PagedSource)
	for i := range 260 {
		pl := fmt.Sprintf("pl-%03d", i)
		role, writer := RoleReplica, "w-rep"
		switch i {
		case 0:
			role, writer = RolePrimary, "writer-a"
		case 259:
			role, writer = RolePrimary, "writer-b"
		}
		bigLin = append(bigLin, SourceEntry{SourceID: "shared-src", Placement: pl, Lineage: "one-lineage", Role: role, Writer: writer})
		body := "same-body"
		if i == 258 {
			body = "diverged-body"
		}
		bigSrcMap[SourceKey("shared-src", pl)] = NewStaticSource(SourceRecord{
			RecordKey: "shared-rk", LogicalID: "shared-logical", Version: 1, Seq: uint64(i + 1), Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: body,
		})
	}
	st260, _ := NewStore("demo", "obs")
	g260, c260Err := st260.BuildGeneration(t.Context(), SourceManifest{
		ManifestID: "m-260", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: bigLin,
	}, bigSrcMap, BuildOptions{AutoActivate: true})
	if !errors.Is(c260Err, ErrGenerationConflict) || len(g260.Report.Conflicts) < 2 || len(g260.Evidence) != 0 || g260.Report.Quarantined != 260 || !g260.Report.AccountingBalanced() {
		t.Fatalf(">256 single lineage/group conflict failed: err=%v conflicts=%d ev=%d rep=%+v", c260Err, len(g260.Report.Conflicts), len(g260.Evidence), g260.Report)
	}
	if !strings.Contains(strings.Join(g260.Report.Conflicts[1].Placements, ","), "shared-src@pl-000") {
		t.Fatalf(">256 conflict placements missed carry pl-000: %+v", g260.Report.Conflicts[1])
	}
	// Also test >256 single non-conflicting group resolves cleanly to 1 winner + 259 duplicates!
	var bigClean []SourceEntry
	cleanMap := make(map[string]PagedSource)
	for i := range 260 {
		pl := fmt.Sprintf("pl-%03d", i)
		role := RoleReplica
		if i == 259 {
			role = RolePrimary
		}
		bigClean = append(bigClean, SourceEntry{SourceID: "c-src", Placement: pl, Lineage: "clean-lin", Role: role, Writer: "w1"})
		cleanMap[SourceKey("c-src", pl)] = NewStaticSource(SourceRecord{
			RecordKey: "clean-rk", LogicalID: "clean-logical", Version: 1, Seq: uint64(i + 1), Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "identical-body",
		})
	}
	stClean, _ := NewStore("demo", "obs")
	gClean, cCleanErr := stClean.BuildGeneration(t.Context(), SourceManifest{
		ManifestID: "m-260-ok", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: bigClean,
	}, cleanMap, BuildOptions{AutoActivate: true})
	if cCleanErr != nil || len(gClean.Evidence) != 1 || gClean.Evidence[0].Placement != "pl-259" || gClean.Report.Duplicates != 259 || !gClean.Report.AccountingBalanced() {
		t.Fatalf(">256 clean group did not pick last primary winner: err=%v ev=%d rep=%+v", cCleanErr, len(gClean.Evidence), gClean.Report)
	}

	// 8. #291 Defect 1(a): >256 group where chunk 0 is conflicting RoleExport/lossy and chunk 1 is agreeing RolePrimary -> primary wins!
	var aSources []SourceEntry
	aMap := make(map[string]PagedSource)
	for i := range 260 {
		pl := fmt.Sprintf("pl-%03d", i)
		role, lossy, body := RoleExport, true, fmt.Sprintf("exp-%d", i%2)
		if i >= 255 {
			role, lossy, body = RolePrimary, false, "auth-body"
		}
		aSources = append(aSources, SourceEntry{SourceID: "src-a", Placement: pl, Lineage: "lin-a-" + pl, Role: role, Writer: "w1"})
		aMap[SourceKey("src-a", pl)] = NewStaticSource(SourceRecord{
			RecordKey: "rk-a", LogicalID: "log-1a", Version: 1, Seq: uint64(i + 1), Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Lossy: lossy, Body: body,
		})
	}
	stA, _ := NewStore("demo", "obs")
	gA, errA := stA.BuildGeneration(t.Context(), SourceManifest{ManifestID: "m-1a", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: aSources}, aMap, BuildOptions{AutoActivate: true})
	if errA != nil || len(gA.Report.Conflicts) != 0 || len(gA.Evidence) != 1 || gA.Evidence[0].Role != RolePrimary || gA.Evidence[0].Body != "auth-body" || gA.Report.Indexed != 1 || gA.Report.Duplicates != 259 || gA.Report.Quarantined != 0 || !gA.Report.AccountingBalanced() {
		t.Fatalf("Defect 1(a) false block: err=%v conflicts=%d ev=%v rep=%+v", errA, len(gA.Report.Conflicts), len(gA.Evidence), gA.Report)
	}

	// 9. #291 Defect 1(b): closed prior + >256 incremental batch with v2 non-closed conflict in chunk 0 and closed conflict in chunk 1 -> 1 closed_version_conflict!
	var bSources []SourceEntry
	bPri := SourceEntry{SourceID: "src-b", Placement: "pl-000", Lineage: "lin-b-000", Role: RolePrimary, Writer: "w1", Required: true}
	stB, _ := NewStore("demo", "obs")
	_, errB0 := stB.BuildGeneration(t.Context(), SourceManifest{ManifestID: "m-1b0", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: []SourceEntry{bPri}}, map[string]PagedSource{
		SourceKey("src-b", "pl-000"): NewStaticSource(SourceRecord{
			RecordKey: "rk-b", LogicalID: "log-1b", Version: 1, Seq: 1, Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "prior-closed-body",
		}),
	}, BuildOptions{AutoActivate: true})
	if errB0 != nil {
		t.Fatal(errB0)
	}
	bMap := make(map[string]PagedSource)
	for i := range 260 {
		pl := fmt.Sprintf("pl-%03d", i)
		ver, body := uint64(2), fmt.Sprintf("v2-body-%d", i%2)
		if i == 256 {
			ver, body = 1, "tampered-closed"
		}
		bSources = append(bSources, SourceEntry{SourceID: "src-b", Placement: pl, Lineage: "lin-b-" + pl, Role: RoleReplica, Writer: "w1"})
		bMap[SourceKey("src-b", pl)] = NewStaticSource(SourceRecord{
			RecordKey: "rk-b", LogicalID: "log-1b", Version: ver, Seq: uint64(i + 2), Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: body,
		})
	}
	gB, errB := stB.BuildGeneration(t.Context(), SourceManifest{ManifestID: "m-1b", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: bSources}, bMap, BuildOptions{Incremental: true, AutoActivate: true})
	if !errors.Is(errB, ErrGenerationConflict) || len(gB.Report.Conflicts) != 1 || gB.Report.Conflicts[0].Reason != "closed record modified without version advance" || len(gB.Evidence) != 0 || gB.Report.Quarantined != 260 || !gB.Report.AccountingBalanced() {
		t.Fatalf("Defect 1(b) duplicate conflict: err=%v conflicts=%+v rep=%+v", errB, gB.Report.Conflicts, gB.Report)
	}

	// 10. #291 Defect 1(c): agreeing auth chunk 0 (0..254), global top RolePrimary in chunk 1 (255), diverging replica (256), lower RoleExport conflicts (257..259), 3rd auth digest d3 in chunk 2 (260).
	var cSources []SourceEntry
	cMap := make(map[string]PagedSource)
	for i := range 261 {
		pl := fmt.Sprintf("pl-%03d", i)
		role, lossy, rk, body := RoleReplica, false, "rk-rep", "body-1"
		switch {
		case i == 255:
			pl, role, rk, body = "pl-255-pri", RolePrimary, "rk-pri-top", "body-1"
		case i == 256:
			pl, body = "pl-256-div", "body-2"
		case i >= 257 && i <= 259:
			pl, role, lossy, body = fmt.Sprintf("pl-%03d-exp", i), RoleExport, true, fmt.Sprintf("exp-%d", i)
		case i == 260:
			pl, body = "pl-260-d3", "body-3"
		}
		cSources = append(cSources, SourceEntry{SourceID: "src-c", Placement: pl, Lineage: "lin-c-" + pl, Role: role, Writer: "w1"})
		cMap[SourceKey("src-c", pl)] = NewStaticSource(SourceRecord{
			RecordKey: rk, LogicalID: "log-1c", Version: 1, Seq: uint64(i + 1), Status: RecordClosed,
			Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Lossy: lossy, Body: body,
		})
	}
	stC, _ := NewStore("demo", "obs")
	gC, errC := stC.BuildGeneration(t.Context(), SourceManifest{ManifestID: "m-1c", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: cSources}, cMap, BuildOptions{AutoActivate: true})
	if !errors.Is(errC, ErrGenerationConflict) || len(gC.Report.Conflicts) != 1 || gC.Report.Quarantined != 261 || !gC.Report.AccountingBalanced() {
		t.Fatalf("Defect 1(c) conflict summary failed: err=%v conflicts=%+v rep=%+v", errC, gC.Report.Conflicts, gC.Report)
	}
	confC := gC.Report.Conflicts[0]
	if confC.RecordKey != "rk-pri-top" || len(confC.Placements) != 258 || !slices.Contains(confC.Placements, "src-c@pl-123") || !slices.Contains(confC.Placements, "src-c@pl-260-d3") || strings.Contains(strings.Join(confC.Placements, ","), "exp") {
		t.Fatalf("Defect 1(c) placements/repIdx mismatch: rk=%q placements_len=%d sample=%v", confC.RecordKey, len(confC.Placements), confC.Placements[:min(5, len(confC.Placements))])
	}
	wantDigs := []string{sha256String("body-1"), sha256String("body-2"), sha256String("body-3")}
	slices.Sort(wantDigs)
	if !slices.Equal(confC.Digests, wantDigs) {
		t.Fatalf("Defect 1(c) digests mismatch: got=%v want=%v", confC.Digests, wantDigs)
	}

	// 11. #290.8: empty ev.Purpose wildcard vs scoped ev.Purpose parity across store + query.
	stWild, _ := NewStore("demo", "obs")
	wildSrc := SourceEntry{SourceID: "j", Placement: "local", Lineage: "lin-w", Role: RolePrimary, Writer: "w1"}
	gWild, err := stWild.BuildGeneration(t.Context(), SourceManifest{ManifestID: "m-wild", Tenant: "demo", Subject: "obs", PolicyRevision: "pol-0", Sources: []SourceEntry{wildSrc}}, map[string]PagedSource{
		SourceKey("j", "local"): NewStaticSource(
			SourceRecord{
				RecordKey: "rk-wild", LogicalID: "log-wild", Version: 1, Seq: 1, Status: RecordClosed,
				Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "",
				Author: "ed", Attribution: AttributionSelf, AccessLabels: []string{"sec"}, Body: "wildcard",
			},
			SourceRecord{
				RecordKey: "rk-scoped", LogicalID: "log-scoped", Version: 1, Seq: 2, Status: RecordClosed,
				Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect",
				Author: "ed", Attribution: AttributionSelf, AccessLabels: []string{"sec"}, Body: "scoped",
			},
		),
	}, BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatal(err)
	}
	audWild := Audience{Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c1", Purpose: "inspect"}
	if err := stWild.Revoke(Revocation{ID: "rw-other", Tenant: "demo", Subject: "obs", Purpose: "other", AccessLabel: "sec"}); err != nil {
		t.Fatal(err)
	}
	if evs, err := stWild.QueryEvidence(audWild, gWild.Pin); err != nil || len(evs) != 1 || evs[0].RecordKey != "rk-scoped" {
		t.Fatalf("ev.Purpose=\"\" wildcard mismatch vs scoped record: evs=%+v err=%v", evs, err)
	}
}

func TestWave4MemoryNonASCIIAndCrashRecovery(t *testing.T) {
	root := t.TempDir()
	baseTime := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	fs, err := OpenFileStore(root, "tenant-café", "subj-日本語")
	if err != nil {
		t.Fatal(err)
	}
	entry := SourceEntry{SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary, Writer: "w1", Required: true}
	manifest := SourceManifest{ManifestID: "m1", Tenant: "tenant-café", Subject: "subj-日本語", PolicyRevision: "pol-1", CreatedAt: baseTime, Sources: []SourceEntry{entry}}
	longUTF8Body := "résumé-日本語-" + strings.Repeat("é", 4500)
	longTitle := "title-café-" + strings.Repeat("x", 1500)
	rec := SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary,
		RecordKey: "rk-utf8", LogicalID: "log-utf8", Version: 1, Seq: 1, Status: RecordClosed,
		Tenant: "tenant-café", Subject: "subj-日本語", Principal: "op-café", Conversation: "conv-日本語",
		Purpose: "review", Task: "t1", Author: "editor-é", Attribution: AttributionSelf,
		Title: longTitle, Body: longUTF8Body, ClaimRef: "claim-1", Build: 1, EventTime: baseTime,
	}
	gen, err := fs.BuildGeneration(t.Context(), manifest, map[string]PagedSource{
		SourceKey("journal", "seat-a"): NewStaticSource(rec),
	}, BuildOptions{AutoActivate: true, Now: baseTime})
	if err != nil {
		t.Fatalf("BuildGeneration non-ASCII long body failed: %v", err)
	}
	aud := Audience{Tenant: "tenant-café", Subject: "subj-日本語", Principal: "op-café", Conversation: "conv-日本語", Purpose: "review", Task: "t1"}
	evs, err := fs.QueryEvidence(aud, gen.Pin)
	if err != nil || len(evs) != 1 || evs[0].Body != longUTF8Body || evs[0].Title != longTitle {
		t.Fatalf("UTF-8 body/title roundtrip mismatch: len=%d err=%v", len(evs), err)
	}

	// Simulate crash leaving orphaned .tmp staging entries before CURRENT update.
	if err := os.WriteFile(filepath.Join(root, ".tmp-crash-1"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, dirStaging, "gen-interrupted.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(root, "tenant-café", "subj-日本語")
	if err != nil {
		t.Fatalf("OpenFileStore recovery after crash failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, ".tmp-crash-1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphaned root .tmp file was not swept on reopen")
	}
	if _, err := os.Stat(filepath.Join(root, dirStaging, "gen-interrupted.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphaned staging dir was not swept on reopen")
	}
	ag, ok := reopened.ActiveGeneration()
	if !ok || ag.ID != gen.ID {
		t.Fatalf("reopened active gen mismatch: ok=%v got=%q want=%q", ok, ag.ID, gen.ID)
	}

	// Tamper SHA256SUMS with control char \x01 -> OpenFileStore MUST fail closed.
	sumPath := filepath.Join(root, dirGenerations, gen.ID, fileSHA256SUMS)
	origSum, err := os.ReadFile(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(origSum), "  ", "\x01 ", 1)
	if err := os.WriteFile(sumPath, []byte(tampered), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFileStore(root, "tenant-café", "subj-日本語"); !errors.Is(err, ErrGenerationNotReady) {
		t.Fatalf("tampered SHA256SUMS err=%v, want ErrGenerationNotReady", err)
	}
}

func FuzzWave4ChecksumAndSafeSegment(f *testing.F) {
	f.Add("gen-001", "abcd1234  generation.json\n", "abcd1234")
	f.Add("../escape", "abcd1234\x01generation.json\n", "abcd1234")
	f.Add("café-ok", "abcd1234\tgeneration.json  \r\n", "abcd1234")
	f.Add("a/b", "abcd1234  generation.json extra\n", "abcd1234")
	f.Fuzz(func(t *testing.T, seg, sumLine, wantHex string) {
		// Independent oracle for validateSafeSegment.
		err := validateSafeSegment(seg)
		wantSafe := utf8.ValidString(seg) && len(seg) > 0 && len(seg) <= 512 && seg != "." && seg != ".." && !strings.ContainsAny(seg, `/\`)
		if wantSafe {
			for i := 0; i < len(seg); i++ {
				if seg[i] < 0x20 || seg[i] == 0x7f {
					wantSafe = false
					break
				}
			}
		}
		if (err == nil) != wantSafe {
			t.Fatalf("validateSafeSegment(%q) err=%v wantSafe=%v", seg, err, wantSafe)
		}

		// Independent oracle for ChecksumLineMatches on valid bounded UTF-8 inputs (non-whitespace hex).
		if utf8.ValidString(sumLine) && utf8.ValidString(wantHex) && len(sumLine) <= 4096 && len(wantHex) <= 128 &&
			!strings.ContainsAny(wantHex, " \t\n\v\f\r") {
			got, merr := faristore.TryChecksumLineMatches(sumLine, wantHex)
			if merr != nil {
				t.Fatalf("TryChecksumLineMatches unexpected err: %v", merr)
			}
			isASCIIWS := func(r rune) bool {
				return r == ' ' || r == '\t' || r == '\n' || r == '\v' || r == '\f' || r == '\r'
			}
			fields := strings.FieldsFunc(sumLine, isASCIIWS)
			wantMatch := wantHex != "" && len(fields) >= 1 && fields[0] == wantHex
			if got != wantMatch {
				t.Fatalf("TryChecksumLineMatches(%q, %q)=%v want %v", sumLine, wantHex, got, wantMatch)
			}
		}
	})
}
