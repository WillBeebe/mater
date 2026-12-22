package contracttest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater/memory"
)

// MemoryHarness creates fresh isolated memory.Engine instances for M01-M14.
type MemoryHarness struct {
	// OpenEngine returns a fresh, empty memory.Engine bound to (tenant, subject).
	// Required.
	OpenEngine func(t *testing.T, tenant, subject string) memory.Engine
	// ReopenEngine optionally reopens a persistent engine (such as FileStore)
	// after mutations to verify on-disk atomicity and durability across restarts.
	ReopenEngine func(t *testing.T, existing memory.Engine) memory.Engine
}

// Memory runs the 14 local memory engine conformance checks (M01-M14).
func Memory(t *testing.T, h MemoryHarness) {
	t.Helper()
	if h.OpenEngine == nil {
		t.Fatal("contracttest.Memory: MemoryHarness.OpenEngine is required")
	}

	baseTime := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	makeManifest := func(tenant, subject, policy string, entries ...memory.SourceEntry) memory.SourceManifest {
		return memory.SourceManifest{
			ManifestID:     "manifest-" + policy,
			Tenant:         tenant,
			Subject:        subject,
			PolicyRevision: policy,
			CreatedAt:      baseTime,
			Sources:        entries,
		}
	}

	primaryEntry := memory.SourceEntry{
		SourceID:  "journal",
		Placement: "seat-a",
		Lineage:   "lin-journal",
		Role:      memory.RolePrimary,
		Writer:    "writer-alpha",
		Required:  true,
	}

	t.Run("M01", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		tenant, subject := eng.Identity()
		if tenant != "demo" || subject != "observer" {
			t.Fatalf("M01: identity=(%q,%q)", tenant, subject)
		}
		wrongManifest := makeManifest("other-tenant", "observer", "pol-1", primaryEntry)
		src := memory.NewStaticSource()
		if _, err := eng.BuildGeneration(t.Context(), wrongManifest, map[string]memory.PagedSource{
			memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement): src,
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); !errors.Is(err, memory.ErrIdentityMismatch) {
			t.Fatalf("M01: wrong tenant err=%v, want ErrIdentityMismatch", err)
		}
	})

	t.Run("M02", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)

		missingSrc := memory.NewStaticSource()
		missingSrc.SetMissing(true)
		if _, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: missingSrc}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); !errors.Is(err, memory.ErrMissingRequiredSource) {
			t.Fatalf("M02: missing required source err=%v, want ErrMissingRequiredSource", err)
		}
		if _, ok := eng.ActiveGeneration(); ok {
			t.Fatal("M02: activated generation despite missing required source")
		}

		inaccSrc := memory.NewStaticSource()
		inaccSrc.SetInaccessible(true)
		if _, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: inaccSrc}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); !errors.Is(err, memory.ErrSourceInaccessible) {
			t.Fatalf("M02: inaccessible source err=%v, want ErrSourceInaccessible", err)
		}
	})

	t.Run("M03", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		replicaEntry := memory.SourceEntry{
			SourceID:  "journal",
			Placement: "seat-b",
			Lineage:   "lin-journal",
			Role:      memory.RoleReplica,
			Writer:    "writer-alpha",
			Required:  true,
		}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry, replicaEntry)
		recA := memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: "build 17",
			EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
		}
		recB := recA
		recB.Placement = "seat-b"
		recB.Role = memory.RoleReplica
		recB.Body = "build 99 conflicting"
		// Newer wall clock on replica MUST NOT silently resolve the conflict.
		recB.UpdatedAt = baseTime.Add(24 * time.Hour)

		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			memory.SourceKey("journal", "seat-a"): memory.NewStaticSource(recA),
			memory.SourceKey("journal", "seat-b"): memory.NewStaticSource(recB),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if !errors.Is(err, memory.ErrGenerationConflict) {
			t.Fatalf("M03: conflict err=%v, want ErrGenerationConflict", err)
		}
		if len(gen.Report.Conflicts) == 0 {
			t.Fatal("M03: expected non-empty Conflicts report")
		}
		if _, ok := eng.ActiveGeneration(); ok {
			t.Fatal("M03: conflicting generation auto-activated")
		}
	})

	t.Run("M04", func(t *testing.T) {
		records := make([]memory.SourceRecord, 0, 540)
		for i := range 520 {
			records = append(records, memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: fmt.Sprintf("rk-%04d", i), LogicalID: fmt.Sprintf("log-%04d", i), Version: 1, Seq: uint64(i + 1),
				Status: memory.RecordClosed, Tenant: "demo", Subject: "observer", Principal: "operator",
				Conversation: "release", Purpose: "inspect", Author: "editor", Attribution: memory.AttributionSelf,
				Body: fmt.Sprintf("entry-%04d", i), EventTime: baseTime.Add(time.Duration(i) * time.Second),
			})
		}
		// Add 10 excluded fixtures/credentials and 10 quarantined malformed records (missing author).
		for i := range 10 {
			records = append(records, memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: fmt.Sprintf("fix-%d", i), LogicalID: fmt.Sprintf("fix-%d", i), Version: 1, Seq: uint64(521 + i),
				Status: memory.RecordClosed, Tenant: "demo", Subject: "observer", Principal: "operator",
				Conversation: "release", Purpose: "inspect", Author: "editor", Attribution: memory.AttributionSelf,
				Body: "fixture", Fixture: true,
			})
			records = append(records, memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: fmt.Sprintf("bad-%d", i), LogicalID: fmt.Sprintf("bad-%d", i), Version: 1, Seq: uint64(531 + i),
				Status: memory.RecordClosed, Tenant: "demo", Subject: "observer", Principal: "operator",
				Conversation: "release", Purpose: "inspect", Author: "", Attribution: memory.AttributionSelf,
				Body: "missing author",
			})
		}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)

		eng1 := h.OpenEngine(t, "demo", "observer")
		g1, err := eng1.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			key: memory.NewStaticSource(records...),
		}, memory.BuildOptions{PageSize: 50, AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M04 build 1: %v", err)
		}
		if g1.Report.Total != 540 || !g1.Report.AccountingBalanced() || g1.Report.Indexed != 520 || g1.Report.Excluded != 10 || g1.Report.Quarantined != 10 {
			t.Fatalf("M04 accounting mismatch: %+v", g1.Report)
		}

		eng2 := h.OpenEngine(t, "demo", "observer")
		g2, err := eng2.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			key: memory.NewStaticSource(records...),
		}, memory.BuildOptions{PageSize: 37, AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M04 build 2: %v", err)
		}
		if g1.Report.LogicalDigest == "" || g1.Report.LogicalDigest != g2.Report.LogicalDigest {
			t.Fatalf("M04 digest mismatch across rebuild page sizes: %q vs %q", g1.Report.LogicalDigest, g2.Report.LogicalDigest)
		}
	})

	t.Run("M05", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)

		openRow := memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-early", LogicalID: "log-early", Version: 1, Seq: 1, Status: memory.RecordOpen,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: "draft",
		}
		laterRow := memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-later", LogicalID: "log-later", Version: 1, Seq: 10, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: "committed",
		}
		src := memory.NewStaticSource(openRow, laterRow)
		if _, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); err != nil {
			t.Fatalf("M05 initial build: %v", err)
		}

		// Close rk-early (Seq=1 < HighWaterSeq=10) and run incremental rebuild.
		closedEarly := openRow
		closedEarly.Status = memory.RecordClosed
		closedEarly.Version = 2
		closedEarly.Body = "finalized below cursor"
		src.AddOrUpdate(closedEarly)

		g2, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{Incremental: true, AutoActivate: true, Now: baseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("M05 incremental build: %v", err)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		evs, err := eng.QueryEvidence(aud, g2.Pin)
		if err != nil {
			t.Fatalf("M05 QueryEvidence: %v", err)
		}
		foundClosed := false
		for _, ev := range evs {
			if ev.RecordKey == "rk-early" && ev.Status == memory.RecordClosed && ev.Body == "finalized below cursor" {
				foundClosed = true
			}
		}
		if !foundClosed {
			t.Fatalf("M05: late closure below cursor was missed: %+v", evs)
		}
	})

	t.Run("M06", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		exportEntry := memory.SourceEntry{
			SourceID: "journal", Placement: "export-archive", Lineage: "lin-journal",
			Role: memory.RoleExport, Writer: "exporter", Required: true,
		}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry, exportEntry)
		localRec := memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: "complete authoritative local body",
		}
		exportRec := localRec
		exportRec.Placement = "export-archive"
		exportRec.Role = memory.RoleExport
		exportRec.Body = "truncated export"
		exportRec.Lossy = true

		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			memory.SourceKey("journal", "seat-a"):         memory.NewStaticSource(localRec),
			memory.SourceKey("journal", "export-archive"): memory.NewStaticSource(exportRec),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M06 build failed despite local precedence over lossy export: %v", err)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 1 || evs[0].Body != localRec.Body || evs[0].Role != memory.RolePrimary {
			t.Fatalf("M06: expected primary record body, got %+v err=%v", evs, err)
		}
	})

	t.Run("M07", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		sameBody := "approved build 18"
		src := memory.NewStaticSource(
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-self", LogicalID: "log-self", Version: 1, Seq: 1, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "alpha", Attribution: memory.AttributionSelf, Body: sameBody,
				RelationTarget: "peer-b", RelationKind: "collaborated",
			},
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-peer", LogicalID: "log-peer", Version: 1, Seq: 2, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "beta", Attribution: memory.AttributionPeer, Body: sameBody,
			},
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-doc", LogicalID: "log-doc", Version: 1, Seq: 3, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "doc-store", Attribution: memory.AttributionSharedDoc, Body: "shared note",
			},
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-cred", LogicalID: "log-cred", Version: 1, Seq: 4, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "alpha", Attribution: memory.AttributionSelf, Body: "secret", HasCredentials: true,
			},
		)
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M07 build: %v", err)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 3 {
			t.Fatalf("M07: expected 3 distinct attributed records (cred excluded), got %d err=%v", len(evs), err)
		}
		rels, err := eng.QueryRelationships(aud, gen.Pin)
		if err != nil || len(rels) != 1 || rels[0].GrantsAuthority() {
			t.Fatalf("M07: relationship grant violation: rels=%+v err=%v", rels, err)
		}
	})

	t.Run("M08", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		src := memory.NewStaticSource(
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-a", LogicalID: "log-a", Version: 1, Seq: 1, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "principal-a", Conversation: "conv-a", Purpose: "inspect",
				Author: "alpha", Attribution: memory.AttributionSelf, Body: "private-a",
			},
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-b", LogicalID: "log-b", Version: 1, Seq: 2, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "principal-b", Conversation: "conv-b", Purpose: "inspect",
				Author: "beta", Attribution: memory.AttributionPeer, Body: "private-b",
			},
		)
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M08 build: %v", err)
		}
		audA := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "principal-a", Conversation: "conv-a", Purpose: "inspect"}
		evsA, err := eng.QueryEvidence(audA, gen.Pin)
		if err != nil || len(evsA) != 1 || evsA[0].Body != "private-a" {
			t.Fatalf("M08: audience isolation leak: %+v err=%v", evsA, err)
		}
		if _, err := eng.QueryEvidence(audA, "wrong-pin"); !errors.Is(err, memory.ErrAudienceMismatch) {
			t.Fatalf("M08: wrong pin err=%v, want ErrAudienceMismatch", err)
		}
	})

	t.Run("M09", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "local-review", Task: "review-1"}
		src := memory.NewStaticSource(
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-17", LogicalID: "log-17", Version: 1, Seq: 1, Status: memory.RecordClosed,
				Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
				Purpose: aud.Purpose, Task: aud.Task, Author: "editor", Attribution: memory.AttributionSelf,
				Body: "propose build 17", ClaimRef: "claim-17", Build: 17,
			},
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-18", LogicalID: "log-18", Version: 1, Seq: 2, Status: memory.RecordClosed,
				Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
				Purpose: aud.Purpose, Task: aud.Task, Author: "editor", Attribution: memory.AttributionSelf,
				Body: "amend to build 18", ClaimRef: "claim-18", Supersedes: "claim-17", CorrectionGround: "fix regression", Build: 18,
			},
		)
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M09 build: %v", err)
		}

		// Without receipt -> acceptance unknown, review unknown, build 18, duty open.
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "review-1"}); err != nil {
			t.Fatalf("M09 ledger without receipt: %v", err)
		}
		rNoAck, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384})
		if err != nil || rNoAck.Build != 18 || rNoAck.OpenDuty != "review-1" || rNoAck.Acceptance != "unknown" || rNoAck.Review != "unknown" {
			t.Fatalf("M09 without receipt: %+v err=%v", rNoAck, err)
		}

		// With verified acceptance receipt for claim-18 -> acceptance confirmed, review still unknown.
		if err := eng.UpdateLedger(memory.Ledger{
			Checkpoint: "cp-2",
			OpenDuty:   "review-1",
			Acceptance: memory.Receipt{Ref: "ack-18", For: "claim-18", Task: "review-1", Purpose: "local-review", Verified: true},
		}); err != nil {
			t.Fatalf("M09 ledger with receipt: %v", err)
		}
		rAck, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384})
		if err != nil || rAck.Build != 18 || rAck.Acceptance != "confirmed" || rAck.AcceptanceRef != "ack-18" || rAck.Review != "unknown" {
			t.Fatalf("M09 with receipt: %+v err=%v", rAck, err)
		}
	})

	t.Run("M10", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "local-review", Task: "review-1"}
		src := memory.NewStaticSource(
			memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-veto", LogicalID: "log-veto", Version: 1, Seq: 1, Status: memory.RecordClosed,
				Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
				Purpose: aud.Purpose, Task: aud.Task, Author: "reviewer", Attribution: memory.AttributionPeer,
				Body: "blocking veto on build 18", ClaimRef: "claim-18", Build: 18,
				Veto: true, VetoReason: "must not clip mandatory veto", OpenQuestion: "optional long follow-up question",
			},
		)
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M10 build: %v", err)
		}
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "review-1"}); err != nil {
			t.Fatalf("M10 ledger: %v", err)
		}
		if _, err := eng.FirstWake(aud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 32}); !errors.Is(err, memory.ErrBudgetExceeded) {
			t.Fatalf("M10: tiny budget clipped mandatory veto: err=%v, want ErrBudgetExceeded", err)
		}
	})

	t.Run("M11", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		src := memory.NewStaticSource(memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-secret", LogicalID: "log-secret", Version: 1, Seq: 1, Status: memory.RecordClosed,
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
			Purpose: aud.Purpose, Author: "alpha", Attribution: memory.AttributionSelf, Body: "revocable excerpt",
			AccessLabels: []string{"restricted"},
		})
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M11 build: %v", err)
		}
		if err := eng.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-1", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin,
			Summary: "cached summary", RecordKeys: []string{"rk-secret"}, AccessLabels: []string{"restricted"},
		}); err != nil {
			t.Fatalf("M11 PutDerivedSummary: %v", err)
		}
		if _, ok, err := eng.GetDerivedSummary(aud, "sum-1", gen.Pin); err != nil || !ok {
			t.Fatalf("M11 expected summary before revoke: ok=%v err=%v", ok, err)
		}

		// Revoke BEFORE any rebuild/refresh.
		if err := eng.Revoke(memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}); err != nil {
			t.Fatalf("M11 Revoke: %v", err)
		}
		if evs, err := eng.QueryEvidence(aud, gen.Pin); err != nil || len(evs) != 0 {
			t.Fatalf("M11 excerpt survived revocation: evs=%+v err=%v", evs, err)
		}
		if _, ok, err := eng.GetDerivedSummary(aud, "sum-1", gen.Pin); err != nil || ok {
			t.Fatalf("M11 derived summary survived revocation: ok=%v err=%v", ok, err)
		}
	})

	t.Run("M12", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: memory.NewStaticSource()}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M12 build: %v", err)
		}
		if err := eng.RecordForecast(memory.AdvisoryForecast{
			ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "room-study", Pin: "pin-1",
			Counts: []int{0, 0, 12}, Prediction: "C", Reason: "leader", Observed: false, Promotable: false,
		}); err != nil {
			t.Fatalf("M12 RecordForecast: %v", err)
		}
		if err := eng.RecordForecast(memory.AdvisoryForecast{
			ID: "fc-bad", Tenant: "demo", Subject: "observer", Domain: "room-study", Pin: "pin-1",
			Observed: true,
		}); !errors.Is(err, memory.ErrInvalidForecast) {
			t.Fatalf("M12 observed forecast accepted: %v", err)
		}
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		evs, err := eng.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 0 {
			t.Fatalf("M12 forecast polluted observed history: %+v err=%v", evs, err)
		}
		fcs, err := eng.Forecasts("room-study")
		if err != nil || len(fcs) != 1 || fcs[0].Prediction != "C" {
			t.Fatalf("M12 forecasts mismatch: %+v err=%v", fcs, err)
		}
	})

	t.Run("M13", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		m1 := makeManifest("demo", "observer", "pol-1", primaryEntry)
		g1, err := eng.BuildGeneration(t.Context(), m1, map[string]memory.PagedSource{
			key: memory.NewStaticSource(memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "editor", Attribution: memory.AttributionSelf, Body: "gen-1",
			}),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatalf("M13 g1: %v", err)
		}
		m2 := makeManifest("demo", "observer", "pol-2", primaryEntry)
		g2, err := eng.BuildGeneration(t.Context(), m2, map[string]memory.PagedSource{
			key: memory.NewStaticSource(memory.SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
				RecordKey: "rk-2", LogicalID: "log-2", Version: 1, Seq: 2, Status: memory.RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
				Author: "editor", Attribution: memory.AttributionSelf, Body: "gen-2",
			}),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)})
		if err != nil {
			t.Fatalf("M13 g2: %v", err)
		}
		if err := eng.UpdateLedger(memory.Ledger{Checkpoint: "live-cp-9", OpenDuty: "duty-9"}); err != nil {
			t.Fatalf("M13 ledger: %v", err)
		}
		if _, err := eng.RollbackGeneration(t.Context(), g1.ID); err != nil {
			t.Fatalf("M13 rollback: %v", err)
		}
		active, ok := eng.ActiveGeneration()
		if !ok || active.ID != g1.ID || active.ID == g2.ID {
			t.Fatalf("M13 active after rollback=%+v ok=%v", active.ID, ok)
		}
		ledger, ok := eng.Ledger()
		if !ok || ledger.Checkpoint != "live-cp-9" || ledger.OpenDuty != "duty-9" {
			t.Fatalf("M13 rollback corrupted live ledger: %+v ok=%v", ledger, ok)
		}
		if h.ReopenEngine != nil {
			reopened := h.ReopenEngine(t, eng)
			ra, ok := reopened.ActiveGeneration()
			if !ok || ra.ID != g1.ID {
				t.Fatalf("M13 reopened active=%q ok=%v, want %q", ra.ID, ok, g1.ID)
			}
			rl, ok := reopened.Ledger()
			if !ok || rl.Checkpoint != "live-cp-9" {
				t.Fatalf("M13 reopened ledger=%+v ok=%v", rl, ok)
			}
		}
	})

	t.Run("M14", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
		aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
		src := memory.NewStaticSource(memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: "rk-race", LogicalID: "log-race", Version: 1, Seq: 1, Status: memory.RecordClosed,
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation,
			Purpose: aud.Purpose, Author: "editor", Attribution: memory.AttributionSelf, Body: "concurrent body",
		})
		if _, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); err != nil {
			t.Fatalf("M14 initial build: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if pin, ok := eng.CurrentPin(); ok {
						_, _ = eng.QueryEvidence(aud, pin)
						_, _, _ = eng.GetDerivedSummary(aud, "s", pin)
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 5 {
				_ = eng.Revoke(memory.Revocation{
					ID: fmt.Sprintf("rev-%d", i), Tenant: "demo", Subject: "observer", AccessLabel: "nonexistent",
				})
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 3 {
				_, _ = eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{
					AutoActivate: true, Now: baseTime.Add(time.Duration(i+1) * time.Second),
				})
			}
		}()
		wg.Wait()
	})
}
