package contracttest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater/contracttest/internal/faricontract"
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
			ManifestID: "manifest-" + policy, Tenant: tenant, Subject: subject,
			PolicyRevision: policy, CreatedAt: baseTime, Sources: entries,
		}
	}
	primaryEntry := memory.SourceEntry{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal",
		Role: memory.RolePrimary, Writer: "writer-alpha", Required: true,
	}
	baseAud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect"}
	reviewAud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "local-review", Task: "review-1"}
	makeRec := func(rk, lid string, seq uint64, body string) memory.SourceRecord {
		return memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: rk, LogicalID: lid, Version: 1, Seq: seq, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: body,
		}
	}
	key := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
	mustOK := func(t *testing.T, msg string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
	}
	mustBuild := func(t *testing.T, msg string, eng memory.Engine, man memory.SourceManifest, srcs map[string]memory.PagedSource, opts memory.BuildOptions) memory.Generation {
		t.Helper()
		g, err := eng.BuildGeneration(t.Context(), man, srcs, opts)
		mustOK(t, msg, err)
		return g
	}
	mustQueryEv := func(t *testing.T, msg string, eng memory.Engine, aud memory.Audience, pin string) []memory.Evidence {
		t.Helper()
		evs, err := eng.QueryEvidence(aud, pin)
		mustOK(t, msg, err)
		return evs
	}

	t.Run("M01", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		tenant, subject := eng.Identity()
		wrongManifest := makeManifest("other-tenant", "observer", "pol-1", primaryEntry)
		_, wrongErr := eng.BuildGeneration(t.Context(), wrongManifest, map[string]memory.PagedSource{key: memory.NewStaticSource()}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		v, err := faricontract.TryVerifyM01Identity(tenant, subject, errors.Is(wrongErr, memory.ErrIdentityMismatch))
		checkVerdict(t, "M01", v, err)
	})

	t.Run("M02", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		missingSrc := memory.NewStaticSource()
		missingSrc.SetMissing(true)
		_, missErr := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: missingSrc}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		_, activeAfterMissing := eng.ActiveGeneration()
		inaccSrc := memory.NewStaticSource()
		inaccSrc.SetInaccessible(true)
		_, inaccErr := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: inaccSrc}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		v, err := faricontract.TryVerifyM02MissingInaccessible(errors.Is(missErr, memory.ErrMissingRequiredSource), activeAfterMissing, errors.Is(inaccErr, memory.ErrSourceInaccessible))
		checkVerdict(t, "M02", v, err)
	})

	t.Run("M03", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		replicaEntry := memory.SourceEntry{SourceID: "journal", Placement: "seat-b", Lineage: "lin-journal", Role: memory.RoleReplica, Writer: "writer-alpha", Required: true}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry, replicaEntry)
		recA := makeRec("rk-1", "log-1", 1, "build 17")
		recA.EventTime, recA.RecordedTime, recA.UpdatedAt = baseTime, baseTime, baseTime
		recB := recA
		recB.Placement, recB.Role, recB.Body = "seat-b", memory.RoleReplica, "build 99 conflicting"
		// Newer wall clock on replica MUST NOT silently resolve the conflict.
		recB.UpdatedAt = baseTime.Add(24 * time.Hour)
		gen, cerr := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			memory.SourceKey("journal", "seat-a"): memory.NewStaticSource(recA),
			memory.SourceKey("journal", "seat-b"): memory.NewStaticSource(recB),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		_, active := eng.ActiveGeneration()
		v, err := faricontract.TryVerifyM03Conflict(errors.Is(cerr, memory.ErrGenerationConflict), int64(len(gen.Report.Conflicts)), active)
		checkVerdict(t, "M03", v, err)
	})

	t.Run("M04", func(t *testing.T) {
		records := make([]memory.SourceRecord, 0, 540)
		for i := range int64(540) {
			spec, serr := faricontract.TryM04RecordPlan(i)
			if serr != nil {
				t.Fatalf("M04 plan %d: %v", i, serr)
			}
			r := makeRec(spec.RecordKey, spec.LogicalId, spec.Seq, spec.Body)
			r.Author, r.Fixture = spec.Author, spec.Fixture
			if spec.OffsetSec > 0 || i == 0 {
				r.EventTime = baseTime.Add(time.Duration(spec.OffsetSec) * time.Second)
			}
			records = append(records, r)
		}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		eng1 := h.OpenEngine(t, "demo", "observer")
		g1 := mustBuild(t, "M04 build 1", eng1, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(records...)}, memory.BuildOptions{PageSize: 50, AutoActivate: true, Now: baseTime})
		eng2 := h.OpenEngine(t, "demo", "observer")
		g2 := mustBuild(t, "M04 build 2", eng2, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(records...)}, memory.BuildOptions{PageSize: 37, AutoActivate: true, Now: baseTime})
		v, verr := faricontract.TryVerifyM04Accounting(int64(g1.Report.Total), int64(g1.Report.Indexed), int64(g1.Report.Excluded), int64(g1.Report.Duplicates), int64(g1.Report.Quarantined), g1.Report.AccountingBalanced(), g1.Report.LogicalDigest, g2.Report.LogicalDigest)
		checkVerdict(t, "M04", v, verr)
	})

	t.Run("M05", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		openRow := makeRec("rk-early", "log-early", 1, "draft")
		openRow.Status = memory.RecordOpen
		laterRow := makeRec("rk-later", "log-later", 10, "committed")
		src := memory.NewStaticSource(openRow, laterRow)
		mustBuild(t, "M05 initial build", eng, manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		closedEarly := openRow
		closedEarly.Status, closedEarly.Version, closedEarly.Body = memory.RecordClosed, 2, "finalized below cursor"
		src.AddOrUpdate(closedEarly)
		g2 := mustBuild(t, "M05 incremental build", eng, manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{Incremental: true, AutoActivate: true, Now: baseTime.Add(time.Minute)})
		evs := mustQueryEv(t, "M05 QueryEvidence", eng, baseAud, g2.Pin)
		items := make([]faricontract.M05EvItem, len(evs))
		for i, ev := range evs {
			items[i] = faricontract.M05EvItem{RecordKey: ev.RecordKey, Status: string(ev.Status), Body: ev.Body}
		}
		v, verr := faricontract.TryVerifyM05LateClosure(items)
		checkVerdict(t, "M05", v, verr, evs)
	})
	t.Run("M06", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		exportEntry := memory.SourceEntry{SourceID: "journal", Placement: "export-archive", Lineage: "lin-journal", Role: memory.RoleExport, Writer: "exporter", Required: true}
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry, exportEntry)
		localRec := makeRec("rk-1", "log-1", 1, "complete authoritative local body")
		exportRec := localRec
		exportRec.Placement, exportRec.Role, exportRec.Body, exportRec.Lossy = "export-archive", memory.RoleExport, "truncated export", true
		gen := mustBuild(t, "M06 build failed despite local precedence over lossy export", eng, manifest, map[string]memory.PagedSource{
			memory.SourceKey("journal", "seat-a"):         memory.NewStaticSource(localRec),
			memory.SourceKey("journal", "export-archive"): memory.NewStaticSource(exportRec),
		}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		evs := mustQueryEv(t, "M06 QueryEvidence", eng, baseAud, gen.Pin)
		firstBody, firstRole := "", ""
		if len(evs) > 0 {
			firstBody, firstRole = evs[0].Body, string(evs[0].Role)
		}
		v, verr := faricontract.TryVerifyM06LocalPrecedence(int64(len(evs)), firstBody, localRec.Body, firstRole)
		checkVerdict(t, "M06", v, verr, evs)
	})
	t.Run("M07", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		rSelf, rPeer, rDoc, rCred := makeRec("rk-self", "log-self", 1, "approved build 18"), makeRec("rk-peer", "log-peer", 2, "approved build 18"), makeRec("rk-doc", "log-doc", 3, "shared note"), makeRec("rk-cred", "log-cred", 4, "secret")
		rSelf.Author, rSelf.RelationTarget, rSelf.RelationKind = "alpha", "peer-b", "collaborated"
		rPeer.Author, rPeer.Attribution = "beta", memory.AttributionPeer
		rDoc.Author, rDoc.Attribution = "doc-store", memory.AttributionSharedDoc
		rCred.Author, rCred.HasCredentials = "alpha", true
		gen := mustBuild(t, "M07 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(rSelf, rPeer, rDoc, rCred)}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		evs := mustQueryEv(t, "M07 QueryEvidence", eng, baseAud, gen.Pin)
		rels, err := eng.QueryRelationships(baseAud, gen.Pin)
		mustOK(t, "M07 QueryRelationships", err)
		v, verr := faricontract.TryVerifyM07AttributionRelationships(int64(len(evs)), int64(len(rels)), len(rels) > 0 && rels[0].GrantsAuthority())
		checkVerdict(t, "M07", v, verr, evs, rels)
	})
	t.Run("M08", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		rA, rB := makeRec("rk-a", "log-a", 1, "private-a"), makeRec("rk-b", "log-b", 2, "private-b")
		rA.Principal, rA.Conversation, rA.Author = "principal-a", "conv-a", "alpha"
		rB.Principal, rB.Conversation, rB.Author, rB.Attribution = "principal-b", "conv-b", "beta", memory.AttributionPeer
		gen := mustBuild(t, "M08 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(rA, rB)}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		audA := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "principal-a", Conversation: "conv-a", Purpose: "inspect"}
		evsA := mustQueryEv(t, "M08 QueryEvidence", eng, audA, gen.Pin)
		_, wrongPinErr := eng.QueryEvidence(audA, "wrong-pin")
		firstBody := ""
		if len(evsA) > 0 {
			firstBody = evsA[0].Body
		}
		v, verr := faricontract.TryVerifyM08AudienceIsolation(int64(len(evsA)), firstBody, errors.Is(wrongPinErr, memory.ErrAudienceMismatch))
		checkVerdict(t, "M08", v, verr, evsA, wrongPinErr)
	})

	t.Run("M09", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		r17 := makeRec("rk-17", "log-17", 1, "propose build 17")
		r17.Purpose, r17.Task, r17.ClaimRef, r17.Build = reviewAud.Purpose, reviewAud.Task, "claim-17", 17
		r18 := makeRec("rk-18", "log-18", 2, "amend to build 18")
		r18.Purpose, r18.Task, r18.ClaimRef, r18.Supersedes, r18.CorrectionGround, r18.Build = reviewAud.Purpose, reviewAud.Task, "claim-18", "claim-17", "fix regression", 18
		gen := mustBuild(t, "M09 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(r17, r18)}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		mustOK(t, "M09 ledger without receipt", eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "review-1"}))
		rNoAck, err := eng.FirstWake(reviewAud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384})
		mustOK(t, "M09 without receipt", err)
		v1, verr := faricontract.TryVerifyM09WakeReading(int64(rNoAck.Build), 18, rNoAck.OpenDuty, "review-1", rNoAck.Acceptance, "unknown", rNoAck.AcceptanceRef, "", rNoAck.Review, "unknown")
		checkVerdict(t, "M09/no-ack", v1, verr, rNoAck)

		mustOK(t, "M09 ledger with receipt", eng.UpdateLedger(memory.Ledger{
			Checkpoint: "cp-2", OpenDuty: "review-1",
			Acceptance: memory.Receipt{Ref: "ack-18", For: "claim-18", Task: "review-1", Purpose: "local-review", Verified: true},
		}))
		rAck, err := eng.FirstWake(reviewAud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 16384})
		mustOK(t, "M09 with receipt", err)
		v2, verr := faricontract.TryVerifyM09WakeReading(int64(rAck.Build), 18, rAck.OpenDuty, "review-1", rAck.Acceptance, "confirmed", rAck.AcceptanceRef, "ack-18", rAck.Review, "unknown")
		checkVerdict(t, "M09/ack", v2, verr, rAck)
	})

	t.Run("M10", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		rv := makeRec("rk-veto", "log-veto", 1, "blocking veto on build 18")
		rv.Purpose, rv.Task, rv.Author, rv.Attribution = reviewAud.Purpose, reviewAud.Task, "reviewer", memory.AttributionPeer
		rv.ClaimRef, rv.Build, rv.Veto, rv.VetoReason, rv.OpenQuestion = "claim-18", 18, true, "must not clip mandatory veto", "optional long follow-up question"
		gen := mustBuild(t, "M10 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(rv)}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		mustOK(t, "M10 ledger", eng.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "review-1"}))
		_, berr := eng.FirstWake(reviewAud, gen.Pin, memory.FirstWakeOptions{MaxBytes: 32})
		v, verr := faricontract.TryVerifyM10MandatoryVeto(errors.Is(berr, memory.ErrBudgetExceeded))
		checkVerdict(t, "M10", v, verr)
	})

	t.Run("M11", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		rs := makeRec("rk-secret", "log-secret", 1, "revocable excerpt")
		rs.Author, rs.AccessLabels = "alpha", []string{"restricted"}
		gen := mustBuild(t, "M11 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource(rs)}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		mustOK(t, "M11 PutDerivedSummary", eng.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-1", Audience: baseAud, GenerationID: gen.ID, Pin: gen.Pin,
			Summary: "cached summary", RecordKeys: []string{"rk-secret"}, AccessLabels: []string{"restricted"},
		}))
		_, beforeOk, err := eng.GetDerivedSummary(baseAud, "sum-1", gen.Pin)
		mustOK(t, "M11 GetDerivedSummary before", err)
		// Revoke BEFORE any rebuild/refresh.
		mustOK(t, "M11 Revoke", eng.Revoke(memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "restricted"}))
		evs := mustQueryEv(t, "M11 QueryEvidence", eng, baseAud, gen.Pin)
		_, afterSumOk, err := eng.GetDerivedSummary(baseAud, "sum-1", gen.Pin)
		mustOK(t, "M11 GetDerivedSummary after", err)
		v, verr := faricontract.TryVerifyM11ImmediateRevocation(beforeOk, int64(len(evs)), afterSumOk)
		checkVerdict(t, "M11", v, verr, evs)
	})

	t.Run("M12", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		gen := mustBuild(t, "M12 build", eng, manifest, map[string]memory.PagedSource{key: memory.NewStaticSource()}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		mustOK(t, "M12 RecordForecast", eng.RecordForecast(memory.AdvisoryForecast{
			ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "room-study", Pin: "pin-1",
			Counts: []int{0, 0, 12}, Prediction: "C", Reason: "leader", Observed: false, Promotable: false,
		}))
		obsErr := eng.RecordForecast(memory.AdvisoryForecast{ID: "fc-bad", Tenant: "demo", Subject: "observer", Domain: "room-study", Pin: "pin-1", Observed: true})
		evs := mustQueryEv(t, "M12 QueryEvidence", eng, baseAud, gen.Pin)
		fcs, err := eng.Forecasts("room-study")
		mustOK(t, "M12 Forecasts", err)
		pred := ""
		if len(fcs) > 0 {
			pred = fcs[0].Prediction
		}
		v, verr := faricontract.TryVerifyM12AdvisoryForecasts(errors.Is(obsErr, memory.ErrInvalidForecast), int64(len(evs)), int64(len(fcs)), pred)
		checkVerdict(t, "M12", v, verr, evs, fcs)
	})

	t.Run("M13", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		g1 := mustBuild(t, "M13 g1", eng, makeManifest("demo", "observer", "pol-1", primaryEntry), map[string]memory.PagedSource{key: memory.NewStaticSource(makeRec("rk-1", "log-1", 1, "gen-1"))}, memory.BuildOptions{AutoActivate: true, Now: baseTime})
		g2 := mustBuild(t, "M13 g2", eng, makeManifest("demo", "observer", "pol-2", primaryEntry), map[string]memory.PagedSource{key: memory.NewStaticSource(makeRec("rk-2", "log-2", 2, "gen-2"))}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)})
		mustOK(t, "M13 ledger", eng.UpdateLedger(memory.Ledger{Checkpoint: "live-cp-9", OpenDuty: "duty-9"}))
		_, err := eng.RollbackGeneration(t.Context(), g1.ID)
		mustOK(t, "M13 rollback", err)
		active, ok := eng.ActiveGeneration()
		ledger, lok := eng.Ledger()
		v, verr := faricontract.TryVerifyM13Rollback(ok, active.ID, g1.ID, g2.ID, lok, ledger.Checkpoint, ledger.OpenDuty)
		checkVerdict(t, "M13", v, verr)
		if h.ReopenEngine != nil {
			reopened := h.ReopenEngine(t, eng)
			ra, raOk := reopened.ActiveGeneration()
			rl, rlOk := reopened.Ledger()
			vr, vrerr := faricontract.TryVerifyM13Reopened(raOk, ra.ID, g1.ID, rlOk, rl.Checkpoint)
			checkVerdict(t, "M13/reopen", vr, vrerr)
		}
	})

	t.Run("M14", func(t *testing.T) {
		eng := h.OpenEngine(t, "demo", "observer")
		manifest := makeManifest("demo", "observer", "pol-1", primaryEntry)
		src := memory.NewStaticSource(makeRec("rk-race", "log-race", 1, "concurrent body"))
		if _, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime}); err != nil {
			t.Fatalf("M14 initial build: %v", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 20 {
					if pin, ok := eng.CurrentPin(); ok {
						_, _ = eng.QueryEvidence(baseAud, pin)
						_, _, _ = eng.GetDerivedSummary(baseAud, "s", pin)
					}
				}
			})
		}
		wg.Go(func() {
			for i := range 5 {
				_ = eng.Revoke(memory.Revocation{ID: fmt.Sprintf("rev-%d", i), Tenant: "demo", Subject: "observer", AccessLabel: "nonexistent"})
			}
		})
		wg.Go(func() {
			for i := range 3 {
				_, _ = eng.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{key: src}, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Duration(i+1) * time.Second)})
			}
		})
		wg.Wait()
	})
}
