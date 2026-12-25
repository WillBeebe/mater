package contracttest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/mater/memory"
)

// DiskWriteOp identifies an atomic persistence write boundary inside a durable
// memory.Engine implementation for deterministic fault injection in D01-D06.
type DiskWriteOp string

const (
	WriteGeneration  DiskWriteOp = "generation.json"
	WriteSHA256SUMS  DiskWriteOp = "SHA256SUMS"
	RenameGeneration DiskWriteOp = "rename_generation"
	WriteCurrent     DiskWriteOp = "CURRENT"
	WriteLedger      DiskWriteOp = "ledger.json"
	WriteRevocations DiskWriteOp = "revocations.json"
	WriteSummaries   DiskWriteOp = "summaries.json"
	WriteForecasts   DiskWriteOp = "forecasts.json"
)

// FaultController arms one-shot write faults for a durable memory engine.
// Implementations must work without root privileges or host-global state.
type FaultController interface {
	// FailNext causes the next persistence attempt matching op to return err.
	FailNext(op DiskWriteOp, err error)
	// Clear removes all armed faults.
	Clear()
}

// DurableEngineInstance bundles an opened durable memory.Engine with its root
// directory, fault controller, and read-only revocation-epoch observer.
type DurableEngineInstance struct {
	Engine memory.Engine
	Root   string
	Faults FaultController
	// RevocationEpoch returns the current monotonic revocation epoch of Engine.
	// Required by D04 to verify that a single logical revocation advances the
	// epoch at most once across write failures and idempotent retries.
	RevocationEpoch func() uint64
}

// DurabilityHarness opens or reopens durable memory.Engine instances for D01-D06.
type DurabilityHarness struct {
	// OpenDurable opens a durable engine at root (when root == "", allocates a
	// fresh t.TempDir()). It returns an error directly so D05 and D06 can verify
	// fail-closed rejection on corruption, symlink, traversal, and identity mismatch.
	OpenDurable func(t *testing.T, root, tenant, subject string) (DurableEngineInstance, error)
}

// MemoryDurability runs the 6 additive atomic-durability and crash-recovery
// conformance checks (D01-D06) without altering the 53 legacy checks.
func MemoryDurability(t *testing.T, h DurabilityHarness) {
	t.Helper()
	if h.OpenDurable == nil {
		t.Fatal("contracttest.MemoryDurability: DurabilityHarness.OpenDurable is required")
	}

	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	primaryEntry := memory.SourceEntry{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal",
		Role: memory.RolePrimary, Writer: "writer-alpha", Required: true,
	}
	srcKey := memory.SourceKey(primaryEntry.SourceID, primaryEntry.Placement)
	baseAud := memory.Audience{
		Tenant: "demo", Subject: "observer",
		Principal: "operator", Conversation: "release", Purpose: "inspect",
	}
	makeManifest := func(policy string) memory.SourceManifest {
		return memory.SourceManifest{
			ManifestID: "manifest-" + policy, Tenant: "demo", Subject: "observer",
			PolicyRevision: policy, CreatedAt: baseTime, Sources: []memory.SourceEntry{primaryEntry},
		}
	}
	makeRec := func(rk, lid string, seq uint64, body string, labels ...string) memory.SourceRecord {
		return memory.SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-journal", Role: memory.RolePrimary,
			RecordKey: rk, LogicalID: lid, Version: 1, Seq: seq, Status: memory.RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release", Purpose: "inspect",
			Author: "editor", Attribution: memory.AttributionSelf, Body: body, AccessLabels: labels,
		}
	}

	mustOpen := func(t *testing.T, root, tenant, subject string) DurableEngineInstance {
		t.Helper()
		inst, err := h.OpenDurable(t, root, tenant, subject)
		if err != nil {
			t.Fatalf("OpenDurable(%q, %q, %q): %v", root, tenant, subject, err)
		}
		if inst.Engine == nil {
			t.Fatal("OpenDurable returned nil Engine")
		}
		if inst.Root == "" {
			t.Fatal("OpenDurable returned empty Root")
		}
		if inst.Faults == nil {
			t.Fatal("OpenDurable returned nil Faults controller")
		}
		return inst
	}
	mustBuild := func(t *testing.T, msg string, eng memory.Engine, policy string, autoActivate bool, now time.Time, recs ...memory.SourceRecord) memory.Generation {
		t.Helper()
		g, err := eng.BuildGeneration(t.Context(), makeManifest(policy), map[string]memory.PagedSource{
			srcKey: memory.NewStaticSource(recs...),
		}, memory.BuildOptions{AutoActivate: autoActivate, Now: now})
		if err != nil {
			t.Fatalf("%s: %v", msg, err)
		}
		return g
	}
	assertActive := func(t *testing.T, label string, eng memory.Engine, wantID, wantPolicy string) {
		t.Helper()
		active, ok := eng.ActiveGeneration()
		if !ok {
			t.Fatalf("%s: expected active generation %s, got none", label, wantID)
		}
		if active.ID != wantID || active.PolicyRevision != wantPolicy {
			t.Fatalf("%s: active = (%s, %s), want (%s, %s)", label, active.ID, active.PolicyRevision, wantID, wantPolicy)
		}
	}
	assertLedger := func(t *testing.T, label string, eng memory.Engine, wantCP, wantDuty string) {
		t.Helper()
		l, ok := eng.Ledger()
		if !ok {
			t.Fatalf("%s: expected ledger %q, got none", label, wantCP)
		}
		if l.Checkpoint != wantCP || l.OpenDuty != wantDuty {
			t.Fatalf("%s: ledger = (%q, %q), want (%q, %q)", label, l.Checkpoint, l.OpenDuty, wantCP, wantDuty)
		}
	}
	assertNoMatchingEntries := func(t *testing.T, dir string, match func(name string) bool) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", dir, err)
		}
		for _, e := range entries {
			if match(e.Name()) {
				t.Fatalf("unexpected leftover temp/staging entry %q in %s", e.Name(), dir)
			}
		}
	}

	t.Run("D01", func(t *testing.T) {
		errDisk := errors.New("d01: injected disk write fault")
		inst := mustOpen(t, "", "demo", "observer")
		g1 := mustBuild(t, "D01 baseline g1", inst.Engine, "pol-1", true, baseTime, makeRec("rk-1", "log-1", 1, "body-1"))
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"}); err != nil {
			t.Fatalf("D01 baseline ledger: %v", err)
		}
		src2 := map[string]memory.PagedSource{srcKey: memory.NewStaticSource(makeRec("rk-2", "log-2", 2, "body-2"))}

		// Subcase A: SHA256SUMS write failure rolls back staging with zero leftover *.tmp entries.
		inst.Faults.FailNext(WriteSHA256SUMS, errDisk)
		if _, err := inst.Engine.BuildGeneration(t.Context(), makeManifest("pol-2"), src2, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)}); !errors.Is(err, errDisk) {
			t.Fatalf("D01/A expected errDisk on WriteSHA256SUMS, got %v", err)
		}
		assertActive(t, "D01/A live", inst.Engine, g1.ID, "pol-1")
		assertNoMatchingEntries(t, filepath.Join(inst.Root, "staging"), func(name string) bool {
			return strings.HasSuffix(name, ".tmp") || strings.HasPrefix(name, ".tmp-")
		})
		reA := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D01/A reopen", reA.Engine, g1.ID, "pol-1")
		assertLedger(t, "D01/A reopen", reA.Engine, "cp-1", "duty-1")

		// Subcase B: CURRENT write failure after generation promotion keeps g1 active with no live/disk split.
		inst.Faults.Clear()
		inst.Faults.FailNext(WriteCurrent, errDisk)
		if _, err := inst.Engine.BuildGeneration(t.Context(), makeManifest("pol-2"), src2, memory.BuildOptions{AutoActivate: true, Now: baseTime.Add(2 * time.Minute)}); !errors.Is(err, errDisk) {
			t.Fatalf("D01/B expected errDisk on WriteCurrent, got %v", err)
		}
		assertActive(t, "D01/B live", inst.Engine, g1.ID, "pol-1")
		assertNoMatchingEntries(t, inst.Root, func(name string) bool {
			return strings.HasPrefix(name, ".tmp-CURRENT")
		})
		reB := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D01/B reopen", reB.Engine, g1.ID, "pol-1")
		assertLedger(t, "D01/B reopen", reB.Engine, "cp-1", "duty-1")

		// Retry after clearing faults activates g2 cleanly live and on reopen.
		inst.Faults.Clear()
		g2 := mustBuild(t, "D01 retry g2", inst.Engine, "pol-2", true, baseTime.Add(3*time.Minute), makeRec("rk-2", "log-2", 2, "body-2"))
		if g2.ID == g1.ID {
			t.Fatalf("D01 retry produced duplicate generation ID %s", g2.ID)
		}
		assertActive(t, "D01 retry live", inst.Engine, g2.ID, "pol-2")
		reRetry := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D01 retry reopen", reRetry.Engine, g2.ID, "pol-2")
		assertLedger(t, "D01 retry reopen", reRetry.Engine, "cp-1", "duty-1")
	})

	t.Run("D02", func(t *testing.T) {
		errDisk := errors.New("d02: injected disk write fault")
		inst := mustOpen(t, "", "demo", "observer")
		g1 := mustBuild(t, "D02 baseline g1", inst.Engine, "pol-1", true, baseTime, makeRec("rk-1", "log-1", 1, "body-1"))
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"}); err != nil {
			t.Fatalf("D02 baseline ledger: %v", err)
		}
		sum1 := memory.DerivedSummary{
			Key: "sum-1", Audience: baseAud, GenerationID: g1.ID, Pin: g1.Pin,
			Summary: "v1", RecordKeys: []string{"rk-1"},
		}
		if err := inst.Engine.PutDerivedSummary(sum1); err != nil {
			t.Fatalf("D02 baseline summary: %v", err)
		}
		fc1 := memory.AdvisoryForecast{
			ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "risk",
			Pin: g1.Pin, Counts: []int{1, 2}, Prediction: "A", Reason: "baseline",
		}
		if err := inst.Engine.RecordForecast(fc1); err != nil {
			t.Fatalf("D02 baseline forecast: %v", err)
		}

		// Subcase A: UpdateLedger write fault rolls back live state and retries cleanly.
		inst.Faults.FailNext(WriteLedger, errDisk)
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-2", OpenDuty: "duty-2"}); !errors.Is(err, errDisk) {
			t.Fatalf("D02/Ledger expected errDisk, got %v", err)
		}
		assertLedger(t, "D02/Ledger fault live", inst.Engine, "cp-1", "duty-1")
		assertLedger(t, "D02/Ledger fault reopen", mustOpen(t, inst.Root, "demo", "observer").Engine, "cp-1", "duty-1")
		inst.Faults.Clear()
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-2", OpenDuty: "duty-2"}); err != nil {
			t.Fatalf("D02/Ledger retry: %v", err)
		}
		assertLedger(t, "D02/Ledger retry live", inst.Engine, "cp-2", "duty-2")
		assertLedger(t, "D02/Ledger retry reopen", mustOpen(t, inst.Root, "demo", "observer").Engine, "cp-2", "duty-2")

		// Subcase B: PutDerivedSummary write fault rolls back live cache and retries cleanly.
		sum2 := memory.DerivedSummary{
			Key: "sum-2", Audience: baseAud, GenerationID: g1.ID, Pin: g1.Pin,
			Summary: "v2", RecordKeys: []string{"rk-1"},
		}
		inst.Faults.FailNext(WriteSummaries, errDisk)
		if err := inst.Engine.PutDerivedSummary(sum2); !errors.Is(err, errDisk) {
			t.Fatalf("D02/Summary expected errDisk, got %v", err)
		}
		for _, chk := range []struct {
			label string
			eng   memory.Engine
		}{
			{"live", inst.Engine},
			{"reopen", mustOpen(t, inst.Root, "demo", "observer").Engine},
		} {
			s1, ok1, err1 := chk.eng.GetDerivedSummary(baseAud, "sum-1", g1.Pin)
			if err1 != nil || !ok1 || s1.Summary != "v1" {
				t.Fatalf("D02/Summary fault %s sum-1 = (%+v, %v, %v)", chk.label, s1, ok1, err1)
			}
			if _, ok2, err2 := chk.eng.GetDerivedSummary(baseAud, "sum-2", g1.Pin); err2 != nil || ok2 {
				t.Fatalf("D02/Summary fault %s sum-2 should be absent, got ok=%v err=%v", chk.label, ok2, err2)
			}
		}
		inst.Faults.Clear()
		if err := inst.Engine.PutDerivedSummary(sum2); err != nil {
			t.Fatalf("D02/Summary retry: %v", err)
		}
		for _, chk := range []struct {
			label string
			eng   memory.Engine
		}{
			{"live", inst.Engine},
			{"reopen", mustOpen(t, inst.Root, "demo", "observer").Engine},
		} {
			s2, ok2, err2 := chk.eng.GetDerivedSummary(baseAud, "sum-2", g1.Pin)
			if err2 != nil || !ok2 || s2.Summary != "v2" {
				t.Fatalf("D02/Summary retry %s sum-2 = (%+v, %v, %v)", chk.label, s2, ok2, err2)
			}
		}

		// Subcase C: RecordForecast write fault rolls back live slice and retries without duplicate fc-2.
		fc2 := memory.AdvisoryForecast{
			ID: "fc-2", Tenant: "demo", Subject: "observer", Domain: "risk",
			Pin: g1.Pin, Counts: []int{3, 4}, Prediction: "B", Reason: "retry",
		}
		inst.Faults.FailNext(WriteForecasts, errDisk)
		if err := inst.Engine.RecordForecast(fc2); !errors.Is(err, errDisk) {
			t.Fatalf("D02/Forecast expected errDisk, got %v", err)
		}
		for _, chk := range []struct {
			label string
			eng   memory.Engine
		}{
			{"live", inst.Engine},
			{"reopen", mustOpen(t, inst.Root, "demo", "observer").Engine},
		} {
			gotFcs, ferr := chk.eng.Forecasts("risk")
			if ferr != nil || len(gotFcs) != 1 || gotFcs[0].ID != "fc-1" {
				t.Fatalf("D02/Forecast fault %s = (%+v, %v), want [fc-1]", chk.label, gotFcs, ferr)
			}
		}
		inst.Faults.Clear()
		if err := inst.Engine.RecordForecast(fc2); err != nil {
			t.Fatalf("D02/Forecast retry: %v", err)
		}
		for _, chk := range []struct {
			label string
			eng   memory.Engine
		}{
			{"live", inst.Engine},
			{"reopen", mustOpen(t, inst.Root, "demo", "observer").Engine},
		} {
			gotFcs, ferr := chk.eng.Forecasts("risk")
			if ferr != nil || len(gotFcs) != 2 || gotFcs[0].ID != "fc-1" || gotFcs[1].ID != "fc-2" {
				t.Fatalf("D02/Forecast retry %s = (%+v, %v), want [fc-1, fc-2]", chk.label, gotFcs, ferr)
			}
		}
	})

	t.Run("D03", func(t *testing.T) {
		errDisk := errors.New("d03: injected CURRENT fault")
		inst := mustOpen(t, "", "demo", "observer")
		g1 := mustBuild(t, "D03 baseline g1", inst.Engine, "pol-1", true, baseTime, makeRec("rk-1", "log-1", 1, "gen-1"))
		g2 := mustBuild(t, "D03 staged g2", inst.Engine, "pol-2", false, baseTime.Add(time.Minute), makeRec("rk-2", "log-2", 2, "gen-2"))
		if g2.Report.Status != memory.GenerationValidated {
			t.Fatalf("D03 expected g2 validated, got %s", g2.Report.Status)
		}
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-live", OpenDuty: "duty-live"}); err != nil {
			t.Fatalf("D03 ledger: %v", err)
		}

		// Subcase A: ActivateGeneration fault preserves active g1 live and on reopen.
		inst.Faults.FailNext(WriteCurrent, errDisk)
		if _, err := inst.Engine.ActivateGeneration(t.Context(), g2.ID, "pol-2"); !errors.Is(err, errDisk) {
			t.Fatalf("D03/A expected errDisk on ActivateGeneration, got %v", err)
		}
		assertActive(t, "D03/A fault live", inst.Engine, g1.ID, "pol-1")
		if gotG2, ok := inst.Engine.GenerationByID(g2.ID); !ok || gotG2.Report.Status != memory.GenerationValidated {
			t.Fatalf("D03/A fault live g2 status = (%s, %v), want validated", gotG2.Report.Status, ok)
		}
		reA := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D03/A fault reopen", reA.Engine, g1.ID, "pol-1")
		assertLedger(t, "D03/A fault reopen", reA.Engine, "cp-live", "duty-live")

		// Retry ActivateGeneration switches active pointer to g2 and supersedes g1.
		inst.Faults.Clear()
		if _, err := inst.Engine.ActivateGeneration(t.Context(), g2.ID, "pol-2"); err != nil {
			t.Fatalf("D03/A retry ActivateGeneration: %v", err)
		}
		assertActive(t, "D03/A retry live", inst.Engine, g2.ID, "pol-2")
		if gotG1, ok := inst.Engine.GenerationByID(g1.ID); !ok || gotG1.Report.Status != memory.GenerationSuperseded {
			t.Fatalf("D03/A retry live g1 status = (%s, %v), want superseded", gotG1.Report.Status, ok)
		}
		reA2 := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D03/A retry reopen", reA2.Engine, g2.ID, "pol-2")
		assertLedger(t, "D03/A retry reopen", reA2.Engine, "cp-live", "duty-live")

		// Subcase B: RollbackGeneration from active g2 -> g1 faults cleanly, then succeeds on retry.
		inst.Faults.FailNext(WriteCurrent, errDisk)
		if _, err := inst.Engine.RollbackGeneration(t.Context(), g1.ID); !errors.Is(err, errDisk) {
			t.Fatalf("D03/B expected errDisk on RollbackGeneration, got %v", err)
		}
		assertActive(t, "D03/B fault live", inst.Engine, g2.ID, "pol-2")
		reB := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D03/B fault reopen", reB.Engine, g2.ID, "pol-2")
		assertLedger(t, "D03/B fault reopen", reB.Engine, "cp-live", "duty-live")

		inst.Faults.Clear()
		if _, err := inst.Engine.RollbackGeneration(t.Context(), g1.ID); err != nil {
			t.Fatalf("D03/B retry RollbackGeneration: %v", err)
		}
		assertActive(t, "D03/B retry live", inst.Engine, g1.ID, "pol-1")
		assertLedger(t, "D03/B retry live", inst.Engine, "cp-live", "duty-live")
		reB2 := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D03/B retry reopen", reB2.Engine, g1.ID, "pol-1")
		assertLedger(t, "D03/B retry reopen", reB2.Engine, "cp-live", "duty-live")
	})

	t.Run("D04", func(t *testing.T) {
		errDisk := errors.New("d04: injected revocation persistence fault")
		requireEpoch := func(t *testing.T, label string, inst DurableEngineInstance) uint64 {
			t.Helper()
			if inst.RevocationEpoch == nil {
				t.Fatalf("%s: DurableEngineInstance.RevocationEpoch is required for D04", label)
			}
			return inst.RevocationEpoch()
		}
		hasRecordKey := func(evs []memory.Evidence, rk string) bool {
			for _, ev := range evs {
				if ev.RecordKey == rk {
					return true
				}
			}
			return false
		}

		// Subcase A: WriteRevocations failure rolls back live state and epoch, then retry applies once.
		instA := mustOpen(t, "", "demo", "observer")
		gA := mustBuild(t, "D04/A baseline", instA.Engine, "pol-1", true, baseTime,
			makeRec("rk-sec", "log-sec", 1, "secret body", "restricted"),
			makeRec("rk-pub", "log-pub", 2, "public body", "public"),
		)
		if err := instA.Engine.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-sec", Audience: baseAud, GenerationID: gA.ID, Pin: gA.Pin,
			Summary: "secret summary", RecordKeys: []string{"rk-sec"}, AccessLabels: []string{"restricted"},
		}); err != nil {
			t.Fatalf("D04/A PutDerivedSummary sum-sec: %v", err)
		}
		if err := instA.Engine.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-pub", Audience: baseAud, GenerationID: gA.ID, Pin: gA.Pin,
			Summary: "public summary", RecordKeys: []string{"rk-pub"}, AccessLabels: []string{"public"},
		}); err != nil {
			t.Fatalf("D04/A PutDerivedSummary sum-pub: %v", err)
		}

		epA0 := requireEpoch(t, "D04/A initial", instA)
		rev1 := memory.Revocation{
			ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "restricted",
			RevokedAt: baseTime.Add(time.Minute),
		}
		instA.Faults.FailNext(WriteRevocations, errDisk)
		if err := instA.Engine.Revoke(rev1); !errors.Is(err, errDisk) {
			t.Fatalf("D04/A expected errDisk on WriteRevocations, got %v", err)
		}
		reAFault := mustOpen(t, instA.Root, "demo", "observer")
		for label, cur := range map[string]DurableEngineInstance{"live": instA, "reopen": reAFault} {
			if got := len(cur.Engine.Revocations()); got != 0 {
				t.Fatalf("D04/A fault %s len(Revocations) = %d, want 0", label, got)
			}
			if ep := requireEpoch(t, "D04/A fault "+label, cur); ep != epA0 {
				t.Fatalf("D04/A fault %s epoch = %d, want %d", label, ep, epA0)
			}
			if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-sec", gA.Pin); err != nil || !ok {
				t.Fatalf("D04/A fault %s expected sum-sec intact before disk commit, ok=%v err=%v", label, ok, err)
			}
		}

		instA.Faults.Clear()
		if err := instA.Engine.Revoke(rev1); err != nil {
			t.Fatalf("D04/A retry Revoke: %v", err)
		}
		reADone := mustOpen(t, instA.Root, "demo", "observer")
		for label, cur := range map[string]DurableEngineInstance{"live": instA, "reopen": reADone} {
			revs := cur.Engine.Revocations()
			if len(revs) != 1 || revs[0].ID != rev1.ID {
				t.Fatalf("D04/A retry %s Revocations = %+v, want [%s]", label, revs, rev1.ID)
			}
			if ep := requireEpoch(t, "D04/A retry "+label, cur); ep != epA0+1 {
				t.Fatalf("D04/A retry %s epoch = %d, want %d", label, ep, epA0+1)
			}
			evs, err := cur.Engine.QueryEvidence(baseAud, gA.Pin)
			if err != nil || hasRecordKey(evs, "rk-sec") || !hasRecordKey(evs, "rk-pub") {
				t.Fatalf("D04/A retry %s QueryEvidence = (%+v, %v), want only rk-pub", label, evs, err)
			}
			if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-sec", gA.Pin); err != nil || ok {
				t.Fatalf("D04/A retry %s sum-sec should be purged, ok=%v err=%v", label, ok, err)
			}
			if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-pub", gA.Pin); err != nil || !ok {
				t.Fatalf("D04/A retry %s sum-pub should remain, ok=%v err=%v", label, ok, err)
			}
		}

		// Subcase B: WriteSummaries failure after revocations.json must never resurrect revoked data,
		// and idempotent retry must record rev-2 once and advance RevocationEpoch exactly once.
		instB := mustOpen(t, "", "demo", "observer")
		gB := mustBuild(t, "D04/B baseline", instB.Engine, "pol-1", true, baseTime,
			makeRec("rk-sec2", "log-sec2", 1, "secret-2 body", "secret-2"),
			makeRec("rk-keep", "log-keep", 2, "keep body", "keep"),
		)
		if err := instB.Engine.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-sec2", Audience: baseAud, GenerationID: gB.ID, Pin: gB.Pin,
			Summary: "secret-2 summary", RecordKeys: []string{"rk-sec2"}, AccessLabels: []string{"secret-2"},
		}); err != nil {
			t.Fatalf("D04/B PutDerivedSummary sum-sec2: %v", err)
		}
		if err := instB.Engine.PutDerivedSummary(memory.DerivedSummary{
			Key: "sum-keep", Audience: baseAud, GenerationID: gB.ID, Pin: gB.Pin,
			Summary: "keep summary", RecordKeys: []string{"rk-keep"}, AccessLabels: []string{"keep"},
		}); err != nil {
			t.Fatalf("D04/B PutDerivedSummary sum-keep: %v", err)
		}

		epB0 := requireEpoch(t, "D04/B initial", instB)
		rev2 := memory.Revocation{
			ID: "rev-2", Tenant: "demo", Subject: "observer", AccessLabel: "secret-2",
			RevokedAt: baseTime.Add(2 * time.Minute),
		}
		instB.Faults.FailNext(WriteSummaries, errDisk)
		if err := instB.Engine.Revoke(rev2); !errors.Is(err, errDisk) {
			t.Fatalf("D04/B expected errDisk on WriteSummaries, got %v", err)
		}
		reBFault := mustOpen(t, instB.Root, "demo", "observer")
		liveCount := len(instB.Engine.Revocations())
		reopenCount := len(reBFault.Engine.Revocations())
		if liveCount != reopenCount || (liveCount != 0 && liveCount != 1) {
			t.Fatalf("D04/B fault live/reopen revocation count mismatch: live=%d reopen=%d", liveCount, reopenCount)
		}
		if liveCount == 1 {
			for label, cur := range map[string]DurableEngineInstance{"live": instB, "reopen": reBFault} {
				if ep := requireEpoch(t, "D04/B fault "+label, cur); ep != epB0+1 {
					t.Fatalf("D04/B fault %s epoch = %d, want %d", label, ep, epB0+1)
				}
				evs, err := cur.Engine.QueryEvidence(baseAud, gB.Pin)
				if err != nil || hasRecordKey(evs, "rk-sec2") {
					t.Fatalf("D04/B fault %s resurrected rk-sec2: evs=%+v err=%v", label, evs, err)
				}
				if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-sec2", gB.Pin); err != nil || ok {
					t.Fatalf("D04/B fault %s resurrected sum-sec2: ok=%v err=%v", label, ok, err)
				}
			}
		} else {
			for label, cur := range map[string]DurableEngineInstance{"live": instB, "reopen": reBFault} {
				if ep := requireEpoch(t, "D04/B fault "+label, cur); ep != epB0 {
					t.Fatalf("D04/B fault %s epoch = %d, want %d", label, ep, epB0)
				}
			}
		}

		instB.Faults.Clear()
		if err := instB.Engine.Revoke(rev2); err != nil {
			t.Fatalf("D04/B retry Revoke: %v", err)
		}
		reBDone := mustOpen(t, instB.Root, "demo", "observer")
		for label, cur := range map[string]DurableEngineInstance{"live": instB, "reopen": reBDone} {
			revs := cur.Engine.Revocations()
			if len(revs) != 1 || revs[0].ID != rev2.ID {
				t.Fatalf("D04/B retry %s Revocations = %+v, want single [%s]", label, revs, rev2.ID)
			}
			if ep := requireEpoch(t, "D04/B retry "+label, cur); ep != epB0+1 {
				t.Fatalf("D04/B retry %s epoch = %d, want %d (single advance across fault+retry)", label, ep, epB0+1)
			}
			evs, err := cur.Engine.QueryEvidence(baseAud, gB.Pin)
			if err != nil || hasRecordKey(evs, "rk-sec2") || !hasRecordKey(evs, "rk-keep") {
				t.Fatalf("D04/B retry %s QueryEvidence = (%+v, %v), want only rk-keep", label, evs, err)
			}
			if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-sec2", gB.Pin); err != nil || ok {
				t.Fatalf("D04/B retry %s sum-sec2 should be purged, ok=%v err=%v", label, ok, err)
			}
			if _, ok, err := cur.Engine.GetDerivedSummary(baseAud, "sum-keep", gB.Pin); err != nil || !ok {
				t.Fatalf("D04/B retry %s sum-keep should remain, ok=%v err=%v", label, ok, err)
			}
		}
	})

	t.Run("D05", func(t *testing.T) {
		inst := mustOpen(t, "", "demo", "observer")
		g1 := mustBuild(t, "D05 baseline", inst.Engine, "pol-1", true, baseTime, makeRec("rk-1", "log-1", 1, "durable-body"))
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"}); err != nil {
			t.Fatalf("D05 ledger: %v", err)
		}
		if err := inst.Engine.Revoke(memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "observer", AccessLabel: "rev-lbl"}); err != nil {
			t.Fatalf("D05 revoke: %v", err)
		}
		if err := inst.Engine.RecordForecast(memory.AdvisoryForecast{ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "risk", Pin: g1.Pin}); err != nil {
			t.Fatalf("D05 forecast: %v", err)
		}

		// Subcase A: orphan staging dir & temp CURRENT file are swept cleanly on reopen.
		orphanStage := filepath.Join(inst.Root, "staging", "crashed.tmp")
		if err := os.MkdirAll(orphanStage, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(orphanStage, "generation.json"), []byte("{truncated"), 0o600); err != nil {
			t.Fatal(err)
		}
		orphanCurrent := filepath.Join(inst.Root, ".tmp-CURRENT-999")
		if err := os.WriteFile(orphanCurrent, []byte("{partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		reA := mustOpen(t, inst.Root, "demo", "observer")
		if _, err := os.Stat(orphanStage); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("D05/A expected orphan staging dir swept, stat err=%v", err)
		}
		if _, err := os.Stat(orphanCurrent); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("D05/A expected orphan CURRENT temp swept, stat err=%v", err)
		}
		assertActive(t, "D05/A reopen", reA.Engine, g1.ID, "pol-1")
		assertLedger(t, "D05/A reopen", reA.Engine, "cp-1", "duty-1")
		if len(reA.Engine.Revocations()) != 1 {
			t.Fatalf("D05/A revocations lost: %+v", reA.Engine.Revocations())
		}
		if fcs, err := reA.Engine.Forecasts("risk"); err != nil || len(fcs) != 1 {
			t.Fatalf("D05/A forecasts lost: %+v err=%v", fcs, err)
		}

		withCorruptFile := func(t *testing.T, label, path string, corrupt []byte, verifyErr func(error)) {
			t.Helper()
			orig, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%s: read original %s: %v", label, path, err)
			}
			defer func() {
				if werr := os.WriteFile(path, orig, 0o600); werr != nil {
					t.Fatalf("%s: restore %s: %v", label, path, werr)
				}
			}()
			if err := os.WriteFile(path, corrupt, 0o600); err != nil {
				t.Fatalf("%s: write corrupt %s: %v", label, path, err)
			}
			_, openErr := h.OpenDurable(t, inst.Root, "demo", "observer")
			verifyErr(openErr)
		}

		// Subcase B: active generation & CURRENT corruption fail closed with ErrGenerationNotReady.
		requireGenNotReady := func(label string) func(error) {
			return func(err error) {
				if !errors.Is(err, memory.ErrGenerationNotReady) {
					t.Fatalf("%s: expected ErrGenerationNotReady, got %v", label, err)
				}
			}
		}
		withCorruptFile(t, "D05/B corrupt generation.json", filepath.Join(inst.Root, "generations", g1.ID, "generation.json"), []byte(`{"id":"tampered"}`), requireGenNotReady("D05/B generation.json"))
		withCorruptFile(t, "D05/B truncated CURRENT", filepath.Join(inst.Root, "CURRENT"), []byte(`{"generationId":`), requireGenNotReady("D05/B truncated CURRENT"))

		missingPtr, _ := json.Marshal(map[string]any{
			"generationId": "gen-missing-999", "pin": g1.Pin, "policyRevision": "pol-1",
			"logicalDigest": g1.Report.LogicalDigest, "sequence": g1.Sequence,
		})
		withCorruptFile(t, "D05/B missing generationId", filepath.Join(inst.Root, "CURRENT"), missingPtr, requireGenNotReady("D05/B missing generationId"))

		badPinPtr, _ := json.Marshal(map[string]any{
			"generationId": g1.ID, "pin": "wrong-pin", "policyRevision": "pol-1",
			"logicalDigest": g1.Report.LogicalDigest, "sequence": g1.Sequence,
		})
		withCorruptFile(t, "D05/B mismatched pin", filepath.Join(inst.Root, "CURRENT"), badPinPtr, requireGenNotReady("D05/B mismatched pin"))

		// Subcase C: truncated revocations.json, ledger.json, and identity.json fail closed.
		withCorruptFile(t, "D05/C truncated revocations.json", filepath.Join(inst.Root, "revocations.json"), []byte(`[{"id":`), func(err error) {
			if err == nil {
				t.Fatal("D05/C truncated revocations.json must fail closed")
			}
		})
		withCorruptFile(t, "D05/C truncated ledger.json", filepath.Join(inst.Root, "ledger.json"), []byte(`{"checkpoint":`), func(err error) {
			if err == nil {
				t.Fatal("D05/C truncated ledger.json must fail closed")
			}
		})
		withCorruptFile(t, "D05/C truncated identity.json", filepath.Join(inst.Root, "identity.json"), []byte(`{"tenant":`), func(err error) {
			if !errors.Is(err, memory.ErrIdentityMismatch) {
				t.Fatalf("D05/C truncated identity.json expected ErrIdentityMismatch, got %v", err)
			}
		})

		// Restored store reopens cleanly.
		reFinal := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D05 final reopen", reFinal.Engine, g1.ID, "pol-1")
		assertLedger(t, "D05 final reopen", reFinal.Engine, "cp-1", "duty-1")
		if len(reFinal.Engine.Revocations()) != 1 {
			t.Fatalf("D05 final revocations = %+v", reFinal.Engine.Revocations())
		}
	})

	t.Run("D06", func(t *testing.T) {
		inst := mustOpen(t, "", "demo", "observer")
		g1 := mustBuild(t, "D06 baseline", inst.Engine, "pol-1", true, baseTime, makeRec("rk-1", "log-1", 1, "locked-body"))
		if err := inst.Engine.UpdateLedger(memory.Ledger{Checkpoint: "cp-1", OpenDuty: "duty-1"}); err != nil {
			t.Fatalf("D06 ledger: %v", err)
		}

		// Subcase A: cross-subject and cross-tenant reopen fail closed with ErrIdentityMismatch.
		if _, err := h.OpenDurable(t, inst.Root, "demo", "other-subject"); !errors.Is(err, memory.ErrIdentityMismatch) {
			t.Fatalf("D06/A wrong subject expected ErrIdentityMismatch, got %v", err)
		}
		if _, err := h.OpenDurable(t, inst.Root, "other-tenant", "observer"); !errors.Is(err, memory.ErrIdentityMismatch) {
			t.Fatalf("D06/A wrong tenant expected ErrIdentityMismatch, got %v", err)
		}

		// Subcase B: symlinked root/files and path-traversal CURRENT fail closed with ErrPathViolation.
		symDir := t.TempDir()
		symRoot := filepath.Join(symDir, "sym-root")
		if err := os.Symlink(inst.Root, symRoot); err == nil {
			if _, openErr := h.OpenDurable(t, symRoot, "demo", "observer"); !errors.Is(openErr, memory.ErrPathViolation) {
				t.Fatalf("D06/B symlink root expected ErrPathViolation, got %v", openErr)
			}

			decoy := filepath.Join(symDir, "decoy.json")
			if err := os.WriteFile(decoy, []byte(`{}`), 0o600); err != nil {
				t.Fatal(err)
			}
			for _, fname := range []string{"CURRENT", "revocations.json"} {
				fpath := filepath.Join(inst.Root, fname)
				orig, rerr := os.ReadFile(fpath)
				existed := rerr == nil
				if rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
					t.Fatalf("D06/B read %s: %v", fname, rerr)
				}
				if existed {
					if err := os.Remove(fpath); err != nil {
						t.Fatalf("D06/B remove %s: %v", fname, err)
					}
				}
				if err := os.Symlink(decoy, fpath); err != nil {
					if existed {
						_ = os.WriteFile(fpath, orig, 0o600)
					}
					t.Fatalf("D06/B symlink %s: %v", fname, err)
				}
				_, openErr := h.OpenDurable(t, inst.Root, "demo", "observer")
				_ = os.Remove(fpath)
				if existed {
					if err := os.WriteFile(fpath, orig, 0o600); err != nil {
						t.Fatalf("D06/B restore %s: %v", fname, err)
					}
				}
				if !errors.Is(openErr, memory.ErrPathViolation) {
					t.Fatalf("D06/B symlink %s expected ErrPathViolation, got %v", fname, openErr)
				}
			}
		}

		// Path traversal in CURRENT.generationId always runs regardless of symlink support.
		curPath := filepath.Join(inst.Root, "CURRENT")
		origCur, err := os.ReadFile(curPath)
		if err != nil {
			t.Fatalf("D06/B read CURRENT: %v", err)
		}
		escapePtr := fmt.Sprintf(`{"generationId":"../escape","pin":%q,"policyRevision":"pol-1","logicalDigest":%q,"sequence":1}`, g1.Pin, g1.Report.LogicalDigest)
		if err := os.WriteFile(curPath, []byte(escapePtr), 0o600); err != nil {
			t.Fatal(err)
		}
		_, travErr := h.OpenDurable(t, inst.Root, "demo", "observer")
		if werr := os.WriteFile(curPath, origCur, 0o600); werr != nil {
			t.Fatalf("D06/B restore CURRENT: %v", werr)
		}
		if !errors.Is(travErr, memory.ErrPathViolation) {
			t.Fatalf("D06/B traversal CURRENT expected ErrPathViolation, got %v", travErr)
		}

		// Subcase C: restored store reopens cleanly under original identity.
		reClean := mustOpen(t, inst.Root, "demo", "observer")
		assertActive(t, "D06/C reopen", reClean.Engine, g1.ID, "pol-1")
		assertLedger(t, "D06/C reopen", reClean.Engine, "cp-1", "duty-1")
	})
}
