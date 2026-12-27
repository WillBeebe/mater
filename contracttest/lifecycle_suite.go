package contracttest

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

func semanticTracesEqual(a, b []TraceRecord) bool {
	if len(a) != len(b) || len(a) == 0 {
		return false
	}
	for i := range a {
		if a[i].Seq != b[i].Seq ||
			a[i].Trigger != b[i].Trigger ||
			a[i].Version != b[i].Version ||
			!slices.Equal(a[i].Affected, b[i].Affected) ||
			!slices.Equal(a[i].Decisions, b[i].Decisions) ||
			!slices.Equal(a[i].OutputDigests, b[i].OutputDigests) ||
			!slices.Equal(a[i].Slots, b[i].Slots) {
			return false
		}
	}
	return true
}

func initialFact(signal bool) FactInput {
	return FactInput{
		AuthSource:    "observer",
		RequestID:     "initial",
		RequestSource: "alpha",
		Updates: []FactUpdate{
			{SourceID: "alpha", Revision: 1, Value: "0"},
			{SourceID: "beta", Revision: 1, Value: "0"},
		},
		Signal: signal,
	}
}

func correctedFact(val string, rev uint64, signal bool) FactInput {
	return FactInput{
		AuthSource:    "observer",
		RequestID:     "corrected",
		RequestSource: "alpha",
		Updates: []FactUpdate{
			{SourceID: "alpha", Revision: rev, Value: val},
		},
		Signal: signal,
	}
}

func authorizeHost(h LifecycleHost) {
	h.SetGate(GateState{FenceValid: true, LiveGatesValid: true, Revoked: false})
}

func openFreshHost(t *testing.T, h LifecycleHarness, cfg LifecycleConfig) LifecycleHost {
	t.Helper()
	if cfg.Dir == "" {
		cfg.Dir = t.TempDir()
	}
	if cfg.ReceiverPath == "" {
		cfg.ReceiverPath = filepath.Join(t.TempDir(), "receiver.json")
	}
	host, err := h.NewHost(t, cfg)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return host
}

func setupPlannedAlphaHost(t *testing.T, h LifecycleHarness, ctx context.Context, dedup bool) LifecycleHost {
	t.Helper()
	host := openFreshHost(t, h, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation)})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := host.SetReceiverDedup(dedup); err != nil {
		t.Fatal(err)
	}
	authorizeHost(host)
	if _, err := host.InjectFact(ctx, initialFact(false)); err != nil {
		t.Fatal(err)
	}
	if ok, err := host.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("setup drive init: ok=%v err=%v", ok, err)
	}
	if _, err := host.InjectFact(ctx, correctedFact("1", 2, false)); err != nil {
		t.Fatal(err)
	}
	if ok, err := host.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("setup drive corrected: ok=%v err=%v", ok, err)
	}
	return host
}

// Lifecycle runs the additive T01-T08, H01-H12, two-scope, and reversed-scheduling
// lifecycle conformance suite against h. When h.Mode == ModeShadow, only senderless
// shadow replay and side-effect refusal are executed (never a live sending run).
func Lifecycle(t *testing.T, h LifecycleHarness) {
	t.Helper()
	h = resolveLifecycleHarness(t, h)

	if h.Mode == ModeShadow {
		t.Run("ShadowReplay", func(t *testing.T) {
			runSenderlessShadow(t, h)
		})
		return
	}

	t.Run("T01_T08", func(t *testing.T) { runT01ToT08(t, h) })
	t.Run("H01", func(t *testing.T) { runH01(t, h) })
	t.Run("H02", func(t *testing.T) { runH02(t, h) })
	t.Run("H03", func(t *testing.T) { runH03(t, h) })
	t.Run("H04", func(t *testing.T) { runH04(t, h) })
	t.Run("H05", func(t *testing.T) { runH05(t, h) })
	t.Run("H06", func(t *testing.T) { runH06(t, h) })
	t.Run("H07", func(t *testing.T) { runH07(t, h) })
	t.Run("H08", func(t *testing.T) { runH08(t, h) })
	t.Run("H09", func(t *testing.T) { runH09(t, h) })
	t.Run("H10", func(t *testing.T) { runH10(t, h) })
	t.Run("H11", func(t *testing.T) { h.VerifyProjection(t) })
	t.Run("H12", func(t *testing.T) { runH12(t, h) })
	t.Run("TwoScopesAndReversedScheduling", func(t *testing.T) { runTwoScopesAndReversed(t, h) })
}

func runSenderlessShadow(t *testing.T, h LifecycleHarness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := LifecycleConfig{
		Scope:         TwoReviewScope(mater.Obligation),
		Dir:           t.TempDir(),
		ReceiverPath:  filepath.Join(t.TempDir(), "shadow_receiver.json"),
		MaxUnconsumed: 2,
		TotalBudget:   2,
		ShadowOnly:    true,
		Clock:         NewFakeClock(time.Time{}),
	}
	shadow := openFreshHost(t, h, cfg)
	if err := shadow.Start(ctx); err != nil {
		t.Fatalf("shadow Start: %v", err)
	}
	defer func() { _ = shadow.Stop(ctx) }()
	authorizeHost(shadow)
	for _, f := range []FactInput{initialFact(false), correctedFact("1", 2, false)} {
		r, err := shadow.InjectFact(ctx, f)
		if err != nil || !r.Accepted {
			t.Fatalf("shadow InjectFact %s: res=%+v err=%v", f.RequestID, r, err)
		}
		if ok, err := shadow.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("shadow DrivePass %s: ok=%v err=%v", f.RequestID, ok, err)
		}
	}
	fence := shadow.CurrentFence()
	if _, err := shadow.ClaimAndSend(ctx, "review_alpha", 1, fence); err == nil {
		t.Fatal("ModeShadow: ClaimAndSend succeeded (must refuse side effects)")
	}
	if _, err := shadow.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-shadow-absent", true, fence); err == nil {
		t.Fatal("ModeShadow: RecoverSlot retry succeeded (must refuse side effects)")
	}
	rs, err := shadow.ReceiverStats()
	if err != nil || rs.SendAttempts != 0 || rs.ReceiverChanges != 0 {
		t.Fatalf("ModeShadow: receiver mutated: %+v err=%v", rs, err)
	}
}

func runT01ToT08(t *testing.T, h LifecycleHarness) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	hostDir := t.TempDir()
	recvPath := filepath.Join(t.TempDir(), "receiver.json")
	clk := NewFakeClock(time.Time{})
	cfg := LifecycleConfig{
		Scope:         TwoReviewScope(mater.Obligation),
		Dir:           hostDir,
		ReceiverPath:  recvPath,
		MaxUnconsumed: 2,
		TotalBudget:   2,
		Clock:         clk,
	}
	host := openFreshHost(t, h, cfg)
	if err := host.Start(ctx); err != nil {
		t.Fatalf("T01 Start: %v", err)
	}
	defer func() { _ = host.Stop(ctx) }()

	// Track per-step pass/fail explicitly so oracle_diff.md never hardcodes MATCH on failure.
	type stepRecord struct {
		step   string
		passed bool
		detail string
	}
	var records []stepRecord
	allOK := true
	runStep := func(step string, fn func(t *testing.T) string) {
		var detail string
		ok := t.Run(step, func(t *testing.T) {
			detail = fn(t)
		})
		if !ok {
			allOK = false
			if detail == "" {
				detail = "step failed assertion"
			}
		}
		records = append(records, stepRecord{step: step, passed: ok, detail: detail})
	}

	wantT01Affected := []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"}
	wantT01Decisions := []string{"alpha_check:value:keep", "beta_check:value:keep"}
	wantT03Affected := []string{"alpha_view", "alpha_ready", "alpha_check"}
	wantT03Decisions := []string{"alpha_check:value:required"}
	wantAlphaPayloadDigest := kernel.ContentDigest([]byte("1"))
	wantAlphaBinding := obligation.Binding{
		Destination:   ReferenceReceiverIssuer,
		PayloadDigest: wantAlphaPayloadDigest,
		Schema:        "request_v1",
		Purpose:       "check",
	}
	wantT03Slots := []string{"review_alpha:1:review:check:request_v1:" + wantAlphaPayloadDigest}

	var savedBeta [3]ViewSnapshot
	var fence1 mater.Fence
	var origPlanDigest string
	var origInitDecID, origCorrDecID string
	var opID string
	var loseCommitErr error

	runStep("T01", func(t *testing.T) string {
		res, err := host.InjectFact(ctx, initialFact(false))
		if err != nil || !res.Accepted || res.Verdict != mater.ReplayNew {
			t.Fatalf("T01 InjectFact: res=%+v err=%v", res, err)
		}
		if ok, err := host.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("T01 DrivePass: ok=%v err=%v", ok, err)
		}
		snap := host.StateSnapshot()
		if len(snap.CommittedTrace) != 1 {
			t.Fatalf("T01 committed trace len=%d, want 1", len(snap.CommittedTrace))
		}
		if !slices.Equal(snap.CommittedTrace[0].Affected, wantT01Affected) {
			t.Fatalf("T01 affected=%v, want %v", snap.CommittedTrace[0].Affected, wantT01Affected)
		}
		if !slices.Equal(snap.CommittedTrace[0].Decisions, wantT01Decisions) {
			t.Fatalf("T01 decisions=%v, want %v", snap.CommittedTrace[0].Decisions, wantT01Decisions)
		}
		if len(snap.Slots) != 0 || snap.Budget.Held != 0 || snap.Budget.Spent != 0 || snap.Budget.Total != 2 {
			t.Fatalf("T01 budget/slots mismatch: slots=%d budget=%+v", len(snap.Slots), snap.Budget)
		}
		savedBeta = [3]ViewSnapshot{host.InspectView("beta_view"), host.InspectView("beta_ready"), host.InspectView("beta_check")}
		fence1 = host.CurrentFence()
		origPlanDigest = snap.PlanDigest
		r0, _ := host.InjectFact(ctx, initialFact(false))
		origInitDecID = r0.DecisionID
		return "6 nodes in Kahn order, 2 keep decisions, 0 slots, held=0 spent=0 avail=2"
	})

	runStep("T02", func(t *testing.T) string {
		// Start a slow read of alpha revision 1 behind a deterministic barrier
		// before accepting the revision 2 correction, then release it after the
		// correction is visible so the late revision-1 publication hits the guard.
		slowStarted := make(chan struct{})
		releaseSlow := make(chan struct{})
		type slowResult struct {
			sawRev1 ViewSnapshot
			status  mater.Status
			err     error
		}
		slowDone := make(chan slowResult, 1)
		go func() {
			rev1View := host.InspectView("alpha_view")
			rev1Fence := host.CurrentFence()
			close(slowStarted)
			<-releaseSlow
			st, err := host.AttemptStaleCommit(ctx, rev1Fence)
			slowDone <- slowResult{sawRev1: rev1View, status: st, err: err}
		}()
		select {
		case <-slowStarted:
		case <-ctx.Done():
			t.Fatal("T02 timed out waiting for slow rev1 read to start")
		}

		res, err := host.InjectFact(ctx, correctedFact("1", 2, false))
		if err != nil || !res.Accepted {
			close(releaseSlow)
			t.Fatalf("T02 InjectFact corrected: res=%+v err=%v", res, err)
		}
		for _, id := range []string{"alpha_view", "alpha_ready", "alpha_check"} {
			if v := host.InspectView(id); v.Current {
				close(releaseSlow)
				t.Fatalf("T02 stale alpha view %s remained readable after correction", id)
			}
		}
		for _, id := range []string{"beta_view", "beta_ready", "beta_check"} {
			if v := host.InspectView(id); !v.Current || v.Value != "0" {
				close(releaseSlow)
				t.Fatalf("T02 clean beta view %s unexpectedly unreadable: %+v", id, v)
			}
		}
		close(releaseSlow)
		sr := <-slowDone
		if !sr.sawRev1.Current || sr.sawRev1.Value != "0" {
			t.Fatalf("T02 slow reader did not observe rev1 alpha before correction: %+v", sr.sawRev1)
		}
		if sr.err != nil || sr.status != mater.Stale {
			t.Fatalf("T02 late rev1 publication status=%v err=%v, want Stale", sr.status, sr.err)
		}
		_ = fence1
		return "slow rev1 read paused across rev2 intake, alpha views fenced immediately, beta readable, late rev1 publication returned Stale"
	})

	runStep("T03", func(t *testing.T) string {
		dup, err := host.InjectFact(ctx, correctedFact("1", 2, false))
		if err != nil || dup.Verdict != mater.ReplayIdentical || !dup.Accepted {
			t.Fatalf("T03 identical replay: res=%+v err=%v", dup, err)
		}
		conf, err := host.InjectFact(ctx, correctedFact("0", 2, false))
		if err != nil || conf.Verdict != mater.ReplayConflict || conf.Accepted {
			t.Fatalf("T03 conflicting replay: res=%+v err=%v", conf, err)
		}
		if host.StateSnapshot().UnconsumedCount != 1 {
			t.Fatalf("T03 unconsumed=%d, want 1", host.StateSnapshot().UnconsumedCount)
		}
		// Arm LoseCommitReply for T04 before driving T03 via fake reconciliation clock.
		host.SetFault(LifecycleFault{LoseCommitReply: true})
		loseCommitErr = host.AdvanceReconcile(ctx)
		snap := host.StateSnapshot()
		if len(snap.CommittedTrace) != 2 {
			t.Fatalf("T03 committed trace len=%d, want 2 (err=%v)", len(snap.CommittedTrace), loseCommitErr)
		}
		if !slices.Equal(snap.CommittedTrace[1].Affected, wantT03Affected) {
			t.Fatalf("T03 affected=%v, want %v", snap.CommittedTrace[1].Affected, wantT03Affected)
		}
		if !slices.Equal(snap.CommittedTrace[1].Decisions, wantT03Decisions) || !slices.Equal(snap.CommittedTrace[1].Slots, wantT03Slots) {
			t.Fatalf("T03 decisions/slots=%v/%v, want %v/%v", snap.CommittedTrace[1].Decisions, snap.CommittedTrace[1].Slots, wantT03Decisions, wantT03Slots)
		}
		for i, id := range []string{"beta_view", "beta_ready", "beta_check"} {
			got := host.InspectView(id)
			if got != savedBeta[i] {
				t.Fatalf("T03 beta view %s mutated: got=%+v want=%+v", id, got, savedBeta[i])
			}
		}
		return "identical replay ok, conflict refused, fake clock refresh ran alpha-only with pinned slot payload digest, beta unchanged"
	})

	runStep("T04", func(t *testing.T) string {
		if loseCommitErr == nil {
			t.Fatal("T04 expected lost commit reply error")
		}
		if err := host.Stop(ctx); err != nil && !errors.Is(err, errLostCommitReply) {
			host.CrashStop()
		}
		cfg.Clock = NewFakeClock(clk.Now())
		cfg.TakeoverAfterCrash = true
		var err error
		host, err = h.ReopenHost(t, cfg)
		if err != nil {
			t.Fatalf("T04 ReopenHost: %v", err)
		}
		if err := host.Start(ctx); err != nil {
			t.Fatalf("T04 Start reopened: %v", err)
		}
		snap := host.StateSnapshot()
		if snap.Epoch < 2 || snap.CursorSeq != 2 || snap.DecisionCount != 2 || len(snap.Slots) != 1 || snap.Budget.Held != 0 {
			t.Fatalf("T04 reopened state mismatch: epoch=%d cursor=%d decs=%d slots=%d held=%d",
				snap.Epoch, snap.CursorSeq, snap.DecisionCount, len(snap.Slots), snap.Budget.Held)
		}
		sl, ok := snap.Slots["review_alpha"]
		if !ok || sl.Status != obligation.StatusPlanned || sl.OperationID == "" || !sl.Binding.Equal(wantAlphaBinding) {
			t.Fatalf("T04 expected planned review_alpha slot with pinned binding, got %+v", sl)
		}
		opID = sl.OperationID
		rep, err := host.InjectFact(ctx, correctedFact("1", 2, false))
		if err != nil || !rep.Committed || rep.Verdict != mater.ReplayIdentical {
			t.Fatalf("T04 durable lookup after reopen: res=%+v err=%v", rep, err)
		}
		origCorrDecID = rep.DecisionID
		if len(host.StateSnapshot().CommittedTrace) != 2 {
			t.Fatalf("T04 committed evaluation repeated: len=%d", len(host.StateSnapshot().CommittedTrace))
		}
		return "reopened epoch>=2, durable lookup returned committed decision, 1 planned slot with pinned binding, cursor=2, held=0"
	})

	runStep("T05", func(t *testing.T) string {
		if err := host.SetReceiverDedup(false); err != nil {
			t.Fatal(err)
		}
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("T05 reopen did not default gates fail-closed: err=%v", err)
		}
		authorizeHost(host)
		host.SetFault(LifecycleFault{LoseReceiverReply: true})
		_, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence())
		if err == nil {
			t.Fatal("T05 expected lost receiver reply error")
		}
		host.CrashStop()
		cfg.Clock = NewFakeClock(cfg.Clock.Now())
		cfg.TakeoverAfterCrash = true
		host, err = h.ReopenHost(t, cfg)
		if err != nil {
			t.Fatalf("T05 ReopenHost: %v", err)
		}
		if err := host.Start(ctx); err != nil {
			t.Fatalf("T05 Start: %v", err)
		}
		rs, err := host.ReceiverStats()
		if err != nil || rs.ReceiverChanges != 1 {
			t.Fatalf("T05 receiver stats=%+v err=%v, want changes=1", rs, err)
		}
		snap := host.StateSnapshot()
		if snap.SettlementCount != 0 || snap.Budget.Held != 1 || snap.Budget.Spent != 0 || snap.Budget.Total-snap.Budget.Held-snap.Budget.Spent != 1 {
			t.Fatalf("T05 budget mismatch after restart: settlements=%d budget=%+v", snap.SettlementCount, snap.Budget)
		}
		if sl := snap.Slots["review_alpha"]; sl.Status != obligation.StatusSending || sl.OperationID != opID {
			t.Fatalf("T05 slot mismatch: %+v", sl)
		}
		return "fail-closed reopen verified, receiver changes=1 survived restart, settlements=0, held=1 spent=0 avail=1"
	})

	runStep("T06", func(t *testing.T) string {
		authorizeHost(host)
		for i := range 2 {
			dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
			if err != nil || dec.State.Status != obligation.StatusHeld || dec.State.OperationID != opID || dec.State.Held != 1 {
				t.Fatalf("T06 uncertain #%d: err=%v dec=%+v", i+1, err, dec)
			}
		}
		rs, err := host.ReceiverStats()
		if err != nil || rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("T06 sends mutated on uncertain without dedup: %+v err=%v", rs, err)
		}
		return "two uncertain recoveries without dedup -> held, same ID/hold, sends=1 changes=1"
	})

	runStep("T07", func(t *testing.T) string {
		appliedRcpt := ReceiptInput{
			SlotName: "review_alpha", OperationID: opID, Applied: true,
			ReceiptID: "rcpt-t07", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
			Digest: "sha256:t07", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		}
		dec1, err := host.InjectReceipt(ctx, appliedRcpt)
		if err != nil || dec1.Outcome != obligation.OutcomeTransition || dec1.State.Status != obligation.StatusApplied {
			t.Fatalf("T07 first receipt: err=%v dec=%+v", err, dec1)
		}
		dec2, err := host.InjectReceipt(ctx, appliedRcpt)
		if err != nil || dec2.Outcome != obligation.OutcomeIdempotent {
			t.Fatalf("T07 duplicate receipt: err=%v dec=%+v", err, dec2)
		}
		contra := appliedRcpt
		contra.Applied = false
		contra.ReceiptID = "rcpt-t07-contra"
		contra.Acceptance = obligation.AcceptanceDeclined
		dec3, err := host.InjectReceipt(ctx, contra)
		if !errors.Is(err, obligation.ErrReceiptConflict) || !dec3.Quarantine {
			t.Fatalf("T07 contradictory receipt: err=%v dec=%+v", err, dec3)
		}
		snap := host.StateSnapshot()
		rs, _ := host.ReceiverStats()
		if rs.ReceiverChanges != 1 || snap.SettlementCount != 1 || snap.Budget.Held != 0 || snap.Budget.Spent != 1 || snap.Budget.Total-snap.Budget.Spent != 1 {
			t.Fatalf("T07 final accounting mismatch: rs=%+v snap=%+v", rs, snap.Budget)
		}
		return "first receipt closed once, repeat idempotent, contradiction quarantined, changes=1 held=0 spent=1 avail=1"
	})

	var shadowMatched bool
	var shadowTrace []TraceRecord
	runStep("T08", func(t *testing.T) string {
		newPlanDigest, err := host.UpgradeGraph(strings.Repeat("c", 64), "v2")
		if err != nil || newPlanDigest == origPlanDigest {
			t.Fatalf("T08 UpgradeGraph did not change PlanDigest: old=%s new=%s err=%v", origPlanDigest, newPlanDigest, err)
		}
		rInit, err := host.InjectFact(ctx, initialFact(false))
		if err != nil || rInit.Verdict != mater.ReplayIdentical || !rInit.Committed || rInit.DecisionID != origInitDecID || rInit.PlanDigest != origPlanDigest {
			t.Fatalf("T08 replay initial lost original binding: %+v err=%v", rInit, err)
		}
		rCorr, err := host.InjectFact(ctx, correctedFact("1", 2, false))
		if err != nil || rCorr.Verdict != mater.ReplayIdentical || !rCorr.Committed || rCorr.DecisionID != origCorrDecID || rCorr.PlanDigest != origPlanDigest {
			t.Fatalf("T08 replay corrected lost original binding: %+v err=%v", rCorr, err)
		}
		gotOp := host.StateSnapshot().SlotsByOp[opID]
		if gotOp.OperationID != opID || !gotOp.Binding.Equal(wantAlphaBinding) {
			t.Fatalf("T08 original operation binding/payload changed after upgrade: got=%+v want=%+v", gotOp.Binding, wantAlphaBinding)
		}
		rs, _ := host.ReceiverStats()
		if rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("T08 replay caused send: %+v", rs)
		}
		shadowCfg := LifecycleConfig{
			Scope:         TwoReviewScope(mater.Obligation),
			Dir:           t.TempDir(),
			ReceiverPath:  filepath.Join(t.TempDir(), "shadow_receiver.json"),
			MaxUnconsumed: 2,
			TotalBudget:   2,
			ShadowOnly:    true,
			Clock:         NewFakeClock(time.Time{}),
		}
		shadow, err := h.NewHost(t, shadowCfg)
		if err != nil {
			t.Fatalf("T08 NewHost shadow: %v", err)
		}
		if err := shadow.Start(ctx); err != nil {
			t.Fatalf("T08 shadow Start: %v", err)
		}
		defer func() { _ = shadow.Stop(ctx) }()
		for _, f := range host.SnapshotLog() {
			f.Signal = true
			if _, err := shadow.InjectFact(ctx, f); err != nil {
				t.Fatalf("T08 shadow InjectFact %s: %v", f.RequestID, err)
			}
			if _, err := shadow.DrivePass(ctx); err != nil {
				t.Fatalf("T08 shadow DrivePass %s: %v", f.RequestID, err)
			}
		}
		liveSnap := host.StateSnapshot()
		shadowSnap := shadow.StateSnapshot()
		shadowSlot, ok := shadowSnap.Slots["review_alpha"]
		if !ok || shadowSlot.OperationID != opID || !shadowSlot.Binding.Equal(wantAlphaBinding) {
			t.Fatalf("T08 shadow slot binding/payload mismatch: got=%+v wantOp=%s wantBind=%+v", shadowSlot, opID, wantAlphaBinding)
		}
		shadowTrace = shadowSnap.CommittedTrace
		shadowMatched = semanticTracesEqual(liveSnap.CommittedTrace, shadowTrace)
		if !shadowMatched {
			t.Fatalf("T08 shadow trace diverged:\nlive:   %+v\nshadow: %+v", liveSnap.CommittedTrace, shadowTrace)
		}
		if _, err := shadow.ClaimAndSend(ctx, "review_alpha", 1, shadow.CurrentFence()); err == nil {
			t.Fatal("T08 shadow host permitted send")
		}
		if _, err := shadow.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-t08-shadow-absent", true, shadow.CurrentFence()); err == nil {
			t.Fatal("T08 shadow host permitted retry")
		}
		srs, _ := shadow.ReceiverStats()
		if srs.SendAttempts != 0 || srs.ReceiverChanges != 0 {
			t.Fatalf("T08 shadow emitted receiver changes: %+v", srs)
		}
		dis := int64(0)
		rep := host.Report("T01-T08", &dis)
		if rep.StaleCommits == nil || *rep.StaleCommits != 1 {
			t.Fatalf("T08 staleCommits=%v, want 1 persisted across restart", rep.StaleCommits)
		}
		if rep.UnauthorizedSends == nil || *rep.UnauthorizedSends != 0 {
			t.Fatalf("T08 unauthorizedSends=%v, want 0 (measured at send site)", rep.UnauthorizedSends)
		}
		if liveSnap.RejectedClaims != 1 {
			t.Fatalf("T08 RejectedClaims=%d, want 1 from T05 fail-closed reopen check", liveSnap.RejectedClaims)
		}
		return "graph upgraded (new PlanDigest), retained old DecisionID/PlanDigest/OperationID/PayloadDigest/Binding, shadow trace matched identically"
	})

	if h.OnTraceExport != nil && allOK && shadowMatched {
		liveSnap := host.StateSnapshot()
		dis := int64(0)
		rep := host.Report("T01-T08", &dis)
		export := TraceExport{
			Fixture:        "two-review",
			Mode:           h.Mode.String(),
			CommittedTrace: liveSnap.CommittedTrace,
			AttemptedTrace: liveSnap.AttemptedTrace,
			ShadowTrace:    shadowTrace,
			ShadowMatched:  true,
			Report:         rep,
		}
		var rows []string
		for _, rec := range records {
			status := "MATCH"
			if !rec.passed {
				status = "FAIL"
			}
			rows = append(rows, fmt.Sprintf("| %s | %s | %s |", rec.step, status, rec.detail))
		}
		md := "# M06 T01–T08 Oracle Diff vs `docs/kernel/ACCEPTANCE.md`\n\n" +
			"| Step | Result | Observed vs Oracle |\n| --- | --- | --- |\n" +
			strings.Join(rows, "\n") + "\n\n" +
			"First difference: **none** (all 8 steps verified MATCH; shadow trace matched committed trace including `version`, `output_digests`, and pinned slot payload digest/binding).\n"
		h.OnTraceExport(export, md)
	}
}
