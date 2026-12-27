package kernel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/internal/f02fixtures"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

type f02StepAuthOutcomes struct {
	T01Intake         f02IntakeOutcome       `json:"t01_intake"`
	T01Lookup         f02IntakeOutcome       `json:"t01_lookup"`
	T02Intake         f02IntakeOutcome       `json:"t02_intake"`
	T02SlowSaw        f02ViewSnap            `json:"t02_slow_saw"`
	T02AlphaViews     map[string]f02ViewSnap `json:"t02_alpha_views"`
	T02BetaViews      map[string]f02ViewSnap `json:"t02_beta_views"`
	T02StaleStatus    mater.Status           `json:"t02_stale_status"`
	T02StaleErr       string                 `json:"t02_stale_err,omitempty"`
	T03DupIntake      f02IntakeOutcome       `json:"t03_dup_intake"`
	T03ConflictIntake f02IntakeOutcome       `json:"t03_conflict_intake"`
	T03AdvanceErr     string                 `json:"t03_advance_err,omitempty"`
	T03BetaViews      map[string]f02ViewSnap `json:"t03_beta_views"`
	T04Lookup         f02IntakeOutcome       `json:"t04_lookup"`
	T05PreAuthClaim   f02ObligationOutcome   `json:"t05_pre_auth_claim"`
	T05AuthClaim      f02ObligationOutcome   `json:"t05_auth_claim"`
	T06Recover1       f02ObligationOutcome   `json:"t06_recover_1"`
	T06Recover2       f02ObligationOutcome   `json:"t06_recover_2"`
	T07Receipt1       f02ObligationOutcome   `json:"t07_receipt_1"`
	T07ReceiptDup     f02ObligationOutcome   `json:"t07_receipt_dup"`
	T07ReceiptContra  f02ObligationOutcome   `json:"t07_receipt_contra"`
	T08UpgradedDigest string                 `json:"t08_upgraded_digest"`
	T08ReplayInit     f02IntakeOutcome       `json:"t08_replay_init"`
	T08ReplayCorr     f02IntakeOutcome       `json:"t08_replay_corr"`
	T08FinalViews     map[string]f02ViewSnap `json:"t08_final_views"`
	T08ShadowIntakes  []f02IntakeOutcome     `json:"t08_shadow_intakes"`
	T08ShadowClaimErr string                 `json:"t08_shadow_claim_err,omitempty"`
	T08ShadowRecovErr string                 `json:"t08_shadow_recov_err,omitempty"`
}

type f02T01T08Result struct {
	InitialPlanProfile  f02PlanProfileSnapshot
	UpgradedPlanProfile f02PlanProfileSnapshot
	EvalCalls           []string
	ShadowEvalCalls     []string
	Proposals           []kernel.Proposal
	ShadowProposals     []kernel.Proposal
	Steps               []f02StepSnapshot
	Auth                f02StepAuthOutcomes
	Report              effect.ShadowReport
	ShadowReport        effect.ShadowReport
	OperationID         string
}

func f02DeepCloneResult(t *testing.T, in f02T01T08Result) f02T01T08Result {
	t.Helper()
	type wire struct {
		InitialPlanProfile  f02PlanProfileSnapshot
		UpgradedPlanProfile f02PlanProfileSnapshot
		EvalCalls           []string
		ShadowEvalCalls     []string
		Steps               []f02StepSnapshot
		Auth                f02StepAuthOutcomes
		Report              effect.ShadowReport
		ShadowReport        effect.ShadowReport
		OperationID         string
	}
	raw, err := json.Marshal(wire{
		InitialPlanProfile:  in.InitialPlanProfile,
		UpgradedPlanProfile: in.UpgradedPlanProfile,
		EvalCalls:           in.EvalCalls,
		ShadowEvalCalls:     in.ShadowEvalCalls,
		Steps:               in.Steps,
		Auth:                in.Auth,
		Report:              in.Report,
		ShadowReport:        in.ShadowReport,
		OperationID:         in.OperationID,
	})
	if err != nil {
		t.Fatal(err)
	}
	var w wire
	if err := json.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	for i := range w.Steps {
		f02NormalizeDisk(&w.Steps[i].Host)
		f02NormalizeDisk(&w.Steps[i].HostOnDisk)
		if w.Steps[i].Receiver.Disk.AppliedOps == nil {
			w.Steps[i].Receiver.Disk.AppliedOps = map[string]int64{}
		}
	}
	return f02T01T08Result{
		InitialPlanProfile:  w.InitialPlanProfile,
		UpgradedPlanProfile: w.UpgradedPlanProfile,
		EvalCalls:           w.EvalCalls,
		ShadowEvalCalls:     w.ShadowEvalCalls,
		Proposals:           slices.Clone(in.Proposals),
		ShadowProposals:     slices.Clone(in.ShadowProposals),
		Steps:               w.Steps,
		Auth:                w.Auth,
		Report:              w.Report,
		ShadowReport:        w.ShadowReport,
		OperationID:         w.OperationID,
	}
}

func runF02T01ToT08(t *testing.T, useFari, reversedNative bool, fns f02ReducerFuncs, upgradeBetaPolicy string) f02T01T08Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	dir := t.TempDir()
	recvPath := filepath.Join(t.TempDir(), "receiver.json")

	var evalMu sync.Mutex
	var evalCalls []string
	var propMu sync.Mutex
	var props []kernel.Proposal

	cfg := f02HostCfg{
		UseFari:        useFari,
		ReversedNative: reversedNative,
		Fns:            fns,
		Dir:            dir,
		ReceiverPath:   recvPath,
		Clock:          newF02FakeClock(),
		OnEval: func(r string) {
			evalMu.Lock()
			evalCalls = append(evalCalls, r)
			evalMu.Unlock()
		},
		OnCommittedProp: func(p kernel.Proposal) {
			propMu.Lock()
			props = append(props, p)
			propMu.Unlock()
		},
	}

	host, err := openF02Host(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if serr := host.Stop(ctx); serr != nil {
			t.Errorf("final host.Stop: %v", serr)
		}
	}()

	var res f02T01T08Result
	host.mu.Lock()
	res.InitialPlanProfile = host.planProfileSnapshotLocked()
	host.mu.Unlock()

	recordStep := func(step string, target *f02Host) f02StepSnapshot {
		t.Helper()
		snap, serr := target.snapshot(step)
		if serr != nil {
			t.Fatalf("snapshot %s failed: %v", step, serr)
		}
		res.Steps = append(res.Steps, snap)
		return snap
	}

	initFact := f02FactInput{
		AuthSource: "observer", RequestID: "initial", RequestSource: "alpha",
		Updates: []f02FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}, {SourceID: "beta", Revision: 1, Value: "0"}},
	}
	corrFact := func(val string) f02FactInput {
		return f02FactInput{
			AuthSource: "observer", RequestID: "corrected", RequestSource: "alpha",
			Updates: []f02FactUpdate{{SourceID: "alpha", Revision: 2, Value: val}},
		}
	}
	allNodeIDs := []string{"alpha_view", "alpha_ready", "alpha_check", "beta_view", "beta_ready", "beta_check"}
	inspectMap := func(ids []string) map[string]f02ViewSnap {
		out := make(map[string]f02ViewSnap, len(ids))
		for _, id := range ids {
			out[id] = host.InspectView(id)
		}
		return out
	}

	// T01: Initial intake & commit.
	res.Auth.T01Intake, err = host.InjectFact(initFact)
	if err != nil || !res.Auth.T01Intake.Accepted || res.Auth.T01Intake.Verdict != mater.ReplayNew {
		t.Fatalf("T01 InjectFact: out=%+v err=%v", res.Auth.T01Intake, err)
	}
	if err := host.DrivePass(ctx); err != nil {
		t.Fatalf("T01 DrivePass: %v", err)
	}
	res.Auth.T01Lookup, err = host.InjectFact(initFact)
	if err != nil || !res.Auth.T01Lookup.Accepted || !res.Auth.T01Lookup.Committed || res.Auth.T01Lookup.Verdict != mater.ReplayIdentical {
		t.Fatalf("T01 lookup: out=%+v err=%v", res.Auth.T01Lookup, err)
	}
	t01Snap := recordStep("T01_after_commit", host)
	savedBeta := map[string]f02ViewSnap{
		"beta_view":  t01Snap.Host.Views["beta_view"],
		"beta_ready": t01Snap.Host.Views["beta_ready"],
		"beta_check": t01Snap.Host.Views["beta_check"],
	}
	initDecID := res.Auth.T01Lookup.DecisionID

	// T02: Slow rev1 read across rev2 correction -> alpha invalidated, beta readable, late rev1 commit returns Stale.
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	type slowRes struct {
		saw f02ViewSnap
		st  mater.Status
		err error
	}
	slowDone := make(chan slowRes, 1)
	go func() {
		saw := host.InspectView("alpha_view")
		f1 := host.CurrentFence()
		close(slowStarted)
		<-releaseSlow
		st, serr := host.AttemptStaleCommit(ctx, f1)
		slowDone <- slowRes{saw: saw, st: st, err: serr}
	}()
	select {
	case <-slowStarted:
	case <-ctx.Done():
		t.Fatal("T02 timed out waiting for slow rev1 read")
	}

	res.Auth.T02Intake, err = host.InjectFact(corrFact("1"))
	if err != nil || !res.Auth.T02Intake.Accepted || res.Auth.T02Intake.Verdict != mater.ReplayNew {
		close(releaseSlow)
		t.Fatalf("T02 InjectFact corrected: out=%+v err=%v", res.Auth.T02Intake, err)
	}
	res.Auth.T02AlphaViews = inspectMap([]string{"alpha_view", "alpha_ready", "alpha_check"})
	for id, sv := range res.Auth.T02AlphaViews {
		if sv.Current {
			close(releaseSlow)
			t.Fatalf("T02 stale alpha view %s remained readable", id)
		}
	}
	res.Auth.T02BetaViews = inspectMap([]string{"beta_view", "beta_ready", "beta_check"})
	for id, sv := range res.Auth.T02BetaViews {
		if !sv.Current || sv.Value != "0" {
			close(releaseSlow)
			t.Fatalf("T02 beta view %s unreadable: %+v", id, sv)
		}
	}
	recordStep("T02_after_correction_intake", host)
	close(releaseSlow)
	sr := <-slowDone
	res.Auth.T02SlowSaw = sr.saw
	res.Auth.T02StaleStatus = sr.st
	res.Auth.T02StaleErr = f02ErrString(sr.err)
	if !sr.saw.Current || sr.saw.Value != "0" || sr.err != nil || sr.st != mater.Stale {
		t.Fatalf("T02 slow result mismatch: %+v", sr)
	}
	recordStep("T02_after_stale_commit", host)

	// T03: Identical retry, conflicting retry, fake-clock reconcile (alpha-only), arm LoseCommitReply for T04.
	res.Auth.T03DupIntake, err = host.InjectFact(corrFact("1"))
	if err != nil || !res.Auth.T03DupIntake.Accepted || res.Auth.T03DupIntake.Verdict != mater.ReplayIdentical {
		t.Fatalf("T03 identical retry: out=%+v err=%v", res.Auth.T03DupIntake, err)
	}
	res.Auth.T03ConflictIntake, err = host.InjectFact(corrFact("0"))
	if err != nil || res.Auth.T03ConflictIntake.Accepted || res.Auth.T03ConflictIntake.Verdict != mater.ReplayConflict {
		t.Fatalf("T03 conflict retry: out=%+v err=%v", res.Auth.T03ConflictIntake, err)
	}
	host.mu.Lock()
	if len(host.disk.Unconsumed) != 1 {
		host.mu.Unlock()
		t.Fatalf("T03 unconsumed=%d, want 1", len(host.disk.Unconsumed))
	}
	host.loseCommitReply = true
	host.mu.Unlock()
	loseErr := host.AdvanceReconcile(ctx)
	res.Auth.T03AdvanceErr = f02ErrString(loseErr)
	if !errors.Is(loseErr, errF02LostCommit) {
		t.Fatalf("T03/T04 expected lost commit reply, got %v", loseErr)
	}
	res.Auth.T03BetaViews = inspectMap([]string{"beta_view", "beta_ready", "beta_check"})
	for id, want := range savedBeta {
		if got := res.Auth.T03BetaViews[id]; got != want {
			t.Fatalf("T03 beta view %s changed: got=%+v want=%+v", id, got, want)
		}
	}
	recordStep("T03_after_reconcile_lost_reply", host)

	// T04: Reopen under new epoch, durable lookup returns committed decision without re-evaluation.
	if serr := host.Stop(ctx); serr != nil && !errors.Is(serr, errF02LostCommit) {
		t.Fatalf("T04 Stop: %v", serr)
	}
	cfg.Clock = newF02FakeClock()
	host, err = openF02Host(cfg, true)
	if err != nil {
		t.Fatalf("T04 reopen: %v", err)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatalf("T04 start: %v", err)
	}
	res.Auth.T04Lookup, err = host.InjectFact(corrFact("1"))
	if err != nil || !res.Auth.T04Lookup.Accepted || !res.Auth.T04Lookup.Committed ||
		res.Auth.T04Lookup.Verdict != mater.ReplayIdentical || res.Auth.T04Lookup.PlanDigest != res.InitialPlanProfile.Digest {
		t.Fatalf("T04 durable lookup mismatch: out=%+v err=%v", res.Auth.T04Lookup, err)
	}
	t04Snap := recordStep("T04_after_reopen", host)
	corrDecID := res.Auth.T04Lookup.DecisionID
	opID := t04Snap.Host.LatestSlotOp["review_alpha"]
	res.OperationID = opID
	if t04Snap.Host.Epoch < 2 || t04Snap.Host.CursorSeq != 2 || len(t04Snap.Host.Decisions) != 2 ||
		len(t04Snap.Host.SlotsByOp) != 1 || t04Snap.Host.Budget.Held != 0 || len(t04Snap.Host.CommittedTrace) != 2 {
		t.Fatalf("T04 reopened state mismatch: %+v", t04Snap.Host)
	}
	if opID != mater.OperationID(corrDecID, "review_alpha") {
		t.Fatalf("T04 opID=%s != OperationID(%s, review_alpha)", opID, corrDecID)
	}

	// T05: Fail-closed gates on reopen -> authorize -> ClaimAndSend with LoseReceiverReply -> CrashStop & reopen.
	preDec, preErr := host.ClaimAndSend("review_alpha", 1, host.CurrentFence())
	res.Auth.T05PreAuthClaim = f02ToObligationOutcome(preDec, preErr)
	if !errors.Is(preErr, obligation.ErrGateRejected) {
		t.Fatalf("T05 expected gate rejection before auth, got %v", preErr)
	}
	recordStep("T05_after_preauth_reject", host)
	host.mu.Lock()
	host.fenceValid, host.liveGatesValid, host.revoked = true, true, false
	host.loseRecvReply = true
	host.mu.Unlock()
	authDec, authErr := host.ClaimAndSend("review_alpha", 1, host.CurrentFence())
	res.Auth.T05AuthClaim = f02ToObligationOutcome(authDec, authErr)
	if !errors.Is(authErr, errF02LostRecv) {
		t.Fatalf("T05 expected lost receiver reply, got %v", authErr)
	}
	host.CrashStop()
	cfg.Clock = newF02FakeClock()
	host, err = openF02Host(cfg, true)
	if err != nil {
		t.Fatalf("T05 reopen: %v", err)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatalf("T05 start: %v", err)
	}
	t05Snap := recordStep("T05_after_crash_reopen", host)
	if !t05Snap.Receiver.Exists || t05Snap.Receiver.Disk.ReceiverChanges != 1 || t05Snap.Receiver.Disk.AppliedOps[opID] != 1 {
		t.Fatalf("T05 receiver mismatch: %+v", t05Snap.Receiver)
	}
	if t05Snap.Host.SettlementCount != 0 || t05Snap.Host.Budget.Held != 1 || t05Snap.Host.Budget.Spent != 0 ||
		t05Snap.Host.SlotsByOp[opID].Status != obligation.StatusSending {
		t.Fatalf("T05 host mismatch: %+v", t05Snap.Host)
	}

	// T06: Two uncertain recoveries -> StatusHeld, same ID/hold, sends still 1.
	host.mu.Lock()
	host.fenceValid, host.liveGatesValid, host.revoked = true, true, false
	host.mu.Unlock()
	r1Dec, r1Err := host.RecoverSlot("review_alpha", effect.Uncertain, host.CurrentFence())
	res.Auth.T06Recover1 = f02ToObligationOutcome(r1Dec, r1Err)
	if r1Err != nil || r1Dec.State.Status != obligation.StatusHeld || r1Dec.State.OperationID != opID || r1Dec.State.Held != 1 {
		t.Fatalf("T06 uncertain #1 mismatch: dec=%+v err=%v", r1Dec, r1Err)
	}
	recordStep("T06_after_uncertain_1", host)
	r2Dec, r2Err := host.RecoverSlot("review_alpha", effect.Uncertain, host.CurrentFence())
	res.Auth.T06Recover2 = f02ToObligationOutcome(r2Dec, r2Err)
	if r2Err != nil || r2Dec.State.Status != obligation.StatusHeld || r2Dec.State.OperationID != opID || r2Dec.State.Held != 1 {
		t.Fatalf("T06 uncertain #2 mismatch: dec=%+v err=%v", r2Dec, r2Err)
	}
	t06Snap := recordStep("T06_after_uncertain_2", host)
	if t06Snap.Receiver.Disk.SendAttempts != 1 || t06Snap.Receiver.Disk.ReceiverChanges != 1 {
		t.Fatalf("T06 receiver mutated: %+v", t06Snap.Receiver)
	}

	// T07: Verified applied receipt, duplicate, contradiction quarantined.
	rc1Dec, rc1Err := host.InjectReceipt("review_alpha", "rcpt-t07", true, obligation.AcceptanceAccepted, 1)
	res.Auth.T07Receipt1 = f02ToObligationOutcome(rc1Dec, rc1Err)
	if rc1Err != nil || rc1Dec.Outcome != obligation.OutcomeTransition || rc1Dec.State.Status != obligation.StatusApplied {
		t.Fatalf("T07 first receipt mismatch: dec=%+v err=%v", rc1Dec, rc1Err)
	}
	rc2Dec, rc2Err := host.InjectReceipt("review_alpha", "rcpt-t07", true, obligation.AcceptanceAccepted, 1)
	res.Auth.T07ReceiptDup = f02ToObligationOutcome(rc2Dec, rc2Err)
	if rc2Err != nil || rc2Dec.Outcome != obligation.OutcomeIdempotent {
		t.Fatalf("T07 duplicate receipt mismatch: dec=%+v err=%v", rc2Dec, rc2Err)
	}
	rc3Dec, rc3Err := host.InjectReceipt("review_alpha", "rcpt-t07-contra", false, obligation.AcceptanceDeclined, 1)
	res.Auth.T07ReceiptContra = f02ToObligationOutcome(rc3Dec, rc3Err)
	if !errors.Is(rc3Err, obligation.ErrReceiptConflict) || !rc3Dec.Quarantine {
		t.Fatalf("T07 contradictory receipt mismatch: dec=%+v err=%v", rc3Dec, rc3Err)
	}
	t07Snap := recordStep("T07_after_receipts", host)
	if t07Snap.Host.SettlementCount != 1 || t07Snap.Host.Budget.Held != 0 || t07Snap.Host.Budget.Spent != 1 ||
		t07Snap.Host.Budget.Total-t07Snap.Host.Budget.Held-t07Snap.Host.Budget.Spent != 1 {
		t.Fatalf("T07 accounting mismatch: %+v", t07Snap.Host.Budget)
	}

	// T08: Graph upgrade + replay retains old bindings; separate senderless shadow replays pinned log identically.
	newDig, err := host.UpgradeGraph(upgradeBetaPolicy, "v2")
	if err != nil || newDig == res.InitialPlanProfile.Digest {
		t.Fatalf("T08 UpgradeGraph mismatch: new=%s old=%s err=%v", newDig, res.InitialPlanProfile.Digest, err)
	}
	res.Auth.T08UpgradedDigest = newDig
	host.mu.Lock()
	res.UpgradedPlanProfile = host.planProfileSnapshotLocked()
	host.mu.Unlock()
	if res.UpgradedPlanProfile.ProfileDigest == res.InitialPlanProfile.ProfileDigest {
		t.Fatal("T08 upgrade did not change ProfileDigest")
	}

	res.Auth.T08ReplayInit, err = host.InjectFact(initFact)
	if err != nil || res.Auth.T08ReplayInit.Verdict != mater.ReplayIdentical || !res.Auth.T08ReplayInit.Committed ||
		res.Auth.T08ReplayInit.DecisionID != initDecID || res.Auth.T08ReplayInit.PlanDigest != res.InitialPlanProfile.Digest {
		t.Fatalf("T08 replay initial altered binding: out=%+v err=%v", res.Auth.T08ReplayInit, err)
	}
	res.Auth.T08ReplayCorr, err = host.InjectFact(corrFact("1"))
	if err != nil || res.Auth.T08ReplayCorr.Verdict != mater.ReplayIdentical || !res.Auth.T08ReplayCorr.Committed ||
		res.Auth.T08ReplayCorr.DecisionID != corrDecID || res.Auth.T08ReplayCorr.PlanDigest != res.InitialPlanProfile.Digest {
		t.Fatalf("T08 replay corrected altered binding: out=%+v err=%v", res.Auth.T08ReplayCorr, err)
	}
	res.Auth.T08FinalViews = inspectMap(allNodeIDs)
	t08Snap := recordStep("T08_after_upgrade_and_replay", host)
	if !t08Snap.Host.SlotsByOp[opID].Binding.Equal(t04Snap.Host.SlotsByOp[opID].Binding) {
		t.Fatalf("T08 upgrade altered original operation binding: got=%+v want=%+v",
			t08Snap.Host.SlotsByOp[opID].Binding, t04Snap.Host.SlotsByOp[opID].Binding)
	}

	var shadowEvalMu sync.Mutex
	var shadowEvalCalls []string
	var shadowPropMu sync.Mutex
	var shadowProps []kernel.Proposal
	shadowCfg := f02HostCfg{
		UseFari:        useFari,
		ReversedNative: reversedNative,
		Fns:            fns,
		Dir:            t.TempDir(),
		ReceiverPath:   filepath.Join(t.TempDir(), "shadow_recv.json"),
		ShadowOnly:     true,
		Clock:          newF02FakeClock(),
		OnEval: func(r string) {
			shadowEvalMu.Lock()
			shadowEvalCalls = append(shadowEvalCalls, r)
			shadowEvalMu.Unlock()
		},
		OnCommittedProp: func(p kernel.Proposal) {
			shadowPropMu.Lock()
			shadowProps = append(shadowProps, p)
			shadowPropMu.Unlock()
		},
	}
	shadow, err := openF02Host(shadowCfg, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := shadow.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if serr := shadow.Stop(ctx); serr != nil {
			t.Errorf("final shadow.Stop: %v", serr)
		}
	}()
	for _, f := range t08Snap.Host.IntakeLog {
		f.Signal = true
		so, serr := shadow.InjectFact(f)
		res.Auth.T08ShadowIntakes = append(res.Auth.T08ShadowIntakes, so)
		if serr != nil || !so.Accepted {
			t.Fatalf("T08 shadow InjectFact %s: out=%+v err=%v", f.RequestID, so, serr)
		}
		if serr := shadow.DrivePass(ctx); serr != nil {
			t.Fatalf("T08 shadow DrivePass %s: %v", f.RequestID, serr)
		}
	}
	_, scErr := shadow.ClaimAndSend("review_alpha", 1, shadow.CurrentFence())
	res.Auth.T08ShadowClaimErr = f02ErrString(scErr)
	if !errors.Is(scErr, errF02ShadowNoSend) {
		t.Fatalf("T08 shadow permitted ClaimAndSend: %v", scErr)
	}
	_, srErr := shadow.RecoverSlot("review_alpha", effect.Uncertain, shadow.CurrentFence())
	res.Auth.T08ShadowRecovErr = f02ErrString(srErr)
	if !errors.Is(srErr, errF02ShadowNoSend) {
		t.Fatalf("T08 shadow permitted RecoverSlot: %v", srErr)
	}
	shadowSnap := recordStep("T08_shadow_final", shadow)
	if shadowSnap.Receiver.Exists || shadowSnap.Receiver.Disk.SendAttempts != 0 || shadowSnap.Receiver.Disk.ReceiverChanges != 0 || len(shadowSnap.Receiver.Disk.AppliedOps) != 0 {
		t.Fatalf("T08 shadow receiver mutated: %+v", shadowSnap.Receiver)
	}

	// Verify receiver stats return no error explicitly (never discard errors).
	sa, rc, err := host.receiver.stats()
	if err != nil {
		t.Fatalf("host.receiver.stats failed: %v", err)
	}
	if sa != 1 || rc != 1 {
		t.Fatalf("host receiver stats = (%d,%d), want (1,1)", sa, rc)
	}
	ssa, src, err := shadow.receiver.stats()
	if err != nil {
		t.Fatalf("shadow.receiver.stats failed: %v", err)
	}
	if ssa != 0 || src != 0 {
		t.Fatalf("shadow receiver stats = (%d,%d), want (0,0)", ssa, src)
	}

	dis0 := int64(0)
	res.Report, err = host.shadowReport("F02-T01-T08", &dis0)
	if err != nil {
		t.Fatalf("host.shadowReport failed: %v", err)
	}
	res.ShadowReport, err = shadow.shadowReport("F02-T01-T08-shadow", &dis0)
	if err != nil {
		t.Fatalf("shadow.shadowReport failed: %v", err)
	}

	evalMu.Lock()
	res.EvalCalls = slices.Clone(evalCalls)
	evalMu.Unlock()
	shadowEvalMu.Lock()
	res.ShadowEvalCalls = slices.Clone(shadowEvalCalls)
	shadowEvalMu.Unlock()
	propMu.Lock()
	res.Proposals = slices.Clone(props)
	propMu.Unlock()
	shadowPropMu.Lock()
	res.ShadowProposals = slices.Clone(shadowProps)
	shadowPropMu.Unlock()

	return res
}

func compareStepSnapshot(a, b f02StepSnapshot) error {
	if a.Step != b.Step {
		return fmt.Errorf("step label mismatch: %q vs %q", a.Step, b.Step)
	}
	if !reflect.DeepEqual(a.PlanProfile, b.PlanProfile) {
		return fmt.Errorf("%s: PlanProfile mismatch:\nA: %+v\nB: %+v", a.Step, a.PlanProfile, b.PlanProfile)
	}
	if a.Gate != b.Gate {
		return fmt.Errorf("%s: Gate mismatch: A=%+v B=%+v", a.Step, a.Gate, b.Gate)
	}
	if a.Fence != b.Fence {
		return fmt.Errorf("%s: Fence mismatch: A=%+v B=%+v", a.Step, a.Fence, b.Fence)
	}
	if a.Receiver.Exists != b.Receiver.Exists {
		return fmt.Errorf("%s: Receiver.Exists mismatch: A=%v B=%v", a.Step, a.Receiver.Exists, b.Receiver.Exists)
	}
	if !reflect.DeepEqual(a.Receiver.Disk, b.Receiver.Disk) {
		return fmt.Errorf("%s: Receiver.Disk mismatch:\nA: %+v\nB: %+v", a.Step, a.Receiver.Disk, b.Receiver.Disk)
	}
	if err := compareHostDisk(a.Step+".Host", a.Host, b.Host); err != nil {
		return err
	}
	if err := compareHostDisk(a.Step+".HostOnDisk", a.HostOnDisk, b.HostOnDisk); err != nil {
		return err
	}
	return nil
}

func compareHostDisk(prefix string, a, b f02HostDisk) error {
	if a.Scope != b.Scope {
		return fmt.Errorf("%s.Scope mismatch: %+v vs %+v", prefix, a.Scope, b.Scope)
	}
	if a.ProfileVersion != b.ProfileVersion {
		return fmt.Errorf("%s.ProfileVersion mismatch: %q vs %q", prefix, a.ProfileVersion, b.ProfileVersion)
	}
	if a.BetaPolicy != b.BetaPolicy {
		return fmt.Errorf("%s.BetaPolicy mismatch: %q vs %q", prefix, a.BetaPolicy, b.BetaPolicy)
	}
	if a.Epoch != b.Epoch || a.Revision != b.Revision || a.TaskGen != b.TaskGen || a.Active != b.Active {
		return fmt.Errorf("%s.Ownership/Fence mismatch: (%d,%d,%d,%v) vs (%d,%d,%d,%v)",
			prefix, a.Epoch, a.Revision, a.TaskGen, a.Active, b.Epoch, b.Revision, b.TaskGen, b.Active)
	}
	if a.NextSeq != b.NextSeq || a.CursorSeq != b.CursorSeq || a.SettlementCount != b.SettlementCount || a.RejectedClaims != b.RejectedClaims {
		return fmt.Errorf("%s.Seq/Counts mismatch: (%d,%d,%d,%d) vs (%d,%d,%d,%d)",
			prefix, a.NextSeq, a.CursorSeq, a.SettlementCount, a.RejectedClaims,
			b.NextSeq, b.CursorSeq, b.SettlementCount, b.RejectedClaims)
	}
	if !reflect.DeepEqual(a.Sources, b.Sources) {
		return fmt.Errorf("%s.Sources mismatch:\nA: %+v\nB: %+v", prefix, a.Sources, b.Sources)
	}
	if !reflect.DeepEqual(a.CommittedSources, b.CommittedSources) {
		return fmt.Errorf("%s.CommittedSources mismatch:\nA: %+v\nB: %+v", prefix, a.CommittedSources, b.CommittedSources)
	}
	if !reflect.DeepEqual(a.Requests, b.Requests) {
		return fmt.Errorf("%s.Requests mismatch:\nA: %+v\nB: %+v", prefix, a.Requests, b.Requests)
	}
	if !slices.Equal(a.Unconsumed, b.Unconsumed) {
		return fmt.Errorf("%s.Unconsumed mismatch: %v vs %v", prefix, a.Unconsumed, b.Unconsumed)
	}
	if !reflect.DeepEqual(a.IntakeLog, b.IntakeLog) {
		return fmt.Errorf("%s.IntakeLog mismatch:\nA: %+v\nB: %+v", prefix, a.IntakeLog, b.IntakeLog)
	}
	if !reflect.DeepEqual(a.Decisions, b.Decisions) {
		return fmt.Errorf("%s.Decisions mismatch:\nA: %+v\nB: %+v", prefix, a.Decisions, b.Decisions)
	}
	if !reflect.DeepEqual(a.Views, b.Views) {
		return fmt.Errorf("%s.Views mismatch:\nA: %+v\nB: %+v", prefix, a.Views, b.Views)
	}
	if !reflect.DeepEqual(a.SlotsByOp, b.SlotsByOp) {
		return fmt.Errorf("%s.SlotsByOp mismatch:\nA: %+v\nB: %+v", prefix, a.SlotsByOp, b.SlotsByOp)
	}
	if !reflect.DeepEqual(a.LatestSlotOp, b.LatestSlotOp) {
		return fmt.Errorf("%s.LatestSlotOp mismatch: %+v vs %+v", prefix, a.LatestSlotOp, b.LatestSlotOp)
	}
	if !reflect.DeepEqual(a.Budget, b.Budget) {
		return fmt.Errorf("%s.Budget mismatch: %+v vs %+v", prefix, a.Budget, b.Budget)
	}
	if !reflect.DeepEqual(a.CommittedTrace, b.CommittedTrace) {
		return fmt.Errorf("%s.CommittedTrace mismatch:\nA: %+v\nB: %+v", prefix, a.CommittedTrace, b.CommittedTrace)
	}
	if !reflect.DeepEqual(a.AttemptedTrace, b.AttemptedTrace) {
		return fmt.Errorf("%s.AttemptedTrace mismatch:\nA: %+v\nB: %+v", prefix, a.AttemptedTrace, b.AttemptedTrace)
	}
	if !reflect.DeepEqual(a.Counters, b.Counters) {
		return fmt.Errorf("%s.Counters mismatch: %+v vs %+v", prefix, a.Counters, b.Counters)
	}
	// Full raw-struct safeguard so adding a field to f02HostDisk cannot silently escape parity.
	if !reflect.DeepEqual(a, b) {
		return fmt.Errorf("%s full struct mismatch:\nA: %+v\nB: %+v", prefix, a, b)
	}
	return nil
}

func compareT01T08Parity(native, fari f02T01T08Result) error {
	if !reflect.DeepEqual(native.InitialPlanProfile, fari.InitialPlanProfile) {
		return fmt.Errorf("InitialPlanProfile mismatch:\nnative: %+v\nfari:   %+v", native.InitialPlanProfile, fari.InitialPlanProfile)
	}
	if !reflect.DeepEqual(native.UpgradedPlanProfile, fari.UpgradedPlanProfile) {
		return fmt.Errorf("UpgradedPlanProfile mismatch:\nnative: %+v\nfari:   %+v", native.UpgradedPlanProfile, fari.UpgradedPlanProfile)
	}
	if native.OperationID != fari.OperationID {
		return fmt.Errorf("OperationID mismatch: %s vs %s", native.OperationID, fari.OperationID)
	}
	if !slices.Equal(native.EvalCalls, fari.EvalCalls) {
		return fmt.Errorf("EvalCalls mismatch: native=%v fari=%v", native.EvalCalls, fari.EvalCalls)
	}
	if !slices.Equal(native.ShadowEvalCalls, fari.ShadowEvalCalls) {
		return fmt.Errorf("ShadowEvalCalls mismatch: native=%v fari=%v", native.ShadowEvalCalls, fari.ShadowEvalCalls)
	}
	if len(native.Proposals) != len(fari.Proposals) {
		return fmt.Errorf("Proposals count mismatch: %d vs %d", len(native.Proposals), len(fari.Proposals))
	}
	for i := range native.Proposals {
		if err := compareProposalParity(native.Proposals[i], fari.Proposals[i]); err != nil {
			return fmt.Errorf("Proposal[%d]: %w", i, err)
		}
	}
	if len(native.ShadowProposals) != len(fari.ShadowProposals) {
		return fmt.Errorf("ShadowProposals count mismatch: %d vs %d", len(native.ShadowProposals), len(fari.ShadowProposals))
	}
	if len(native.ShadowProposals) != len(native.Proposals) {
		return fmt.Errorf("ShadowProposals vs Proposals count mismatch: %d vs %d", len(native.ShadowProposals), len(native.Proposals))
	}
	for i := range native.ShadowProposals {
		if err := compareProposalParity(native.ShadowProposals[i], fari.ShadowProposals[i]); err != nil {
			return fmt.Errorf("ShadowProposal[%d]: %w", i, err)
		}
		if err := compareProposalParity(native.Proposals[i], native.ShadowProposals[i]); err != nil {
			return fmt.Errorf("ShadowProposal[%d] != LiveProposal[%d]: %w", i, i, err)
		}
	}
	if !reflect.DeepEqual(native.Auth, fari.Auth) {
		return fmt.Errorf("Auth outcomes mismatch:\nnative: %+v\nfari:   %+v", native.Auth, fari.Auth)
	}
	if len(native.Steps) != len(fari.Steps) {
		return fmt.Errorf("Steps count mismatch: %d vs %d", len(native.Steps), len(fari.Steps))
	}
	for i := range native.Steps {
		if err := compareStepSnapshot(native.Steps[i], fari.Steps[i]); err != nil {
			return err
		}
	}
	if len(native.Steps) >= 2 {
		live := native.Steps[len(native.Steps)-2]
		shadow := native.Steps[len(native.Steps)-1]
		if !reflect.DeepEqual(live.Host.CommittedTrace, shadow.Host.CommittedTrace) {
			return fmt.Errorf("shadow CommittedTrace != live CommittedTrace")
		}
		if !reflect.DeepEqual(live.Host.Decisions, shadow.Host.Decisions) {
			return fmt.Errorf("shadow Decisions != live Decisions")
		}
		if !reflect.DeepEqual(live.Host.LatestSlotOp, shadow.Host.LatestSlotOp) {
			return fmt.Errorf("shadow LatestSlotOp != live LatestSlotOp")
		}
		if !live.Host.SlotsByOp[native.OperationID].Binding.Equal(shadow.Host.SlotsByOp[native.OperationID].Binding) {
			return fmt.Errorf("shadow slot binding != live slot binding")
		}
	}
	if !reflect.DeepEqual(native.Report, fari.Report) {
		return fmt.Errorf("Report mismatch:\nnative: %+v\nfari:   %+v", native.Report, fari.Report)
	}
	if !reflect.DeepEqual(native.ShadowReport, fari.ShadowReport) {
		return fmt.Errorf("ShadowReport mismatch:\nnative: %+v\nfari:   %+v", native.ShadowReport, fari.ShadowReport)
	}
	return nil
}

type f02TraceExport struct {
	Fixture                    string                 `json:"fixture"`
	FariCommit                 string                 `json:"fari_commit"`
	ExcludedDecisionAuthState  []string               `json:"excluded_decision_auth_state_fields"`
	ExcludedHarnessLocalFields []string               `json:"excluded_harness_local_fields"`
	NativeVsFariMatched        bool                   `json:"native_vs_fari_matched"`
	NativeVsReversedMatched    bool                   `json:"native_vs_reversed_matched"`
	InitialPlanProfile         f02PlanProfileSnapshot `json:"initial_plan_profile"`
	UpgradedPlanProfile        f02PlanProfileSnapshot `json:"upgraded_plan_profile"`
	EvalCalls                  []string               `json:"eval_calls"`
	ShadowEvalCalls            []string               `json:"shadow_eval_calls"`
	OperationID                string                 `json:"operation_id"`
	Auth                       f02StepAuthOutcomes    `json:"auth_outcomes"`
	Steps                      []f02StepSnapshot      `json:"steps"`
	Report                     effect.ShadowReport    `json:"report"`
	ShadowReport               effect.ShadowReport    `json:"shadow_report"`
}

func TestF02LifecycleT01ToT08Parity(t *testing.T) {
	nativeRes := runF02T01ToT08(t, false, false, f02NativeReducerFuncs(), policyC)
	nativeRevRes := runF02T01ToT08(t, false, true, f02NativeReducerFuncs(), policyC)
	fariRes := runF02T01ToT08(t, true, false, f02FariReducerFuncs(), policyC)

	if err := compareT01T08Parity(nativeRes, fariRes); err != nil {
		t.Fatalf("T01-T08 Native vs F01 parity failed: %v", err)
	}
	if err := compareT01T08Parity(nativeRes, nativeRevRes); err != nil {
		t.Fatalf("T01-T08 Native vs reversed declaration order parity failed: %v", err)
	}
	wantEvals := []string{
		"normalize", "normalize", "check_alpha", "normalize", "normalize", "check_beta",
		"normalize", "normalize", "check_alpha",
	}
	if !slices.Equal(fariRes.EvalCalls, wantEvals) || !slices.Equal(fariRes.ShadowEvalCalls, wantEvals) {
		t.Fatalf("unexpected eval sequence: live=%v shadow=%v want=%v", fariRes.EvalCalls, fariRes.ShadowEvalCalls, wantEvals)
	}
	if len(fariRes.Steps) != 12 {
		t.Fatalf("expected 12 T01-T08 step snapshots (incl shadow), got %d", len(fariRes.Steps))
	}
	if fariRes.Report.CrossScopeReads != nil || fariRes.ShadowReport.CrossScopeReads != nil {
		t.Fatalf("expected unmeasured CrossScopeReads to stay nil (JSON null)")
	}
	if fariRes.Report.StaleCommits == nil || *fariRes.Report.StaleCommits != 1 {
		t.Fatalf("expected StaleCommits=1, got %v", fariRes.Report.StaleCommits)
	}
	if fariRes.Steps[len(fariRes.Steps)-2].Host.RejectedClaims != 1 {
		t.Fatalf("expected RejectedClaims=1, got %d", fariRes.Steps[len(fariRes.Steps)-2].Host.RejectedClaims)
	}

	if outPath := os.Getenv("MATER_F02_TRACE_OUT"); outPath != "" {
		exp := f02TraceExport{
			Fixture:                    "two-review",
			FariCommit:                 f02fixtures.PinnedFariCommit,
			ExcludedDecisionAuthState:  []string{},
			ExcludedHarnessLocalFields: []string{"Dir", "ReceiverPath"},
			NativeVsFariMatched:        true,
			NativeVsReversedMatched:    true,
			InitialPlanProfile:         fariRes.InitialPlanProfile,
			UpgradedPlanProfile:        fariRes.UpgradedPlanProfile,
			EvalCalls:                  fariRes.EvalCalls,
			ShadowEvalCalls:            fariRes.ShadowEvalCalls,
			OperationID:                fariRes.OperationID,
			Auth:                       fariRes.Auth,
			Steps:                      fariRes.Steps,
			Report:                     fariRes.Report,
			ShadowReport:               fariRes.ShadowReport,
		}
		raw, err := json.MarshalIndent(exp, "", "  ")
		if err != nil {
			t.Fatalf("marshal trace export: %v", err)
		}
		if _, err := durable.ReplaceFile(outPath, append(raw, '\n'), durable.Options{Perm: 0o600}); err != nil {
			t.Fatalf("write trace export %s: %v", outPath, err)
		}
	}
}

func TestF02LifecycleT01ToT08ComparatorNegativeControls(t *testing.T) {
	nativeRes := runF02T01ToT08(t, false, false, f02NativeReducerFuncs(), policyC)
	fariRes := runF02T01ToT08(t, true, false, f02FariReducerFuncs(), policyC)
	if err := compareT01T08Parity(nativeRes, fariRes); err != nil {
		t.Fatalf("baseline parity unexpectedly failed: %v", err)
	}

	t.Run("reason_code_mutation", func(t *testing.T) {
		broken := f02FariReducerFuncs()
		origAlpha := broken.checkAlpha
		broken.checkAlpha = func(v string, sv, d bool, c, ceil int64) (f02RedOutcome, error) {
			out, err := origAlpha(v, sv, d, c, ceil)
			if err == nil && out.Reason == "required" {
				out.Reason = "required_mut"
			}
			return out, err
		}
		brokenRes := runF02T01ToT08(t, true, false, broken, policyC)
		err := compareT01T08Parity(nativeRes, brokenRes)
		if err == nil || !strings.Contains(err.Error(), "required_mut") {
			t.Fatalf("expected mismatch citing required_mut, got: %v", err)
		}
	})

	t.Run("fari_only_wrong_v2_upgrade_policy", func(t *testing.T) {
		wrongV2 := runF02T01ToT08(t, true, false, f02FariReducerFuncs(), strings.Repeat("d", 64))
		err := compareT01T08Parity(nativeRes, wrongV2)
		if err == nil || !strings.Contains(err.Error(), "UpgradedPlanProfile") {
			t.Fatalf("expected mismatch citing UpgradedPlanProfile, got: %v", err)
		}
	})

	// State-only and authorization-only mutations keeping CommittedTrace/Proposals/v1 PlanDigest intact.
	t08Idx := len(fariRes.Steps) - 2
	shadowIdx := len(fariRes.Steps) - 1
	stateCases := []struct {
		name   string
		mutate func(r *f02T01T08Result)
		want   string
	}{
		{
			name: "divergent_task_gen",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].Host.TaskGen++
				r.Steps[t08Idx].HostOnDisk.TaskGen++
			},
			want: "Ownership/Fence mismatch",
		},
		{
			name: "divergent_requests_binding",
			mutate: func(r *f02T01T08Result) {
				for _, req := range r.Steps[t08Idx].Host.Requests {
					req.Binding.Purpose = "tampered"
				}
			},
			want: ".Requests mismatch",
		},
		{
			name: "divergent_final_views_current",
			mutate: func(r *f02T01T08Result) {
				v := r.Steps[t08Idx].Host.Views["alpha_view"]
				v.Current = !v.Current
				r.Steps[t08Idx].Host.Views["alpha_view"] = v
			},
			want: ".Views mismatch",
		},
		{
			name: "divergent_latest_slot_op",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].Host.LatestSlotOp["review_alpha"] = "op-forged"
			},
			want: ".LatestSlotOp mismatch",
		},
		{
			name: "divergent_receiver_applied_ops",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].Receiver.Disk.AppliedOps[r.OperationID] = 2
			},
			want: "Receiver.Disk mismatch",
		},
		{
			name: "divergent_gate_revoked",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].Gate.Revoked = true
			},
			want: "Gate mismatch",
		},
		{
			name: "divergent_rejected_claims",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].Host.RejectedClaims = 0
			},
			want: "Seq/Counts mismatch",
		},
		{
			name: "divergent_auth_outcome",
			mutate: func(r *f02T01T08Result) {
				r.Auth.T05PreAuthClaim.Err = "different-error"
			},
			want: "Auth outcomes mismatch",
		},
		{
			name: "divergent_auth_settle_amount",
			mutate: func(r *f02T01T08Result) {
				r.Auth.T07Receipt1.Decision.SettleAmount++
			},
			want: "Auth outcomes mismatch",
		},
		{
			name: "divergent_shadow_receiver_exists",
			mutate: func(r *f02T01T08Result) {
				r.Steps[shadowIdx].Receiver.Exists = true
			},
			want: "Receiver.Exists mismatch",
		},
		{
			name: "divergent_host_on_disk_only",
			mutate: func(r *f02T01T08Result) {
				r.Steps[t08Idx].HostOnDisk.BetaPolicy = strings.Repeat("e", 64)
			},
			want: "HostOnDisk.BetaPolicy mismatch",
		},
	}
	for _, tc := range stateCases {
		t.Run(tc.name, func(t *testing.T) {
			mut := f02DeepCloneResult(t, fariRes)
			tc.mutate(&mut)
			err := compareT01T08Parity(nativeRes, mut)
			if err == nil {
				t.Fatalf("state-only mutation %s passed compareT01T08Parity unexpectedly", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("state-only mutation %s error = %v, want substring %q", tc.name, err, tc.want)
			}
		})
	}
}

func TestF02ReceiverReadErrorNeverMasksAsZero(t *testing.T) {
	// Corrupt JSON file must return error from snapshot() and stats() and host.snapshot().
	corruptPath := filepath.Join(t.TempDir(), "receiver.json")
	if err := os.WriteFile(corruptPath, []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := &f02Receiver{path: corruptPath}
	if _, _, err := r.stats(); err == nil {
		t.Fatal("stats() returned nil error on corrupt receiver.json")
	}
	if _, err := r.snapshot(); err == nil {
		t.Fatal("snapshot() returned nil error on corrupt receiver.json")
	}
	host, err := openF02Host(f02HostCfg{
		UseFari:      true,
		Fns:          f02FariReducerFuncs(),
		Dir:          t.TempDir(),
		ReceiverPath: corruptPath,
		ShadowOnly:   true,
		Clock:        newF02FakeClock(),
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.snapshot("corrupt_shadow"); err == nil {
		t.Fatal("host.snapshot() returned nil error on corrupt receiver.json")
	}
	if _, err := host.shadowReport("corrupt_shadow", nil); err == nil {
		t.Fatal("host.shadowReport() returned nil error on corrupt receiver.json")
	}

	// Non-ENOENT read error (path is a directory) must also return error.
	dirPath := filepath.Join(t.TempDir(), "receiver_dir")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	rDir := &f02Receiver{path: dirPath}
	if _, _, err := rDir.stats(); err == nil {
		t.Fatal("stats() returned nil error when receiver path is a directory")
	}
}
