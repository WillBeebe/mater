package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

func runH01(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	host := openFreshHost(t, h, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), MaxUnconsumed: 1})
	// 1. Race two identical intake calls behind a barrier.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var accepted, newCount int
	var mu sync.Mutex
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r, err := host.InjectFact(ctx, initialFact(false))
			if err != nil {
				t.Errorf("H01 race intake: %v", err)
				return
			}
			mu.Lock()
			if r.Accepted {
				accepted++
			}
			if r.Verdict == mater.ReplayNew {
				newCount++
			}
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	if accepted != 2 || newCount != 1 {
		t.Fatalf("H01 intake race: accepted=%d new=%d, want 2/1", accepted, newCount)
	}
	dup, _ := host.InjectFact(ctx, initialFact(false))
	if dup.Verdict != mater.ReplayIdentical || !dup.Accepted {
		t.Fatalf("H01 duplicate at capacity failed: %+v", dup)
	}
	excess, _ := host.InjectFact(ctx, correctedFact("1", 2, false))
	if excess.Accepted || excess.Rejected != "capacity_exceeded" {
		t.Fatalf("H01 excess at capacity accepted: %+v", excess)
	}

	// 2. Simultaneous Start() owner acquisition race on the same persistent store -> 1 win, 1 failure.
	ownerDir := t.TempDir()
	ownerRecv := filepath.Join(t.TempDir(), "owner_r.json")
	ownCfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: ownerDir, ReceiverPath: ownerRecv}
	hA := openFreshHost(t, h, ownCfg)
	hB := openFreshHost(t, h, ownCfg)
	defer func() {
		_ = hA.Stop(ctx)
		_ = hB.Stop(ctx)
	}()
	startBarrier := make(chan struct{})
	var ownerWins, ownerFails atomic.Int32
	for _, cand := range []LifecycleHost{hA, hB} {
		wg.Add(1)
		go func(c LifecycleHost) {
			defer wg.Done()
			<-startBarrier
			if err := c.Start(ctx); err == nil {
				ownerWins.Add(1)
			} else {
				ownerFails.Add(1)
			}
		}(cand)
	}
	close(startBarrier)
	wg.Wait()
	if ownerWins.Load() != 1 || ownerFails.Load() != 1 {
		t.Fatalf("H01 simultaneous Start race: wins=%d fails=%d, want 1/1", ownerWins.Load(), ownerFails.Load())
	}

	// 3. Race two concurrent ClaimAndSend calls on the same planned slot -> 1 winner.
	claimHost := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = claimHost.Stop(ctx) }()
	fence := claimHost.CurrentFence()
	cStart := make(chan struct{})
	var wins, fails atomic.Int32
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-cStart
			if _, err := claimHost.ClaimAndSend(ctx, "review_alpha", 1, fence); err == nil {
				wins.Add(1)
			} else {
				fails.Add(1)
			}
		}()
	}
	close(cStart)
	wg.Wait()
	if wins.Load() != 1 || fails.Load() != 1 {
		t.Fatalf("H01 claim race: wins=%d fails=%d, want 1/1", wins.Load(), fails.Load())
	}
	rs, _ := claimHost.ReceiverStats()
	if rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
		t.Fatalf("H01 claim race receiver stats=%+v, want 1/1", rs)
	}
}

func runH02(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r.json")}
	host := openFreshHost(t, h, cfg)
	if _, err := host.InjectFact(ctx, initialFact(false)); err != nil {
		t.Fatal(err)
	}
	if _, err := host.InjectFact(ctx, correctedFact("1", 2, false)); err != nil {
		t.Fatal(err)
	}
	host.CrashStop()
	cfg.TakeoverAfterCrash = true
	reopened, err := h.ReopenHost(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.StateSnapshot().UnconsumedCount != 2 || reopened.StateSnapshot().DecisionCount != 0 {
		t.Fatalf("H02 pre-signal reopen mismatch: %+v", reopened.StateSnapshot())
	}
	if err := reopened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Stop(ctx) }()
	for reopened.StateSnapshot().UnconsumedCount > 0 {
		if reopened.StateSnapshot().UnconsumedCount == 1 && reopened.InspectView("alpha_check").Current {
			t.Fatal("H02 old alpha reported Current while corrected update still pending")
		}
		if _, err := reopened.DrivePass(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if reopened.StateSnapshot().DecisionCount != 2 || len(reopened.StateSnapshot().Slots) != 1 {
		t.Fatalf("H02 recovery mismatch: decs=%d slots=%d", reopened.StateSnapshot().DecisionCount, len(reopened.StateSnapshot().Slots))
	}
}

func runH03(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	host := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = host.Stop(ctx) }()
	f := host.CurrentFence()
	for name, bad := range map[string]mater.Fence{
		"commit_stale_epoch":    {OwnerEpoch: f.OwnerEpoch + 1, Revision: f.Revision, TaskGeneration: f.TaskGeneration},
		"commit_stale_revision": {OwnerEpoch: f.OwnerEpoch, Revision: f.Revision + 1, TaskGeneration: f.TaskGeneration},
		"commit_stale_taskgen":  {OwnerEpoch: f.OwnerEpoch, Revision: f.Revision, TaskGeneration: f.TaskGeneration + 1},
	} {
		st, err := host.AttemptStaleCommit(ctx, bad)
		if err != nil || st != mater.Stale {
			t.Fatalf("H03 %s: status=%v err=%v, want Stale", name, st, err)
		}
	}
	captured := host.CurrentFence()
	if err := host.BumpFence(0, 0, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, captured); !errors.Is(err, obligation.ErrGateRejected) {
		t.Fatalf("H03 claim stale taskGen err=%v, want ErrGateRejected", err)
	}
	captured = host.CurrentFence()
	if err := host.BumpFence(0, 1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, captured); !errors.Is(err, obligation.ErrGateRejected) {
		t.Fatalf("H03 claim stale rev err=%v, want ErrGateRejected", err)
	}
	captured = host.CurrentFence()
	if err := host.BumpFence(1, 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, captured); !errors.Is(err, obligation.ErrGateRejected) {
		t.Fatalf("H03 claim stale epoch err=%v, want ErrGateRejected", err)
	}
	rs, _ := host.ReceiverStats()
	if rs.SendAttempts != 0 {
		t.Fatalf("H03 stale claim sent to receiver: %+v", rs)
	}

	// Stale fence on RecoverSlot: GateCurrent becomes false, so effect.Recover classifies Hold.
	retryHost := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = retryHost.Stop(ctx) }()
	retryHost.SetFault(LifecycleFault{SkipReceiverIO: true})
	if _, err := retryHost.ClaimAndSend(ctx, "review_alpha", 1, retryHost.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	staleF := retryHost.CurrentFence()
	if err := retryHost.BumpFence(0, 0, 1); err != nil {
		t.Fatal(err)
	}
	decStale, err := retryHost.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h03-absent", true, staleF)
	if err != nil || decStale.State.Status != obligation.StatusHeld || decStale.State.Attempt != 1 {
		t.Fatalf("H03 stale retry must hold without retrying: err=%v dec=%+v", err, decStale)
	}
	if rs2, _ := retryHost.ReceiverStats(); rs2.SendAttempts != 0 {
		t.Fatalf("H03 stale retry sent: %+v", rs2)
	}

	// UpgradeGraph while a pass is blocked before Commit must fence the in-flight pass and bump TaskGen!
	upHost := openFreshHost(t, h, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation)})
	if err := upHost.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = upHost.Stop(ctx) }()
	if _, err := upHost.InjectFact(ctx, initialFact(false)); err != nil {
		t.Fatal(err)
	}
	if ok, err := upHost.DrivePass(ctx); err != nil || !ok {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	upHost.SetFault(LifecycleFault{BeforeCommitEntered: entered, BlockBeforeCommit: block})
	fenceBeforeUp := upHost.CurrentFence()
	if _, err := upHost.InjectFact(ctx, correctedFact("1", 2, true)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("H03 UpgradeGraph barrier timed out")
	}
	newPlanDigest, err := upHost.UpgradeGraph(strings.Repeat("d", 64), "v2-upgrade")
	if err != nil {
		t.Fatalf("H03 UpgradeGraph: %v", err)
	}
	if upHost.CurrentFence().TaskGeneration <= fenceBeforeUp.TaskGeneration {
		t.Fatalf("H03 UpgradeGraph did not advance TaskGeneration: before=%d after=%d", fenceBeforeUp.TaskGeneration, upHost.CurrentFence().TaskGeneration)
	}
	// Release the pre-upgrade blocked Commit; it must return Stale and never commit old v1 under new plan digest!
	upHost.SetFault(LifecycleFault{})
	close(block)
	if ok, err := upHost.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("H03 DrivePass post-upgrade: ok=%v err=%v", ok, err)
	}
	upSnap := upHost.StateSnapshot()
	if len(upSnap.CommittedTrace) != 2 || len(upSnap.AttemptedTrace) < 3 {
		t.Fatalf("H03 expected 2 committed and >=3 attempted passes across fenced upgrade, got %d/%d", len(upSnap.CommittedTrace), len(upSnap.AttemptedTrace))
	}
	if upSnap.CommittedTrace[1].Version == upSnap.AttemptedTrace[1].Version {
		t.Fatalf("H03 blocked pre-upgrade proposal (ver=%s) was committed instead of re-prepared under upgraded plan (committed ver=%s)",
			upSnap.AttemptedTrace[1].Version, upSnap.CommittedTrace[1].Version)
	}
	var foundNew bool
	for _, d := range upSnap.Decisions {
		if d.Trigger == "corrected" {
			if d.PlanDigest != newPlanDigest {
				t.Fatalf("H03 committed corrected under wrong PlanDigest %s, want %s", d.PlanDigest, newPlanDigest)
			}
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatal("H03 corrected decision missing after upgrade")
	}
	rep := upHost.Report("H03-upgrade", nil)
	if rep.StaleCommits == nil || *rep.StaleCommits != 1 {
		t.Fatalf("H03 expected staleCommits=1 for fenced pre-upgrade Commit, got %v", rep.StaleCommits)
	}
}

func runH04(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Case A: mark sending + hold persisted, crash BEFORE receiver I/O -> 0 changes;
	// ordinary missing/timeout, Ada-style exhausted-evidence Uncertain, AND unverified/empty
	// ProvenAbsent proofs all hold (0 sends); only verified nonempty exclusion proof allows
	// Nectere-style ProvenAbsent same-ID/hold/binding retry -> 1 change.
	hostA := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = hostA.Stop(ctx) }()
	hostA.SetFault(LifecycleFault{SkipReceiverIO: true})
	if _, err := hostA.ClaimAndSend(ctx, "review_alpha", 1, hostA.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	origSlotA := hostA.StateSnapshot().Slots["review_alpha"]
	origOp := origSlotA.OperationID
	if rsA0, _ := hostA.ReceiverStats(); rsA0.ReceiverChanges != 0 || rsA0.SendAttempts != 0 {
		t.Fatalf("H04-A pre-IO expected 0 receiver changes, got %+v", rsA0)
	}
	for _, nonProof := range []effect.Lookup{effect.Lookup("missing"), effect.Lookup("timeout"), effect.Uncertain} {
		dec, err := hostA.RecoverSlot(ctx, "review_alpha", nonProof, "", false, hostA.CurrentFence())
		if err != nil || dec.State.Status != obligation.StatusHeld || dec.State.Attempt != 1 || dec.State.OperationID != origOp || dec.State.Held != origSlotA.Held || !dec.State.Binding.Equal(origSlotA.Binding) {
			t.Fatalf("H04-A lookup %q must hold with same ID/hold/binding: err=%v dec=%+v", nonProof, err, dec)
		}
		if rsMid, _ := hostA.ReceiverStats(); rsMid.SendAttempts != 0 || rsMid.ReceiverChanges != 0 {
			t.Fatalf("H04-A lookup %q caused unexpected send: %+v", nonProof, rsMid)
		}
	}
	// Empty or unverified ProvenAbsent exclusion evidence MUST stay Held (0 sends, 0 changes).
	for _, badProof := range []struct {
		name     string
		proof    string
		verified bool
	}{
		{"empty_unverified", "", false},
		{"empty_claimed_verified", "", true},
		{"whitespace_claimed_verified", "   ", true},
		{"nonempty_unverified", "unverified-exclusion-proof", false},
	} {
		decBad, err := hostA.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, badProof.proof, badProof.verified, hostA.CurrentFence())
		if err != nil || decBad.State.Status != obligation.StatusHeld || decBad.State.Attempt != 1 ||
			decBad.State.OperationID != origOp || decBad.State.Held != origSlotA.Held || !decBad.State.Binding.Equal(origSlotA.Binding) {
			t.Fatalf("H04-A bad exclusion proof (%s) must remain Held: err=%v dec=%+v", badProof.name, err, decBad)
		}
		if rsBad, _ := hostA.ReceiverStats(); rsBad.SendAttempts != 0 || rsBad.ReceiverChanges != 0 {
			t.Fatalf("H04-A bad exclusion proof (%s) triggered send: %+v", badProof.name, rsBad)
		}
	}
	// Positive verified nonempty exclusion evidence permits same-ID retry -> 1 send, 1 receiver change.
	dec2, err := hostA.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04a-absent-excl-delayed", true, hostA.CurrentFence())
	if err != nil || dec2.State.Status != obligation.StatusSending || dec2.State.Attempt != 2 ||
		dec2.State.OperationID != origOp || dec2.State.Held != origSlotA.Held || !dec2.State.Binding.Equal(origSlotA.Binding) {
		t.Fatalf("H04-A proven absent retry must preserve ID/hold/binding: err=%v dec=%+v", err, dec2)
	}
	if rsA1, _ := hostA.ReceiverStats(); rsA1.ReceiverChanges != 1 || rsA1.SendAttempts != 1 || hostA.StateSnapshot().SettlementCount != 0 {
		t.Fatalf("H04-A expected 1 send, 1 receiver change, 0 settlements after retry: rs=%+v settlements=%d", rsA1, hostA.StateSnapshot().SettlementCount)
	}

	// Case B: pre-I/O crash + permission withdrawn + ProvenAbsent -> withdraw & release hold with 0 charge / 0 changes.
	hostB := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = hostB.Stop(ctx) }()
	hostB.SetFault(LifecycleFault{SkipReceiverIO: true})
	if _, err := hostB.ClaimAndSend(ctx, "review_alpha", 1, hostB.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	hostB.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
	if decW, err := hostB.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04-absent", true, hostB.CurrentFence()); err != nil || decW.State.Status != obligation.StatusRefused || hostB.StateSnapshot().Budget.Held != 0 || hostB.StateSnapshot().Budget.Spent != 0 {
		t.Fatalf("H04-B withdraw absent failed: err=%v dec=%+v budget=%+v", err, decW, hostB.StateSnapshot().Budget)
	}
	if rsB, _ := hostB.ReceiverStats(); rsB.ReceiverChanges != 0 {
		t.Fatalf("H04-B expected 0 receiver changes, got %+v", rsB)
	}

	// Case C: Delayed ClaimAndSend blocked at OnBeforeSendIO must exclude ProvenAbsent retry while in flight!
	hostC := setupPlannedAlphaHost(t, h, ctx, false)
	enteredC := make(chan struct{})
	releaseC := make(chan struct{})
	var onceC, relOnceC sync.Once
	closeReleaseC := func() { relOnceC.Do(func() { close(releaseC) }) }
	defer func() {
		closeReleaseC()
		_ = hostC.Stop(ctx)
	}()
	hostC.SetFault(LifecycleFault{
		OnBeforeSendIO: func() {
			onceC.Do(func() { close(enteredC) })
			<-releaseC
		},
	})
	sendDoneC := make(chan error, 1)
	fenceC := hostC.CurrentFence()
	go func() {
		_, err := hostC.ClaimAndSend(ctx, "review_alpha", 1, fenceC)
		sendDoneC <- err
	}()
	select {
	case <-enteredC:
	case <-ctx.Done():
		t.Fatal("H04-C timed out waiting for OnBeforeSendIO")
	}
	if _, err := hostC.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04c-inflight", true, fenceC); err == nil {
		t.Fatal("H04-C RecoverSlot(ProvenAbsent) succeeded while ClaimAndSend was still in flight")
	}
	if rsMid, _ := hostC.ReceiverStats(); rsMid.SendAttempts != 0 || rsMid.ReceiverChanges != 0 {
		t.Fatalf("H04-C in-flight exclusion failed, receiver already changed: %+v", rsMid)
	}
	closeReleaseC()
	if err := <-sendDoneC; err != nil {
		t.Fatalf("H04-C released ClaimAndSend failed: %v", err)
	}
	if rsEnd, _ := hostC.ReceiverStats(); rsEnd.SendAttempts != 1 || rsEnd.ReceiverChanges != 1 {
		t.Fatalf("H04-C expected exactly 1 send and 1 receiver change after delayed completion, got %+v", rsEnd)
	}
	if _, err := hostC.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04c-after-apply", true, fenceC); err == nil {
		t.Fatal("H04-C post-completion ProvenAbsent unexpectedly retried applied operation")
	}

	// Case D1: Pre-I/O revocation or captured fence bump at OnBeforeSendIO must fail closed with 0 attempts
	// (and also exclude in-flight withdrawal until aborted cleanly, after which ProvenAbsent withdraws without charge).
	hostD := setupPlannedAlphaHost(t, h, ctx, false)
	enteredD := make(chan struct{})
	releaseD := make(chan struct{})
	var onceD, relOnceD sync.Once
	closeReleaseD := func() { relOnceD.Do(func() { close(releaseD) }) }
	defer func() {
		closeReleaseD()
		_ = hostD.Stop(ctx)
	}()
	hostD.SetFault(LifecycleFault{
		OnBeforeSendIO: func() {
			onceD.Do(func() { close(enteredD) })
			<-releaseD
		},
	})
	sendDoneD := make(chan error, 1)
	fenceD := hostD.CurrentFence()
	go func() {
		_, err := hostD.ClaimAndSend(ctx, "review_alpha", 1, fenceD)
		sendDoneD <- err
	}()
	select {
	case <-enteredD:
	case <-ctx.Done():
		t.Fatal("H04-D1 timed out waiting for OnBeforeSendIO")
	}
	hostD.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
	if _, err := hostD.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-delayed", true, fenceD); err == nil {
		t.Fatal("H04-D1 revoked withdrawal succeeded while ClaimAndSend was still in flight")
	}
	closeReleaseD()
	if err := <-sendDoneD; !errors.Is(err, obligation.ErrGateRejected) {
		t.Fatalf("H04-D1 expected ErrGateRejected when revoked before receiver I/O, got %v", err)
	}
	if rsD, _ := hostD.ReceiverStats(); rsD.ReceiverChanges != 0 || rsD.SendAttempts != 0 {
		t.Fatalf("H04-D1 pre-I/O revoked send wrote receiver: %+v", rsD)
	}
	if snap := hostD.StateSnapshot(); snap.Budget.Held != 1 || snap.Slots["review_alpha"].Status != obligation.StatusSending {
		t.Fatalf("H04-D1 hold dropped on pre-I/O refusal: %+v", snap.Budget)
	}
	// Once aborted pre-I/O, ProvenAbsent withdrawal succeeds safely with 0 receiver mutations.
	if decW, err := hostD.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-preio-revoked", true, fenceD); err != nil || decW.State.Status != obligation.StatusRefused || hostD.StateSnapshot().Budget.Held != 0 {
		t.Fatalf("H04-D1 post-abort withdrawal failed: err=%v dec=%+v", err, decW)
	}

	// Case D2: Already-dispatched send paused AFTER receiver acceptance (OnAfterSendPreSettle) permits late receipt while revoked.
	hostD2 := setupPlannedAlphaHost(t, h, ctx, false)
	enteredD2 := make(chan struct{})
	releaseD2 := make(chan struct{})
	var onceD2, relOnceD2 sync.Once
	closeReleaseD2 := func() { relOnceD2.Do(func() { close(releaseD2) }) }
	defer func() {
		closeReleaseD2()
		_ = hostD2.Stop(ctx)
	}()
	hostD2.SetFault(LifecycleFault{
		OnAfterSendPreSettle: func() {
			onceD2.Do(func() { close(enteredD2) })
			<-releaseD2
		},
	})
	sendDoneD2 := make(chan error, 1)
	fenceD2 := hostD2.CurrentFence()
	go func() {
		_, err := hostD2.ClaimAndSend(ctx, "review_alpha", 1, fenceD2)
		sendDoneD2 <- err
	}()
	select {
	case <-enteredD2:
	case <-ctx.Done():
		t.Fatal("H04-D2 timed out waiting for OnAfterSendPreSettle")
	}
	hostD2.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
	if _, err := hostD2.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-after-io", true, fenceD2); err == nil {
		t.Fatal("H04-D2 revoked withdrawal succeeded while ClaimAndSend was still in flight")
	}
	closeReleaseD2()
	if err := <-sendDoneD2; err != nil {
		t.Fatalf("H04-D2 released post-I/O ClaimAndSend failed: %v", err)
	}
	if rsD2, _ := hostD2.ReceiverStats(); rsD2.SendAttempts != 1 || rsD2.ReceiverChanges != 1 {
		t.Fatalf("H04-D2 expected 1 receiver change, got %+v", rsD2)
	}
	opD2 := hostD2.StateSnapshot().Slots["review_alpha"].OperationID
	if decD2, err := hostD2.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opD2, Applied: true,
		ReceiptID: "rcpt-d2", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
		Digest: "dd2", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); err != nil || decD2.State.Status != obligation.StatusApplied || hostD2.StateSnapshot().Budget.Spent != 1 || hostD2.StateSnapshot().Budget.Held != 0 {
		t.Fatalf("H04-D2 late receipt settle failed: err=%v dec=%+v budget=%+v", err, decD2, hostD2.StateSnapshot().Budget)
	}

	// Case D3: Pre-I/O TaskGen bump (ClaimAndSend) AND pre-I/O revocation/fence bump (RecoverSlot retry) -> 0 attempts.
	runPreIOFenceOrRevoke := func(isRetry bool, revoke bool) {
		hx := setupPlannedAlphaHost(t, h, ctx, false)
		entered := make(chan struct{})
		release := make(chan struct{})
		var onceEnter, relOnce sync.Once
		closeRel := func() { relOnce.Do(func() { close(release) }) }
		defer func() {
			closeRel()
			_ = hx.Stop(ctx)
		}()
		if isRetry {
			hx.SetFault(LifecycleFault{SkipReceiverIO: true})
			if _, err := hx.ClaimAndSend(ctx, "review_alpha", 1, hx.CurrentFence()); err != nil {
				t.Fatal(err)
			}
			hx.SetFault(LifecycleFault{OnBeforeRetryIO: func() { onceEnter.Do(func() { close(entered) }); <-release }})
		} else {
			hx.SetFault(LifecycleFault{OnBeforeSendIO: func() { onceEnter.Do(func() { close(entered) }); <-release }})
		}
		done := make(chan error, 1)
		f0 := hx.CurrentFence()
		go func() {
			if isRetry {
				_, err := hx.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04d3-absent", true, f0)
				done <- err
			} else {
				_, err := hx.ClaimAndSend(ctx, "review_alpha", 1, f0)
				done <- err
			}
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("H04-D3 barrier timeout")
		}
		if revoke {
			hx.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
		} else if err := hx.BumpFence(0, 0, 1); err != nil {
			t.Fatal(err)
		}
		closeRel()
		if err := <-done; !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("H04-D3 expected ErrGateRejected (retry=%v revoke=%v), got %v", isRetry, revoke, err)
		}
		if rsx, _ := hx.ReceiverStats(); rsx.SendAttempts != 0 || rsx.ReceiverChanges != 0 || hx.StateSnapshot().Budget.Held != 1 {
			t.Fatalf("H04-D3 expected 0 sends & held=1 (retry=%v revoke=%v): rs=%+v budget=%+v", isRetry, revoke, rsx, hx.StateSnapshot().Budget)
		}
	}
	runPreIOFenceOrRevoke(false, false) // ClaimAndSend + TaskGen bump
	runPreIOFenceOrRevoke(true, true)   // RecoverSlot retry + revoke
	runPreIOFenceOrRevoke(true, false)  // RecoverSlot retry + TaskGen bump

	// Case E: Stop/Drain must wait for active in-flight sender completion and keep owner active until sender drains.
	cfgE := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r_drain.json")}
	hostE := openFreshHost(t, h, cfgE)
	if err := hostE.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(hostE)
	_, _ = hostE.InjectFact(ctx, initialFact(false))
	_, _ = hostE.DrivePass(ctx)
	_, _ = hostE.InjectFact(ctx, correctedFact("1", 2, false))
	_, _ = hostE.DrivePass(ctx)
	enteredE := make(chan struct{})
	releaseE := make(chan struct{})
	waitingSenders := make(chan struct{})
	var onceEnterE, onceWaitE, relOnceE sync.Once
	closeReleaseE := func() { relOnceE.Do(func() { close(releaseE) }) }
	defer func() {
		closeReleaseE()
		_ = hostE.Stop(ctx)
	}()
	hostE.SetFault(LifecycleFault{
		OnBeforeSendIO: func() {
			onceEnterE.Do(func() { close(enteredE) })
			<-releaseE
		},
		OnStopWaitSenders: func() {
			onceWaitE.Do(func() { close(waitingSenders) })
		},
	})
	sendDoneE := make(chan error, 1)
	go func() {
		_, err := hostE.ClaimAndSend(ctx, "review_alpha", 1, hostE.CurrentFence())
		sendDoneE <- err
	}()
	select {
	case <-enteredE:
	case <-ctx.Done():
		t.Fatal("H04-E timed out waiting for sender")
	}
	stopCtx, stopCancel := context.WithCancel(ctx)
	stopDoneE := make(chan error, 1)
	go func() { stopDoneE <- hostE.Stop(stopCtx) }()
	select {
	case <-waitingSenders:
	case <-ctx.Done():
		t.Fatal("H04-E Stop did not enter sender wait after Ada drain")
	}
	// Cancel first Stop while sender is blocked -> Stop must return error, owner stays active, second owner refused!
	stopCancel()
	if err := <-stopDoneE; err == nil {
		t.Fatal("H04-E Stop succeeded while sender still blocked")
	}
	probeE, err := h.ReopenHost(t, cfgE)
	if err != nil {
		t.Fatal(err)
	}
	if err := probeE.Start(ctx); err == nil {
		t.Fatal("H04-E second owner acquired store while sender was still draining")
	}
	closeReleaseE()
	if err := <-sendDoneE; err != nil {
		t.Fatalf("H04-E released ClaimAndSend failed: %v", err)
	}
	if err := hostE.Stop(ctx); err != nil {
		t.Fatalf("H04-E Stop after sender finished failed: %v", err)
	}

	// Case F: Terminal receipt delivered during OnBeforeSendIO must fence ClaimAndSend before receiver I/O and preserve accounting.
	hostF := setupPlannedAlphaHost(t, h, ctx, false)
	enteredF := make(chan struct{})
	releaseF := make(chan struct{})
	var onceF, relOnceF sync.Once
	closeReleaseF := func() { relOnceF.Do(func() { close(releaseF) }) }
	defer func() {
		closeReleaseF()
		_ = hostF.Stop(ctx)
	}()
	hostF.SetFault(LifecycleFault{
		OnBeforeSendIO: func() {
			onceF.Do(func() { close(enteredF) })
			<-releaseF
		},
	})
	sendDoneF := make(chan error, 1)
	go func() {
		_, err := hostF.ClaimAndSend(ctx, "review_alpha", 1, hostF.CurrentFence())
		sendDoneF <- err
	}()
	select {
	case <-enteredF:
	case <-ctx.Done():
		t.Fatal("H04-F timed out waiting for OnBeforeSendIO")
	}
	opF := hostF.StateSnapshot().Slots["review_alpha"].OperationID
	if dec, err := hostF.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opF, Applied: true,
		ReceiptID: "rcpt-f", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
		Digest: "df", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); err != nil || dec.State.Status != obligation.StatusApplied {
		t.Fatalf("H04-F late receipt during OnBeforeSendIO failed: err=%v dec=%+v", err, dec)
	}
	closeReleaseF()
	if err := <-sendDoneF; err == nil {
		t.Fatal("H04-F ClaimAndSend succeeded after terminal receipt already settled slot")
	}
	if rsF, _ := hostF.ReceiverStats(); rsF.SendAttempts != 0 || rsF.ReceiverChanges != 0 {
		t.Fatalf("H04-F terminal slot still applied to receiver: %+v", rsF)
	}
	if snapF := hostF.StateSnapshot(); snapF.Budget.Spent != 1 || snapF.Budget.Held != 0 || snapF.SettlementCount != 1 {
		t.Fatalf("H04-F late accounting corrupted: %+v", snapF.Budget)
	}
	if repF := hostF.Report("H04-F", nil); repF.UnauthorizedSends == nil || *repF.UnauthorizedSends != 0 {
		t.Fatalf("H04-F unexpected unauthorized send count: %+v", repF.UnauthorizedSends)
	}

	// Case G: Terminal receipt delivered during OnBeforeRetryIO must fence retry before receiver I/O and preserve accounting.
	hostG := setupPlannedAlphaHost(t, h, ctx, false)
	enteredG := make(chan struct{})
	releaseG := make(chan struct{})
	var onceG, relOnceG sync.Once
	closeReleaseG := func() { relOnceG.Do(func() { close(releaseG) }) }
	defer func() {
		closeReleaseG()
		_ = hostG.Stop(ctx)
	}()
	hostG.SetFault(LifecycleFault{SkipReceiverIO: true})
	if _, err := hostG.ClaimAndSend(ctx, "review_alpha", 1, hostG.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	hostG.SetFault(LifecycleFault{
		OnBeforeRetryIO: func() {
			onceG.Do(func() { close(enteredG) })
			<-releaseG
		},
	})
	retryDoneG := make(chan error, 1)
	go func() {
		_, err := hostG.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04g-absent", true, hostG.CurrentFence())
		retryDoneG <- err
	}()
	select {
	case <-enteredG:
	case <-ctx.Done():
		t.Fatal("H04-G timed out waiting for OnBeforeRetryIO")
	}
	opG := hostG.StateSnapshot().Slots["review_alpha"].OperationID
	if dec, err := hostG.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opG, Applied: true,
		ReceiptID: "rcpt-g", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
		Digest: "dg", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); err != nil || dec.State.Status != obligation.StatusApplied {
		t.Fatalf("H04-G late receipt during OnBeforeRetryIO failed: err=%v dec=%+v", err, dec)
	}
	closeReleaseG()
	if err := <-retryDoneG; err == nil {
		t.Fatal("H04-G retry succeeded after terminal receipt already settled slot")
	}
	if rsG, _ := hostG.ReceiverStats(); rsG.SendAttempts != 0 || rsG.ReceiverChanges != 0 {
		t.Fatalf("H04-G retry applied to terminal slot: %+v", rsG)
	}
	if snapG := hostG.StateSnapshot(); snapG.Budget.Spent != 1 || snapG.Budget.Held != 0 || snapG.SettlementCount != 1 {
		t.Fatalf("H04-G accounting corrupted: %+v", snapG.Budget)
	}

	// Case H: CrashStop + takeover while ClaimAndSend is paused at dispatch must fence hostA cleanly before receiver I/O.
	cfgH := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r_dispatch.json")}
	hostH1 := openFreshHost(t, h, cfgH)
	if err := hostH1.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(hostH1)
	_, _ = hostH1.InjectFact(ctx, initialFact(false))
	_, _ = hostH1.DrivePass(ctx)
	_, _ = hostH1.InjectFact(ctx, correctedFact("1", 2, false))
	_, _ = hostH1.DrivePass(ctx)
	enteredH := make(chan struct{})
	releaseH := make(chan struct{})
	var onceH, relOnceH sync.Once
	closeReleaseH := func() { relOnceH.Do(func() { close(releaseH) }) }
	defer closeReleaseH()
	hostH1.SetFault(LifecycleFault{
		OnBeforeSendIO: func() {
			onceH.Do(func() { close(enteredH) })
			<-releaseH
		},
	})
	sendDoneH := make(chan error, 1)
	go func() {
		_, err := hostH1.ClaimAndSend(ctx, "review_alpha", 1, hostH1.CurrentFence())
		sendDoneH <- err
	}()
	select {
	case <-enteredH:
	case <-ctx.Done():
		t.Fatal("H04-H timed out waiting for OnBeforeSendIO")
	}
	hostH1.CrashStop()
	cfgH2 := cfgH
	cfgH2.TakeoverAfterCrash = true
	hostH2, err := h.ReopenHost(t, cfgH2)
	if err != nil {
		t.Fatal(err)
	}
	if err := hostH2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hostH2.Stop(ctx) }()
	authorizeHost(hostH2)
	closeReleaseH()
	if err := <-sendDoneH; err == nil {
		t.Fatal("H04-H crashed/taken-over hostH1 applied to receiver")
	}
	if rsH0, _ := hostH2.ReceiverStats(); rsH0.SendAttempts != 0 || rsH0.ReceiverChanges != 0 {
		t.Fatalf("H04-H expected 0 receiver changes after fenced hostH1 dispatch, got %+v", rsH0)
	}
	decH, err := hostH2.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h04h-absent", true, hostH2.CurrentFence())
	if err != nil || decH.State.Status != obligation.StatusSending {
		t.Fatalf("H04-H hostH2 recovery after fenced dispatch failed: err=%v dec=%+v", err, decH)
	}
	if rsH1, _ := hostH2.ReceiverStats(); rsH1.SendAttempts != 1 || rsH1.ReceiverChanges != 1 {
		t.Fatalf("H04-H expected exactly 1 receiver change after takeover retry, got %+v", rsH1)
	}
}

func runH05(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Paired test leg 1: same uncertain operation WITHOUT full-interval durable receiver deduplication
	// MUST hold until verified, preserving ID, reservation, destination, payload, 1 send, 1 receiver change, 0 settlements.
	t.Run("WithoutDurableDedup", func(t *testing.T) {
		host := setupPlannedAlphaHost(t, h, ctx, false)
		defer func() { _ = host.Stop(ctx) }()
		host.SetFault(LifecycleFault{LoseReceiverReply: true})
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err == nil {
			t.Fatal("H05 without-dedup expected lost receiver reply error")
		}
		before := host.StateSnapshot().Slots["review_alpha"]
		dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
		if err != nil || dec.State.Status != obligation.StatusHeld || dec.State.Attempt != 1 ||
			dec.State.OperationID != before.OperationID || dec.State.Held != before.Held || !dec.State.Binding.Equal(before.Binding) {
			t.Fatalf("H05 without-dedup must hold with identical ID/hold/binding: err=%v dec=%+v before=%+v", err, dec, before)
		}
		rs, _ := host.ReceiverStats()
		if rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || host.StateSnapshot().SettlementCount != 0 {
			t.Fatalf("H05 without-dedup stats=%+v settlements=%d, want attempts=1 changes=1 settlements=0", rs, host.StateSnapshot().SettlementCount)
		}
	})

	// Paired test leg 2: same uncertain operation WITH full-interval durable receiver deduplication.
	// Stale gates MUST refuse RetrySame (hold, 1 send); fresh gates permit RetrySame preserving
	// identical ID, reservation, destination, and payload -> 2 sends, 1 receiver mutation, 0 settlements.
	t.Run("WithDurableDedup", func(t *testing.T) {
		host := setupPlannedAlphaHost(t, h, ctx, true)
		defer func() { _ = host.Stop(ctx) }()
		host.SetFault(LifecycleFault{LoseReceiverReply: true})
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err == nil {
			t.Fatal("H05 with-dedup expected lost receiver reply error")
		}
		before := host.StateSnapshot().Slots["review_alpha"]

		// Even with durable deduplication, RetrySame requires fresh gates.
		host.SetGate(GateState{FenceValid: true, LiveGatesValid: false, Revoked: false})
		decStale, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
		if err != nil || decStale.State.Status != obligation.StatusHeld || decStale.State.Attempt != 1 {
			t.Fatalf("H05 with-dedup stale gate must hold without retry: err=%v dec=%+v", err, decStale)
		}
		if rsStale, _ := host.ReceiverStats(); rsStale.SendAttempts != 1 || rsStale.ReceiverChanges != 1 {
			t.Fatalf("H05 with-dedup stale gate triggered send: %+v", rsStale)
		}

		authorizeHost(host)
		dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
		if err != nil || dec.State.Status != obligation.StatusSending || dec.State.Attempt != 2 ||
			dec.State.OperationID != before.OperationID || dec.State.Held != before.Held || !dec.State.Binding.Equal(before.Binding) {
			t.Fatalf("H05 with-dedup RetrySame must preserve exact ID/hold/binding: err=%v dec=%+v before=%+v", err, dec, before)
		}
		rs, _ := host.ReceiverStats()
		if rs.SendAttempts != 2 || rs.ReceiverChanges != 1 || host.StateSnapshot().SettlementCount != 0 {
			t.Fatalf("H05 with-dedup stats=%+v settlements=%d, want attempts=2 changes=1 settlements=0", rs, host.StateSnapshot().SettlementCount)
		}
	})

	// Paired test leg 3: Dedup disabled inside OnBeforeRetryIO (TOCTOU race) MUST be caught
	// atomically with receiver mutation -> 1 attempt / 1 mutation, original hold retained, slot held,
	// and re-enabling dedup afterwards cannot restore broken full-interval coverage.
	t.Run("DedupDisabledBeforeRetryIO", func(t *testing.T) {
		host := setupPlannedAlphaHost(t, h, ctx, true)
		defer func() { _ = host.Stop(ctx) }()
		host.SetFault(LifecycleFault{LoseReceiverReply: true})
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err == nil {
			t.Fatal("H05 dedup-disabled-before-retry expected lost receiver reply error")
		}
		before := host.StateSnapshot().Slots["review_alpha"]
		host.SetFault(LifecycleFault{
			OnBeforeRetryIO: func() {
				if err := host.SetReceiverDedup(false); err != nil {
					t.Errorf("OnBeforeRetryIO SetReceiverDedup(false): %v", err)
				}
			},
		})
		dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
		if err == nil {
			t.Fatalf("H05 dedup-disabled-before-retry unexpectedly succeeded: dec=%+v", dec)
		}
		snap := host.StateSnapshot()
		sl := snap.Slots["review_alpha"]
		if sl.Status != obligation.StatusHeld || !sl.ConflictFence || sl.Held != before.Held ||
			sl.OperationID != before.OperationID || !sl.Binding.Equal(before.Binding) ||
			snap.Budget.Held != 1 || snap.Budget.Spent != 0 || snap.SettlementCount != 0 {
			t.Fatalf("H05 dedup-disabled-before-retry state/hold corrupted: slot=%+v budget=%+v settlements=%d", sl, snap.Budget, snap.SettlementCount)
		}
		if rs, _ := host.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("H05 dedup-disabled-before-retry emitted duplicate attempt/mutation: %+v", rs)
		}

		// Re-enabling dedup after a gap CANNOT restore full-interval coverage for this op.
		host.SetFault(LifecycleFault{})
		if err := host.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		decAfter, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence())
		if err != nil || decAfter.State.Status != obligation.StatusHeld || decAfter.State.Held != before.Held {
			t.Fatalf("H05 re-enabled dedup after gap must still hold: err=%v dec=%+v", err, decAfter)
		}
		if rs2, _ := host.ReceiverStats(); rs2.SendAttempts != 1 || rs2.ReceiverChanges != 1 {
			t.Fatalf("H05 re-enabled dedup after gap triggered send: %+v", rs2)
		}
	})

	// Paired test leg 4: Enabling dedup ONLY after the first send is NOT full-interval coverage
	// (including across reopen from persisted bytes) -> must stay Held with 1 attempt / 1 mutation,
	// original hold retained.
	t.Run("DedupEnabledOnlyAfterFirstSend", func(t *testing.T) {
		cfg := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "r_late_dedup.json"),
		}
		host := openFreshHost(t, h, cfg)
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		authorizeHost(host)
		if err := host.SetReceiverDedup(false); err != nil {
			t.Fatal(err)
		}
		_, _ = host.InjectFact(ctx, initialFact(false))
		_, _ = host.DrivePass(ctx)
		_, _ = host.InjectFact(ctx, correctedFact("1", 2, false))
		_, _ = host.DrivePass(ctx)

		host.SetFault(LifecycleFault{LoseReceiverReply: true})
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err == nil {
			t.Fatal("H05 late-dedup expected lost receiver reply error")
		}
		before := host.StateSnapshot().Slots["review_alpha"]

		// Enable dedup AFTER first send and crash-reopen to prove persisted per-op coverage.
		if err := host.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		host.CrashStop()
		cfg.TakeoverAfterCrash = true
		reopened, err := h.ReopenHost(t, cfg)
		if err != nil {
			t.Fatalf("H05 late-dedup reopen: %v", err)
		}
		if err := reopened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Stop(ctx) }()
		authorizeHost(reopened)

		dec, err := reopened.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, reopened.CurrentFence())
		if err != nil || dec.State.Status != obligation.StatusHeld || dec.State.Attempt != 1 ||
			dec.State.OperationID != before.OperationID || dec.State.Held != before.Held || !dec.State.Binding.Equal(before.Binding) {
			t.Fatalf("H05 late-dedup must hold without retry: err=%v dec=%+v", err, dec)
		}
		snap := reopened.StateSnapshot()
		if snap.Budget.Held != 1 || snap.Budget.Spent != 0 || snap.SettlementCount != 0 {
			t.Fatalf("H05 late-dedup hold/accounting corrupted: budget=%+v settlements=%d", snap.Budget, snap.SettlementCount)
		}
		if rs, _ := reopened.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("H05 late-dedup emitted duplicate attempt/mutation: %+v", rs)
		}
	})

	// Paired test leg 5 (symmetric receiver store loss): losing receiver.json while host.json survives
	// and calling SetReceiverDedup(true) CANNOT silently reinstate full-interval dedup coverage or allow ProvenAbsent.
	t.Run("MissingOrReplacedReceiverCannotReinstateDedup", func(t *testing.T) {
		cfg := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "recv_h05_lost.json"),
		}
		host := openFreshHost(t, h, cfg)
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host.Stop(ctx) }()
		if err := host.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		authorizeHost(host)
		_, _ = host.InjectFact(ctx, initialFact(false))
		_, _ = host.DrivePass(ctx)
		_, _ = host.InjectFact(ctx, correctedFact("1", 2, false))
		_, _ = host.DrivePass(ctx)
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
			t.Fatal(err)
		}
		before := host.StateSnapshot().Slots["review_alpha"]
		if rsPre, _ := host.ReceiverStats(); rsPre.SendAttempts != 1 || rsPre.ReceiverChanges != 1 {
			t.Fatalf("H05 lost-receiver setup mismatch: rs=%+v", rsPre)
		}
		host.CrashStop()

		if err := os.Remove(cfg.ReceiverPath); err != nil {
			t.Fatalf("remove receiver.json: %v", err)
		}
		cfg.TakeoverAfterCrash = true
		reopened, err := h.ReopenHost(t, cfg)
		if err != nil {
			t.Fatalf("H05 lost-receiver reopen: %v", err)
		}
		if err := reopened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Stop(ctx) }()
		authorizeHost(reopened)

		if err := reopened.SetReceiverDedup(true); err != nil {
			t.Fatalf("SetReceiverDedup(true) on replaced receiver: %v", err)
		}
		dec, err := reopened.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, reopened.CurrentFence())
		if err != nil || dec.State.Status != obligation.StatusHeld || dec.State.OperationID != before.OperationID || dec.State.Held != 1 {
			t.Fatalf("H05 lost-receiver Uncertain retry did not hold cleanly: err=%v dec=%+v", err, dec)
		}
		if rsPost, _ := reopened.ReceiverStats(); rsPost.SendAttempts != 0 || rsPost.ReceiverChanges != 0 {
			t.Fatalf("H05 replaced receiver reinstated dedup and emitted send: rs=%+v", rsPost)
		}
		if _, err := reopened.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-lost-recv", true, reopened.CurrentFence()); !errors.Is(err, errMissingReceiverState) {
			t.Fatalf("H05 lost-receiver ProvenAbsent err=%v, want errMissingReceiverState", err)
		}
		if rsPost2, _ := reopened.ReceiverStats(); rsPost2.SendAttempts != 0 || rsPost2.ReceiverChanges != 0 || reopened.StateSnapshot().Budget.Held != 1 {
			t.Fatalf("H05 lost-receiver ProvenAbsent mutated receiver/hold: rs=%+v budget=%+v", rsPost2, reopened.StateSnapshot().Budget)
		}
	})

	// Paired test leg 6: Default first send WITHOUT dedup MUST pin receiver StoreID before I/O so
	// lost/replaced receiver stores fail closed on RecoverSlot(ProvenAbsent), and replacing at OnBeforeRetryIO
	// after verified absence check fails closed without touching the replacement store.
	t.Run("WithoutDedupPinnedReceiverBlocksLostReplacedAndRetrySwap", func(t *testing.T) {
		for _, mode := range []string{"removed", "replaced"} {
			t.Run(mode, func(t *testing.T) {
				cfg := LifecycleConfig{
					Scope:        TwoReviewScope(mater.Obligation),
					Dir:          t.TempDir(),
					ReceiverPath: filepath.Join(t.TempDir(), "recv_h05_nodedup_"+mode+".json"),
				}
				host := openFreshHost(t, h, cfg)
				if err := host.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = host.Stop(ctx) }()
				authorizeHost(host)
				_, _ = host.InjectFact(ctx, initialFact(false))
				_, _ = host.DrivePass(ctx)
				_, _ = host.InjectFact(ctx, correctedFact("1", 2, false))
				_, _ = host.DrivePass(ctx)
				// Default ClaimAndSend WITHOUT dedup (DedupEnabled == false) mutates receiver store once.
				if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
					t.Fatal(err)
				}
				if rsPre, _ := host.ReceiverStats(); rsPre.SendAttempts != 1 || rsPre.ReceiverChanges != 1 {
					t.Fatalf("H05 non-dedup %s setup mismatch: rs=%+v", mode, rsPre)
				}
				host.CrashStop()

				if err := os.Remove(cfg.ReceiverPath); err != nil {
					t.Fatalf("remove receiver.json: %v", err)
				}
				if mode == "replaced" {
					repRaw, _ := json.Marshal(receiverDisk{
						StoreID:        "replacement-store-" + mode,
						AppliedOps:     map[string]int64{},
						OpDedupCovered: map[string]bool{},
					})
					if _, err := durable.ReplaceFile(cfg.ReceiverPath, repRaw, durable.Options{Perm: 0o600}); err != nil {
						t.Fatal(err)
					}
				}
				cfg.TakeoverAfterCrash = true
				reopened, err := h.ReopenHost(t, cfg)
				if err != nil {
					t.Fatalf("H05 non-dedup %s reopen: %v", mode, err)
				}
				if err := reopened.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reopened.Stop(ctx) }()
				authorizeHost(reopened)

				if _, err := reopened.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-replacement-"+mode, true, reopened.CurrentFence()); !errors.Is(err, errMissingReceiverState) {
					t.Fatalf("H05 non-dedup %s ProvenAbsent err=%v, want errMissingReceiverState", mode, err)
				}
				if mode == "removed" {
					if _, statErr := os.Stat(cfg.ReceiverPath); !errors.Is(statErr, os.ErrNotExist) {
						t.Fatalf("H05 non-dedup removed receiver.json was recreated: statErr=%v", statErr)
					}
				} else {
					if rsPost, _ := reopened.ReceiverStats(); rsPost.SendAttempts != 0 || rsPost.ReceiverChanges != 0 {
						t.Fatalf("H05 non-dedup replaced receiver mutated: rs=%+v", rsPost)
					}
				}
				if reopened.StateSnapshot().Budget.Held != 1 || reopened.StateSnapshot().Slots["review_alpha"].HoldReleased {
					t.Fatalf("H05 non-dedup %s released/lost hold: snap=%+v", mode, reopened.StateSnapshot())
				}
			})
		}

		t.Run("ReplacementDuringAbsenceRetryOnBeforeRetryIO", func(t *testing.T) {
			cfg := LifecycleConfig{
				Scope:        TwoReviewScope(mater.Obligation),
				Dir:          t.TempDir(),
				ReceiverPath: filepath.Join(t.TempDir(), "recv_h05_retry_swap.json"),
			}
			host := openFreshHost(t, h, cfg)
			if err := host.Start(ctx); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = host.Stop(ctx) }()
			authorizeHost(host)
			_, _ = host.InjectFact(ctx, initialFact(false))
			_, _ = host.DrivePass(ctx)
			_, _ = host.InjectFact(ctx, correctedFact("1", 2, false))
			_, _ = host.DrivePass(ctx)
			host.SetFault(LifecycleFault{SkipReceiverIO: true})
			if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
				t.Fatal(err)
			}
			host.SetFault(LifecycleFault{
				OnBeforeRetryIO: func() {
					repRaw, _ := json.Marshal(receiverDisk{
						StoreID:        "swapped-at-retry-io",
						AppliedOps:     map[string]int64{},
						OpDedupCovered: map[string]bool{},
					})
					_, _ = durable.ReplaceFile(cfg.ReceiverPath, repRaw, durable.Options{Perm: 0o600})
				},
			})
			dec, err := host.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-preio-absent", true, host.CurrentFence())
			if !errors.Is(err, errMissingReceiverState) || dec.State.Status != obligation.StatusHeld {
				t.Fatalf("H05 OnBeforeRetryIO swap expected errMissingReceiverState + StatusHeld, got err=%v dec=%+v", err, dec)
			}
			if rsSwap, _ := host.ReceiverStats(); rsSwap.SendAttempts != 0 || rsSwap.ReceiverChanges != 0 || host.StateSnapshot().Budget.Held != 1 {
				t.Fatalf("H05 OnBeforeRetryIO swap mutated replacement store or dropped hold: rs=%+v budget=%+v", rsSwap, host.StateSnapshot().Budget)
			}
		})
	})
}

func runH06(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// 1. Revoked right blocks claim, and late applied receipt settles from sending, observing, and held
	// without restoring authority or republishing old views.
	for _, tc := range []struct {
		name       string
		openLookup effect.Lookup // empty => stay in StatusSending
		wantStatus obligation.Status
	}{
		{"FromSendingAfterRevocation", "", obligation.StatusSending},
		{"FromObservingAfterRevocation", effect.Pending, obligation.StatusObserving},
		{"FromHeldAfterRevocation", effect.Uncertain, obligation.StatusHeld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := setupPlannedAlphaHost(t, h, ctx, false)
			defer func() { _ = host.Stop(ctx) }()
			host.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
			if host.InspectView("alpha_check").Current {
				t.Fatal("H06 revoked view remained readable")
			}
			if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
				t.Fatalf("H06 revoked claim allowed: err=%v", err)
			}
			authorizeHost(host)
			if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
				t.Fatal(err)
			}
			if tc.openLookup != "" {
				if decOpen, err := host.RecoverSlot(ctx, "review_alpha", tc.openLookup, "", false, host.CurrentFence()); err != nil || decOpen.State.Status != tc.wantStatus {
					t.Fatalf("H06 move to %s failed: err=%v dec=%+v", tc.wantStatus, err, decOpen)
				}
			}
			opID := host.StateSnapshot().Slots["review_alpha"].OperationID
			host.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
			dec, err := host.InjectReceipt(ctx, ReceiptInput{
				SlotName: "review_alpha", OperationID: opID, Applied: true,
				ReceiptID: "rcpt-h06-" + tc.name, Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
				Digest: "sha256:h06-" + tc.name, CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
			})
			if err != nil || dec.State.Status != obligation.StatusApplied || dec.AuthorityRestored {
				t.Fatalf("H06 late receipt (%s): err=%v dec=%+v", tc.name, err, dec)
			}
			if host.InspectView("alpha_check").Current {
				t.Fatalf("H06 late receipt (%s) restored old view readability", tc.name)
			}
			snap := host.StateSnapshot()
			rs, _ := host.ReceiverStats()
			if rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || snap.SettlementCount != 1 || snap.Budget.Spent != 1 || snap.Budget.Held != 0 {
				t.Fatalf("H06 accounting/send mismatch (%s): rs=%+v settlements=%d budget=%+v", tc.name, rs, snap.SettlementCount, snap.Budget)
			}
		})
	}

	// 2. Expire evidence (SourceExpired follow-up pass), verify claim/retry/IO refusal BEFORE and AFTER
	// processing with dedup ON, rights valid, and fresh fences while preserving beta and allowing late receipt.
	t.Run("ExpiredEvidenceThenLateReceipt", func(t *testing.T) {
		host := setupPlannedAlphaHost(t, h, ctx, true)
		defer func() { _ = host.Stop(ctx) }()
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
			t.Fatal(err)
		}
		opID := host.StateSnapshot().Slots["review_alpha"].OperationID

		// Expire alpha evidence at revision 3 BEFORE DrivePass, keeping rights valid and dedup ON.
		expRes, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer",
			RequestID:  "expire-alpha",
			FollowUp:   true,
			Updates:    []FactUpdate{{SourceID: "alpha", Revision: 3, Status: kernel.SourceExpired}},
			Signal:     false,
		})
		if err != nil || !expRes.Accepted {
			t.Fatalf("H06 expire alpha intake failed: res=%+v err=%v", expRes, err)
		}
		for _, id := range []string{"alpha_view", "alpha_ready", "alpha_check"} {
			if host.InspectView(id).Current {
				t.Fatalf("H06 pre-pass expired view %s remained readable", id)
			}
		}
		if !host.InspectView("beta_check").Current {
			t.Fatal("H06 unrelated beta view became unreadable before pass")
		}
		if decRec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence()); err != nil || decRec.State.Status != obligation.StatusHeld || decRec.Disposition != effect.Hold {
			t.Fatalf("H06 pre-pass expired RecoverSlot(Uncertain) did not hold: err=%v dec=%+v", err, decRec)
		}
		if rs, _ := host.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("H06 pre-pass expired retry emitted extra send: rs=%+v", rs)
		}

		// Process expiry pass and confirm retry remains barred even with fresh fence and valid rights.
		if ok, err := host.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("H06 expire alpha pass failed: ok=%v err=%v", ok, err)
		}
		for _, id := range []string{"alpha_view", "alpha_ready", "alpha_check"} {
			if host.InspectView(id).Current {
				t.Fatalf("H06 expired view %s remained readable", id)
			}
		}
		if !host.InspectView("beta_check").Current {
			t.Fatal("H06 unrelated beta view became unreadable after alpha expiry")
		}
		if decRec2, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence()); err != nil || decRec2.State.Status != obligation.StatusHeld || decRec2.Disposition != effect.Hold {
			t.Fatalf("H06 post-pass expired RecoverSlot(Uncertain) did not stay held: err=%v dec=%+v", err, decRec2)
		}
		if rs, _ := host.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("H06 post-pass expired retry emitted extra send: rs=%+v", rs)
		}

		dec, err := host.InjectReceipt(ctx, ReceiptInput{
			SlotName: "review_alpha", OperationID: opID, Applied: true,
			ReceiptID: "rcpt-h06-expired", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
			Digest: "sha256:h06-expired", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		})
		if err != nil || dec.State.Status != obligation.StatusApplied || dec.AuthorityRestored {
			t.Fatalf("H06 expired late receipt: err=%v dec=%+v", err, dec)
		}
		if host.InspectView("alpha_check").Current {
			t.Fatal("H06 late receipt restored expired alpha view")
		}
		snap := host.StateSnapshot()
		rs, _ := host.ReceiverStats()
		if rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || snap.SettlementCount != 1 || snap.Budget.Spent != 1 || snap.Budget.Held != 0 {
			t.Fatalf("H06 expired accounting/send mismatch: rs=%+v settlements=%d budget=%+v", rs, snap.SettlementCount, snap.Budget)
		}
	})

	t.Run("ExpiredInputRefusesClaimRetryIOAndPreservesBeta", func(t *testing.T) {
		// Claim refusal before and after processing while independent beta stays readable and executable.
		hostClaim := openFreshHost(t, h, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation)})
		if err := hostClaim.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hostClaim.Stop(ctx) }()
		if err := hostClaim.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		authorizeHost(hostClaim)
		if _, err := hostClaim.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "both-active", RequestSource: "alpha",
			Updates: []FactUpdate{
				{SourceID: "alpha", Revision: 1, Value: "1"},
				{SourceID: "beta", Revision: 1, Value: "1"},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if ok, err := hostClaim.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("H06 both-active drive failed: ok=%v err=%v", ok, err)
		}
		if _, err := hostClaim.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "expire-alpha-claim", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Status: kernel.SourceExpired}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := hostClaim.ClaimAndSend(ctx, "review_alpha", 1, hostClaim.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("H06 pre-pass expired claim err=%v, want ErrGateRejected", err)
		}
		if rs, _ := hostClaim.ReceiverStats(); rs.SendAttempts != 0 || rs.ReceiverChanges != 0 || hostClaim.StateSnapshot().Budget.Held != 0 {
			t.Fatalf("H06 pre-pass expired claim left side effects: rs=%+v budget=%+v", rs, hostClaim.StateSnapshot().Budget)
		}
		if !hostClaim.InspectView("beta_check").Current {
			t.Fatal("H06 beta_check lost readability before alpha expiry pass")
		}
		if ok, err := hostClaim.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("H06 expire-alpha-claim drive failed: ok=%v err=%v", ok, err)
		}
		if _, err := hostClaim.ClaimAndSend(ctx, "review_alpha", 1, hostClaim.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("H06 post-pass expired claim err=%v, want ErrGateRejected", err)
		}
		if !hostClaim.InspectView("beta_check").Current {
			t.Fatal("H06 beta_check lost readability after alpha expiry pass")
		}
		if _, err := hostClaim.ClaimAndSend(ctx, "review_beta", 1, hostClaim.CurrentFence()); err != nil {
			t.Fatalf("H06 unaffected beta claim failed: %v", err)
		}
		opBeta := hostClaim.StateSnapshot().Slots["review_beta"].OperationID
		if decB, err := hostClaim.InjectReceipt(ctx, ReceiptInput{
			SlotName: "review_beta", OperationID: opBeta, Applied: true,
			ReceiptID: "rcpt-h06-beta", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
			Digest: "sha256:h06-beta", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		}); err != nil || decB.State.Status != obligation.StatusApplied {
			t.Fatalf("H06 beta settlement failed: err=%v dec=%+v", err, decB)
		}
		if rs, _ := hostClaim.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || hostClaim.StateSnapshot().Budget.Spent != 1 || hostClaim.StateSnapshot().Budget.Held != 0 {
			t.Fatalf("H06 post-beta accounting mismatch: rs=%+v budget=%+v", rs, hostClaim.StateSnapshot().Budget)
		}

		// Expiry injected at OnBeforeSendIO must fail closed at receiver I/O with 0 sends.
		hostSendIO := setupPlannedAlphaHost(t, h, ctx, true)
		defer func() { _ = hostSendIO.Stop(ctx) }()
		hostSendIO.SetFault(LifecycleFault{
			OnBeforeSendIO: func() {
				_, _ = hostSendIO.InjectFact(ctx, FactInput{
					AuthSource: "observer", RequestID: "expire-before-send-io", FollowUp: true,
					Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Status: kernel.SourceExpired}},
				})
			},
		})
		if _, err := hostSendIO.ClaimAndSend(ctx, "review_alpha", 1, hostSendIO.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("H06 OnBeforeSendIO expiry err=%v, want ErrGateRejected", err)
		}
		if rs, _ := hostSendIO.ReceiverStats(); rs.SendAttempts != 0 || rs.ReceiverChanges != 0 {
			t.Fatalf("H06 OnBeforeSendIO expiry mutated receiver: rs=%+v", rs)
		}

		// Expiry injected at OnBeforeRetryIO with dedup ON must fail closed at receiver I/O with 0 extra sends,
		// while permitting late settlement of the initial send.
		hostRetryIO := setupPlannedAlphaHost(t, h, ctx, true)
		defer func() { _ = hostRetryIO.Stop(ctx) }()
		if _, err := hostRetryIO.ClaimAndSend(ctx, "review_alpha", 1, hostRetryIO.CurrentFence()); err != nil {
			t.Fatal(err)
		}
		opRetry := hostRetryIO.StateSnapshot().Slots["review_alpha"].OperationID
		hostRetryIO.SetFault(LifecycleFault{
			OnBeforeRetryIO: func() {
				_, _ = hostRetryIO.InjectFact(ctx, FactInput{
					AuthSource: "observer", RequestID: "expire-before-retry-io", FollowUp: true,
					Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Status: kernel.SourceExpired}},
				})
			},
		})
		if _, err := hostRetryIO.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, hostRetryIO.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("H06 OnBeforeRetryIO expiry err=%v, want ErrGateRejected", err)
		}
		if rs, _ := hostRetryIO.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("H06 OnBeforeRetryIO expiry emitted second send: rs=%+v", rs)
		}
		if decLate, err := hostRetryIO.InjectReceipt(ctx, ReceiptInput{
			SlotName: "review_alpha", OperationID: opRetry, Applied: true,
			ReceiptID: "rcpt-h06-retryio-late", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
			Digest: "sha256:h06-retryio-late", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		}); err != nil || decLate.State.Status != obligation.StatusApplied {
			t.Fatalf("H06 late receipt after OnBeforeRetryIO expiry failed: err=%v dec=%+v", err, decLate)
		}
	})

	// 3. Reject conflicting same-rev updates, revision rollbacks, and duplicate source IDs atomically
	// before pass, after pass, and across reopen, and enforce content-bound SlotSupport on claim and retry.
	t.Run("ConflictingUpdatesRollbackDupIDsAndContentFence", func(t *testing.T) {
		cfg := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "recv_h06_conflict.json"),
		}
		host := openFreshHost(t, h, cfg)
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host.Stop(ctx) }()
		if err := host.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		authorizeHost(host)

		if res, err := host.InjectFact(ctx, initialFact(false)); err != nil || !res.Accepted {
			t.Fatalf("init inject failed: res=%+v err=%v", res, err)
		}
		if ok, err := host.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("init drive failed: ok=%v err=%v", ok, err)
		}
		if res, err := host.InjectFact(ctx, correctedFact("1", 2, false)); err != nil || !res.Accepted {
			t.Fatalf("corrected inject failed: res=%+v err=%v", res, err)
		}
		// Conflicting same-rev update on a fresh request key MUST fail before DrivePass without overwriting rev 2 "1".
		if resConf, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "conflict-rev2-prepass", RequestSource: "alpha",
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "0"}},
		}); err == nil || resConf.Accepted || resConf.Verdict != mater.ReplayConflict || !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("pre-pass conflicting same-rev accepted: res=%+v err=%v", resConf, err)
		}
		if ok, err := host.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("corrected drive failed: ok=%v err=%v", ok, err)
		}
		// Atomic multi-source conflict: valid beta rev2 + conflicting alpha rev2 MUST leave beta untouched at rev1.
		if resAtomic, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "atomic-multi-conflict", FollowUp: true,
			Updates: []FactUpdate{
				{SourceID: "beta", Revision: 2, Value: "0"},
				{SourceID: "alpha", Revision: 2, Value: "0"},
			},
		}); err == nil || resAtomic.Accepted || !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("atomic conflicting multi-update accepted: res=%+v err=%v", resAtomic, err)
		}
		// Duplicate SourceID in one request MUST fail atomically.
		if resDup, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "dup-source-ids", FollowUp: true,
			Updates: []FactUpdate{
				{SourceID: "beta", Revision: 2, Value: "0"},
				{SourceID: "beta", Revision: 3, Value: "0"},
			},
		}); err == nil || resDup.Accepted || !errors.Is(err, kernel.ErrInvalidInput) {
			t.Fatalf("duplicate SourceID update accepted: res=%+v err=%v", resDup, err)
		}
		// Prove beta was never mutated to rev 2 by the failed atomic multi-update above: clean beta@2 now succeeds.
		if resBeta2, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "beta-rev2-after-failed-atomic", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "beta", Revision: 2, Value: "0"}},
		}); err != nil || !resBeta2.Accepted {
			t.Fatalf("clean beta@2 failed after rejected atomic conflict (partial intake leaked): res=%+v err=%v", resBeta2, err)
		}
		if ok, err := host.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("beta@2 drive failed: ok=%v err=%v", ok, err)
		}
		// Original valid review_alpha remains cleanly claimable once.
		if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
			t.Fatalf("claim valid review_alpha after rejected conflicts failed: %v", err)
		}

		// Queue expiry rev 3 (Signal: false), then attempt rollback rev 2 before DrivePass -> rejected; retry blocked pre/post reopen.
		if resExp, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "expire-rev3-queued", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Status: kernel.SourceExpired}},
		}); err != nil || !resExp.Accepted {
			t.Fatalf("queued expiry rev3 failed: res=%+v err=%v", resExp, err)
		}
		if resBack, err := host.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "rollback-rev2-prepass", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
		}); err == nil || resBack.Accepted || !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("pre-pass rollback rev2 after queued rev3 accepted: res=%+v err=%v", resBack, err)
		}
		if decRec, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence()); err != nil || decRec.State.Status != obligation.StatusHeld {
			t.Fatalf("retry after rejected rollback did not stay held: err=%v dec=%+v", err, decRec)
		}
		host.CrashStop()

		cfg.TakeoverAfterCrash = true
		reopened, err := h.ReopenHost(t, cfg)
		if err != nil {
			t.Fatalf("reopen after queued expiry + rejected rollback: %v", err)
		}
		if err := reopened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reopened.Stop(ctx) }()
		authorizeHost(reopened)
		if resBack2, err := reopened.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "rollback-rev2-postreopen", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
		}); err == nil || resBack2.Accepted || !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("post-reopen rollback accepted: res=%+v err=%v", resBack2, err)
		}
		if resSame3, err := reopened.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "conflict-rev3-postreopen", FollowUp: true,
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Value: "1"}},
		}); err == nil || resSame3.Accepted || !errors.Is(err, kernel.ErrSourceConflict) {
			t.Fatalf("post-reopen same-rev conflict over rev3 expiry accepted: res=%+v err=%v", resSame3, err)
		}
		if decRec2, err := reopened.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, reopened.CurrentFence()); err != nil || decRec2.State.Status != obligation.StatusHeld {
			t.Fatalf("post-reopen retry did not remain held: err=%v dec=%+v", err, decRec2)
		}
		if rs, _ := reopened.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 {
			t.Fatalf("rollback/reopen leaked duplicate send: rs=%+v", rs)
		}

		// Helper mutating host.json live source bytes while preserving matching revision and valid status
		// to prove SlotSupport content-digest binding blocks ClaimAndSend and dedup RecoverSlot across reopen.
		tamperAlphaLiveBytesSameRev := func(t *testing.T, dir string) {
			t.Helper()
			p := filepath.Join(dir, "host.json")
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			srcs := m["sources"].(map[string]any)
			alpha := srcs["alpha"].(map[string]any)
			alpha["value"] = "0"
			out, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := durable.ReplaceFile(p, out, durable.Options{Perm: 0o600}); err != nil {
				t.Fatal(err)
			}
		}

		// Content-bound ClaimAndSend refusal at matching revision 2 across reopen.
		cfgClaim := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "recv_content_claim.json"),
		}
		hClaim := openFreshHost(t, h, cfgClaim)
		if err := hClaim.Start(ctx); err != nil {
			t.Fatal(err)
		}
		authorizeHost(hClaim)
		_, _ = hClaim.InjectFact(ctx, initialFact(false))
		_, _ = hClaim.DrivePass(ctx)
		_, _ = hClaim.InjectFact(ctx, correctedFact("1", 2, false))
		_, _ = hClaim.DrivePass(ctx)
		if err := hClaim.Stop(ctx); err != nil {
			t.Fatal(err)
		}
		tamperAlphaLiveBytesSameRev(t, cfgClaim.Dir)
		hClaim2, err := h.ReopenHost(t, cfgClaim)
		if err != nil {
			t.Fatal(err)
		}
		if err := hClaim2.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hClaim2.Stop(ctx) }()
		authorizeHost(hClaim2)
		if _, err := hClaim2.ClaimAndSend(ctx, "review_alpha", 1, hClaim2.CurrentFence()); !errors.Is(err, obligation.ErrGateRejected) {
			t.Fatalf("content-mismatch same-rev claim err=%v, want ErrGateRejected", err)
		}
		if rsC, _ := hClaim2.ReceiverStats(); rsC.SendAttempts != 0 || rsC.ReceiverChanges != 0 || hClaim2.StateSnapshot().Budget.Held != 0 {
			t.Fatalf("content-mismatch claim mutated receiver/hold: rs=%+v budget=%+v", rsC, hClaim2.StateSnapshot().Budget)
		}

		// Content-bound RecoverSlot refusal with dedup ON across crash/reopen, still allowing late receipt settlement.
		cfgRetry := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "recv_content_retry.json"),
		}
		hRetry := openFreshHost(t, h, cfgRetry)
		if err := hRetry.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := hRetry.SetReceiverDedup(true); err != nil {
			t.Fatal(err)
		}
		authorizeHost(hRetry)
		_, _ = hRetry.InjectFact(ctx, initialFact(false))
		_, _ = hRetry.DrivePass(ctx)
		_, _ = hRetry.InjectFact(ctx, correctedFact("1", 2, false))
		_, _ = hRetry.DrivePass(ctx)
		if _, err := hRetry.ClaimAndSend(ctx, "review_alpha", 1, hRetry.CurrentFence()); err != nil {
			t.Fatal(err)
		}
		opContent := hRetry.StateSnapshot().Slots["review_alpha"].OperationID
		hRetry.CrashStop()
		tamperAlphaLiveBytesSameRev(t, cfgRetry.Dir)
		cfgRetry.TakeoverAfterCrash = true
		hRetry2, err := h.ReopenHost(t, cfgRetry)
		if err != nil {
			t.Fatal(err)
		}
		if err := hRetry2.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hRetry2.Stop(ctx) }()
		authorizeHost(hRetry2)
		if decContent, err := hRetry2.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, hRetry2.CurrentFence()); err != nil || decContent.State.Status != obligation.StatusHeld {
			t.Fatalf("content-mismatch same-rev retry did not hold: err=%v dec=%+v", err, decContent)
		}
		if rsR, _ := hRetry2.ReceiverStats(); rsR.SendAttempts != 1 || rsR.ReceiverChanges != 1 {
			t.Fatalf("content-mismatch retry emitted second send: rs=%+v", rsR)
		}
		if decFin, err := hRetry2.InjectReceipt(ctx, ReceiptInput{
			SlotName: "review_alpha", OperationID: opContent, Applied: true,
			ReceiptID: "rcpt-h06-content-late", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
			Digest: "sha256:h06-content-late", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		}); err != nil || decFin.State.Status != obligation.StatusApplied {
			t.Fatalf("late receipt after content-mismatch retry block failed: err=%v dec=%+v", err, decFin)
		}
		if snapFin := hRetry2.StateSnapshot(); snapFin.Budget.Spent != 1 || snapFin.Budget.Held != 0 {
			t.Fatalf("late receipt accounting mismatch: %+v", snapFin.Budget)
		}
	})

	// 4. Intake preflight validates the full new kernel.Input vector against latest admitted state
	// without mutating unconsumed backlog or views, so subsequent valid corrections drain cleanly.
	t.Run("InvalidIntakePreflightRefusesWithoutPoisoningQueue", func(t *testing.T) {
		hostUnseeded := openFreshHost(t, h, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation)})
		if err := hostUnseeded.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = hostUnseeded.Stop(ctx) }()
		// Missing beta seed on initial pass must fail preflight without enqueuing.
		if resMissing, err := hostUnseeded.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "missing-beta-seed", RequestSource: "alpha",
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}},
		}); err == nil || resMissing.Accepted {
			t.Fatalf("unseeded missing-beta intake accepted: res=%+v err=%v", resMissing, err)
		}
		if hostUnseeded.StateSnapshot().UnconsumedCount != 0 {
			t.Fatalf("missing-beta intake poisoned unconsumed queue: %+v", hostUnseeded.StateSnapshot())
		}
		if resInit, err := hostUnseeded.InjectFact(ctx, initialFact(false)); err != nil || !resInit.Accepted {
			t.Fatalf("valid initial after rejected unseeded intake failed: res=%+v err=%v", resInit, err)
		}
		if ok, err := hostUnseeded.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("valid initial DrivePass failed: ok=%v err=%v", ok, err)
		}
		// New request key after T01 with RequestSource=alpha and identical rev1 value 0 must fail preflight
		// without incrementing UnconsumedCount or invalidating readable views!
		if resNoChange, err := hostUnseeded.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "new-key-identical-rev1", RequestSource: "alpha",
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}},
		}); err == nil || resNoChange.Accepted {
			t.Fatalf("unchanged rev1 new-key intake accepted: res=%+v err=%v", resNoChange, err)
		}
		// RequestSource outside Changed must fail preflight.
		if resReqOut, err := hostUnseeded.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "req-src-outside-changed", RequestSource: "alpha",
			Updates: []FactUpdate{{SourceID: "beta", Revision: 2, Value: "0"}},
		}); err == nil || resReqOut.Accepted {
			t.Fatalf("request source outside changed intake accepted: res=%+v err=%v", resReqOut, err)
		}
		// Invalid fixture bytes ("2") must fail preflight.
		if resBadBytes, err := hostUnseeded.InjectFact(ctx, FactInput{
			AuthSource: "observer", RequestID: "invalid-fixture-bytes", RequestSource: "alpha",
			Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "2"}},
		}); err == nil || resBadBytes.Accepted {
			t.Fatalf("invalid count_v1 byte intake accepted: res=%+v err=%v", resBadBytes, err)
		}
		if snap := hostUnseeded.StateSnapshot(); snap.UnconsumedCount != 0 || snap.DecisionCount != 1 || !hostUnseeded.InspectView("alpha_check").Current || !hostUnseeded.InspectView("beta_check").Current {
			t.Fatalf("rejected preflight intakes mutated queue/views: snap=%+v alpha=%v beta=%v", snap, hostUnseeded.InspectView("alpha_check").Current, hostUnseeded.InspectView("beta_check").Current)
		}
		// Queue drains cleanly on next valid correction!
		if resCorr, err := hostUnseeded.InjectFact(ctx, correctedFact("1", 2, false)); err != nil || !resCorr.Accepted {
			t.Fatalf("valid correction after rejected preflight intakes failed: res=%+v err=%v", resCorr, err)
		}
		if ok, err := hostUnseeded.DrivePass(ctx); err != nil || !ok {
			t.Fatalf("valid correction DrivePass blocked after rejected preflights: ok=%v err=%v", ok, err)
		}
		if sl := hostUnseeded.StateSnapshot().Slots["review_alpha"]; sl.Status != obligation.StatusPlanned || hostUnseeded.StateSnapshot().DecisionCount != 2 {
			t.Fatalf("valid correction post-preflight state mismatch: slot=%+v decs=%d", sl, hostUnseeded.StateSnapshot().DecisionCount)
		}
	})
}
