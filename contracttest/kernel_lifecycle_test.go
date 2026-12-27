package contracttest_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

func TestKernelGraphSuite(t *testing.T) {
	contracttest.Graph(t, contracttest.GraphHarness{
		Mode: contracttest.ModeReference,
	})
}

func TestKernelLifecycleSuite(t *testing.T) {
	exportDir := os.Getenv("MATER_M06_EXPORT_DIR")
	contracttest.Lifecycle(t, contracttest.LifecycleHarness{
		Mode: contracttest.ModeReference,
		OnTraceExport: func(export contracttest.TraceExport, oracleDiffMD string) {
			if !export.ShadowMatched || len(export.CommittedTrace) != 2 {
				t.Fatalf("unexpected export summary: shadow=%v committed=%d", export.ShadowMatched, len(export.CommittedTrace))
			}
			if exportDir != "" {
				if err := contracttest.ExportLifecycleArtifacts(exportDir, export, oracleDiffMD); err != nil {
					t.Errorf("ExportLifecycleArtifacts: %v", err)
				}
			}
		},
	})
}

func TestKernelLifecycleShadowMode(t *testing.T) {
	contracttest.Lifecycle(t, contracttest.LifecycleHarness{
		Mode: contracttest.ModeShadow,
	})
}

func TestKernelShadowModeReportSchema(t *testing.T) {
	rec := effect.NewShadowRecorder("unmeasured-check")
	if err := rec.Set(effect.CounterAttempts, 0); err != nil {
		t.Fatal(err)
	}
	rep := rec.Report()
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if !strings.Contains(s, `"attempts":0`) {
		t.Fatalf("expected measured zero attempts in %s", s)
	}
	if !strings.Contains(s, `"receiverChanges":null`) {
		t.Fatalf("expected unmeasured receiverChanges as JSON null in %s", s)
	}
	if rep.AllMeasured() {
		t.Fatal("AllMeasured must be false when counters are null")
	}
}

func TestKernelHostInvariantsReopenStagingAndDeepClone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	recv := filepath.Join(t.TempDir(), "r.json")
	scope := contracttest.TwoReviewScope(mater.Obligation)
	cfg := contracttest.LifecycleConfig{Scope: scope, Dir: dir, ReceiverPath: recv}
	host, err := contracttest.OpenReferenceLifecycleHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// Failed persist during InjectFact must leave in-memory state untouched (cannot replay as accepted!).
	host.SetFault(contracttest.LifecycleFault{FailNextPersist: true})
	if res, err := host.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "initial", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}},
	}); err == nil || res.Accepted {
		t.Fatalf("expected persist failure on InjectFact, got res=%+v err=%v", res, err)
	}
	if host.StateSnapshot().UnconsumedCount != 0 {
		t.Fatal("failed InjectFact leaked into in-memory UnconsumedCount")
	}

	// Retry same request now succeeds as ReplayNew (NOT ReplayIdentical!).
	res, err := host.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "initial", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}},
		Signal:  false,
	})
	if err != nil || !res.Accepted || res.Verdict != mater.ReplayNew {
		t.Fatalf("retry after failed persist: res=%+v err=%v, want ReplayNew", res, err)
	}
	if ok, err := host.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("DrivePass: ok=%v err=%v", ok, err)
	}

	// Deep-clone check: mutating returned snapshot slices/maps must not alias host.
	snap := host.StateSnapshot()
	snap.CommittedTrace[0].Affected[0] = "tampered"
	snap.CommittedTrace[0].Decisions[0] = "tampered"
	snap.CommittedTrace[0].OutputDigests[0] = "tampered"
	snap.AttemptedTrace[0].Affected[0] = "tampered"
	snap.Slots["review_alpha"].Metadata["trigger"] = "tampered"
	logCopy := host.SnapshotLog()
	logCopy[0].Updates[0].Value = "9"
	fresh := host.StateSnapshot()
	if fresh.CommittedTrace[0].Affected[0] == "tampered" ||
		fresh.CommittedTrace[0].Decisions[0] == "tampered" ||
		fresh.CommittedTrace[0].OutputDigests[0] == "tampered" ||
		fresh.AttemptedTrace[0].Affected[0] == "tampered" ||
		fresh.Slots["review_alpha"].Metadata["trigger"] == "tampered" ||
		host.SnapshotLog()[0].Updates[0].Value == "9" {
		t.Fatal("returned snapshot or log aliased internal host state")
	}

	// Stopped host CANNOT send.
	if err := host.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	host.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err == nil {
		t.Fatal("stopped host permitted ClaimAndSend")
	}

	// Scope mismatch on reopen fails closed.
	wrongScopeCfg := cfg
	wrongScopeCfg.Scope.Subject = "other-subject"
	if _, err := contracttest.OpenReferenceLifecycleHost(wrongScopeCfg); err == nil {
		t.Fatal("reopen accepted mismatched scope")
	}

	// Arbitrary unknown host version fails closed even on fresh dir.
	if _, err := contracttest.OpenReferenceLifecycleHost(contracttest.LifecycleConfig{Scope: scope, Dir: t.TempDir(), HostVersion: "arbitrary/v42"}); err == nil {
		t.Fatal("open accepted arbitrary unknown host version")
	}

	// Disagreements counter stays JSON null when not passed (unmeasured).
	rep := host.Report("no-shadow", nil)
	raw, _ := json.Marshal(rep)
	if !strings.Contains(string(raw), `"disagreements":null`) {
		t.Fatalf("expected unmeasured disagreements:null in %s", raw)
	}
}

func TestKernelOwnershipTakeoverAndRunCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	recv := filepath.Join(t.TempDir(), "r.json")
	scope := contracttest.TwoReviewScope(mater.Obligation)
	cfg := contracttest.LifecycleConfig{Scope: scope, Dir: dir, ReceiverPath: recv}

	// 1. Pre-start stale handle A cannot write after B starts and acquires store.
	preA, err := contracttest.OpenReferenceLifecycleHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	preB, err := contracttest.OpenReferenceLifecycleHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := preB.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := preA.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "stale-pre", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}},
	}); err == nil || res.Accepted {
		t.Fatalf("pre-start stale handle preA mutated store owned by preB: res=%+v err=%v", res, err)
	}
	// Failed Start on preA followed by repeated Stop / CrashStop must never block or error-hang.
	if err := preA.Start(ctx); err == nil {
		t.Fatal("expected preA Start to fail while preB active")
	}
	_ = preA.Stop(ctx)
	if err := preA.Stop(ctx); err != nil {
		t.Fatalf("repeated Stop after failed Start returned err=%v", err)
	}
	preA.CrashStop()

	// Drive and send a slot on preB, CrashStop preB, open B2 with TakeoverAfterCrash & settle!
	preB.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
	_, _ = preB.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "init-take", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true,
	})
	if _, err := preB.DrivePass(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := preB.ClaimAndSend(ctx, "review_alpha", 1, preB.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	opID := preB.StateSnapshot().Slots["review_alpha"].OperationID
	preB.CrashStop()

	cfgB2 := cfg
	cfgB2.TakeoverAfterCrash = true
	hostB2, err := contracttest.ReopenReferenceLifecycleHost(cfgB2)
	if err != nil {
		t.Fatal(err)
	}
	if err := hostB2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hostB2.Stop(ctx) }()
	if _, err := hostB2.InjectReceipt(ctx, contracttest.ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: true,
		ReceiptID: "r-take", Issuer: contracttest.ReferenceReceiverIssuer, ExpectedIssuer: contracttest.ReferenceReceiverIssuer,
		Digest: "d-take", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); err != nil {
		t.Fatalf("hostB2 settle failed: %v", err)
	}

	// 2. Stale crashed handle preB CANNOT overwrite settled hostB2 via RecoverSlot, InjectFact, or InjectReceipt!
	if _, err := preB.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, preB.CurrentFence()); err == nil {
		t.Fatal("stale crashed preB RecoverSlot(Uncertain) succeeded over settled hostB2")
	}
	if _, err := preB.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "stale-fact", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
	}); err == nil {
		t.Fatal("stale crashed preB InjectFact succeeded over settled hostB2")
	}
	if _, err := preB.InjectReceipt(ctx, contracttest.ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: false,
		ReceiptID: "r-stale", Issuer: contracttest.ReferenceReceiverIssuer, ExpectedIssuer: contracttest.ReferenceReceiverIssuer,
		Digest: "d-stale", CostKnown: true, Cost: 0, Verified: true, Acceptance: obligation.AcceptanceDeclined,
	}); err == nil {
		t.Fatal("stale crashed preB InjectReceipt succeeded over settled hostB2")
	}
	if err := hostB2.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	hostB3, err := contracttest.ReopenReferenceLifecycleHost(cfg)
	if err != nil {
		t.Fatalf("reopen after stale probes failed: %v", err)
	}
	if sl := hostB3.StateSnapshot().Slots["review_alpha"]; sl.Status != obligation.StatusApplied || sl.Held != 0 || hostB3.StateSnapshot().Budget.Spent != 1 {
		t.Fatalf("stale handle corrupted persisted settled state: slot=%+v budget=%+v", sl, hostB3.StateSnapshot().Budget)
	}

	// 3. Run error consumed by DrivePass followed by repeated Stop() and CrashStop() must never block.
	errHost, err := contracttest.OpenReferenceLifecycleHost(contracttest.LifecycleConfig{
		Scope: scope, Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r_err.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := errHost.Start(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = errHost.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "err-pass", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}},
	})
	errHost.SetFault(contracttest.LifecycleFault{LoseCommitReply: true})
	if _, derr := errHost.DrivePass(ctx); derr == nil {
		t.Fatal("expected LoseCommitReply error from DrivePass")
	}
	_ = errHost.Stop(ctx)
	if err := errHost.Stop(ctx); err != nil {
		t.Fatalf("second Stop after run error returned err=%v", err)
	}
	errHost.CrashStop()
	errHost.CrashStop()

	// 4. Two pre-Start handles on same stopped store with outstanding StatusSending duty:
	// A.InjectReceipt settles (WriteGen increments); B.InjectFact and B.RecoverSlot(Uncertain) must fail closed!
	preDir := t.TempDir()
	preRecv := filepath.Join(t.TempDir(), "pre_r.json")
	preCfg := contracttest.LifecycleConfig{Scope: scope, Dir: preDir, ReceiverPath: preRecv}
	seedHost, err := contracttest.OpenReferenceLifecycleHost(preCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := seedHost.Start(ctx); err != nil {
		t.Fatal(err)
	}
	seedHost.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
	_, _ = seedHost.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "seed-op", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true,
	})
	_, _ = seedHost.DrivePass(ctx)
	if _, err := seedHost.ClaimAndSend(ctx, "review_alpha", 1, seedHost.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	seedOp := seedHost.StateSnapshot().Slots["review_alpha"].OperationID
	if err := seedHost.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	pre1, err := contracttest.ReopenReferenceLifecycleHost(preCfg)
	if err != nil {
		t.Fatal(err)
	}
	pre2, err := contracttest.ReopenReferenceLifecycleHost(preCfg)
	if err != nil {
		t.Fatal(err)
	}
	if dec, err := pre1.InjectReceipt(ctx, contracttest.ReceiptInput{
		SlotName: "review_alpha", OperationID: seedOp, Applied: true,
		ReceiptID: "r-pre1", Issuer: contracttest.ReferenceReceiverIssuer, ExpectedIssuer: contracttest.ReferenceReceiverIssuer,
		Digest: "d-pre1", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); err != nil || dec.State.Status != obligation.StatusApplied {
		t.Fatalf("pre1 settle failed: err=%v dec=%+v", err, dec)
	}
	if res, err := pre2.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "pre2-overwrite", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
	}); err == nil || res.Accepted {
		t.Fatalf("stale pre-start handle pre2 InjectFact overwrote settlement: res=%+v err=%v", res, err)
	}
	if _, err := pre2.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, pre2.CurrentFence()); err == nil {
		t.Fatal("stale pre-start handle pre2 RecoverSlot(Uncertain) overwrote settlement")
	}
	verifyPre, err := contracttest.ReopenReferenceLifecycleHost(preCfg)
	if err != nil {
		t.Fatal(err)
	}
	if sl := verifyPre.StateSnapshot().Slots["review_alpha"]; sl.Status != obligation.StatusApplied || verifyPre.StateSnapshot().Budget.Spent != 1 || verifyPre.StateSnapshot().Budget.Held != 0 {
		t.Fatalf("pre1 settlement corrupted by pre2: slot=%+v budget=%+v", sl, verifyPre.StateSnapshot().Budget)
	}

	// 5. Blocked drain/stopping host refuses new InjectFact admission (CONTRACT.md:113),
	//    and pre-opened B before A.UpgradeGraph reloads upgraded program & invalidated beta views!
	upDir := t.TempDir()
	upRecv := filepath.Join(t.TempDir(), "up_r.json")
	upCfg := contracttest.LifecycleConfig{Scope: scope, Dir: upDir, ReceiverPath: upRecv}
	hostUpA, err := contracttest.OpenReferenceLifecycleHost(upCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := hostUpA.Start(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = hostUpA.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "init-up", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true,
	})
	if _, err := hostUpA.DrivePass(ctx); err != nil {
		t.Fatal(err)
	}
	if !hostUpA.InspectView("beta_check").Current {
		t.Fatal("expected beta_check Current before UpgradeGraph")
	}
	// Pre-open B BEFORE A.UpgradeGraph!
	preOpenB, err := contracttest.ReopenReferenceLifecycleHost(upCfg)
	if err != nil {
		t.Fatal(err)
	}
	// Blocking drain closes intake admission (InjectFact refused while stopping).
	drainEntered := make(chan struct{}, 1)
	drainRelease := make(chan struct{})
	hostUpA.SetFault(contracttest.LifecycleFault{DrainEntered: drainEntered, DrainBlockRelease: drainRelease})
	_, _ = hostUpA.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "drain-work", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "0"}}, Signal: true,
	})
	<-drainEntered
	shortStopCtx, shortStopCancel := context.WithCancel(ctx)
	shortStopCancel()
	if err := hostUpA.Stop(shortStopCtx); err == nil {
		t.Fatal("expected Stop to fail on canceled context while draining")
	}
	if res, err := hostUpA.InjectFact(ctx, contracttest.FactInput{
		AuthSource: "observer", RequestID: "admit-while-stopping", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 3, Value: "1"}},
	}); err == nil || res.Accepted {
		t.Fatalf("stopping host admitted new intake: res=%+v err=%v", res, err)
	}
	close(drainRelease)
	if err := hostUpA.Stop(ctx); err != nil {
		t.Fatalf("hostUpA Stop after drain unblock failed: %v", err)
	}

	// Open clean A2, upgrade beta policy + profile version, verify beta_check invalidated immediately,
	// cleanly stop A2, then Start pre-opened B -> B MUST load new PlanDigest!
	hostUpA2, err := contracttest.ReopenReferenceLifecycleHost(upCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := hostUpA2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	newPlanDigest, err := hostUpA2.UpgradeGraph(strings.Repeat("e", 64), "v2-reopen")
	if err != nil {
		t.Fatalf("UpgradeGraph failed: %v", err)
	}
	if hostUpA2.InspectView("beta_check").Current {
		t.Fatal("UpgradeGraph left changed beta_check cached view Current")
	}
	if err := hostUpA2.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := preOpenB.Start(ctx); err != nil {
		t.Fatalf("preOpenB Start after clean A2 Stop failed: %v", err)
	}
	defer func() { _ = preOpenB.Stop(ctx) }()
	if preOpenB.StateSnapshot().PlanDigest != newPlanDigest {
		t.Fatalf("preOpenB acquired lease with stale compiled plan %s, want upgraded %s", preOpenB.StateSnapshot().PlanDigest, newPlanDigest)
	}
}

func TestKernelRaceReceiptBeforeIOAndConcurrentShutdown(t *testing.T) {
	scope := contracttest.TwoReviewScope(mater.Obligation)
	for i := range 8 {
		useCrash := i%2 == 0
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		hostDir := t.TempDir()
		recvPath := filepath.Join(t.TempDir(), "race_r.json")
		host, err := contracttest.OpenReferenceLifecycleHost(contracttest.LifecycleConfig{
			Scope: scope, Dir: hostDir, ReceiverPath: recvPath,
		})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if err := host.Start(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}
		host.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
		_, _ = host.InjectFact(ctx, contracttest.FactInput{
			AuthSource: "observer", RequestID: "initial", RequestSource: "alpha",
			Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true,
		})
		if _, err := host.DrivePass(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}
		_, _ = host.InjectFact(ctx, contracttest.FactInput{
			AuthSource: "observer", RequestID: "corrected", RequestSource: "alpha",
			Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}}, Signal: true,
		})
		if _, err := host.DrivePass(ctx); err != nil {
			cancel()
			t.Fatal(err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce, relOnce sync.Once
		closeRel := func() { relOnce.Do(func() { close(release) }) }
		host.SetFault(contracttest.LifecycleFault{
			OnBeforeSendIO: func() {
				enterOnce.Do(func() { close(entered) })
				<-release
			},
		})
		sendErr := make(chan error, 1)
		go func() {
			_, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence())
			sendErr <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			closeRel()
			cancel()
			t.Fatalf("iter %d timed out waiting for OnBeforeSendIO", i)
		}
		opID := host.StateSnapshot().Slots["review_alpha"].OperationID

		// Deliver terminal receipt BEFORE dispatch so executeReceiverSend enters the refusal path
		// concurrently with CrashStop / Stop under -race.
		if dec, rerr := host.InjectReceipt(ctx, contracttest.ReceiptInput{
			SlotName: "review_alpha", OperationID: opID, Applied: true,
			ReceiptID: "rcpt-race", Issuer: contracttest.ReferenceReceiverIssuer, ExpectedIssuer: contracttest.ReferenceReceiverIssuer,
			Digest: "d-race", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
		}); rerr != nil || dec.State.Status != obligation.StatusApplied {
			closeRel()
			cancel()
			t.Fatalf("iter %d InjectReceipt failed: err=%v dec=%+v", i, rerr, dec)
		}

		goRace := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-goRace
			if useCrash {
				host.CrashStop()
			} else {
				_ = host.Stop(ctx)
			}
		}()
		go func() {
			defer wg.Done()
			<-goRace
			closeRel()
		}()
		close(goRace)
		if err := <-sendErr; err == nil {
			wg.Wait()
			cancel()
			t.Fatalf("iter %d ClaimAndSend unexpectedly succeeded despite receipt-before-IO and concurrent shutdown", i)
		}
		wg.Wait()
		if !useCrash {
			_ = host.Stop(ctx)
		}
		if rs, err := host.ReceiverStats(); err != nil || rs.SendAttempts != 0 || rs.ReceiverChanges != 0 {
			cancel()
			t.Fatalf("iter %d receiver mutated during receipt/shutdown race: rs=%+v err=%v", i, rs, err)
		}
		if snap := host.StateSnapshot(); snap.Budget.Spent != 1 || snap.Budget.Held != 0 {
			cancel()
			t.Fatalf("iter %d accounting mismatch: %+v", i, snap.Budget)
		}
		cancel()
	}
}

// TestKernelSubprocessCrashDurability executes real OS child processes (re-execing
// this test binary), kills strictly the child process started by the test via SIGKILL
// at each exact fault point, and verifies persisted host and receiver state from bytes
// in a fresh instance.
func TestKernelSubprocessCrashDurability(t *testing.T) {
	phases := []string{
		"intake_before_signal_slot",
		"before_commit_slot",
		"after_commit_before_ack",
		"after_mark_sending_before_io",
		"after_mark_sending_before_settle",
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			hostDir := t.TempDir()
			recvPath := filepath.Join(t.TempDir(), "receiver.json")
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestM06CrashChildHelper$")
			cmd.Env = append(os.Environ(),
				"MATER_M06_CRASH_PHASE="+phase,
				"MATER_M06_HOST_DIR="+hostDir,
				"MATER_M06_RECV_PATH="+recvPath,
			)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatalf("start child for %s: %v", phase, err)
			}
			scanner := bufio.NewScanner(stdout)
			var readyLine string
			for scanner.Scan() {
				line := scanner.Text()
				if strings.HasPrefix(line, "CRASH_READY:") {
					readyLine = strings.TrimPrefix(line, "CRASH_READY:")
					break
				}
			}
			if readyLine == "" {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("child for %s exited without emitting CRASH_READY", phase)
			}
			if err := cmd.Process.Kill(); err != nil {
				t.Fatalf("kill child for %s: %v", phase, err)
			}
			_ = cmd.Wait()

			cfg := contracttest.LifecycleConfig{
				Scope:              contracttest.TwoReviewScope(mater.Obligation),
				Dir:                hostDir,
				ReceiverPath:       recvPath,
				TakeoverAfterCrash: true,
			}
			reopened, err := contracttest.ReopenReferenceLifecycleHost(cfg)
			if err != nil {
				t.Fatalf("%s reopen: %v", phase, err)
			}
			snap := reopened.StateSnapshot()
			rs, err := reopened.ReceiverStats()
			if err != nil {
				t.Fatalf("%s receiver stats: %v", phase, err)
			}

			switch phase {
			case "intake_before_signal_slot", "before_commit_slot":
				if snap.UnconsumedCount != 1 || snap.DecisionCount != 1 || len(snap.Slots) != 0 || rs.ReceiverChanges != 0 {
					t.Fatalf("%s post-crash state unexpected: unc=%d decs=%d slots=%d rs=%+v", phase, snap.UnconsumedCount, snap.DecisionCount, len(snap.Slots), rs)
				}
				if err := reopened.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reopened.Stop(ctx) }()
				if _, err := reopened.DrivePass(ctx); err != nil {
					t.Fatalf("%s recovery DrivePass: err=%v", phase, err)
				}
				after := reopened.StateSnapshot()
				sl, ok := after.Slots["review_alpha"]
				if !ok || after.DecisionCount != 2 || len(after.Slots) != 1 || sl.Status != obligation.StatusPlanned || sl.OperationID == "" || after.Budget.Held != 0 {
					t.Fatalf("%s slot recovery mismatch: decs=%d slot=%+v held=%d", phase, after.DecisionCount, sl, after.Budget.Held)
				}

			case "after_commit_before_ack":
				sl, ok := snap.Slots["review_alpha"]
				if !ok || snap.DecisionCount != 2 || sl.Status != obligation.StatusPlanned || snap.Budget.Held != 0 {
					t.Fatalf("%s post-crash state unexpected: decs=%d slot=%+v held=%d", phase, snap.DecisionCount, sl, snap.Budget.Held)
				}
				if err := reopened.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reopened.Stop(ctx) }()
				rep, err := reopened.InjectFact(ctx, contracttest.FactInput{
					AuthSource: "observer", RequestID: "corrected", RequestSource: "alpha",
					Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
				})
				if err != nil || !rep.Committed || rep.Verdict != mater.ReplayIdentical {
					t.Fatalf("%s replay after crash: res=%+v err=%v", phase, rep, err)
				}
				if reopened.StateSnapshot().DecisionCount != 2 {
					t.Fatalf("%s duplicated decision after crash", phase)
				}

			case "after_mark_sending_before_io":
				wantOpID := readyLine
				sl, ok := snap.Slots["review_alpha"]
				if !ok || sl.Status != obligation.StatusSending || sl.OperationID != wantOpID ||
					rs.ReceiverChanges != 0 || rs.SendAttempts != 0 || snap.Budget.Held != 1 || snap.Budget.Spent != 0 {
					t.Fatalf("%s post-crash state unexpected: slot=%+v wantOp=%s rs=%+v budget=%+v", phase, sl, wantOpID, rs, snap.Budget)
				}
				// Explicitly distinguish initialized empty receiver store (store_id pinned before I/O, 0 mutations)
				// from a missing receiver store.
				recvRaw, rerr := os.ReadFile(recvPath)
				if rerr != nil {
					t.Fatalf("%s expected initialized pre-IO receiver.json at %s: %v", phase, recvPath, rerr)
				}
				var rxPre struct {
					StoreID         string           `json:"store_id"`
					SendAttempts    int64            `json:"send_attempts"`
					ReceiverChanges int64            `json:"receiver_changes"`
					AppliedOps      map[string]int64 `json:"applied_ops"`
				}
				if jerr := json.Unmarshal(recvRaw, &rxPre); jerr != nil || rxPre.StoreID == "" || rxPre.SendAttempts != 0 || rxPre.ReceiverChanges != 0 || len(rxPre.AppliedOps) != 0 {
					t.Fatalf("%s initialized pre-IO receiver.json mismatch: raw=%s err=%v", phase, string(recvRaw), jerr)
				}
				if err := reopened.Start(ctx); err != nil {
					t.Fatal(err)
				}
				defer func() { _ = reopened.Stop(ctx) }()
				reopened.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
				// Missing -> hold; empty/unverified ProvenAbsent -> hold; verified nonempty ProvenAbsent -> retry same ID -> SINGLE receiver change (1).
				if dec, err := reopened.RecoverSlot(ctx, "review_alpha", effect.Lookup("missing"), "", false, reopened.CurrentFence()); err != nil || dec.State.Status != obligation.StatusHeld {
					t.Fatalf("%s missing->hold failed: err=%v dec=%+v", phase, err, dec)
				}
				if decUnv, err := reopened.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "", false, reopened.CurrentFence()); err != nil || decUnv.State.Status != obligation.StatusHeld || decUnv.State.Attempt != 1 {
					t.Fatalf("%s unverified proven_absent must stay held: err=%v dec=%+v", phase, err, decUnv)
				}
				if dec, err := reopened.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-crash-preio-absent", true, reopened.CurrentFence()); err != nil || dec.State.Status != obligation.StatusSending || dec.State.OperationID != wantOpID {
					t.Fatalf("%s proven_absent retry failed: err=%v dec=%+v", phase, err, dec)
				}
				afterRS, _ := reopened.ReceiverStats()
				if afterRS.ReceiverChanges != 1 || afterRS.SendAttempts != 1 {
					t.Fatalf("%s expected single receiver change after retry, got %+v", phase, afterRS)
				}

			case "after_mark_sending_before_settle":
				wantOpID := readyLine
				sl, ok := snap.Slots["review_alpha"]
				if !ok || sl.Status != obligation.StatusSending || sl.OperationID != wantOpID ||
					rs.ReceiverChanges != 1 || snap.SettlementCount != 0 || snap.Budget.Held != 1 || snap.Budget.Spent != 0 {
					t.Fatalf("%s post-crash state unexpected: slot=%+v wantOp=%s rs=%+v snap=%+v", phase, sl, wantOpID, rs, snap.Budget)
				}
				dec, err := reopened.InjectReceipt(ctx, contracttest.ReceiptInput{
					SlotName: "review_alpha", OperationID: wantOpID, Applied: true,
					ReceiptID: "rcpt-crash", Issuer: contracttest.ReferenceReceiverIssuer, ExpectedIssuer: contracttest.ReferenceReceiverIssuer,
					Digest: "sha256:crash", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
				})
				if err != nil || dec.State.Status != obligation.StatusApplied {
					t.Fatalf("%s settle after crash: err=%v dec=%+v", phase, err, dec)
				}
				after := reopened.StateSnapshot()
				afterRS, _ := reopened.ReceiverStats()
				if after.Budget.Held != 0 || after.Budget.Spent != 1 || after.SettlementCount != 1 || afterRS.ReceiverChanges != 1 {
					t.Fatalf("%s post-settle mismatch: budget=%+v rs=%+v", phase, after.Budget, afterRS)
				}
			}
		})
	}
}

func TestM06CrashChildHelper(t *testing.T) {
	phase := os.Getenv("MATER_M06_CRASH_PHASE")
	if phase == "" {
		t.Skip("helper subprocess invoked only by TestKernelSubprocessCrashDurability")
	}
	ctx := context.Background()
	cfg := contracttest.LifecycleConfig{
		Scope:        contracttest.TwoReviewScope(mater.Obligation),
		Dir:          os.Getenv("MATER_M06_HOST_DIR"),
		ReceiverPath: os.Getenv("MATER_M06_RECV_PATH"),
	}
	host, err := contracttest.OpenReferenceLifecycleHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	signalReadyAndHang := func(payload string) {
		fmt.Printf("CRASH_READY:%s\n", payload)
		_ = os.Stdout.Sync()
		select {} // wait strictly for parent SIGKILL
	}
	initF := contracttest.FactInput{
		AuthSource: "observer", RequestID: "initial", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 1, Value: "0"}, {SourceID: "beta", Revision: 1, Value: "0"}},
		Signal:  true,
	}
	corrF := contracttest.FactInput{
		AuthSource: "observer", RequestID: "corrected", RequestSource: "alpha",
		Updates: []contracttest.FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}},
		Signal:  true,
	}

	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = host.InjectFact(ctx, initF)
	_, _ = host.DrivePass(ctx)

	switch phase {
	case "intake_before_signal_slot":
		host.SetFault(contracttest.LifecycleFault{
			OnBeforeSignal: func() { signalReadyAndHang("intake_slot") },
		})
		_, _ = host.InjectFact(ctx, corrF)

	case "before_commit_slot":
		host.SetFault(contracttest.LifecycleFault{
			OnBeforeCommit: func() { signalReadyAndHang("before_commit_slot") },
		})
		_, _ = host.InjectFact(ctx, corrF)
		select {}

	case "after_commit_before_ack":
		host.SetFault(contracttest.LifecycleFault{
			OnAfterCommitPreAck: func() { signalReadyAndHang("after_commit") },
		})
		_, _ = host.InjectFact(ctx, corrF)
		select {}

	case "after_mark_sending_before_io":
		_, _ = host.InjectFact(ctx, corrF)
		_, _ = host.DrivePass(ctx)
		host.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
		opID := host.StateSnapshot().Slots["review_alpha"].OperationID
		host.SetFault(contracttest.LifecycleFault{
			OnBeforeSendIO: func() { signalReadyAndHang(opID) },
		})
		_, _ = host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence())
		select {}

	case "after_mark_sending_before_settle":
		_, _ = host.InjectFact(ctx, corrF)
		_, _ = host.DrivePass(ctx)
		host.SetGate(contracttest.GateState{FenceValid: true, LiveGatesValid: true})
		opID := host.StateSnapshot().Slots["review_alpha"].OperationID
		host.SetFault(contracttest.LifecycleFault{
			OnAfterSendPreSettle: func() { signalReadyAndHang(opID) },
		})
		_, _ = host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence())
		select {}
	}
}

type faultInjectingHost struct {
	contracttest.LifecycleHost
	base contracttest.LifecycleFault
}

func (f *faultInjectingHost) SetFault(in contracttest.LifecycleFault) {
	in.DuplicateSendOnRetry = f.base.DuplicateSendOnRetry
	in.BypassInFlightCheck = f.base.BypassInFlightCheck
	in.MutateSlotPayload = f.base.MutateSlotPayload
	in.UnguardedPublish = f.base.UnguardedPublish
	in.RecomputeCleanBranch = f.base.RecomputeCleanBranch
	in.ShadowAllowRetrySend = f.base.ShadowAllowRetrySend
	f.LifecycleHost.SetFault(in)
}

func (f *faultInjectingHost) RecoverSlot(ctx context.Context, slotName string, lookup effect.Lookup, absenceProof string, absenceVerified bool, fence mater.Fence) (obligation.Decision, error) {
	if f.base.ShadowAllowRetrySend {
		return obligation.Decision{Outcome: obligation.OutcomeTransition}, nil
	}
	return f.LifecycleHost.RecoverSlot(ctx, slotName, lookup, absenceProof, absenceVerified, fence)
}

func TestKernelNegativeControls(t *testing.T) {
	cases := []struct {
		name       string
		wantSubstr string
	}{
		{"duplicate_send", "FAIL: TestM06NegativeControlHelper/T01_T08/T06"},
		{"delayed_duplicate_send", "FAIL: TestM06NegativeControlHelper/H04"},
		{"slot_wrong_payload", "FAIL: TestM06NegativeControlHelper/T01_T08/T03"},
		{"unguarded_publish", "FAIL: TestM06NegativeControlHelper/T01_T08/T02"},
		{"disappearing_hold", "FAIL: TestM06NegativeControlHelper/T01_T08/T05"},
		{"stale_branch_recompute", "FAIL: TestM06NegativeControlHelper/T01_T08/T03"},
		{"missing_consumer_lifecycle_hook", "VerifyProjection"},
		{"missing_consumer_graph_hook", "missing required hooks"},
		{"shadow_sends", "ModeShadow: RecoverSlot retry succeeded"},
		{"graph_wrong_digest", "FAIL: TestM06NegativeControlHelper/G01"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestM06NegativeControlHelper$", "-test.v", "-test.failfast")
			cmd.Env = append(os.Environ(), "MATER_M06_NEG_CTRL="+tc.name)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("negative control %s PASSED unexpectedly; harness failed to catch broken double!\n%s", tc.name, out)
			}
			if !strings.Contains(string(out), tc.wantSubstr) {
				t.Fatalf("negative control %s failed, but output lacked %q:\n%s", tc.name, tc.wantSubstr, out)
			}
		})
	}
}

func TestM06NegativeControlHelper(t *testing.T) {
	tc := os.Getenv("MATER_M06_NEG_CTRL")
	if tc == "" {
		t.Skip("helper subprocess invoked only by TestKernelNegativeControls")
	}
	wrap := func(mode contracttest.HarnessMode, base contracttest.LifecycleFault, dropHold bool) contracttest.LifecycleHarness {
		open := func(t *testing.T, cfg contracttest.LifecycleConfig, isReopen bool) (contracttest.LifecycleHost, error) {
			if isReopen && dropHold {
				p := filepath.Join(cfg.Dir, "host.json")
				if raw, err := os.ReadFile(p); err == nil {
					var m map[string]any
					if json.Unmarshal(raw, &m) == nil {
						if b, ok := m["budget"].(map[string]any); ok {
							if hv, _ := b["held"].(float64); hv > 0 {
								b["held"] = 0
								b["holds"] = map[string]any{}
								if out, err := json.Marshal(m); err == nil {
									_, _ = durable.ReplaceFile(p, out, durable.Options{Perm: 0o600})
								}
							}
						}
					}
				}
			}
			var h contracttest.LifecycleHost
			var err error
			if isReopen {
				h, err = contracttest.ReopenReferenceLifecycleHost(cfg)
			} else {
				h, err = contracttest.NewReferenceLifecycleHost(cfg)
			}
			if err != nil {
				return nil, err
			}
			w := &faultInjectingHost{LifecycleHost: h, base: base}
			w.SetFault(contracttest.LifecycleFault{})
			return w, nil
		}
		return contracttest.LifecycleHarness{
			Mode: mode,
			NewHost: func(t *testing.T, cfg contracttest.LifecycleConfig) (contracttest.LifecycleHost, error) {
				return open(t, cfg, false)
			},
			ReopenHost: func(t *testing.T, cfg contracttest.LifecycleConfig) (contracttest.LifecycleHost, error) {
				return open(t, cfg, true)
			},
		}
	}

	switch tc {
	case "duplicate_send":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{DuplicateSendOnRetry: true}, false))
	case "delayed_duplicate_send":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{BypassInFlightCheck: true}, false))
	case "slot_wrong_payload":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{MutateSlotPayload: true}, false))
	case "unguarded_publish":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{UnguardedPublish: true}, false))
	case "disappearing_hold":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{}, true))
	case "stale_branch_recompute":
		contracttest.Lifecycle(t, wrap(contracttest.ModeReference, contracttest.LifecycleFault{RecomputeCleanBranch: true}, false))
	case "missing_consumer_lifecycle_hook":
		contracttest.Lifecycle(t, contracttest.LifecycleHarness{
			Mode: contracttest.ModeConsumer,
			NewHost: func(t *testing.T, cfg contracttest.LifecycleConfig) (contracttest.LifecycleHost, error) {
				return nil, nil
			},
			ReopenHost: func(t *testing.T, cfg contracttest.LifecycleConfig) (contracttest.LifecycleHost, error) {
				return nil, nil
			},
			ClassifyCheckpoint: mater.ClassifyCheckpointRepair,
		})
	case "missing_consumer_graph_hook":
		contracttest.Graph(t, contracttest.GraphHarness{Mode: contracttest.ModeConsumer})
	case "shadow_sends":
		contracttest.Lifecycle(t, wrap(contracttest.ModeShadow, contracttest.LifecycleFault{ShadowAllowRetrySend: true}, false))
	case "graph_wrong_digest":
		contracttest.Graph(t, contracttest.GraphHarness{
			Mode: contracttest.ModeReference,
			Compile: func(spec graph.Spec, lims graph.Limits) (*graph.Plan, error) {
				if len(spec.Nodes) == 2 {
					spec.Nodes[0].Policy = strings.Repeat("c", 64)
				}
				return graph.Compile(spec, lims)
			},
		})
	default:
		t.Fatalf("unknown negative control %q", tc)
	}
}

func BenchmarkKernelDirtyBranches(b *testing.B) {
	scope := contracttest.TwoReviewScope(mater.Projection)
	var calls atomic.Int64
	_, _, prog, err := contracttest.TwoReviewProgram(scope, "v1", func(string) {
		calls.Add(1)
	})
	if err != nil {
		b.Fatal(err)
	}
	mkSrc := func(id string, rev uint64, val string) kernel.SourceEntry {
		bs := []byte(val)
		return kernel.SourceEntry{
			ID: id, Revision: rev, LineageDigest: "lin-" + id, Schema: "count_v1",
			Status: kernel.SourceValid, ContentDigest: kernel.ContentDigest(bs), Bytes: bs,
		}
	}
	base := []kernel.SourceEntry{mkSrc("alpha", 1, "0"), mkSrc("beta", 1, "0")}
	one := []kernel.SourceEntry{mkSrc("alpha", 2, "1"), mkSrc("beta", 1, "0")}
	both := []kernel.SourceEntry{mkSrc("alpha", 2, "1"), mkSrc("beta", 2, "1")}

	cases := []struct {
		name      string
		in        kernel.Input
		wantCalls int64
	}{
		{
			name:      "0_dirty",
			in:        kernel.Input{Trigger: "idle", TriggerBindingDigest: mater.TupleDigest("b/v1", "idle"), PriorSources: base, Sources: base},
			wantCalls: 0,
		},
		{
			name:      "1_dirty",
			in:        kernel.Input{Trigger: "one", TriggerBindingDigest: mater.TupleDigest("b/v1", "one"), PriorSources: base, Sources: one, Changed: []string{"alpha"}},
			wantCalls: 3,
		},
		{
			name:      "all_dirty",
			in:        kernel.Input{Trigger: "all", TriggerBindingDigest: mater.TupleDigest("b/v1", "all"), PriorSources: base, Sources: both, Changed: []string{"alpha", "beta"}},
			wantCalls: 6,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			calls.Store(0)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				prep, err := prog.Prepare(tc.in)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := prog.Decide(prep); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if calls.Load() != tc.wantCalls*int64(b.N) {
				b.Fatalf("calls=%d for b.N=%d, want %d/op", calls.Load(), b.N, tc.wantCalls)
			}
			b.ReportMetric(float64(calls.Load())/float64(b.N), "calls/op")
		})
	}
}
