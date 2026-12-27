package contracttest

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/obligation"
	"github.com/WillBeebe/mater/projection"
)

func runH07(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	host := setupPlannedAlphaHost(t, h, ctx, false)
	defer func() { _ = host.Stop(ctx) }()
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	opID := host.StateSnapshot().Slots["review_alpha"].OperationID
	if dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Pending, "", false, host.CurrentFence()); err != nil || dec.State.Status != obligation.StatusObserving {
		t.Fatalf("H07 pending: err=%v dec=%+v", err, dec)
	}
	if dec, err := host.RecoverSlot(ctx, "review_alpha", "", "", false, host.CurrentFence()); err != nil || dec.State.Status != obligation.StatusHeld {
		t.Fatalf("H07 partial/empty lookup: err=%v dec=%+v", err, dec)
	}
	if dec, err := host.RecoverSlot(ctx, "review_alpha", effect.Lookup("weird"), "", false, host.CurrentFence()); err != nil || dec.State.Status != obligation.StatusHeld {
		t.Fatalf("H07 unknown enum: err=%v dec=%+v", err, dec)
	}
	if _, err := host.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: true,
		ReceiptID: "r", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: "", Digest: "d", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("H07 empty expected issuer err=%v", err)
	}
	if _, err := host.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: true,
		ReceiptID: "r", Issuer: "wrong-issuer", ExpectedIssuer: ReferenceReceiverIssuer, Digest: "d", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("H07 wrong issuer err=%v", err)
	}
	if _, err := host.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: true,
		ReceiptID: "r", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: "other-issuer", Digest: "d", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("H07 mismatched caller expected issuer err=%v", err)
	}
	if _, err := host.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, Applied: true,
		ReceiptID: "r", Issuer: "wrong-issuer", ExpectedIssuer: "wrong-issuer", Digest: "d", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("H07 both-wrong issuer pair err=%v", err)
	}
	badBind := &obligation.Binding{Destination: "evil-room", PayloadDigest: "sha256:bad"}
	if _, err := host.InjectReceipt(ctx, ReceiptInput{
		SlotName: "review_alpha", OperationID: opID, BindingOverride: badBind, Applied: true,
		ReceiptID: "r", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "d", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
	}); !errors.Is(err, obligation.ErrIdentityMismatch) {
		t.Fatalf("H07 bad receipt binding err=%v", err)
	}
	if host.StateSnapshot().Budget.Held != 1 {
		t.Fatal("H07 hold dropped on bad receipt")
	}
}

func runH08(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// 0. Release proven-unused hold with conservation preserved (Held=0, Spent=0, Available=Total, 0 receiver changes).
	t.Run("ProvenUnusedHoldRelease", func(t *testing.T) {
		relHost := setupPlannedAlphaHost(t, h, ctx, false)
		defer func() { _ = relHost.Stop(ctx) }()
		relHost.SetFault(LifecycleFault{SkipReceiverIO: true})
		if _, err := relHost.ClaimAndSend(ctx, "review_alpha", 1, relHost.CurrentFence()); err != nil {
			t.Fatal(err)
		}
		if b := relHost.StateSnapshot().Budget; b.Held != 1 || b.Spent != 0 || b.Total-b.Held-b.Spent != 1 {
			t.Fatalf("H08 pre-release budget mismatch: %+v", b)
		}
		relHost.SetGate(GateState{FenceValid: false, LiveGatesValid: false, Revoked: true})
		decRel, err := relHost.RecoverSlot(ctx, "review_alpha", effect.ProvenAbsent, "proof-h08-unused", true, relHost.CurrentFence())
		if err != nil || decRel.State.Status != obligation.StatusRefused || !decRel.State.HoldReleased {
			t.Fatalf("H08 release proven-unused hold failed: err=%v dec=%+v", err, decRel)
		}
		b := relHost.StateSnapshot().Budget
		if b.Held != 0 || b.Spent != 0 || b.Total != 2 || b.Held+b.Spent+(b.Total-b.Held-b.Spent) != b.Total {
			t.Fatalf("H08 post-release conservation mismatch: %+v", b)
		}
		if rs, _ := relHost.ReceiverStats(); rs.SendAttempts != 0 || rs.ReceiverChanges != 0 {
			t.Fatalf("H08 proven-unused release had receiver activity: %+v", rs)
		}
	})

	// 1. Overrun and unknown-cost verified receipts reject settlement, persist blocked evidence,
	// retain the reservation, and bar retries (with dedup ON) both before and after crash/reopen.
	for _, tc := range []struct {
		name      string
		costKnown bool
		cost      int64
		wantErr   error
	}{
		{"OverrunBlocksRetryAndSettle", true, 2, obligation.ErrCostOverrun},
		{"UnknownCostBlocksRetryAndSettle", false, 0, obligation.ErrCostInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := LifecycleConfig{
				Scope:        TwoReviewScope(mater.Obligation),
				Dir:          t.TempDir(),
				ReceiverPath: filepath.Join(t.TempDir(), "r_"+tc.name+".json"),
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
			opID := host.StateSnapshot().Slots["review_alpha"].OperationID
			if _, err := host.InjectReceipt(ctx, ReceiptInput{
				SlotName: "review_alpha", OperationID: opID, Applied: true,
				ReceiptID: "r-" + tc.name, Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
				Digest: "d-" + tc.name, CostKnown: tc.costKnown, Cost: tc.cost, Verified: true, Acceptance: obligation.AcceptanceAccepted,
			}); !errors.Is(err, tc.wantErr) {
				t.Fatalf("H08 %s err=%v, want %v", tc.name, err, tc.wantErr)
			}
			snapPre := host.StateSnapshot()
			rsPre, _ := host.ReceiverStats()
			if sl := snapPre.Slots["review_alpha"]; sl.Status != obligation.StatusHeld || sl.Held != 1 || snapPre.Budget.Held != 1 || snapPre.Budget.Spent != 0 || snapPre.SettlementCount != 0 || rsPre.SendAttempts != 1 || rsPre.ReceiverChanges != 1 {
				t.Fatalf("H08 %s post-receipt state mismatch: slot=%+v budget=%+v settlements=%d rs=%+v", tc.name, sl, snapPre.Budget, snapPre.SettlementCount, rsPre)
			}
			if _, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence()); !errors.Is(err, errBlockedReceipt) {
				t.Fatalf("H08 %s Uncertain retry before reopen allowed: err=%v", tc.name, err)
			}
			if _, err := host.InjectReceipt(ctx, ReceiptInput{
				SlotName: "review_alpha", OperationID: opID, Applied: true,
				ReceiptID: "r-lower-" + tc.name, Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer,
				Digest: "d-lower-" + tc.name, CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted,
			}); !errors.Is(err, errBlockedReceipt) {
				t.Fatalf("H08 %s subsequent settle bypassed blocked receipt: err=%v", tc.name, err)
			}
			rsPre2, _ := host.ReceiverStats()
			snapPre2 := host.StateSnapshot()
			if rsPre2.SendAttempts != 1 || rsPre2.ReceiverChanges != 1 || snapPre2.Budget.Held != 1 || snapPre2.Budget.Spent != 0 || snapPre2.SettlementCount != 0 {
				t.Fatalf("H08 %s counts mutated before reopen: rs=%+v budget=%+v settlements=%d", tc.name, rsPre2, snapPre2.Budget, snapPre2.SettlementCount)
			}

			// Crash and reopen: blocked receipt evidence, held reservation, and retry bar must survive.
			host.CrashStop()
			cfg.TakeoverAfterCrash = true
			reopened, err := h.ReopenHost(t, cfg)
			if err != nil {
				t.Fatalf("H08 %s ReopenHost: %v", tc.name, err)
			}
			if err := reopened.Start(ctx); err != nil {
				t.Fatalf("H08 %s Start after reopen: %v", tc.name, err)
			}
			defer func() { _ = reopened.Stop(ctx) }()
			authorizeHost(reopened)
			if _, err := reopened.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, reopened.CurrentFence()); !errors.Is(err, errBlockedReceipt) {
				t.Fatalf("H08 %s Uncertain retry after reopen allowed: err=%v", tc.name, err)
			}
			rsPost, _ := reopened.ReceiverStats()
			snapPost := reopened.StateSnapshot()
			if sl := snapPost.Slots["review_alpha"]; sl.Status != obligation.StatusHeld || sl.Held != 1 || snapPost.Budget.Held != 1 || snapPost.Budget.Spent != 0 || snapPost.SettlementCount != 0 || rsPost.SendAttempts != 1 || rsPost.ReceiverChanges != 1 {
				t.Fatalf("H08 %s post-reopen mismatch: slot=%+v budget=%+v settlements=%d rs=%+v", tc.name, sl, snapPost.Budget, snapPost.SettlementCount, rsPost)
			}
		})
	}
	// 2. Missing host.json on reopen (e.g. lost after T05 while receiver survives) must fail closed
	// without recreating host.json, resetting budget/duty, or emitting another send.
	t.Run("MissingHostStateOnReopenRefused", func(t *testing.T) {
		cfg := LifecycleConfig{
			Scope:        TwoReviewScope(mater.Obligation),
			Dir:          t.TempDir(),
			ReceiverPath: filepath.Join(t.TempDir(), "r_h08_missing_host.json"),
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
		if rs, _ := host.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || host.StateSnapshot().Budget.Held != 1 {
			t.Fatalf("H08 missing-host T05 setup mismatch: rs=%+v budget=%+v", rs, host.StateSnapshot().Budget)
		}
		host.CrashStop()

		hostPath := filepath.Join(cfg.Dir, "host.json")
		if err := os.Remove(hostPath); err != nil {
			t.Fatalf("remove host.json: %v", err)
		}

		for _, takeover := range []bool{false, true} {
			reopenCfg := cfg
			reopenCfg.TakeoverAfterCrash = takeover
			if _, err := h.ReopenHost(t, reopenCfg); err == nil {
				t.Fatalf("H08 missing host.json reopen (takeover=%v) succeeded cleanly", takeover)
			}
			if _, statErr := os.Stat(hostPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("H08 missing host.json recreated on failed reopen (takeover=%v): statErr=%v", takeover, statErr)
			}
		}
		takeoverCfg := cfg
		takeoverCfg.TakeoverAfterCrash = true
		if _, err := OpenReferenceLifecycleHost(takeoverCfg); !errors.Is(err, errMissingHostState) {
			t.Fatalf("H08 OpenReferenceLifecycleHost(TakeoverAfterCrash=true) on missing host.json err=%v, want errMissingHostState", err)
		}
		if _, statErr := os.Stat(hostPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("H08 OpenReferenceLifecycleHost recreated missing host.json: statErr=%v", statErr)
		}
		rxStats, rxErr := (&persistedReceiver{path: cfg.ReceiverPath}).stats()
		if rxErr != nil || rxStats.SendAttempts != 1 || rxStats.ReceiverChanges != 1 {
			t.Fatalf("H08 missing-host reopen altered receiver state: stats=%+v err=%v", rxStats, rxErr)
		}
	})

	// 3. Malformed JSON and shrunk budget total fail closed.
	badDir := t.TempDir()
	_, _ = durable.ReplaceFile(filepath.Join(badDir, "host.json"), []byte("{corrupt"), durable.Options{Perm: 0o600})
	if _, err := h.ReopenHost(t, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: badDir}); err == nil {
		t.Fatal("H08 corrupt host.json accepted on reopen")
	}
	if _, err := budget.RestoreBudgetLedger(budget.BudgetLedgerSnapshot{Total: 1, Spent: 2}); !errors.Is(err, budget.ErrInvalidBudget) {
		t.Fatalf("H08 shrunk total accepted: %v", err)
	}

	// 3. Semantic JSON corruption on valid host.json (tampered terminal_ops, swapped latest_slot_op, cleared spent+settled).
	mutateHostJSON := func(t *testing.T, baseBytes []byte, mutate func(m map[string]any)) {
		t.Helper()
		var m map[string]any
		if err := json.Unmarshal(baseBytes, &m); err != nil {
			t.Fatal(err)
		}
		mutate(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if _, err := durable.ReplaceFile(filepath.Join(dir, "host.json"), out, durable.Options{Perm: 0o600}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.ReopenHost(t, LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: dir, TotalBudget: 4}); err == nil {
			t.Fatal("H08 semantic corruption in valid host.json was accepted on reopen")
		}
	}

	semDir := t.TempDir()
	semRecv := filepath.Join(t.TempDir(), "sem_r.json")
	semCfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: semDir, ReceiverPath: semRecv, TotalBudget: 4}
	sh := openFreshHost(t, h, semCfg)
	if err := sh.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(sh)
	_, _ = sh.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "both-sem", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "1"}}, Signal: true})
	_, _ = sh.DrivePass(ctx)
	opAlpha := sh.StateSnapshot().Slots["review_alpha"].OperationID
	opBeta := sh.StateSnapshot().Slots["review_beta"].OperationID
	_, _ = sh.ClaimAndSend(ctx, "review_alpha", 1, sh.CurrentFence())
	_, _ = sh.InjectReceipt(ctx, ReceiptInput{SlotName: "review_alpha", OperationID: opAlpha, Applied: true, ReceiptID: "rs-a", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "dsa", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted})
	_, _ = sh.ClaimAndSend(ctx, "review_beta", 1, sh.CurrentFence())
	_, _ = sh.InjectReceipt(ctx, ReceiptInput{SlotName: "review_beta", OperationID: opBeta, Applied: true, ReceiptID: "rs-b", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "dsb", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted})
	if err := sh.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	validBytes, err := os.ReadFile(filepath.Join(semDir, "host.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("SemanticCorruption/TamperTerminalOpsAmount", func(t *testing.T) {
		mutateHostJSON(t, validBytes, func(m map[string]any) {
			tops := m["terminal_ops"].(map[string]any)
			tops[opAlpha] = 0
		})
	})
	t.Run("SemanticCorruption/SwapLatestSlotOp", func(t *testing.T) {
		mutateHostJSON(t, validBytes, func(m map[string]any) {
			lat := m["latest_slot_op"].(map[string]any)
			lat["review_alpha"], lat["review_beta"] = lat["review_beta"], lat["review_alpha"]
		})
	})
	t.Run("SemanticCorruption/ClearSpentAndSettledRetainingHistory", func(t *testing.T) {
		mutateHostJSON(t, validBytes, func(m map[string]any) {
			b := m["budget"].(map[string]any)
			b["spent"] = 0
			b["settled"] = map[string]any{}
			b["settled_order"] = []any{}
		})
	})

	// 4. Settled-ID cache eviction (MaxSettledOps=1): settle op1, settle op2, reopen, verify no resend of op1!
	evDir := t.TempDir()
	evRecv := filepath.Join(t.TempDir(), "ev_r.json")
	evCfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: evDir, ReceiverPath: evRecv, TotalBudget: 4, MaxSettledOps: 1}
	eh := openFreshHost(t, h, evCfg)
	if err := eh.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(eh)
	_, _ = eh.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "both", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "1"}}, Signal: true})
	_, _ = eh.DrivePass(ctx)
	opA := eh.StateSnapshot().Slots["review_alpha"].OperationID
	opB := eh.StateSnapshot().Slots["review_beta"].OperationID
	_, _ = eh.ClaimAndSend(ctx, "review_alpha", 1, eh.CurrentFence())
	_, _ = eh.InjectReceipt(ctx, ReceiptInput{SlotName: "review_alpha", OperationID: opA, Applied: true, ReceiptID: "ra", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "da", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted})
	_, _ = eh.ClaimAndSend(ctx, "review_beta", 1, eh.CurrentFence())
	_, _ = eh.InjectReceipt(ctx, ReceiptInput{SlotName: "review_beta", OperationID: opB, Applied: true, ReceiptID: "rb", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "db", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted})
	if len(eh.StateSnapshot().Budget.Settled) != 1 || eh.StateSnapshot().Budget.Spent != 2 {
		t.Fatalf("H08 eviction did not shrink ledger cache: %+v", eh.StateSnapshot().Budget)
	}
	if err := eh.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	eh2, err := h.ReopenHost(t, evCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := eh2.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eh2.Stop(ctx) }()
	authorizeHost(eh2)
	decRep, err := eh2.ClaimAndSend(ctx, "review_alpha", 1, eh2.CurrentFence())
	if err != nil && !errors.Is(err, obligation.ErrInvalidTransition) {
		t.Fatalf("H08 evicted replay unexpected err=%v", err)
	}
	if err == nil && decRep.Outcome != obligation.OutcomeIdempotent {
		t.Fatalf("H08 evicted replay re-sent instead of idempotent: %+v", decRep)
	}
	if rsEv, _ := eh2.ReceiverStats(); rsEv.SendAttempts != 2 || eh2.StateSnapshot().Budget.Spent != 2 {
		t.Fatalf("H08 evicted replay double-sent/charged: rs=%+v spent=%d", rsEv, eh2.StateSnapshot().Budget.Spent)
	}

	// 5. Same-name planned duties + old receipt replay routed by OperationID (never stranding!).
	opDir := t.TempDir()
	opRecv := filepath.Join(t.TempDir(), "op_r.json")
	opCfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: opDir, ReceiverPath: opRecv, TotalBudget: 4}
	oh := openFreshHost(t, h, opCfg)
	if err := oh.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(oh)
	_, _ = oh.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "plan1", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true})
	_, _ = oh.DrivePass(ctx)
	planOp1 := oh.StateSnapshot().Slots["review_alpha"].OperationID
	_, _ = oh.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "plan2", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 2, Value: "1"}}, Signal: true})
	_, _ = oh.DrivePass(ctx)
	snapOp := oh.StateSnapshot()
	planOp2 := snapOp.Slots["review_alpha"].OperationID
	if planOp2 == "" || planOp2 == planOp1 || snapOp.Slots["review_alpha"].Status != obligation.StatusPlanned {
		t.Fatalf("H08 same-name planned replacement stranded planOp2: op1=%s op2=%s st=%+v", planOp1, planOp2, snapOp.Slots["review_alpha"])
	}
	if snapOp.SlotsByOp[planOp1].Status != obligation.StatusRefused {
		t.Fatalf("H08 superseded unsent planOp1 not explicitly resolved: %+v", snapOp.SlotsByOp[planOp1])
	}
	// Claim, send, and settle planOp2; then inject third plan3 -> send/settle planOp3 -> replay old receipt for planOp2!
	rcpt2 := ReceiptInput{SlotName: "review_alpha", OperationID: planOp2, Applied: true, ReceiptID: "rp2", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "dp2", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted}
	if _, err := oh.ClaimAndSend(ctx, "review_alpha", 1, oh.CurrentFence()); err != nil {
		t.Fatalf("H08 ClaimAndSend planOp2: %v", err)
	}
	if _, err := oh.InjectReceipt(ctx, rcpt2); err != nil {
		t.Fatalf("H08 settle planOp2: %v", err)
	}
	_, _ = oh.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "plan3", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Value: "1"}}, Signal: true})
	_, _ = oh.DrivePass(ctx)
	planOp3 := oh.StateSnapshot().Slots["review_alpha"].OperationID
	if planOp3 == planOp2 {
		t.Fatal("H08 planOp3 did not advance LatestSlotOp after planOp2 settled")
	}
	// Replay old receipt for planOp2 while LatestSlotOp points to planOp3 -> must return Idempotent without touching planOp3!
	rep2, err := oh.InjectReceipt(ctx, rcpt2)
	if err != nil || rep2.Outcome != obligation.OutcomeIdempotent || oh.StateSnapshot().Slots["review_alpha"].OperationID != planOp3 {
		t.Fatalf("H08 old receipt replay by OperationID failed: err=%v dec=%+v", err, rep2)
	}
	// Contradictory receipt for planOp2 -> quarantine on planOp2!
	contra2 := rcpt2
	contra2.Applied = false
	contra2.ReceiptID = "rp2-contra"
	contra2.Acceptance = obligation.AcceptanceDeclined
	if decQ, err := oh.InjectReceipt(ctx, contra2); !errors.Is(err, obligation.ErrReceiptConflict) || !decQ.Quarantine {
		t.Fatalf("H08 contradictory old receipt by OperationID not quarantined: err=%v dec=%+v", err, decQ)
	}
	if err := oh.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	reopenedOp, err := h.ReopenHost(t, opCfg)
	if err != nil {
		t.Fatalf("H08 Reopen after resolved+replaced+settled same-name ops failed: %v", err)
	}
	_ = reopenedOp
}

func runH09(t *testing.T, h LifecycleHarness) {
	// Two persisted checkpoint stores + counted remote writes + lost ACK + consumer repair/retry/hold/quarantine.
	type localCkpt struct {
		Head          string `json:"head"`
		PendingIntent string `json:"pending_intent,omitempty"`
		PendingNext   string `json:"pending_next,omitempty"`
	}
	type remoteCkpt struct {
		Head         string            `json:"head"`
		HeadIntents  map[string]string `json:"head_intents,omitempty"`
		RemoteWrites int               `json:"remote_writes"`
	}
	dir := t.TempDir()
	localPath := filepath.Join(dir, "local_ckpt.json")
	remotePath := filepath.Join(dir, "remote_ckpt.json")

	writeJSON := func(p string, v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := durable.ReplaceFile(p, raw, durable.Options{Perm: 0o600}); err != nil {
			t.Fatal(err)
		}
	}
	readLocal := func() localCkpt {
		var c localCkpt
		raw, err := os.ReadFile(localPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	readRemote := func() remoteCkpt {
		var c remoteCkpt
		raw, err := os.ReadFile(remotePath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		if c.HeadIntents == nil {
			c.HeadIntents = make(map[string]string)
		}
		return c
	}

	writeJSON(localPath, localCkpt{Head: "h1"})
	writeJSON(remotePath, remoteCkpt{Head: "h1", HeadIntents: map[string]string{"h1": "init"}})

	extendRemote := func(intentID, expectedHead, nextHead string, loseAck bool) {
		lc := readLocal()
		lc.PendingIntent = intentID
		lc.PendingNext = nextHead
		writeJSON(localPath, lc)

		rc := readRemote()
		rc.RemoteWrites++
		if rc.Head == expectedHead {
			rc.Head = nextHead
			rc.HeadIntents[nextHead] = intentID
		}
		writeJSON(remotePath, rc)
		if loseAck {
			return // local store never receives ack; remains Head="h1" with PendingIntent="i1"->"h2"
		}
		lc.Head = nextHead
		lc.PendingIntent = ""
		lc.PendingNext = ""
		writeJSON(localPath, lc)
	}

	// Step 1: extend i1 ("h1"->"h2") and lose the ack!
	extendRemote("i1", "h1", "h2", true)
	if rw := readRemote().RemoteWrites; rw != 1 {
		t.Fatalf("H09 expected remote_writes=1 after lost ack, got %d", rw)
	}
	if lh := readLocal().Head; lh != "h1" {
		t.Fatalf("H09 expected local head h1 before repair, got %s", lh)
	}

	// Step 2: consumer recovery consults h.ClassifyCheckpoint -> RepairCheckpoint -> local repairs with 0 remote writes!
	reconcile := func() mater.CheckpointDisposition {
		lc := readLocal()
		rc := readRemote()
		ext := mater.CheckpointExtension{
			IntentID:         lc.PendingIntent,
			ObservedIntentID: rc.HeadIntents[lc.PendingNext],
			ExpectedHead:     lc.Head,
			NextHead:         lc.PendingNext,
			ActualHead:       rc.Head,
		}
		disp := h.ClassifyCheckpoint(ext)
		switch disp {
		case mater.RepairCheckpoint:
			if err := mater.VerifyCheckpointRepair(ext); err != nil {
				t.Fatalf("H09 VerifyCheckpointRepair failed: %v", err)
			}
			lc.Head = ext.NextHead
			lc.PendingIntent = ""
			lc.PendingNext = ""
			writeJSON(localPath, lc)
		case mater.RetryExtension:
			extendRemote(lc.PendingIntent, lc.Head, lc.PendingNext, false)
		}
		return disp
	}

	if d1 := reconcile(); d1 != mater.RepairCheckpoint {
		t.Fatalf("H09 expected RepairCheckpoint after lost ack, got %s", d1)
	}
	if lc := readLocal(); lc.Head != "h2" || lc.PendingIntent != "" {
		t.Fatalf("H09 local checkpoint not repaired: %+v", lc)
	}
	if rw := readRemote().RemoteWrites; rw != 1 {
		t.Fatalf("H09 repair unexpectedly caused remote resend: writes=%d, want 1", rw)
	}

	// Step 3: unchanged remote head -> RetryExtension writes remote once (1 -> 2).
	writeJSON(localPath, localCkpt{Head: "h2", PendingIntent: "i2", PendingNext: "h3"})
	if d2 := reconcile(); d2 != mater.RetryExtension {
		t.Fatalf("H09 expected RetryExtension on unchanged head, got %s", d2)
	}
	if readRemote().RemoteWrites != 2 || readLocal().Head != "h3" || readRemote().Head != "h3" {
		t.Fatalf("H09 retry extension mismatch: local=%+v remote=%+v", readLocal(), readRemote())
	}

	// Step 4: divergent head or intent mismatch -> HoldDiverged with 0 extra remote writes.
	writeJSON(remotePath, remoteCkpt{Head: "h99", HeadIntents: map[string]string{"h99": "other"}, RemoteWrites: 2})
	writeJSON(localPath, localCkpt{Head: "h3", PendingIntent: "i3", PendingNext: "h4"})
	if d3 := reconcile(); d3 != mater.HoldDiverged {
		t.Fatalf("H09 expected HoldDiverged, got %s", d3)
	}
	if readRemote().RemoteWrites != 2 || readLocal().Head != "h3" {
		t.Fatalf("H09 divergent write unexpectedly modified stores: local=%+v remote=%+v", readLocal(), readRemote())
	}
	if got := h.ClassifyCheckpoint(mater.CheckpointExtension{IntentID: "i1", ObservedIntentID: "i2", ExpectedHead: "h1", NextHead: "h2", ActualHead: "h2"}); got != mater.HoldDiverged {
		t.Fatalf("H09 intent diff got %s, want HoldDiverged", got)
	}
	if got := h.ClassifyCheckpoint(mater.CheckpointExtension{IntentID: "i1", ExpectedHead: "h1", NextHead: "h1", ActualHead: "h1"}); got != mater.QuarantineInvalid {
		t.Fatalf("H09 zero-progress invalid got %s, want QuarantineInvalid", got)
	}
}

func runH10(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r.json")}
	host := openFreshHost(t, h, cfg)
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	authorizeHost(host)
	// Drive initial + corrected, and ClaimAndSend review_alpha BEFORE drain-timeout / compatible restart!
	if _, err := host.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "init", RequestSource: "alpha", Updates: []FactUpdate{{SourceID: "alpha", Revision: 1, Value: "1"}, {SourceID: "beta", Revision: 1, Value: "0"}}, Signal: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := host.DrivePass(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
		t.Fatalf("H10 pre-restart ClaimAndSend: %v", err)
	}
	origSlot := host.StateSnapshot().Slots["review_alpha"]
	if origSlot.Status != obligation.StatusSending || origSlot.OperationID == "" {
		t.Fatalf("H10 expected outstanding StatusSending duty before restart, got %+v", origSlot)
	}

	// Trigger a blocked pass during drain so Stop(shortCtx) times out while owner remains active.
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	host.SetFault(LifecycleFault{DrainEntered: entered, DrainBlockRelease: release})
	if _, err := host.InjectFact(ctx, FactInput{AuthSource: "observer", RequestID: "drain-upd", RequestSource: "beta", Updates: []FactUpdate{{SourceID: "beta", Revision: 2, Value: "0"}}, Signal: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("H10 timed out waiting for pass admission")
	}
	epochBefore := host.StateSnapshot().Epoch
	shortCtx, shortCancel := context.WithCancel(ctx)
	shortCancel()
	if err := host.Stop(shortCtx); err == nil {
		t.Fatal("H10 drain succeeded on canceled context while pass blocked")
	}
	// Second owner MUST be excluded while drain timed out and owner is still active.
	host2, err := h.ReopenHost(t, cfg)
	if err != nil {
		t.Fatalf("H10 reopen probe: %v", err)
	}
	if err := host2.Start(ctx); err == nil {
		t.Fatal("H10 second owner acquired lease during drain timeout")
	}
	if host.StateSnapshot().Epoch != epochBefore {
		t.Fatal("H10 drain timeout transferred owner epoch")
	}
	close(release)
	if err := host.Stop(ctx); err != nil {
		t.Fatalf("H10 clean drain after unblock: %v", err)
	}
	// Unknown host version stops safely.
	badCfg := cfg
	badCfg.HostVersion = "ref-host/v99-unknown"
	if _, err := h.ReopenHost(t, badCfg); err == nil {
		t.Fatal("H10 unknown host version accepted on reopen")
	}
	// Compatible host version (ref-host/v1.1) restarts cleanly and recovers existing StatusSending duty with zero resend!
	compatCfg := cfg
	compatCfg.HostVersion = "ref-host/v1.1"
	ch, err := h.ReopenHost(t, compatCfg)
	if err != nil {
		t.Fatalf("H10 compatible restart failed: %v", err)
	}
	if err := ch.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ch.Stop(ctx) }()
	restoredSlot := ch.StateSnapshot().Slots["review_alpha"]
	if restoredSlot.OperationID != origSlot.OperationID || !restoredSlot.Binding.Equal(origSlot.Binding) || restoredSlot.Status != obligation.StatusSending {
		t.Fatalf("H10 restored sending slot mismatch: got=%+v want=%+v", restoredSlot, origSlot)
	}
	if rsMid, _ := ch.ReceiverStats(); rsMid.SendAttempts != 1 || rsMid.ReceiverChanges != 1 {
		t.Fatalf("H10 restart triggered unexpected resend: %+v", rsMid)
	}
	if _, err := ch.InjectReceipt(ctx, ReceiptInput{SlotName: "review_alpha", OperationID: origSlot.OperationID, Applied: true, ReceiptID: "r10", Issuer: ReferenceReceiverIssuer, ExpectedIssuer: ReferenceReceiverIssuer, Digest: "d10", CostKnown: true, Cost: 1, Verified: true, Acceptance: obligation.AcceptanceAccepted}); err != nil {
		t.Fatalf("H10 receipt settle after compatible restart: %v", err)
	}
	if rsEnd, _ := ch.ReceiverStats(); rsEnd.SendAttempts != 1 || rsEnd.ReceiverChanges != 1 {
		t.Fatalf("H10 final send stats changed on receipt settle: %+v", rsEnd)
	}
	if snapEnd := ch.StateSnapshot(); snapEnd.HostVersion != "ref-host/v1.1" || snapEnd.Budget.Spent != 1 || snapEnd.Budget.Held != 0 {
		t.Fatalf("H10 post-restart settle accounting mismatch: %+v", snapEnd)
	}
}

func defaultProjectionRevocationCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := projection.NewInvalidationHub[string]()
	entered := make(chan struct{}, 1)
	resume := make(chan struct{})
	var stalePublished atomic.Bool
	scopeA := TwoReviewScope(mater.Projection)
	vA, err := projection.NewFencedWithHooks(scopeA, TwoReviewMaterLimits(), projection.FencedOptions[string]{
		OnPublish: func(_ mater.Guard, val string) {
			if val == "stale-v1" {
				stalePublished.Store(true)
			}
		},
	}, func(_ context.Context, _ string, _ mater.Limits) (string, int, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-resume
		return "stale-v1", len("stale-v1"), nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatal(err)
	}
	subA := projection.AttachToHub(hub, "scope-a", vA)
	runA := make(chan error, 1)
	go func() { runA <- vA.Run(ctx) }()
	vA.Approve("pin-1")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("H11 timed out waiting for load")
	}
	hub.Invalidate(func(k string) bool { return k == "scope-a" })
	subA.Detach()
	vA2, err := projection.NewFenced(scopeA, TwoReviewMaterLimits(), func(_ context.Context, _ string, _ mater.Limits) (string, int, error) {
		return "fresh-v2", len("fresh-v2"), nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatal(err)
	}
	subA2 := projection.AttachToHub(hub, "scope-a", vA2)
	runA2 := make(chan error, 1)
	go func() { runA2 <- vA2.Run(ctx) }()
	vA2.Approve("pin-1")
	select {
	case <-vA2.Published():
	case <-ctx.Done():
		t.Fatal("H11 reattached scope-a failed to publish pin-1")
	}
	close(resume)
	_ = vA.Drain(ctx)
	<-runA
	if stalePublished.Load() {
		t.Fatal("H11 revoked old load published stale-v1")
	}
	if _, ok := vA.Current(); ok {
		t.Fatal("H11 revoked vA retained current value")
	}
	if got, ok := vA2.Current(); !ok || got != "fresh-v2" {
		t.Fatalf("H11 reattached vA2=%q ok=%v, want fresh-v2", got, ok)
	}
	scopeB := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer-b", Kind: mater.Projection}
	vB, err := projection.NewFenced(scopeB, TwoReviewMaterLimits(), func(_ context.Context, pin string, _ mater.Limits) (string, int, error) {
		return pin, len(pin), nil
	}, func(in string) (string, error) { return in, nil })
	if err != nil {
		t.Fatal(err)
	}
	subB := projection.AttachToHub(hub, "scope-b", vB)
	runB := make(chan error, 1)
	go func() { runB <- vB.Run(ctx) }()
	vB.Approve("pin-b")
	select {
	case <-vB.Published():
	case <-ctx.Done():
		t.Fatal("H11 scope-b failed to publish")
	}
	subA2.Detach()
	_ = vA2.Drain(ctx)
	<-runA2
	subB.Detach()
	_ = vB.Drain(ctx)
	<-runB
	if hub.Count() != 0 {
		t.Fatalf("H11 subscription leak: hub.Count()=%d, want 0", hub.Count())
	}
}

func runH12(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := LifecycleConfig{Scope: TwoReviewScope(mater.Obligation), Dir: t.TempDir(), ReceiverPath: filepath.Join(t.TempDir(), "r_h12.json")}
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
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	origOp := host.StateSnapshot().Slots["review_alpha"].OperationID
	if _, err := host.RecoverSlot(ctx, "review_alpha", effect.Uncertain, "", false, host.CurrentFence()); err != nil {
		t.Fatal(err)
	}
	r3, err := host.InjectFact(ctx, FactInput{
		AuthSource: "observer", RequestID: "rev3", RequestSource: "alpha",
		Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Value: "1"}}, Signal: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.DrivePass(ctx); err != nil {
		t.Fatal(err)
	}
	rev3Res, err := host.InjectFact(ctx, FactInput{
		AuthSource: "observer", RequestID: "rev3", RequestSource: "alpha",
		Updates: []FactUpdate{{SourceID: "alpha", Revision: 3, Value: "1"}},
	})
	if err != nil || rev3Res.DecisionID == "" {
		t.Fatalf("H12 rev3 decision lookup: res=%+v err=%v", rev3Res, err)
	}
	_ = r3
	conflictOpID := mater.OperationID(rev3Res.DecisionID, "review_alpha")
	snap := host.StateSnapshot()
	sl := snap.Slots["review_alpha"]
	if sl.Status != obligation.StatusHeld || sl.OperationID != origOp {
		t.Fatalf("H12 new evidence overwrote held duty: %+v", sl)
	}
	if _, ok := snap.SlotsByOp[conflictOpID]; !ok {
		t.Fatalf("H12 expected conflicting op %s in SlotsByOp", conflictOpID)
	}
	// Both slot name AND direct OperationID from SlotsByOp MUST fail before reopen!
	if _, err := host.ClaimAndSend(ctx, "review_alpha", 1, host.CurrentFence()); !errors.Is(err, obligation.ErrInvalidTransition) {
		t.Fatalf("H12 overlapping claim by slot name err=%v", err)
	}
	if _, err := host.ClaimAndSend(ctx, conflictOpID, 1, host.CurrentFence()); !errors.Is(err, obligation.ErrInvalidTransition) {
		t.Fatalf("H12 direct OperationID bypass succeeded before reopen: err=%v", err)
	}
	if rs, _ := host.ReceiverStats(); rs.SendAttempts != 1 || rs.ReceiverChanges != 1 || host.StateSnapshot().Budget.Held != 1 {
		t.Fatalf("H12 pre-reopen accounting mutated: rs=%+v budget=%+v", rs, host.StateSnapshot().Budget)
	}

	// Reopen and verify BOTH identifiers continue to fail closed with unchanged attempts/changes/holds!
	host.CrashStop()
	cfg.TakeoverAfterCrash = true
	reopened, err := h.ReopenHost(t, cfg)
	if err != nil {
		t.Fatalf("H12 ReopenHost: %v", err)
	}
	if err := reopened.Start(ctx); err != nil {
		t.Fatalf("H12 Start after reopen: %v", err)
	}
	defer func() { _ = reopened.Stop(ctx) }()
	authorizeHost(reopened)
	if sl2 := reopened.StateSnapshot().Slots["review_alpha"]; sl2.Status != obligation.StatusHeld || sl2.OperationID != origOp {
		t.Fatalf("H12 reopened slot mismatch: %+v", sl2)
	}
	if _, err := reopened.ClaimAndSend(ctx, "review_alpha", 1, reopened.CurrentFence()); !errors.Is(err, obligation.ErrInvalidTransition) {
		t.Fatalf("H12 overlapping claim by slot name after reopen err=%v", err)
	}
	if _, err := reopened.ClaimAndSend(ctx, conflictOpID, 1, reopened.CurrentFence()); !errors.Is(err, obligation.ErrInvalidTransition) {
		t.Fatalf("H12 direct OperationID bypass succeeded after reopen: err=%v", err)
	}
	if rs2, _ := reopened.ReceiverStats(); rs2.SendAttempts != 1 || rs2.ReceiverChanges != 1 || reopened.StateSnapshot().Budget.Held != 1 || reopened.StateSnapshot().Budget.Spent != 0 {
		t.Fatalf("H12 post-reopen attempts/changes/holds mutated: rs=%+v budget=%+v", rs2, reopened.StateSnapshot().Budget)
	}
}

func runTwoScopesAndReversed(t *testing.T, h LifecycleHarness) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	runOrder := func(reverse bool) ([]TraceRecord, []TraceRecord, string, string) {
		sA := mater.Scope{Tenant: "demo", Application: "demo", Subject: "seat-a", Kind: mater.Obligation}
		sB := mater.Scope{Tenant: "demo", Application: "demo", Subject: "seat-b", Kind: mater.Obligation}
		hA := openFreshHost(t, h, LifecycleConfig{Scope: sA})
		hB := openFreshHost(t, h, LifecycleConfig{Scope: sB})
		if err := hA.Start(ctx); err != nil {
			t.Fatalf("start hA: %v", err)
		}
		if err := hB.Start(ctx); err != nil {
			t.Fatalf("start hB: %v", err)
		}
		defer func() {
			if err := hA.Stop(ctx); err != nil {
				t.Errorf("stop hA: %v", err)
			}
			if err := hB.Stop(ctx); err != nil {
				t.Errorf("stop hB: %v", err)
			}
		}()
		drive := func(host LifecycleHost, label string, f FactInput) {
			r, err := host.InjectFact(ctx, f)
			if err != nil || !r.Accepted {
				t.Fatalf("%s inject %s: res=%+v err=%v", label, f.RequestID, r, err)
			}
			ok, err := host.DrivePass(ctx)
			if err != nil || !ok {
				t.Fatalf("%s drive %s: ok=%v err=%v", label, f.RequestID, ok, err)
			}
		}
		betaCorr := FactInput{AuthSource: "observer", RequestID: "corrected", RequestSource: "beta", Updates: []FactUpdate{{SourceID: "beta", Revision: 2, Value: "1"}}, Signal: false}
		if reverse {
			drive(hB, "hB", initialFact(false))
			drive(hB, "hB", betaCorr)
			drive(hA, "hA", initialFact(false))
			drive(hA, "hA", correctedFact("1", 2, false))
		} else {
			drive(hA, "hA", initialFact(false))
			drive(hA, "hA", correctedFact("1", 2, false))
			drive(hB, "hB", initialFact(false))
			drive(hB, "hB", betaCorr)
		}
		sASnap := hA.StateSnapshot()
		sBSnap := hB.StateSnapshot()
		if len(sASnap.CommittedTrace) != 2 || len(sBSnap.CommittedTrace) != 2 {
			t.Fatalf("expected non-empty 2-step traces, got %d/%d", len(sASnap.CommittedTrace), len(sBSnap.CommittedTrace))
		}
		return sASnap.CommittedTrace, sBSnap.CommittedTrace, sASnap.Slots["review_alpha"].OperationID, sBSnap.Slots["review_beta"].OperationID
	}
	a1, b1, opA1, opB1 := runOrder(false)
	a2, b2, opA2, opB2 := runOrder(true)
	if !semanticTracesEqual(a1, a2) || !semanticTracesEqual(b1, b2) {
		t.Fatal("reversed scheduling produced nondeterministic trace")
	}
	if opA1 == "" || opB1 == "" || opA1 != opA2 || opB1 != opB2 || opA1 == opB1 {
		t.Fatalf("asymmetric scope operation IDs broken: opA=%s/%s opB=%s/%s", opA1, opA2, opB1, opB2)
	}
	if semanticTracesEqual(a1, b1) {
		t.Fatal("asymmetric scopes unexpectedly produced identical traces")
	}
	if raw, err := json.Marshal(a1); err != nil || len(raw) == 0 {
		t.Fatalf("marshal trace failed: %v", err)
	}
}
