package mater_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/decision"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/projection"
	"github.com/WillBeebe/mater/taskpoll"
)

func TestWave4BudgetBoundaryAndInterruption(t *testing.T) {
	// Exact error diagnostics (#175.11) on invalid bounds and negative ShadowRecorder ops.
	if _, err := mater.NewBoundedBudgetLedger(100, 0); !errors.Is(err, mater.ErrInvalidBudget) || !strings.Contains(err.Error(), "maxSettledOps=") {
		t.Fatalf("maxSettledOps=0 err=%v, want ErrInvalidBudget with maxSettledOps=", err)
	}
	if _, err := mater.NewBoundedBudgetLedger(-5, 4); !errors.Is(err, mater.ErrInvalidBudget) || !strings.Contains(err.Error(), "total=") {
		t.Fatalf("total=-5 err=%v, want ErrInvalidBudget with total=", err)
	}
	if _, err := mater.NewBoundedBudgetLedger(100, mater.DefaultMaxSettledOps+1); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("maxSettledOps=cap+1 err=%v, want ErrInvalidBudget", err)
	}
	badCons := mater.BudgetLedgerSnapshot{Total: 100, Held: 10, Spent: 200}
	if _, err := mater.RestoreBudgetLedger(badCons); !errors.Is(err, mater.ErrInvalidBudget) || !strings.Contains(err.Error(), "conservation") {
		t.Fatalf("bad conservation restore err=%v, want conservation diagnostic", err)
	}
	srNeg := effect.NewShadowRecorder("diag")
	if err := srNeg.Set(effect.CounterAttempts, -1); !errors.Is(err, effect.ErrNegativeCount) || !strings.Contains(err.Error(), "attempts=-1") {
		t.Fatalf("ShadowRecorder.Set(-1) err=%v, want attempts=-1", err)
	}
	if err := srNeg.Add(effect.CounterAttempts, -2); !errors.Is(err, effect.ErrNegativeCount) || !strings.Contains(err.Error(), "attempts+=-2") {
		t.Fatalf("ShadowRecorder.Add(-2) err=%v, want attempts+=-2", err)
	}
	lMax, err := mater.NewBoundedBudgetLedger(100, mater.DefaultMaxSettledOps)
	if err != nil || lMax.MaxSettledOps() != mater.DefaultMaxSettledOps {
		t.Fatalf("maxSettledOps=cap failed: err=%v max=%d", err, lMax.MaxSettledOps())
	}

	// opID byte-length boundary: 512 accepted, 513 rejected, non-ASCII UTF-8 accepted, invalid UTF-8 rejected.
	l, err := mater.NewBoundedBudgetLedger(1000, 2)
	if err != nil {
		t.Fatal(err)
	}
	id512 := strings.Repeat("a", 512)
	id513 := strings.Repeat("a", 513)
	if err := l.Reserve(id512, 10); err != nil {
		t.Fatalf("opID len 512 rejected: %v", err)
	}
	if err := l.Reserve(id513, 10); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("opID len 513 err=%v, want ErrInvalidBudget", err)
	}
	if err := l.Reserve("op-café-日本語", 20); err != nil {
		t.Fatalf("non-ASCII opID rejected: %v", err)
	}
	if err := l.Reserve("op-\xff\xfe", 5); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("invalid UTF-8 opID err=%v, want ErrInvalidBudget", err)
	}

	// Failed Settle (overrun) must leave visible state completely unchanged.
	if err := l.Settle(id512, 11); !errors.Is(err, mater.ErrBudgetOverrun) {
		t.Fatalf("overrun err=%v, want ErrBudgetOverrun", err)
	}
	if l.Held() != 30 || l.Spent() != 0 || l.Available() != 970 || l.SettledCount() != 0 {
		t.Fatalf("failed settle mutated state: held=%d spent=%d avail=%d settled=%d", l.Held(), l.Spent(), l.Available(), l.SettledCount())
	}

	// Settle 3 ops into cap=2 ledger -> FIFO eviction keeps newest 2 while conserving Spent.
	if err := l.Settle(id512, 7); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle("op-café-日本語", 13); err != nil {
		t.Fatal(err)
	}
	if err := l.Reserve("op-3", 50); err != nil {
		t.Fatal(err)
	}
	if err := l.Settle("op-3", 25); err != nil {
		t.Fatal(err)
	}
	if l.Spent() != 45 || l.Held() != 0 || l.Available() != 955 || l.SettledCount() != 2 {
		t.Fatalf("post-eviction state mismatch: spent=%d held=%d avail=%d settled=%d", l.Spent(), l.Held(), l.Available(), l.SettledCount())
	}

	// Failed Restore (overlap + cap+1 settled map) must leave live ledger unchanged.
	badOverlap := l.Snapshot()
	badOverlap.Holds = map[string]int64{"op-3": 10}
	badOverlap.Held = 10
	if err := l.Restore(badOverlap); !errors.Is(err, mater.ErrReservationExists) {
		t.Fatalf("overlap restore err=%v, want ErrReservationExists", err)
	}
	badCap := l.Snapshot()
	badCap.MaxSettledOps = mater.DefaultMaxSettledOps + 1
	if err := l.Restore(badCap); !errors.Is(err, mater.ErrInvalidBudget) {
		t.Fatalf("cap+1 restore err=%v, want ErrInvalidBudget", err)
	}
	if l.Spent() != 45 || l.Held() != 0 || l.Available() != 955 || l.SettledCount() != 2 {
		t.Fatalf("failed restore mutated live ledger: spent=%d held=%d avail=%d settled=%d", l.Spent(), l.Held(), l.Available(), l.SettledCount())
	}
}

type wave4RecoverHost struct {
	failBeforeVisible bool
	delayRecover      time.Duration
	releases          atomic.Int32
}

func (h *wave4RecoverHost) Recover(ctx context.Context, _ mater.Scope) (uint64, error) {
	if h.failBeforeVisible {
		return 0, errors.New("recover failed pre-visibility")
	}
	if h.delayRecover > 0 {
		time.Sleep(h.delayRecover)
	}
	return 1, nil
}
func (h *wave4RecoverHost) Next(context.Context, mater.Owner, mater.Limits) (mater.Snapshot[int], bool, error) {
	return mater.Snapshot[int]{}, false, nil
}
func (h *wave4RecoverHost) Commit(context.Context, mater.Guard, int) (mater.Result, error) {
	return mater.Result{Status: mater.Applied}, nil
}
func (h *wave4RecoverHost) Release(context.Context, mater.Owner) error {
	h.releases.Add(1)
	return nil
}

func TestWave4RuntimeVisibilityAndLongUTF8Scope(t *testing.T) {
	// Arbitrary-length non-ASCII Scope must validate cleanly (zero artificial string caps).
	longScope := mater.Scope{
		Tenant:      "tenant-café-" + strings.Repeat("t", 5000),
		Application: "app-日本語-" + strings.Repeat("a", 5000),
		Subject:     "subj-🚀-" + strings.Repeat("s", 5000),
		Kind:        mater.Obligation,
	}
	if err := longScope.Validate(); err != nil {
		t.Fatalf("long UTF-8 scope rejected: %v", err)
	}

	limits := mater.Limits{
		MaxItems: 4, MaxBytes: 128, PassTimeout: 25 * time.Millisecond,
		Reconcile: time.Second, Yield: time.Millisecond, StaleRetries: 0,
	}

	// Side A: failure BEFORE ownership becomes visible -> Release must NOT be called.
	hPre := &wave4RecoverHost{failBeforeVisible: true}
	aPre, err := mater.New(longScope, hPre, func(x int) (int, error) { return x, nil }, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := aPre.Run(t.Context()); err == nil {
		t.Fatal("expected pre-visibility recover error")
	}
	if hPre.releases.Load() != 0 || aPre.State() != mater.StateStopped {
		t.Fatalf("pre-visibility failure called release or did not stop: releases=%d state=%v", hPre.releases.Load(), aPre.State())
	}

	// Side B: late recovery AFTER deadline -> epoch became visible, so Release MUST run once.
	hPost := &wave4RecoverHost{delayRecover: 45 * time.Millisecond}
	aPost, err := mater.New(longScope, hPost, func(x int) (int, error) { return x, nil }, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err := aPost.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "late recovery") {
		t.Fatalf("expected late recovery error, got %v", err)
	}
	if hPost.releases.Load() != 1 || aPost.State() != mater.StateStopped {
		t.Fatalf("post-visibility failure missed release: releases=%d state=%v", hPost.releases.Load(), aPost.State())
	}
}

type memDecisionStore struct {
	decisions map[string]string
	attempts  int64
}

func (s *memDecisionStore) Decision(scope, version string, _ time.Time) (string, bool, error) {
	v, ok := s.decisions[scope+"|"+version]
	return v, ok, nil
}
func (s *memDecisionStore) DeliveredDecision(scope, version string) (string, bool, error) {
	return "", false, nil
}
func (s *memDecisionStore) EvidenceEpoch(string, string) (int64, error) { return s.attempts, nil }
func (s *memDecisionStore) RetryDecisionAttempt(string) error           { s.attempts++; return nil }
func (s *memDecisionStore) SaveDecision(scope, version, body string, _ time.Time) error {
	s.decisions[scope+"|"+version] = body
	return nil
}

func TestWave4SubpackagesUTF8AndUnboundedCaps(t *testing.T) {
	// 1. effect.ShadowRecorder with >5000-byte non-ASCII mode/caseName.
	longCase := "case-café-日本語-" + strings.Repeat("c", 5000)
	longMode := "mode-日本語-" + strings.Repeat("m", 5000)
	rec := effect.NewShadowRecorderWithMode(longMode, longCase)
	if err := rec.Set(effect.CounterAttempts, 3); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	if err := rec.Add(effect.CounterAttempts, 2); err != nil {
		t.Fatalf("Add failed: %v", err)
	}
	rec.Compare(effect.Hold, effect.Hold, "match")
	rec.Compare(effect.RetrySame, effect.Hold, "mismatch")
	st := rec.Stats()
	rep := rec.Report()
	if st.Total != 2 || st.Matches != 1 || st.Disagreements != 1 || !st.DisagreementsMeasured {
		t.Fatalf("shadow stats mismatch: %+v", st)
	}
	if rep.Mode != longMode || rep.Case != longCase || rep.Attempts == nil || *rep.Attempts != 5 || rep.Unresolved != nil {
		t.Fatalf("shadow report mismatch: mode_ok=%v case_ok=%v attempts=%v unres=%v", rep.Mode == longMode, rep.Case == longCase, rep.Attempts, rep.Unresolved)
	}

	// 2. projection.View with >5000-byte non-ASCII pin and ApproveSilent before/after Commit.
	longPin := "pin-café-日本語-" + strings.Repeat("p", 5000)
	pScope := mater.Scope{Tenant: "demo", Application: "proj", Subject: "s1", Kind: mater.Projection}
	pLimits := mater.Limits{MaxItems: 4, MaxBytes: 1024, PassTimeout: time.Second, Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1}
	v, err := projection.New(pScope, pLimits,
		func(_ context.Context, pin string, _ mater.Limits) (string, int, error) { return pin, 10, nil },
		func(in string) (string, error) { return "val:" + in, nil },
	)
	if err != nil {
		t.Fatal(err)
	}
	ep, err := v.Recover(t.Context(), pScope)
	if err != nil || ep != 1 {
		t.Fatalf("projection Recover: ep=%d err=%v", ep, err)
	}
	v.ApproveSilent(longPin)
	snap, ready, err := v.Next(t.Context(), mater.Owner{Scope: pScope, Epoch: ep}, pLimits)
	if err != nil || !ready || snap.Guard.Version != longPin {
		t.Fatalf("projection Next: ready=%v ver_eq=%v err=%v", ready, snap.Guard.Version == longPin, err)
	}
	res, err := v.Commit(t.Context(), snap.Guard, "val:"+longPin)
	if err != nil || res.Status != mater.Applied {
		t.Fatalf("projection Commit: res=%+v err=%v", res, err)
	}
	if cur, ok := v.Current(); !ok || cur != "val:"+longPin {
		t.Fatalf("projection Current: ok=%v cur_eq=%v", ok, cur == "val:"+longPin)
	}
	// ApproveSilent invalidates synchronously before next commit.
	v.ApproveSilent("")
	if _, ok := v.Current(); ok {
		t.Fatal("projection ApproveSilent(\"\") failed to invalidate synchronously")
	}

	// 3. decision.Cached with >5000-byte non-ASCII Scope.
	longDecScope := "scope-café-日本語-" + strings.Repeat("d", 5000)
	ds := &memDecisionStore{decisions: map[string]string{}}
	got, err := decision.Cached(t.Context(), ds, decision.Request[string]{
		Scope: longDecScope, Version: decision.Version("v1", "café"),
		Now: time.Now(), TTL: time.Minute,
		Complete: func(_ context.Context, attemptID string) (string, error) { return "ok:" + attemptID, nil },
		Validate: func(string) error { return nil },
		New:      func(body string) string { return body },
	})
	if err != nil || !strings.HasPrefix(got, "ok:") {
		t.Fatalf("decision.Cached long scope failed: got=%q err=%v", got, err)
	}

	// 4. taskpoll.Clock pre-1970 & zero-time exact parity with Go time.Time.
	pre1970 := time.Date(1969, 12, 31, 23, 59, 50, 0, time.UTC)
	laterPre := pre1970.Add(5 * time.Second)
	var clk taskpoll.Clock
	clk.Observe(pre1970, taskpoll.Progress{Active: pre1970})
	if !clk.Start.Equal(pre1970) || !clk.LastActive.Equal(pre1970) {
		t.Fatalf("pre-1970 Observe failed: %+v", clk)
	}
	clk.Observe(laterPre, taskpoll.Progress{Active: laterPre})
	if !clk.LastProgress.Equal(laterPre) || clk.TimedOut(laterPre.Add(2*time.Second), taskpoll.Progress{}, taskpoll.Limits{SilentMax: 5 * time.Second, LiveMax: 10 * time.Second}) {
		t.Fatalf("pre-1970 progress/timeout parity failed: %+v", clk)
	}
	if !clk.TimedOut(laterPre.Add(6*time.Second), taskpoll.Progress{}, taskpoll.Limits{SilentMax: 5 * time.Second, LiveMax: 10 * time.Second}) {
		t.Fatal("pre-1970 timeout did not fire past SilentMax")
	}
}

func FuzzWave4RequestReplayAndBudgetConservation(f *testing.F) {
	f.Add("room-a", "conv-1", "review", "sha256:1", "room-a", "sha256:1", int64(100), int64(40), int64(25))
	f.Add(" ", "conv-1", "review", "sha256:1", "room-a", "sha256:1", int64(50), int64(60), int64(10))
	f.Add("café", "日本語", "purp", "d1", "café", "d2", int64(200), int64(80), int64(81))
	f.Fuzz(func(t *testing.T, d1, c1, p1, b1, d2, b2 string, total, holdAmt, settleAmt int64) {
		// Independent oracle for CheckRequestReplay on valid UTF-8 strings within policy field bounds.
		if utf8.ValidString(d1) && utf8.ValidString(c1) && utf8.ValidString(p1) && utf8.ValidString(b1) && utf8.ValidString(d2) && utf8.ValidString(b2) &&
			len(d1) <= 512 && len(c1) <= 512 && len(p1) <= 512 && len(b1) <= 512 && len(d2) <= 512 && len(b2) <= 512 {
			orig := mater.RequestBinding{Destination: d1, Conversation: c1, Purpose: p1, BodyDigest: b1}
			inc := mater.RequestBinding{Destination: d2, Conversation: c1, Purpose: p1, BodyDigest: b2}
			notAllBlank := func(b mater.RequestBinding) bool {
				trim := func(s string) string { return strings.TrimSpace(s) }
				return trim(b.Destination) != "" || trim(b.Conversation) != "" ||
					trim(b.Purpose) != "" || trim(b.BodyDigest) != ""
			}
			gotNew := mater.CheckRequestReplay(nil, inc)
			wantNew := mater.ReplayConflict
			if notAllBlank(inc) {
				wantNew = mater.ReplayNew
			}
			if gotNew != wantNew {
				t.Fatalf("CheckRequestReplay(nil, %+v)=%q want %q", inc, gotNew, wantNew)
			}
			gotDup := mater.CheckRequestReplay(&orig, inc)
			wantDup := mater.ReplayConflict
			if notAllBlank(orig) && notAllBlank(inc) && orig == inc {
				wantDup = mater.ReplayIdentical
			}
			if gotDup != wantDup {
				t.Fatalf("CheckRequestReplay(%+v, %+v)=%q want %q", orig, inc, gotDup, wantDup)
			}
		}

		// Conservation invariant for BudgetLedger across Reserve -> Settle -> Snapshot -> Restore.
		if total < 0 || total > 1_000_000 {
			return
		}
		l, err := mater.NewBoundedBudgetLedger(total, 4)
		if err != nil {
			t.Fatalf("valid total=%d failed: %v", total, err)
		}
		_ = l.Reserve("op-fuzz", holdAmt)
		_ = l.Settle("op-fuzz", settleAmt)
		if l.Held() < 0 || l.Spent() < 0 || l.Available() < 0 || l.Held()+l.Spent()+l.Available() != l.Total() {
			t.Fatalf("conservation broken: total=%d held=%d spent=%d avail=%d", l.Total(), l.Held(), l.Spent(), l.Available())
		}
		restored, err := mater.RestoreBudgetLedger(l.Snapshot())
		if err != nil {
			t.Fatalf("RestoreBudgetLedger(l.Snapshot()) failed: %v", err)
		}
		if restored.Held() != l.Held() || restored.Spent() != l.Spent() || restored.Available() != l.Available() {
			t.Fatalf("restored mismatch: got (%d,%d,%d) want (%d,%d,%d)", restored.Held(), restored.Spent(), restored.Available(), l.Held(), l.Spent(), l.Available())
		}
	})
}

type wave4ProjView struct {
	mu      sync.Mutex
	pin     string
	val     string
	unavail bool
	ok      bool
	longErr string
	loop    mater.Ada
	pub     chan struct{}
}

func (v *wave4ProjView) Run(ctx context.Context) error   { return v.loop.Run(ctx) }
func (v *wave4ProjView) Signal()                         { v.loop.Signal() }
func (v *wave4ProjView) Drain(ctx context.Context) error { return v.loop.Drain(ctx) }
func (v *wave4ProjView) State() mater.LifecycleState     { return v.loop.State() }
func (v *wave4ProjView) Published() <-chan struct{}      { return v.pub }
func (v *wave4ProjView) Approve(pin string) {
	v.mu.Lock()
	v.pin, v.val, v.unavail, v.ok = pin, "", false, false
	v.mu.Unlock()
	v.loop.Signal()
}
func (v *wave4ProjView) ApproveSilent(pin string) {
	v.mu.Lock()
	v.pin, v.val, v.unavail, v.ok = pin, "", false, false
	v.mu.Unlock()
}
func (v *wave4ProjView) Current() (string, string, bool, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.pin, v.val, v.unavail, v.ok
}

type wave4ProjHost struct {
	v     *wave4ProjView
	hooks contracttest.ProjectionHooks
	ep    uint64
	pass  int
}

func (h *wave4ProjHost) Recover(_ context.Context, _ mater.Scope) (uint64, error) {
	h.ep++
	return h.ep, nil
}
func (h *wave4ProjHost) Next(_ context.Context, o mater.Owner, _ mater.Limits) (mater.Snapshot[string], bool, error) {
	h.v.mu.Lock()
	pin, ok := h.v.pin, h.v.ok
	h.v.mu.Unlock()
	if pin == "" || ok {
		return mater.Snapshot[string]{}, false, nil
	}
	return mater.Snapshot[string]{Guard: mater.Guard{Owner: o, Revision: 1, Trigger: pin, Version: pin}, Input: pin, Items: 1, Bytes: len(pin)}, true, nil
}
func (h *wave4ProjHost) Commit(_ context.Context, g mater.Guard, out string) (mater.Result, error) {
	h.v.mu.Lock()
	defer h.v.mu.Unlock()
	if h.v.pin != g.Version {
		return mater.Result{Status: mater.Stale}, nil
	}
	if h.hooks.DamagedPins[g.Version] {
		h.v.val, h.v.unavail, h.v.ok = out, true, true
	} else {
		h.v.val, h.v.unavail, h.v.ok = out, false, true
	}
	select {
	case h.v.pub <- struct{}{}:
	default:
	}
	return mater.Result{Status: mater.Applied}, nil
}
func (h *wave4ProjHost) Release(context.Context, mater.Owner) error { return nil }

func TestWave4ContractProjectionsLongDamagedValue(t *testing.T) {
	// #175.6: >64-byte damaged pin value must pass contracttest.Projections without Fari cap error.
	longDamagedVal := "damaged-" + strings.Repeat("x", 96)
	contracttest.Projections(t, contracttest.ProjectionHarness{
		NewView: func(t *testing.T, hooks contracttest.ProjectionHooks) contracttest.ProjectionView {
			v := &wave4ProjView{pub: make(chan struct{}, 1), longErr: longDamagedVal}
			h := &wave4ProjHost{v: v, hooks: hooks}
			scope := mater.Scope{Tenant: "demo", Application: "proj", Subject: "p02", Kind: mater.Projection}
			ada, err := mater.New(scope, h, func(pin string) (string, error) {
				h.pass++
				if hooks.OnCompute != nil {
					hooks.OnCompute(pin, h.pass)
				}
				if h.pass == 1 && hooks.PassOneReady != nil {
					select {
					case hooks.PassOneReady <- struct{}{}:
					default:
					}
					if hooks.BlockPassOne != nil {
						<-hooks.BlockPassOne
					}
				}
				if hooks.DamagedPins[pin] {
					return longDamagedVal, nil
				}
				return hooks.ValidPins[pin], nil
			}, hooks.Limits)
			if err != nil {
				t.Fatal(err)
			}
			v.loop = ada
			return v
		},
	})
}
