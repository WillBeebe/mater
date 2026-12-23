package effect_test

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/mater/effect"
)

func TestShadowRecorderJSONSchemaAndNullSemantics(t *testing.T) {
	rec := effect.NewShadowRecorder("lost-reply")
	rep := rec.Report()
	if rep.AllMeasured() {
		t.Fatal("fresh ShadowRecorder reported AllMeasured=true")
	}
	if rep.HasDisagreements() {
		t.Fatal("unmeasured recorder reported HasDisagreements=true")
	}

	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	wantEmpty := `{"contract":"mater/v0.1","mode":"shadow","case":"lost-reply","attempts":null,"receiverChanges":null,"openReservations":null,"unresolved":null,"idleModelCalls":null,"staleCommits":null,"unauthorizedSends":null,"crossScopeReads":null,"disagreements":null}`
	if string(raw) != wantEmpty {
		t.Fatalf("unmeasured JSON:\n got: %s\nwant: %s", string(raw), wantEmpty)
	}

	// Zero-value recorder must also default contract and mode cleanly.
	var zero effect.ShadowRecorder
	zraw, err := json.Marshal(&zero)
	if err != nil {
		t.Fatalf("Marshal zero: %v", err)
	}
	if !strings.Contains(string(zraw), `"contract":"mater/v0.1"`) || !strings.Contains(string(zraw), `"mode":"shadow"`) {
		t.Fatalf("zero recorder missing defaults: %s", string(zraw))
	}

	// Recording a matching comparison measures disagreements as 0 (not null)
	// and never leaks comparison Reason text into the redacted JSON report.
	c1 := rec.Compare(effect.Hold, effect.Hold, "private-receipt-12345")
	if !c1.Match {
		t.Fatalf("expected match: %+v", c1)
	}
	c2 := rec.CompareRecovery(effect.RetrySame, effect.Uncertain, effect.Replay{GateCurrent: true, DurableDeduplication: false}, "secret-body-digest")
	if c2.Match || c2.Mater != effect.Hold {
		t.Fatalf("expected mismatch against Hold: %+v", c2)
	}

	stats := rec.Stats()
	if !stats.DisagreementsMeasured || stats.Total != 2 || stats.Matches != 1 || stats.Disagreements != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(rec.Comparisons()) != 2 {
		t.Fatalf("comparisons len=%d, want 2", len(rec.Comparisons()))
	}

	for _, c := range []effect.ShadowCounter{
		effect.CounterAttempts,
		effect.CounterReceiverChanges,
		effect.CounterOpenReservations,
		effect.CounterUnresolved,
		effect.CounterIdleModelCalls,
		effect.CounterStaleCommits,
		effect.CounterUnauthorizedSends,
		effect.CounterCrossScopeReads,
	} {
		if err := rec.Add(c, 0); err != nil {
			t.Fatalf("Add(%s, 0): %v", c, err)
		}
	}
	if err := rec.Add(effect.CounterAttempts, 3); err != nil {
		t.Fatal(err)
	}
	if err := rec.Set(effect.CounterReceiverChanges, 1); err != nil {
		t.Fatal(err)
	}

	fullRep := rec.Report()
	if !fullRep.AllMeasured() || !fullRep.HasDisagreements() {
		t.Fatalf("expected AllMeasured=true HasDisagreements=true, got %+v", fullRep)
	}
	// Mutating Report pointers must not mutate recorder state.
	*fullRep.Attempts = 999
	if *rec.Report().Attempts != 3 {
		t.Fatal("Report pointer mutation leaked into ShadowRecorder")
	}

	fullRaw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal full: %v", err)
	}
	if strings.Contains(string(fullRaw), "private-receipt") || strings.Contains(string(fullRaw), "secret-body-digest") {
		t.Fatalf("shadow JSON leaked comparison reason: %s", string(fullRaw))
	}
	wantFull := `{"contract":"mater/v0.1","mode":"shadow","case":"lost-reply","attempts":3,"receiverChanges":1,"openReservations":0,"unresolved":0,"idleModelCalls":0,"staleCommits":0,"unauthorizedSends":0,"crossScopeReads":0,"disagreements":1}`
	if string(fullRaw) != wantFull {
		t.Fatalf("measured JSON:\n got: %s\nwant: %s", string(fullRaw), wantFull)
	}
}

func TestShadowRecorderErrorsAndConcurrency(t *testing.T) {
	rec := effect.NewShadowRecorderWithMode("cutover-shadow", "concurrent-race")
	if err := rec.Set("bogus", 1); !errors.Is(err, effect.ErrUnknownCounter) {
		t.Fatalf("unknown counter Set err=%v", err)
	}
	if err := rec.Add("bogus", 1); !errors.Is(err, effect.ErrUnknownCounter) {
		t.Fatalf("unknown counter Add err=%v", err)
	}
	if err := rec.Set(effect.CounterAttempts, -1); !errors.Is(err, effect.ErrNegativeCount) {
		t.Fatalf("negative Set err=%v", err)
	}
	if err := rec.Add(effect.CounterAttempts, -2); !errors.Is(err, effect.ErrNegativeCount) {
		t.Fatalf("negative Add err=%v", err)
	}

	const workers = 16
	const perWorker = 25
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				_ = rec.Add(effect.CounterAttempts, 1)
				if i%5 == 0 {
					rec.CompareRecovery(effect.RetrySame, effect.Uncertain, effect.Replay{GateCurrent: true}, "mismatch")
				} else {
					rec.Compare(effect.RecordApplied, effect.RecordApplied, "match")
				}
				_, _ = json.Marshal(rec)
				_ = rec.Stats()
				_ = rec.Comparisons()
			}
		}()
	}
	wg.Wait()

	rep := rec.Report()
	stats := rec.Stats()
	wantTotal := int64(workers * perWorker)
	wantDisagreements := int64(workers * (perWorker / 5))
	if rep.Mode != "cutover-shadow" || rep.Attempts == nil || *rep.Attempts != wantTotal {
		t.Fatalf("unexpected report: %+v", rep)
	}
	if stats.Total != wantTotal || stats.Disagreements != wantDisagreements || stats.Matches != wantTotal-wantDisagreements {
		t.Fatalf("unexpected concurrent stats: %+v", stats)
	}
	if rep.Disagreements == nil || *rep.Disagreements != wantDisagreements {
		t.Fatalf("report disagreements=%v, want %d", rep.Disagreements, wantDisagreements)
	}
}
