package memory_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/WillBeebe/mater/memory"
)

func TestFileStoreCrashRecoveryAtomicSwitch(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "memstore")

	fs, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}

	m1 := baseManifest("m-crash-1", "p1", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	})
	gen1, err := fs.BuildGeneration(ctx, m1, map[string]memory.PagedSource{
		"src": memory.NewStaticSource(sampleRec(1, "k1", "seat-a", "c1", "durable body v1")),
	}, memory.BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatalf("BuildGeneration: %v", err)
	}
	if err := fs.UpdateLedger(memory.Ledger{Checkpoint: "cp-durable-1", OpenDuty: "review-1"}); err != nil {
		t.Fatalf("UpdateLedger: %v", err)
	}
	if err := fs.RecordForecast(memory.AdvisoryForecast{ID: "fc-disk", Tenant: "demo", Subject: "observer", Domain: "risk", Reason: "tie"}); err != nil {
		t.Fatalf("RecordForecast: %v", err)
	}

	// Simulate an interrupted mid-write crash: orphaned staging generation dir and orphaned .tmp-CURRENT file.
	brokenStage := filepath.Join(root, "staging", "broken-interrupted.tmp")
	if err := os.MkdirAll(brokenStage, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(brokenStage, "generation.json"), []byte("{partial-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	orphanCurrent := filepath.Join(root, ".tmp-CURRENT-99999")
	if err := os.WriteFile(orphanCurrent, []byte(`{"generationId":"broken"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Reopen store after simulated crash: active gen1, ledger, and forecast must survive intact,
	// and orphaned staging/temp files must be swept cleanly.
	reopened, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	if _, err := os.Stat(brokenStage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected broken staging dir swept on open, stat err=%v", err)
	}
	if _, err := os.Stat(orphanCurrent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan CURRENT temp file swept on open, stat err=%v", err)
	}
	active, ok := reopened.ActiveGeneration()
	if !ok || active.ID != gen1.ID || active.Report.LogicalDigest != gen1.Report.LogicalDigest {
		t.Fatalf("active generation altered after crash reopen: %+v ok=%v", active, ok)
	}
	l, ok := reopened.Ledger()
	if !ok || l.Checkpoint != "cp-durable-1" {
		t.Fatalf("ledger lost across reopen: %+v ok=%v", l, ok)
	}
	fcs, err := reopened.Forecasts("risk")
	if err != nil || len(fcs) != 1 {
		t.Fatalf("forecast lost across reopen: %+v err=%v", fcs, err)
	}

	// Verify active CURRENT generation checksum tamper fails closed on reopen.
	genJSONPath := filepath.Join(root, "generations", gen1.ID, "generation.json")
	if err := os.WriteFile(genJSONPath, []byte(`{"id":"tampered"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := memory.OpenFileStore(root, "demo", "observer"); !errors.Is(err, memory.ErrGenerationNotReady) {
		t.Fatalf("expected ErrGenerationNotReady on corrupted committed generation checksum, got %v", err)
	}
}

func TestFileStoreIdentityLockSymlinkRejectionAndRevokePersistence(t *testing.T) {
	ctx := t.Context()
	baseDir := t.TempDir()
	root := filepath.Join(baseDir, "store")

	fs, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatal(err)
	}
	m := baseManifest("m-fs", "p1", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	})
	rec := sampleRec(1, "k-sec", "seat-a", "c1", "labeled payload")
	rec.AccessLabels = []string{"lbl-a"}
	gen, err := fs.BuildGeneration(ctx, m, map[string]memory.PagedSource{"src": memory.NewStaticSource(rec)}, memory.BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatal(err)
	}
	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "c1", Purpose: "release", Task: "review-1"}
	if err := fs.PutDerivedSummary(memory.DerivedSummary{
		Key: "sum-lbl", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, Summary: "cached text", AccessLabels: []string{"lbl-a"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := fs.Revoke(memory.Revocation{Tenant: "demo", Subject: "observer", AccessLabel: "lbl-a"}); err != nil {
		t.Fatal(err)
	}

	// Cross-subject open against existing directory must fail closed.
	if _, err := memory.OpenFileStore(root, "demo", "other-subject"); !errors.Is(err, memory.ErrIdentityMismatch) {
		t.Fatalf("expected ErrIdentityMismatch on different subject reopen, got %v", err)
	}

	// Reopening with matching subject keeps derived summary purged and excerpt suppressed.
	reopened, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatal(err)
	}
	if _, hit, err := reopened.GetDerivedSummary(aud, "sum-lbl", gen.Pin); hit || err != nil {
		t.Fatalf("revoked cached summary resurfaced after reopen: hit=%v err=%v", hit, err)
	}
	if evs, err := reopened.QueryEvidence(aud, gen.Pin); err != nil || len(evs) != 0 {
		t.Fatalf("revoked excerpt resurfaced after reopen: %+v err=%v", evs, err)
	}

	// Symlinked store root must fail closed.
	symRoot := filepath.Join(baseDir, "symstore")
	if err := os.Symlink(root, symRoot); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := memory.OpenFileStore(symRoot, "demo", "observer"); !errors.Is(err, memory.ErrPathViolation) {
		t.Fatalf("expected ErrPathViolation for symlink root, got %v", err)
	}
}

func TestFileStoreReopenResetsSupersededGenerationStatus(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "superseded")

	fs, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	m1 := baseManifest("m-1", "p1", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	})
	gen1, err := fs.BuildGeneration(ctx, m1, map[string]memory.PagedSource{
		"src": memory.NewStaticSource(sampleRec(1, "k1", "seat-a", "c1", "v1")),
	}, memory.BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatalf("gen1: %v", err)
	}
	m2 := baseManifest("m-2", "p2", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	})
	gen2, err := fs.BuildGeneration(ctx, m2, map[string]memory.PagedSource{
		"src": memory.NewStaticSource(sampleRec(2, "k2", "seat-a", "c1", "v2")),
	}, memory.BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatalf("gen2: %v", err)
	}

	reopened, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got1, ok1 := reopened.GenerationByID(gen1.ID)
	if !ok1 || got1.Report.Status != memory.GenerationSuperseded {
		t.Fatalf("expected superseded gen1 status after reopen, got ok=%v status=%s", ok1, got1.Report.Status)
	}
	got2, ok2 := reopened.GenerationByID(gen2.ID)
	if !ok2 || got2.Report.Status != memory.GenerationActive {
		t.Fatalf("expected active gen2 status after reopen, got ok=%v status=%s", ok2, got2.Report.Status)
	}
}

func TestFileStoreConcurrentRace(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "racefs")
	fs, err := memory.OpenFileStore(root, "demo", "observer")
	if err != nil {
		t.Fatal(err)
	}
	m := baseManifest("m-race-fs", "p1", memory.SourceEntry{
		SourceID: "src", Placement: "local", Lineage: "main", Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	})
	src := memory.NewStaticSource(
		sampleRec(1, "k1", "seat-a", "c1", "msg1"),
		sampleRec(2, "k2", "seat-a", "c1", "msg2"),
	)
	if _, err := fs.BuildGeneration(ctx, m, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{AutoActivate: true}); err != nil {
		t.Fatal(err)
	}
	_ = fs.UpdateLedger(memory.Ledger{Checkpoint: "cp-init", OpenDuty: "duty-1"})
	aud := memory.Audience{Tenant: "demo", Subject: "observer", Principal: "seat-a", Conversation: "c1", Purpose: "release", Task: "review-1"}

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 12 {
				if pin, ok := fs.CurrentPin(); ok {
					_, _ = fs.QueryEvidence(aud, pin)
					_, _ = fs.FirstWake(aud, pin, memory.FirstWakeOptions{})
				}
				switch i % 3 {
				case 0:
					_, _ = fs.BuildGeneration(ctx, m, map[string]memory.PagedSource{"src": src}, memory.BuildOptions{PageSize: 1, AutoActivate: true})
				case 1:
					_ = fs.UpdateLedger(memory.Ledger{Checkpoint: fmt.Sprintf("cp-%d-%d", id, i), OpenDuty: "duty-1"})
				case 2:
					_ = fs.RecordForecast(memory.AdvisoryForecast{ID: fmt.Sprintf("fc-%d-%d", id, i), Tenant: "demo", Subject: "observer", Domain: "risk"})
				}
			}
		}(g)
	}
	wg.Wait()
}
