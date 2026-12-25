package memory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/projection"
)

var (
	_ RevocationObservable = (*FileStore)(nil)

	errInjectedFileFault = errors.New("memory: injected filesystem fault")
)

type phaseFaultRule struct {
	target string
	phase  durable.Phase
	err    error
}

// fileFaultFS wraps durable.OSFS with deterministic target- and phase-scoped
// fault injection across pre-rename and post-rename durability boundaries.
type fileFaultFS struct {
	base durable.OSFS

	mu               sync.Mutex
	phaseTarget      string
	phase            durable.Phase
	phaseErr         error
	queuedPhase      *phaseFaultRule
	failRemoveTarget string
	failRemoveErr    error
	afterRemove      *phaseFaultRule
	failGenRename    error
	shortWrite       bool
	zeroWrite        bool
	lastRenamed      string
	removeCalls      atomic.Int32
}

func newFileFaultFS() *fileFaultFS {
	return &fileFaultFS{}
}

func (f *fileFaultFS) Clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.phaseTarget = ""
	f.phase = ""
	f.phaseErr = nil
	f.queuedPhase = nil
	f.failRemoveTarget = ""
	f.failRemoveErr = nil
	f.afterRemove = nil
	f.failGenRename = nil
	f.shortWrite = false
	f.zeroWrite = false
}

func (f *fileFaultFS) armPhase(targetOrDir string, phase durable.Phase, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.phaseTarget = targetOrDir
	f.phase = phase
	f.phaseErr = err
	f.shortWrite = false
	f.zeroWrite = false
}

func (f *fileFaultFS) armQueuedPhase(targetOrDir string, phase durable.Phase, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.queuedPhase = &phaseFaultRule{target: targetOrDir, phase: phase, err: err}
}

func (f *fileFaultFS) armRemoveFail(target string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.failRemoveTarget = target
	f.failRemoveErr = err
}

func (f *fileFaultFS) armDirAfterRemove(target string, phase durable.Phase, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.afterRemove = &phaseFaultRule{target: target, phase: phase, err: err}
}

func (f *fileFaultFS) advancePhaseLocked() {
	if f.queuedPhase != nil {
		next := f.queuedPhase
		f.queuedPhase = nil
		f.phaseTarget = next.target
		f.phase = next.phase
		f.phaseErr = next.err
	} else {
		f.phaseTarget = ""
		f.phase = ""
		f.phaseErr = nil
	}
	f.shortWrite = false
	f.zeroWrite = false
}

func (f *fileFaultFS) armGenRenameOnce(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.failGenRename = err
}

func (f *fileFaultFS) armShortWrite(target string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		err = errInjectedFileFault
	}
	f.phaseTarget = target
	f.phase = durable.PhaseWrite
	f.phaseErr = err
	f.shortWrite = true
	f.zeroWrite = false
}

func (f *fileFaultFS) armZeroWrite(target string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.phaseTarget = target
	f.phase = durable.PhaseWrite
	f.phaseErr = nil
	f.shortWrite = false
	f.zeroWrite = true
}

func patternMatchesTarget(pattern, target string) bool {
	if target == "" {
		return true
	}
	return strings.HasPrefix(pattern, ".tmp-"+target+"-")
}

func (f *fileFaultFS) consumePhase(target string, phase durable.Phase) (bool, error, bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.phase != phase {
		return false, nil, false, false
	}
	if f.phaseTarget != "" && f.phaseTarget != target {
		return false, nil, false, false
	}
	err := f.phaseErr
	sw, zw := f.shortWrite, f.zeroWrite
	f.advancePhaseLocked()
	return true, err, sw, zw
}

func (f *fileFaultFS) dirMatchesRuleLocked(dir string) (string, bool) {
	if f.phase != durable.PhaseOpenDir && f.phase != durable.PhaseSyncDir && f.phase != durable.PhaseCloseDir {
		return "", false
	}
	if f.phaseTarget == "" {
		return "", true
	}
	dirBase := filepath.Base(dir)
	switch {
	case f.phaseTarget == dirGenerations && dirBase == dirGenerations:
		return dirGenerations, true
	case f.phaseTarget == dirStaging && strings.HasSuffix(dirBase, ".tmp") && filepath.Base(filepath.Dir(dir)) == dirStaging:
		return dirStaging, true
	case f.lastRenamed == f.phaseTarget:
		return f.lastRenamed, true
	default:
		return "", false
	}
}

func (f *fileFaultFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	f.mu.Lock()
	if f.phase == durable.PhaseCreateTemp && patternMatchesTarget(pattern, f.phaseTarget) {
		err := f.phaseErr
		f.advancePhaseLocked()
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()

	tf, err := f.base.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	target := strings.TrimPrefix(pattern, ".tmp-")
	target = strings.TrimSuffix(target, "-*")
	return &fileFaultTemp{base: tf, fs: f, target: target}, nil
}

func (f *fileFaultFS) Rename(oldpath, newpath string) error {
	f.mu.Lock()
	if filepath.Base(filepath.Dir(newpath)) == dirGenerations && strings.HasSuffix(oldpath, ".tmp") && f.failGenRename != nil {
		err := f.failGenRename
		f.failGenRename = nil
		f.mu.Unlock()
		return err
	}
	target := filepath.Base(newpath)
	if f.phase == durable.PhaseRename && (f.phaseTarget == "" || f.phaseTarget == target) {
		err := f.phaseErr
		f.advancePhaseLocked()
		f.mu.Unlock()
		return err
	}
	f.lastRenamed = target
	f.mu.Unlock()
	return f.base.Rename(oldpath, newpath)
}

func (f *fileFaultFS) Remove(name string) error {
	f.removeCalls.Add(1)
	base := filepath.Base(name)
	f.mu.Lock()
	if f.failRemoveTarget != "" && f.failRemoveTarget == base {
		err := f.failRemoveErr
		f.failRemoveTarget = ""
		f.failRemoveErr = nil
		f.mu.Unlock()
		return err
	}
	f.mu.Unlock()

	if err := f.base.Remove(name); err != nil {
		return err
	}

	f.mu.Lock()
	if f.afterRemove != nil && (f.afterRemove.target == "" || f.afterRemove.target == base) {
		rule := f.afterRemove
		f.afterRemove = nil
		f.phaseTarget = rule.target
		f.lastRenamed = rule.target
		f.phase = rule.phase
		f.phaseErr = rule.err
	}
	f.mu.Unlock()
	return nil
}

func (f *fileFaultFS) OpenDir(dir string) (durable.SyncCloser, error) {
	f.mu.Lock()
	matchedTarget, match := f.dirMatchesRuleLocked(dir)
	if match && f.phase == durable.PhaseOpenDir {
		err := f.phaseErr
		f.advancePhaseLocked()
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()

	d, err := f.base.OpenDir(dir)
	if err != nil {
		return nil, err
	}
	return &fileFaultDir{base: d, fs: f, target: matchedTarget, dir: dir}, nil
}

type fileFaultTemp struct {
	base   durable.TempFile
	fs     *fileFaultFS
	target string
}

func (t *fileFaultTemp) Name() string { return t.base.Name() }

func (t *fileFaultTemp) Chmod(mode os.FileMode) error {
	if hit, err, _, _ := t.fs.consumePhase(t.target, durable.PhaseChmod); hit {
		return err
	}
	return t.base.Chmod(mode)
}

func (t *fileFaultTemp) Write(p []byte) (int, error) {
	if hit, err, shortW, zeroW := t.fs.consumePhase(t.target, durable.PhaseWrite); hit {
		if zeroW {
			return 0, nil
		}
		if shortW && len(p) > 1 {
			n, _ := t.base.Write(p[:len(p)/2])
			return n, err
		}
		return 0, err
	}
	return t.base.Write(p)
}

func (t *fileFaultTemp) Sync() error {
	if hit, err, _, _ := t.fs.consumePhase(t.target, durable.PhaseSyncTemp); hit {
		return err
	}
	return t.base.Sync()
}

func (t *fileFaultTemp) Close() error {
	if hit, err, _, _ := t.fs.consumePhase(t.target, durable.PhaseCloseTemp); hit {
		_ = t.base.Close()
		return err
	}
	return t.base.Close()
}

type fileFaultDir struct {
	base   durable.SyncCloser
	fs     *fileFaultFS
	target string
	dir    string
}

func (d *fileFaultDir) Sync() error {
	d.fs.mu.Lock()
	matchedTarget, match := d.fs.dirMatchesRuleLocked(d.dir)
	if match && d.fs.phase == durable.PhaseSyncDir && (d.target == "" || d.target == matchedTarget || d.fs.phaseTarget == "") {
		err := d.fs.phaseErr
		d.fs.advancePhaseLocked()
		d.fs.mu.Unlock()
		return err
	}
	d.fs.mu.Unlock()
	return d.base.Sync()
}

func (d *fileFaultDir) Close() error {
	d.fs.mu.Lock()
	matchedTarget, match := d.fs.dirMatchesRuleLocked(d.dir)
	if match && d.fs.phase == durable.PhaseCloseDir && (d.target == "" || d.target == matchedTarget || d.fs.phaseTarget == "") {
		err := d.fs.phaseErr
		d.fs.advancePhaseLocked()
		d.fs.mu.Unlock()
		_ = d.base.Close()
		return err
	}
	d.fs.mu.Unlock()
	return d.base.Close()
}

type fileProjVal struct {
	pin   string
	value string
}

func openFaultFileStore(t *testing.T, root, tenant, subject string) (*FileStore, *fileFaultFS) {
	t.Helper()
	if root == "" {
		root = t.TempDir()
	}
	fs, err := OpenFileStore(root, tenant, subject)
	if err != nil {
		t.Fatalf("OpenFileStore(%q): %v", root, err)
	}
	ffs := newFileFaultFS()
	fs.setReplacer(&durable.Replacer{FS: ffs})
	return fs, ffs
}

func assertNoTempFilesInDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".tmp-") || strings.HasSuffix(entry.Name(), ".tmp") {
			t.Fatalf("unexpected temp/staging entry %q in %s", entry.Name(), dir)
		}
	}
}

func TestFileStoreRevocationObservableAndViewInvalidation(t *testing.T) {
	ctx := t.Context()
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fs, err := OpenFileStore(t.TempDir(), "demo", "observer")
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	entry := SourceEntry{SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary, Writer: "w-a", Required: true}
	srcKey := SourceKey(entry.SourceID, entry.Placement)
	manifest := SourceManifest{ManifestID: "man-obs", Tenant: "demo", Subject: "observer", PolicyRevision: "pol-1", CreatedAt: baseTime, Sources: []SourceEntry{entry}}

	recAliceRel := SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
		RecordKey: "rk-ar", LogicalID: "log-ar", Version: 1, Seq: 1, Status: RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "release",
		Author: "ed", Attribution: AttributionSelf, Body: "alice release", AccessLabels: []string{"restricted"},
	}
	recAliceEmpty := SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
		RecordKey: "rk-ae", LogicalID: "log-ae", Version: 1, Seq: 2, Status: RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "",
		Author: "ed", Attribution: AttributionSelf, Body: "alice empty purpose",
	}
	recBobRel := SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
		RecordKey: "rk-br", LogicalID: "log-br", Version: 1, Seq: 3, Status: RecordClosed,
		Tenant: "demo", Subject: "observer", Principal: "bob", Conversation: "release", Purpose: "release",
		Author: "ed", Attribution: AttributionSelf, Body: "bob release", AccessLabels: []string{"public"},
	}
	gen, err := fs.BuildGeneration(ctx, manifest, map[string]PagedSource{srcKey: NewStaticSource(recAliceRel, recAliceEmpty, recBobRel)}, BuildOptions{AutoActivate: true, Now: baseTime})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-obs"}); err != nil {
		t.Fatal(err)
	}

	audAliceRel := Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "release"}
	audAliceAudit := Audience{Tenant: "demo", Subject: "observer", Principal: "alice", Conversation: "release", Purpose: "audit"}
	audBobRel := Audience{Tenant: "demo", Subject: "observer", Principal: "bob", Conversation: "release", Purpose: "release"}
	audWildcard := Audience{Tenant: "demo", Subject: "observer"}
	limits := mater.Limits{MaxItems: 8, MaxBytes: 4096, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 2}

	attach := func(aud Audience, app string) (*projection.FencedView[fileProjVal, fileProjVal], chan struct{}, context.CancelFunc, <-chan error) {
		t.Helper()
		pubCh := make(chan struct{}, 2)
		v, verr := projection.NewFencedWithHooks(mater.Scope{
			Tenant: aud.Tenant, Application: app, Subject: aud.Principal + ":" + aud.Purpose, Kind: mater.Projection,
		}, limits, projection.FencedOptions[fileProjVal]{
			OnPublish: func(mater.Guard, fileProjVal) {
				select {
				case pubCh <- struct{}{}:
				default:
				}
			},
		}, func(_ context.Context, pin string, _ mater.Limits) (fileProjVal, int, error) {
			w, werr := fs.FirstWake(aud, pin, FirstWakeOptions{})
			if werr != nil {
				return fileProjVal{}, 0, werr
			}
			return fileProjVal{pin: pin, value: w.Checkpoint}, len(pin) + len(w.Checkpoint), nil
		}, func(in fileProjVal) (fileProjVal, error) { return in, nil })
		if verr != nil {
			t.Fatal(verr)
		}
		ep, det := fs.SubscribeRevocation(aud, v.Revoke)
		v.AttachInvalidation(ep, det)
		runCtx, cancel := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() { runDone <- v.Run(runCtx) }()
		v.Approve(gen.Pin)
		select {
		case <-pubCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for %s publish", app)
		}
		return v, pubCh, cancel, runDone
	}

	vAR, _, cancelAR, runAR := attach(audAliceRel, "ar")
	vAA, _, cancelAA, runAA := attach(audAliceAudit, "aa")
	vBob, _, cancelB, runB := attach(audBobRel, "bob")

	var wildCalls atomic.Int32
	wildEp, unsubWild := fs.SubscribeRevocation(audWildcard, func() {
		wildCalls.Add(1)
		_ = fs.RevocationEpoch()
		_ = fs.Revocations()
	})

	if got := fs.RevocationSubscriberCount(); got != 4 {
		t.Fatalf("RevocationSubscriberCount=%d, want 4", got)
	}

	// Revoke Alice's release purpose:
	// - vAR and vAA invalidate synchronously (empty-purpose soundness).
	// - wildcard observer fires once.
	// - vBob (disjoint principal) remains published!
	if err := fs.Revoke(Revocation{
		ID: "rev-alice", Tenant: "demo", Subject: "observer",
		Principal: "alice", Conversation: "release", Purpose: "release",
	}); err != nil {
		t.Fatalf("Revoke(alice): %v", err)
	}
	if _, ok := vAR.Current(); ok {
		t.Fatal("vAR not invalidated")
	}
	if _, ok := vAA.Current(); ok {
		t.Fatal("vAA not invalidated (empty-purpose soundness)")
	}
	if outB, ok := vBob.Current(); !ok || outB.pin != gen.Pin {
		t.Fatalf("disjoint principal vBob erroneously invalidated: (%+v, ok=%v)", outB, ok)
	}
	if wildCalls.Load() != 1 || wildEp() != 1 || fs.RevocationEpoch() != 1 {
		t.Fatalf("wildCalls=%d wildEp=%d epoch=%d", wildCalls.Load(), wildEp(), fs.RevocationEpoch())
	}
	if got := fs.RevocationSubscriberCount(); got != 4 {
		t.Fatalf("RevocationSubscriberCount after revoke=%d, want 4", got)
	}

	for _, s := range []struct {
		v      *projection.FencedView[fileProjVal, fileProjVal]
		cancel context.CancelFunc
		done   <-chan error
	}{
		{vAR, cancelAR, runAR},
		{vAA, cancelAA, runAA},
		{vBob, cancelB, runB},
	} {
		_ = s.v.Drain(ctx)
		s.cancel()
		if rerr := <-s.done; rerr != nil {
			t.Fatalf("Run: %v", rerr)
		}
	}
	unsubWild()
	unsubWild()
	if got := fs.RevocationSubscriberCount(); got != 0 {
		t.Fatalf("final RevocationSubscriberCount=%d, want 0", got)
	}
}

func TestFileStorePreRenamePhasesRollbackAndRetry(t *testing.T) {
	t.Run("identity_init_pre_rename_clean_recovery", func(t *testing.T) {
		root := t.TempDir()
		ffs := newFileFaultFS()
		ffs.armPhase(fileIdentity, durable.PhaseWrite, errInjectedFileFault)
		if _, err := openFileStoreWithReplacer(root, "demo", "observer", &durable.Replacer{FS: ffs}); err == nil || !durable.IsNotReplaced(err) {
			t.Fatalf("openFileStoreWithReplacer err=%v, want OutcomeNotReplaced", err)
		}
		assertNoTempFilesInDir(t, root)
		if _, err := os.Stat(filepath.Join(root, fileIdentity)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("identity.json unexpectedly exists after pre-rename fault: %v", err)
		}
		reopened, err := OpenFileStore(root, "demo", "observer")
		if err != nil {
			t.Fatalf("recovery OpenFileStore failed: %v", err)
		}
		info, err := os.Stat(filepath.Join(reopened.Root(), fileIdentity))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("identity.json stat=(%+v, %v), want 0600", info, err)
		}
	})

	cases := []struct {
		name      string
		arm       func(*fileFaultFS, string)
		wantPhase durable.Phase
		wantErr   error
	}{
		{"create_temp", func(f *fileFaultFS, target string) { f.armPhase(target, durable.PhaseCreateTemp, errInjectedFileFault) }, durable.PhaseCreateTemp, errInjectedFileFault},
		{"chmod", func(f *fileFaultFS, target string) { f.armPhase(target, durable.PhaseChmod, errInjectedFileFault) }, durable.PhaseChmod, errInjectedFileFault},
		{"write_short_err", func(f *fileFaultFS, target string) { f.armShortWrite(target, errInjectedFileFault) }, durable.PhaseWrite, errInjectedFileFault},
		{"write_zero_progress", func(f *fileFaultFS, target string) { f.armZeroWrite(target) }, durable.PhaseWrite, io.ErrShortWrite},
		{"sync_temp", func(f *fileFaultFS, target string) { f.armPhase(target, durable.PhaseSyncTemp, errInjectedFileFault) }, durable.PhaseSyncTemp, errInjectedFileFault},
		{"close_temp", func(f *fileFaultFS, target string) { f.armPhase(target, durable.PhaseCloseTemp, errInjectedFileFault) }, durable.PhaseCloseTemp, errInjectedFileFault},
		{"rename", func(f *fileFaultFS, target string) { f.armPhase(target, durable.PhaseRename, errInjectedFileFault) }, durable.PhaseRename, errInjectedFileFault},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs, ffs := openFaultFileStore(t, "", "demo", "observer")
			if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-base", OpenDuty: "duty-base"}); err != nil {
				t.Fatal(err)
			}
			ledgerPath := filepath.Join(fs.Root(), fileLedger)
			beforeBytes, err := os.ReadFile(ledgerPath)
			if err != nil {
				t.Fatal(err)
			}

			tc.arm(ffs, fileLedger)
			err = fs.UpdateLedger(Ledger{Checkpoint: "cp-failed", OpenDuty: "duty-failed"})
			if err == nil || !durable.IsNotReplaced(err) || durable.IsDurabilityUnknown(err) {
				t.Fatalf("UpdateLedger err=%v, want OutcomeNotReplaced only", err)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err=%v, want underlying %v", err, tc.wantErr)
			}
			var de *durable.Error
			if !errors.As(err, &de) || de.Phase != tc.wantPhase || de.Outcome != durable.OutcomeNotReplaced {
				t.Fatalf("durable.Error=%+v, want phase=%s outcome=%s", de, tc.wantPhase, durable.OutcomeNotReplaced)
			}
			gotBytes, err := os.ReadFile(ledgerPath)
			if err != nil || !bytes.Equal(beforeBytes, gotBytes) {
				t.Fatalf("ledger.json mutated on pre-rename fault %s", tc.wantPhase)
			}
			assertNoTempFilesInDir(t, fs.Root())
			if cur, ok := fs.Ledger(); !ok || cur.Checkpoint != "cp-base" {
				t.Fatalf("live ledger mutated on pre-rename fault: (%+v, %v)", cur, ok)
			}

			if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-retry", OpenDuty: "duty-retry"}); err != nil {
				t.Fatalf("retry UpdateLedger: %v", err)
			}
			reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if cur, ok := reopened.Ledger(); !ok || cur.Checkpoint != "cp-retry" {
				t.Fatalf("reopened ledger=(%+v, %v), want cp-retry", cur, ok)
			}
		})
	}

	t.Run("all_mutators_pre_rename_rollback_and_retry", func(t *testing.T) {
		ctx := t.Context()
		baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
		entry := SourceEntry{SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary, Writer: "w-a", Required: true}
		srcKey := SourceKey(entry.SourceID, entry.Placement)
		aud := Audience{Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "c1", Purpose: "inspect"}
		manifest := func(pol string) SourceManifest {
			return SourceManifest{ManifestID: "man-" + pol, Tenant: "demo", Subject: "observer", PolicyRevision: pol, CreatedAt: baseTime, Sources: []SourceEntry{entry}}
		}
		makeRec := func(rk string, seq uint64) SourceRecord {
			return SourceRecord{
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
				RecordKey: rk, LogicalID: rk, Version: 1, Seq: seq, Status: RecordClosed,
				Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "c1", Purpose: "inspect",
				Author: "ed", Attribution: AttributionSelf, Body: "body-" + rk, AccessLabels: []string{"secret"},
			}
		}

		fs, ffs := openFaultFileStore(t, "", "demo", "observer")
		g1, err := fs.BuildGeneration(ctx, manifest("pol-1"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-1", 1))}, BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatal(err)
		}
		if err := fs.PutDerivedSummary(DerivedSummary{Key: "sum-1", Audience: aud, GenerationID: g1.ID, Pin: g1.Pin, Summary: "v1", AccessLabels: []string{"secret"}}); err != nil {
			t.Fatal(err)
		}
		if err := fs.RecordForecast(AdvisoryForecast{ID: "fc-1", Tenant: "demo", Subject: "observer", Domain: "risk", Pin: g1.Pin}); err != nil {
			t.Fatal(err)
		}

		// 1. BuildGeneration staging SHA256SUMS + RenameGeneration + CURRENT faults keep g1 active.
		ffs.armPhase(fileSHA256SUMS, durable.PhaseRename, errInjectedFileFault)
		if _, err := fs.BuildGeneration(ctx, manifest("pol-s"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-s", 2))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)}); !durable.IsNotReplaced(err) {
			t.Fatalf("SHA256SUMS err=%v", err)
		}
		assertNoTempFilesInDir(t, filepath.Join(fs.Root(), dirStaging))

		ffs.armGenRenameOnce(errInjectedFileFault)
		if _, err := fs.BuildGeneration(ctx, manifest("pol-r"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-r", 3))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(2 * time.Minute)}); !errors.Is(err, errInjectedFileFault) {
			t.Fatalf("RenameGeneration err=%v", err)
		}
		assertNoTempFilesInDir(t, filepath.Join(fs.Root(), dirStaging))

		ffs.armPhase(fileCurrent, durable.PhaseRename, errInjectedFileFault)
		if _, err := fs.BuildGeneration(ctx, manifest("pol-c"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-c", 4))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(3 * time.Minute)}); !durable.IsNotReplaced(err) {
			t.Fatalf("CURRENT build err=%v", err)
		}
		if active, ok := fs.ActiveGeneration(); !ok || active.ID != g1.ID {
			t.Fatalf("active drifted on BuildGeneration CURRENT fault: (%s, %v)", active.ID, ok)
		}

		// 2. Staged g2 + ActivateGeneration / RollbackGeneration CURRENT pre-rename rollback.
		g2, err := fs.BuildGeneration(ctx, manifest("pol-2"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-2", 5))}, BuildOptions{AutoActivate: false, Now: baseTime.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		ffs.armPhase(fileCurrent, durable.PhaseRename, errInjectedFileFault)
		if _, err := fs.ActivateGeneration(ctx, g2.ID, "pol-2"); !durable.IsNotReplaced(err) {
			t.Fatalf("ActivateGeneration err=%v", err)
		}
		if active, _ := fs.ActiveGeneration(); active.ID != g1.ID {
			t.Fatalf("ActivateGeneration failed to roll back live active: got %s, want %s", active.ID, g1.ID)
		}
		if gotG2, _ := fs.GenerationByID(g2.ID); gotG2.Report.Status != GenerationValidated {
			t.Fatalf("g2 status=%s, want validated", gotG2.Report.Status)
		}
		if _, err := fs.ActivateGeneration(ctx, g2.ID, "pol-2"); err != nil {
			t.Fatalf("retry ActivateGeneration: %v", err)
		}
		ffs.armPhase(fileCurrent, durable.PhaseRename, errInjectedFileFault)
		if _, err := fs.RollbackGeneration(ctx, g1.ID); !durable.IsNotReplaced(err) {
			t.Fatalf("RollbackGeneration err=%v", err)
		}
		if active, _ := fs.ActiveGeneration(); active.ID != g2.ID {
			t.Fatalf("RollbackGeneration failed to roll back live active: got %s, want %s", active.ID, g2.ID)
		}

		// 3. PutDerivedSummary & RecordForecast pre-rename rollback + no duplicate on retry.
		ffs.armPhase(fileSummaries, durable.PhaseRename, errInjectedFileFault)
		sum2 := DerivedSummary{Key: "sum-2", Audience: aud, GenerationID: g2.ID, Pin: g2.Pin, Summary: "v2", AccessLabels: []string{"public"}}
		if err := fs.PutDerivedSummary(sum2); !durable.IsNotReplaced(err) {
			t.Fatalf("PutDerivedSummary err=%v", err)
		}
		if _, hit, _ := fs.GetDerivedSummary(aud, "sum-2", g2.Pin); hit {
			t.Fatal("PutDerivedSummary leaked into live cache on pre-rename failure")
		}
		if err := fs.PutDerivedSummary(sum2); err != nil {
			t.Fatalf("retry PutDerivedSummary: %v", err)
		}

		ffs.armPhase(fileForecasts, durable.PhaseRename, errInjectedFileFault)
		fc2 := AdvisoryForecast{ID: "fc-2", Tenant: "demo", Subject: "observer", Domain: "risk", Pin: g2.Pin}
		if err := fs.RecordForecast(fc2); !durable.IsNotReplaced(err) {
			t.Fatalf("RecordForecast err=%v", err)
		}
		if fcs, _ := fs.Forecasts("risk"); len(fcs) != 1 {
			t.Fatalf("RecordForecast leaked into live slice: %+v", fcs)
		}
		if err := fs.RecordForecast(fc2); err != nil {
			t.Fatalf("retry RecordForecast: %v", err)
		}
		if fcs, _ := fs.Forecasts("risk"); len(fcs) != 2 || fcs[0].ID != "fc-1" || fcs[1].ID != "fc-2" {
			t.Fatalf("forecasts after retry=%+v", fcs)
		}

		// 4. WriteRevocations pre-rename fault leaves live epoch, summaries, and disk untouched.
		rev := Revocation{ID: "rev-pre", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
		ffs.armPhase(fileRevocations, durable.PhaseRename, errInjectedFileFault)
		if err := fs.Revoke(rev); !durable.IsNotReplaced(err) {
			t.Fatalf("Revoke pre-rename err=%v", err)
		}
		if fs.RevocationEpoch() != 0 || len(fs.Revocations()) != 0 {
			t.Fatalf("Revoke mutated memory on pre-rename fault: ep=%d revs=%+v", fs.RevocationEpoch(), fs.Revocations())
		}
		if _, hit, _ := fs.GetDerivedSummary(aud, "sum-1", g1.Pin); !hit {
			t.Fatal("Revoke purged sum-1 on pre-rename failure")
		}
		if err := fs.Revoke(rev); err != nil {
			t.Fatalf("retry Revoke: %v", err)
		}
		if fs.RevocationEpoch() != 1 || len(fs.Revocations()) != 1 {
			t.Fatalf("retry Revoke ep=%d revs=%+v", fs.RevocationEpoch(), fs.Revocations())
		}
	})
}

func TestFileStorePostRenameDirSyncBoundary(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entry := SourceEntry{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary, Writer: "w-a", Required: true,
	}
	srcKey := SourceKey(entry.SourceID, entry.Placement)
	manifest := func(pol string) SourceManifest {
		return SourceManifest{ManifestID: "man-" + pol, Tenant: "demo", Subject: "observer", PolicyRevision: pol, CreatedAt: baseTime, Sources: []SourceEntry{entry}}
	}
	makeRec := func(rk string, seq uint64) SourceRecord {
		return SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
			RecordKey: rk, LogicalID: rk, Version: 1, Seq: seq, Status: RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "c1", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "body-" + rk,
		}
	}

	for _, phase := range []durable.Phase{durable.PhaseOpenDir, durable.PhaseSyncDir, durable.PhaseCloseDir} {
		t.Run("WriteCurrent_"+string(phase), func(t *testing.T) {
			fs, ffs := openFaultFileStore(t, "", "demo", "observer")
			g1, err := fs.BuildGeneration(t.Context(), manifest("pol-1"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-1", 1))}, BuildOptions{AutoActivate: true, Now: baseTime})
			if err != nil {
				t.Fatal(err)
			}
			g2, err := fs.BuildGeneration(t.Context(), manifest("pol-2"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-2", 2))}, BuildOptions{AutoActivate: false, Now: baseTime.Add(time.Minute)})
			if err != nil {
				t.Fatal(err)
			}

			ffs.removeCalls.Store(0)
			ffs.armPhase(fileCurrent, phase, errInjectedFileFault)
			_, err = fs.ActivateGeneration(t.Context(), g2.ID, "pol-2")
			if err == nil || !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
				t.Fatalf("ActivateGeneration err=%v, want OutcomeDurabilityUnknown", err)
			}
			if calls := ffs.removeCalls.Load(); calls != 0 {
				t.Fatalf("post-rename failure called Remove %d times, want 0", calls)
			}
			if active, ok := fs.ActiveGeneration(); !ok || active.ID != g2.ID {
				t.Fatalf("live active after post-rename CURRENT fault = (%s, %v), want %s", active.ID, ok, g2.ID)
			}
			reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if active, ok := reopened.ActiveGeneration(); !ok || active.ID != g2.ID {
				t.Fatalf("reopened active = (%s, %v), want %s", active.ID, ok, g2.ID)
			}

			ffs.armPhase(fileCurrent, phase, errInjectedFileFault)
			if _, err := fs.RollbackGeneration(t.Context(), g1.ID); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("RollbackGeneration err=%v, want OutcomeDurabilityUnknown", err)
			}
			if active, ok := fs.ActiveGeneration(); !ok || active.ID != g1.ID {
				t.Fatalf("live active after post-rename rollback = (%s, %v), want %s", active.ID, ok, g1.ID)
			}
		})
	}

	t.Run("BuildGeneration_SyncDir_stages_generations_and_CURRENT", func(t *testing.T) {
		fs, ffs := openFaultFileStore(t, "", "demo", "observer")
		g1, err := fs.BuildGeneration(t.Context(), manifest("pol-1"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-1", 1))}, BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatal(err)
		}

		ffs.armPhase(dirStaging, durable.PhaseSyncDir, errInjectedFileFault)
		if _, err := fs.BuildGeneration(t.Context(), manifest("pol-s"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-s", 2))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(time.Minute)}); err == nil {
			t.Fatal("expected SyncDir(stageDir) error")
		}
		assertNoTempFilesInDir(t, filepath.Join(fs.Root(), dirStaging))
		if active, _ := fs.ActiveGeneration(); active.ID != g1.ID {
			t.Fatalf("live active=%s, want %s", active.ID, g1.ID)
		}

		ffs.armPhase(dirGenerations, durable.PhaseSyncDir, errInjectedFileFault)
		if _, err := fs.BuildGeneration(t.Context(), manifest("pol-g"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-g", 3))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(2 * time.Minute)}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("SyncDir(generations) err=%v, want DurabilityUnknown", err)
		}
		if active, _ := fs.ActiveGeneration(); active.ID != g1.ID {
			t.Fatalf("live active=%s, want %s", active.ID, g1.ID)
		}
		reG, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatal(err)
		}
		if active, _ := reG.ActiveGeneration(); active.ID != g1.ID {
			t.Fatalf("reopened active=%s, want %s", active.ID, g1.ID)
		}

		ffs.armPhase(fileCurrent, durable.PhaseSyncDir, errInjectedFileFault)
		if _, err := fs.BuildGeneration(t.Context(), manifest("pol-c"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-c", 4))}, BuildOptions{AutoActivate: true, Now: baseTime.Add(3 * time.Minute)}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("BuildGeneration WriteCurrent SyncDir err=%v, want DurabilityUnknown", err)
		}
		activeNow, ok := fs.ActiveGeneration()
		if !ok || activeNow.PolicyRevision != "pol-c" {
			t.Fatalf("live active after CURRENT PhaseSyncDir = (%s, %v), want pol-c", activeNow.PolicyRevision, ok)
		}
		reC, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatal(err)
		}
		if activeRe, _ := reC.ActiveGeneration(); activeRe.ID != activeNow.ID {
			t.Fatalf("reopened active=%s != live=%s", activeRe.ID, activeNow.ID)
		}
	})

	t.Run("Ledger_Summary_Forecast_PhaseSyncDir_keeps_replaced_state", func(t *testing.T) {
		fs, ffs := openFaultFileStore(t, "", "demo", "observer")
		g1, err := fs.BuildGeneration(t.Context(), manifest("pol-1"), map[string]PagedSource{srcKey: NewStaticSource(makeRec("rk-1", 1))}, BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatal(err)
		}
		aud := Audience{Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "c1", Purpose: "inspect"}

		ffs.armPhase(fileLedger, durable.PhaseSyncDir, errInjectedFileFault)
		if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-sync-unknown"}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("UpdateLedger SyncDir err=%v", err)
		}
		if l, ok := fs.Ledger(); !ok || l.Checkpoint != "cp-sync-unknown" {
			t.Fatalf("live ledger rolled back on SyncDir unknown: (%+v, %v)", l, ok)
		}

		ffs.armPhase(fileSummaries, durable.PhaseSyncDir, errInjectedFileFault)
		if err := fs.PutDerivedSummary(DerivedSummary{Key: "sum-u", Audience: aud, GenerationID: g1.ID, Pin: g1.Pin, Summary: "val"}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("PutDerivedSummary SyncDir err=%v", err)
		}
		if s, ok, err := fs.GetDerivedSummary(aud, "sum-u", g1.Pin); err != nil || !ok || s.Summary != "val" {
			t.Fatalf("live summary rolled back on SyncDir unknown: (%+v, %v, %v)", s, ok, err)
		}

		ffs.armPhase(fileForecasts, durable.PhaseSyncDir, errInjectedFileFault)
		if err := fs.RecordForecast(AdvisoryForecast{ID: "fc-u", Tenant: "demo", Subject: "observer", Domain: "risk", Pin: g1.Pin}); !durable.IsDurabilityUnknown(err) {
			t.Fatalf("RecordForecast SyncDir err=%v", err)
		}
		if fcs, err := fs.Forecasts("risk"); err != nil || len(fcs) != 1 || fcs[0].ID != "fc-u" {
			t.Fatalf("live forecast rolled back on SyncDir unknown: (%+v, %v)", fcs, err)
		}

		reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatal(err)
		}
		if l, _ := reopened.Ledger(); l.Checkpoint != "cp-sync-unknown" {
			t.Fatalf("reopened ledger=%+v", l)
		}
		if s, ok, _ := reopened.GetDerivedSummary(aud, "sum-u", g1.Pin); !ok || s.Summary != "val" {
			t.Fatalf("reopened summary=(%+v, %v)", s, ok)
		}
		if fcs, _ := reopened.Forecasts("risk"); len(fcs) != 1 || fcs[0].ID != "fc-u" {
			t.Fatalf("reopened forecasts=%+v", fcs)
		}
	})
}

func TestFileStoreRevokeInvalidationAndAmbiguousBoundaries(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entry := SourceEntry{SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary, Writer: "w-a", Required: true}
	srcKey := SourceKey(entry.SourceID, entry.Placement)
	aud := Audience{Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "rel", Purpose: "inspect"}
	manifest := SourceManifest{ManifestID: "man-rev", Tenant: "demo", Subject: "observer", PolicyRevision: "pol-1", CreatedAt: baseTime, Sources: []SourceEntry{entry}}

	seedStoreWithAttachedView := func(t *testing.T, id string) (*FileStore, *fileFaultFS, Generation, *projection.FencedView[fileProjVal, fileProjVal], func()) {
		t.Helper()
		fs, ffs := openFaultFileStore(t, "", "demo", "observer")
		recSec := SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
			RecordKey: "rk-sec", LogicalID: "log-sec", Version: 1, Seq: 1, Status: RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "rel", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "classified body", AccessLabels: []string{"secret"},
		}
		recPub := SourceRecord{
			SourceID: "journal", Placement: "seat-a", Lineage: "lin-j", Role: RolePrimary,
			RecordKey: "rk-pub", LogicalID: "log-pub", Version: 1, Seq: 2, Status: RecordClosed,
			Tenant: "demo", Subject: "observer", Principal: "op", Conversation: "rel", Purpose: "inspect",
			Author: "ed", Attribution: AttributionSelf, Body: "public body", AccessLabels: []string{"public"},
		}
		gen, err := fs.BuildGeneration(t.Context(), manifest, map[string]PagedSource{srcKey: NewStaticSource(recSec, recPub)}, BuildOptions{AutoActivate: true, Now: baseTime})
		if err != nil {
			t.Fatal(err)
		}
		if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-1"}); err != nil {
			t.Fatal(err)
		}
		if err := fs.PutDerivedSummary(DerivedSummary{Key: "sum-sec", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, Summary: "secret sum", AccessLabels: []string{"secret"}}); err != nil {
			t.Fatal(err)
		}
		if err := fs.PutDerivedSummary(DerivedSummary{Key: "sum-pub", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, Summary: "public sum", AccessLabels: []string{"public"}}); err != nil {
			t.Fatal(err)
		}

		pubReady := make(chan struct{}, 2)
		viewScope := mater.Scope{Tenant: "demo", Application: "rev-fault-" + id, Subject: "obs", Kind: mater.Projection}
		limits := mater.Limits{MaxItems: 8, MaxBytes: 4096, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 2}
		v, err := projection.NewFencedWithHooks(viewScope, limits, projection.FencedOptions[fileProjVal]{
			OnPublish: func(mater.Guard, fileProjVal) {
				select {
				case pubReady <- struct{}{}:
				default:
				}
			},
		}, func(_ context.Context, pin string, _ mater.Limits) (fileProjVal, int, error) {
			w, werr := fs.FirstWake(aud, pin, FirstWakeOptions{})
			if werr != nil {
				return fileProjVal{}, 0, werr
			}
			return fileProjVal{pin: pin, value: w.Checkpoint}, len(pin) + len(w.Checkpoint), nil
		}, func(in fileProjVal) (fileProjVal, error) { return in, nil })
		if err != nil {
			t.Fatal(err)
		}
		ep, det := fs.SubscribeRevocation(aud, v.Revoke)
		v.AttachInvalidation(ep, det)

		runDone := make(chan error, 1)
		runCtx, cancel := context.WithCancel(t.Context())
		go func() { runDone <- v.Run(runCtx) }()
		v.Approve(gen.Pin)
		select {
		case <-pubReady:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for initial view publish")
		}
		stopView := func() {
			defer cancel()
			if derr := v.Drain(t.Context()); derr != nil {
				t.Fatalf("Drain view: %v", derr)
			}
			if rerr := <-runDone; rerr != nil {
				t.Fatalf("Run view: %v", rerr)
			}
		}
		return fs, ffs, gen, v, stopView
	}

	assertSuppressedLiveAndReopened := func(t *testing.T, fs *FileStore, gen Generation, wantRevID string) {
		t.Helper()
		if ep := fs.RevocationEpoch(); ep != 1 {
			t.Fatalf("live RevocationEpoch=%d, want 1", ep)
		}
		if _, hit, err := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit || err != nil {
			t.Fatalf("live sum-sec resurrected: hit=%v err=%v", hit, err)
		}
		if _, hit, err := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit || err != nil {
			t.Fatalf("live sum-pub lost: hit=%v err=%v", hit, err)
		}
		evs, err := fs.QueryEvidence(aud, gen.Pin)
		if err != nil || len(evs) != 1 || evs[0].RecordKey != "rk-pub" {
			t.Fatalf("live QueryEvidence=(%+v, %v), want only rk-pub", evs, err)
		}
		reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if len(reopened.Revocations()) != 1 || reopened.Revocations()[0].ID != wantRevID {
			t.Fatalf("reopened Revocations=%+v, want [%s]", reopened.Revocations(), wantRevID)
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit || err != nil {
			t.Fatalf("reopened sum-sec resurrected: hit=%v err=%v", hit, err)
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit || err != nil {
			t.Fatalf("reopened sum-pub lost: hit=%v err=%v", hit, err)
		}
		reEvs, err := reopened.QueryEvidence(aud, gen.Pin)
		if err != nil || len(reEvs) != 1 || reEvs[0].RecordKey != "rk-pub" {
			t.Fatalf("reopened QueryEvidence=(%+v, %v), want only rk-pub", reEvs, err)
		}
	}

	// 1. WriteSummaries fails (CreateTemp, Rename, PhaseSyncDir) after in-memory revocation:
	// invalidation propagates with zero locks held, zero resurrection live or on reopen!
	for _, sc := range []struct {
		name  string
		phase durable.Phase
	}{
		{"summaries_CreateTemp", durable.PhaseCreateTemp},
		{"summaries_Rename", durable.PhaseRename},
		{"summaries_PhaseSyncDir", durable.PhaseSyncDir},
	} {
		t.Run(sc.name, func(t *testing.T) {
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, sc.name)
			defer stopView()

			var obsCalls atomic.Int32
			subEp, detObs := fs.SubscribeRevocation(aud, func() {
				obsCalls.Add(1)
				_ = fs.RevocationEpoch()
				_ = fs.Revocations()
				_, _ = fs.QueryEvidence(aud, gen.Pin)
			})
			defer detObs()

			rev := Revocation{ID: "rev-" + sc.name, Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileSummaries, sc.phase, errInjectedFileFault)
			err := fs.Revoke(rev)
			if !errors.Is(err, errInjectedFileFault) {
				t.Fatalf("Revoke err=%v, want injected fault", err)
			}
			if obsCalls.Load() != 1 || subEp() != 1 {
				t.Fatalf("invalidation not propagated: obsCalls=%d subEp=%d", obsCalls.Load(), subEp())
			}
			if _, ok := v.Current(); ok {
				t.Fatal("attached FencedView still published after failed WriteSummaries")
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)

			if err := fs.Revoke(rev); err != nil {
				t.Fatalf("idempotent retry Revoke: %v", err)
			}
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 {
				t.Fatalf("idempotent retry bumped epoch/callback: obsCalls=%d ep=%d", obsCalls.Load(), fs.RevocationEpoch())
			}
			var diskSums []DerivedSummary
			ok, err := readOptionalJSON(filepath.Join(fs.Root(), fileSummaries), &diskSums)
			if err != nil || !ok || len(diskSums) != 1 || diskSums[0].Key != "sum-pub" {
				t.Fatalf("cleaned summaries.json = (%+v, ok=%v, err=%v), want [sum-pub]", diskSums, ok, err)
			}
		})
	}

	// 2. WriteRevocations post-rename dir-sync ambiguity (OpenDir/SyncDir/CloseDir):
	// fails closed with DurabilityUnknown, commits revocation in memory, invalidates views
	// with zero locks held, never resurrects on reopen, and heals on idempotent retry.
	for _, phase := range []durable.Phase{durable.PhaseOpenDir, durable.PhaseSyncDir, durable.PhaseCloseDir} {
		t.Run("revocations_"+string(phase), func(t *testing.T) {
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "rev_"+string(phase))
			defer stopView()

			var obsCalls atomic.Int32
			subEp, detObs := fs.SubscribeRevocation(aud, func() {
				obsCalls.Add(1)
				_ = fs.RevocationEpoch()
				_, _ = fs.QueryEvidence(aud, gen.Pin)
			})
			defer detObs()

			rev := Revocation{ID: "rev-ambig-" + string(phase), Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileRevocations, phase, errInjectedFileFault)
			err := fs.Revoke(rev)
			if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
				t.Fatalf("Revoke(%s) err=%v, want OutcomeDurabilityUnknown", phase, err)
			}
			if obsCalls.Load() != 1 || subEp() != 1 {
				t.Fatalf("invalidation not propagated on ambiguous revoke: calls=%d subEp=%d", obsCalls.Load(), subEp())
			}
			if _, ok := v.Current(); ok {
				t.Fatal("attached FencedView not invalidated on ambiguous revoke")
			}
			if perr := fs.PutDerivedSummary(DerivedSummary{
				Key: "sum-reinject", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, AccessLabels: []string{"secret"},
			}); !errors.Is(perr, ErrRevoked) {
				t.Fatalf("PutDerivedSummary of revoked label after ambiguous revoke = %v, want ErrRevoked", perr)
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)

			if err := fs.Revoke(rev); err != nil {
				t.Fatalf("idempotent retry after ambiguous revoke: %v", err)
			}
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 {
				t.Fatalf("retry bumped epoch/callback: calls=%d ep=%d", obsCalls.Load(), fs.RevocationEpoch())
			}
		})
	}

	// 3. Anonymous revocation (rev.ID == "") failing at summaries.json.
	t.Run("anonymous_revoke_WriteSummaries_fault_no_resurrection", func(t *testing.T) {
		fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "anon")
		defer stopView()
		var obsCalls atomic.Int32
		_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
		defer det()

		ffs.armPhase(fileSummaries, durable.PhaseRename, errInjectedFileFault)
		err := fs.Revoke(Revocation{Tenant: "demo", Subject: "observer", AccessLabel: "secret"})
		if !errors.Is(err, errInjectedFileFault) {
			t.Fatalf("Revoke(anon) err=%v, want injected fault", err)
		}
		if obsCalls.Load() != 1 {
			t.Fatalf("obsCalls=%d, want 1", obsCalls.Load())
		}
		if _, ok := v.Current(); ok {
			t.Fatal("view stayed published on anonymous revoke summaries fault")
		}
		liveRevs := fs.Revocations()
		if len(liveRevs) != 1 || liveRevs[0].ID == "" {
			t.Fatalf("unexpected live revocations: %+v", liveRevs)
		}
		assertSuppressedLiveAndReopened(t, fs, gen, liveRevs[0].ID)
	})

	// 3a. Durable pending-revoke WAL across old-directory-image power loss (absent revocations.json):
	// pre-replace revocations.pending.json survives power loss when revocations.json reverts to absent;
	// failed replay rejects reopen while preserving pending intent; clean reopen replays and suppresses.
	t.Run("pending_wal_old_dir_image_absent_revocations_replay_and_reject", func(t *testing.T) {
		fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "olddir-absent")
		defer stopView()
		var obsCalls atomic.Int32
		_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
		defer det()

		rev := Revocation{ID: "rev-olddir-1", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
		ffs.armPhase(fileRevocations, durable.PhaseSyncDir, errInjectedFileFault)
		err := fs.Revoke(rev)
		if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
			t.Fatalf("Revoke(SyncDir) err=%v, want OutcomeDurabilityUnknown", err)
		}
		if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 {
			t.Fatalf("live invalidation missing: calls=%d ep=%d", obsCalls.Load(), fs.RevocationEpoch())
		}
		if _, ok := v.Current(); ok {
			t.Fatal("attached FencedView stayed published on post-rename unknown revoke")
		}
		livePolicyRev := fs.PolicyRevision()

		pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
		pinfo, serr := os.Stat(pendingPath)
		if serr != nil {
			t.Fatalf("expected durable %s before reopen: %v", filePendingRevoke, serr)
		}
		if pinfo.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode=%#o, want 0600", filePendingRevoke, pinfo.Mode().Perm())
		}

		// Simulate power loss dropping the un-synced revocations.json directory entry while
		// old summaries.json (containing sum-sec) and active generation (rk-sec) stay intact.
		revPath := filepath.Join(fs.Root(), fileRevocations)
		if err := os.Remove(revPath); err != nil {
			t.Fatalf("simulate old dir image removing %s: %v", fileRevocations, err)
		}
		var staleDiskSums []DerivedSummary
		if ok, err := readOptionalJSON(filepath.Join(fs.Root(), fileSummaries), &staleDiskSums); err != nil || !ok || len(staleDiskSums) != 2 {
			t.Fatalf("expected stale pre-revoke summaries.json on disk, got (%+v, ok=%v, err=%v)", staleDiskSums, ok, err)
		}

		// Reopen must fail closed (reject open) and preserve revocations.pending.json when replay fails.
		failRevFFS := newFileFaultFS()
		failRevFFS.armPhase(fileRevocations, durable.PhaseRename, errInjectedFileFault)
		if _, rerr := openFileStoreWithReplacer(fs.Root(), "demo", "observer", &durable.Replacer{FS: failRevFFS}); !errors.Is(rerr, errInjectedFileFault) {
			t.Fatalf("reopen on revocations replay fault err=%v, want injected fault", rerr)
		}
		if _, serr := os.Stat(pendingPath); serr != nil {
			t.Fatalf("%s must remain when revocations replay fails: %v", filePendingRevoke, serr)
		}
		_ = os.Remove(revPath)

		failSumFFS := newFileFaultFS()
		failSumFFS.armPhase(fileSummaries, durable.PhaseSyncDir, errInjectedFileFault)
		if _, serr := openFileStoreWithReplacer(fs.Root(), "demo", "observer", &durable.Replacer{FS: failSumFFS}); !durable.IsDurabilityUnknown(serr) {
			t.Fatalf("reopen on summaries replay fault err=%v, want OutcomeDurabilityUnknown", serr)
		}
		if _, serr := os.Stat(pendingPath); serr != nil {
			t.Fatalf("%s must remain when summaries replay fails: %v", filePendingRevoke, serr)
		}

		// Clean reopen replays revocations.pending.json -> revocations.json + cleaned summaries.json,
		// purges active generation rk-sec, and removes revocations.pending.json only after full durability.
		reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatalf("clean reopen replay: %v", err)
		}
		if len(reopened.Revocations()) != 1 || reopened.Revocations()[0].ID != rev.ID {
			t.Fatalf("reopened Revocations=%+v, want [%s]", reopened.Revocations(), rev.ID)
		}
		if reopened.RevocationEpoch() != 1 {
			t.Fatalf("reopened RevocationEpoch=%d, want 1", reopened.RevocationEpoch())
		}
		if reopened.PolicyRevision() != livePolicyRev {
			t.Fatalf("reopened PolicyRevision=%q, want %q", reopened.PolicyRevision(), livePolicyRev)
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit || err != nil {
			t.Fatalf("reopened sum-sec resurrected after old-dir crash: hit=%v err=%v", hit, err)
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit || err != nil {
			t.Fatalf("reopened sum-pub lost after replay: hit=%v err=%v", hit, err)
		}
		reEvs, err := reopened.QueryEvidence(aud, gen.Pin)
		if err != nil || len(reEvs) != 1 || reEvs[0].RecordKey != "rk-pub" {
			t.Fatalf("reopened QueryEvidence=(%+v, %v), want only rk-pub", reEvs, err)
		}
		if _, serr := os.Stat(pendingPath); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("%s still exists after clean replay: err=%v", filePendingRevoke, serr)
		}
		var diskRevs []Revocation
		if ok, err := readOptionalJSON(revPath, &diskRevs); err != nil || !ok || len(diskRevs) != 1 || diskRevs[0].ID != rev.ID {
			t.Fatalf("disk revocations.json after replay = (%+v, ok=%v, err=%v)", diskRevs, ok, err)
		}
		var diskSums []DerivedSummary
		if ok, err := readOptionalJSON(filepath.Join(fs.Root(), fileSummaries), &diskSums); err != nil || !ok || len(diskSums) != 1 || diskSums[0].Key != "sum-pub" {
			t.Fatalf("disk summaries.json after replay = (%+v, ok=%v, err=%v)", diskSums, ok, err)
		}
		assertNoTempFilesInDir(t, fs.Root())

		// Second clean reopen remains stable and clean.
		reopened2, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatalf("second reopen: %v", err)
		}
		if len(reopened2.Revocations()) != 1 || reopened2.Revocations()[0].ID != rev.ID || reopened2.RevocationEpoch() != 1 {
			t.Fatalf("second reopen state mismatch: revs=%+v ep=%d", reopened2.Revocations(), reopened2.RevocationEpoch())
		}
		if _, hit, _ := reopened2.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
			t.Fatal("sum-sec resurrected on second reopen")
		}
	})

	// 3b. Old-directory-image power loss restoring prior revocations.json [rev0] before reopen:
	// replays rev1 onto [rev0], suppresses sum-sec/rk-sec, preserves rev0, and clears pending intent.
	t.Run("pending_wal_old_dir_image_prior_revocations_replay", func(t *testing.T) {
		fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "olddir-prior")
		defer stopView()
		rev0 := Revocation{ID: "rev-prior-0", Tenant: "demo", Subject: "observer", Principal: "other", AccessLabel: "unrelated"}
		if err := fs.Revoke(rev0); err != nil {
			t.Fatalf("seed prior rev0: %v", err)
		}
		revPath := filepath.Join(fs.Root(), fileRevocations)
		priorRevBytes, err := os.ReadFile(revPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := v.Current(); !ok {
			t.Fatal("unrelated rev0 invalidated view unexpectedly")
		}

		rev1 := Revocation{ID: "rev-olddir-2", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
		ffs.armPhase(fileRevocations, durable.PhaseSyncDir, errInjectedFileFault)
		err = fs.Revoke(rev1)
		if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
			t.Fatalf("Revoke(rev1 SyncDir) err=%v, want OutcomeDurabilityUnknown", err)
		}
		if _, ok := v.Current(); ok {
			t.Fatal("attached FencedView stayed published on rev1 ambiguous revoke")
		}

		// Restore prior revocations.json bytes (containing only [rev0]) as an old directory image.
		if err := os.WriteFile(revPath, priorRevBytes, 0o600); err != nil {
			t.Fatalf("restore prior %s: %v", fileRevocations, err)
		}
		pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
		if _, serr := os.Stat(pendingPath); serr != nil {
			t.Fatalf("expected %s to exist before reopen: %v", filePendingRevoke, serr)
		}

		reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
		if err != nil {
			t.Fatalf("reopen with restored prior revocations.json: %v", err)
		}
		revs := reopened.Revocations()
		if len(revs) != 2 || revs[0].ID != rev0.ID || revs[1].ID != rev1.ID {
			t.Fatalf("reopened Revocations=%+v, want [%s, %s]", revs, rev0.ID, rev1.ID)
		}
		if reopened.RevocationEpoch() != 2 {
			t.Fatalf("reopened RevocationEpoch=%d, want 2", reopened.RevocationEpoch())
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit || err != nil {
			t.Fatalf("sum-sec resurrected with prior dir image: hit=%v err=%v", hit, err)
		}
		if _, hit, err := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit || err != nil {
			t.Fatalf("sum-pub lost: hit=%v err=%v", hit, err)
		}
		if reEvs, err := reopened.QueryEvidence(aud, gen.Pin); err != nil || len(reEvs) != 1 || reEvs[0].RecordKey != "rk-pub" {
			t.Fatalf("QueryEvidence=(%+v, %v), want [rk-pub]", reEvs, err)
		}
		if _, serr := os.Stat(pendingPath); !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("%s left behind after prior dir image replay: %v", filePendingRevoke, serr)
		}
	})

	// 3c. Pending-revoke WAL fault boundaries & chained rollback preservation:
	// pre-rename pending-WAL failure leaves clean state; post-rename SyncDir fails closed + replays;
	// clean Revoke clears pending WAL; failed rev2 pre-rename preserves prior pending rev1.
	t.Run("pending_wal_faults_and_chained_rollback", func(t *testing.T) {
		for _, phase := range []durable.Phase{durable.PhaseCreateTemp, durable.PhaseRename} {
			t.Run("pending_pre_rename_"+string(phase), func(t *testing.T) {
				fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "pend_pre_"+string(phase))
				defer stopView()
				var obsCalls atomic.Int32
				_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
				defer det()

				rev := Revocation{ID: "rev-pend-pre", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
				ffs.armPhase(filePendingRevoke, phase, errInjectedFileFault)
				err := fs.Revoke(rev)
				if !durable.IsNotReplaced(err) || !errors.Is(err, errInjectedFileFault) {
					t.Fatalf("Revoke(pending %s) err=%v, want OutcomeNotReplaced", phase, err)
				}
				if obsCalls.Load() != 0 || fs.RevocationEpoch() != 0 || len(fs.Revocations()) != 0 {
					t.Fatalf("pre-rename pending failure mutated memory: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
				}
				if _, ok := v.Current(); !ok {
					t.Fatal("view invalidated on pre-rename pending WAL failure")
				}
				if _, hit, _ := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
					t.Fatal("sum-sec lost on pre-rename pending WAL failure")
				}
				if _, serr := os.Stat(filepath.Join(fs.Root(), filePendingRevoke)); !errors.Is(serr, os.ErrNotExist) {
					t.Fatalf("%s exists after pre-rename failure: %v", filePendingRevoke, serr)
				}
				reopened, rerr := OpenFileStore(fs.Root(), "demo", "observer")
				if rerr != nil {
					t.Fatal(rerr)
				}
				if len(reopened.Revocations()) != 0 {
					t.Fatalf("reopened revocations=%+v, want empty", reopened.Revocations())
				}
				if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
					t.Fatal("reopened sum-sec lost")
				}
			})
		}

		t.Run("pending_post_rename_SyncDir_unapplied_and_old_dir_image_safe", func(t *testing.T) {
			// A. Old-directory-image power loss after un-synced revocations.pending.json SyncDir:
			// Revoke leaves memory + subscribers untouched so dropping un-synced pending WAL loses nothing.
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "pend_syncdir_olddir")
			defer stopView()
			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			rev := Revocation{ID: "rev-pend-syncdir", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			err := fs.Revoke(rev)
			if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
				t.Fatalf("Revoke(pending SyncDir) err=%v, want OutcomeDurabilityUnknown", err)
			}
			if obsCalls.Load() != 0 || fs.RevocationEpoch() != 0 || len(fs.Revocations()) != 0 {
				t.Fatalf("unconfirmed pending SyncDir mutated memory: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, ok := v.Current(); !ok {
				t.Fatal("view invalidated before pending WAL dir-sync confirmed")
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
				t.Fatal("sum-sec lost before pending WAL dir-sync confirmed")
			}

			// Simulate old-directory-image power loss losing the un-synced revocations.pending.json.
			pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
			if rerr := os.Remove(pendingPath); rerr != nil {
				t.Fatalf("remove un-synced %s for old-dir simulation: %v", filePendingRevoke, rerr)
			}
			reopenedLoss, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatal(rerr)
			}
			if len(reopenedLoss.Revocations()) != 0 || reopenedLoss.RevocationEpoch() != 0 {
				t.Fatalf("old-dir reopen mismatch: revs=%+v ep=%d", reopenedLoss.Revocations(), reopenedLoss.RevocationEpoch())
			}
			if _, hit, _ := reopenedLoss.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
				t.Fatal("reopenedLoss lost sum-sec unexpectedly")
			}
			// Retry succeeds cleanly and commits.
			if rerr := fs.Revoke(rev); rerr != nil {
				t.Fatalf("retry Revoke after pending SyncDir fault: %v", rerr)
			}
			if obsCalls.Load() != 1 {
				t.Fatalf("obsCalls=%d after retry, want 1", obsCalls.Load())
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)

			// B. Visible rename reopen without power loss after pending SyncDir fault replays safely.
			fsVis, ffsVis, genVis, _, stopVis := seedStoreWithAttachedView(t, "pend_syncdir_vis")
			defer stopVis()
			ffsVis.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			if err := fsVis.Revoke(rev); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("Revoke(pending SyncDir visible) err=%v", err)
			}
			reopenedVis, err := OpenFileStore(fsVis.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if len(reopenedVis.Revocations()) != 1 || reopenedVis.Revocations()[0].ID != rev.ID {
				t.Fatalf("visible reopen revocations=%+v, want [%s]", reopenedVis.Revocations(), rev.ID)
			}
			if _, hit, _ := reopenedVis.GetDerivedSummary(aud, "sum-sec", genVis.Pin); hit {
				t.Fatal("visible reopen failed to replay pending WAL")
			}
			if _, serr := os.Stat(filepath.Join(fsVis.Root(), filePendingRevoke)); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("%s left after visible replay: %v", filePendingRevoke, serr)
			}

			// C. Chained prior synced [rev1] + rev2 hitting pending SyncDir + old-dir restoring [rev1]:
			// rev1 must never resurrect, rev2 stays unapplied cleanly.
			fsCh, ffsCh, genCh, _, stopCh := seedStoreWithAttachedView(t, "pend_syncdir_chain")
			defer stopCh()
			rev1 := Revocation{ID: "rev-chain-prior", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffsCh.armPhase(fileSummaries, durable.PhaseRename, errInjectedFileFault)
			if err := fsCh.Revoke(rev1); !errors.Is(err, errInjectedFileFault) {
				t.Fatalf("seed rev1 err=%v", err)
			}
			priorPendPath := filepath.Join(fsCh.Root(), filePendingRevoke)
			priorPendBytes, perr := os.ReadFile(priorPendPath)
			if perr != nil {
				t.Fatal(perr)
			}
			rev2 := Revocation{ID: "rev-chain-next", Tenant: "demo", Subject: "observer", AccessLabel: "public"}
			ffsCh.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			if err := fsCh.Revoke(rev2); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("rev2 err=%v, want DurabilityUnknown", err)
			}
			if len(fsCh.Revocations()) != 1 || fsCh.Revocations()[0].ID != rev1.ID {
				t.Fatalf("rev2 applied before pending dir-sync: revs=%+v", fsCh.Revocations())
			}
			if _, hit, _ := fsCh.GetDerivedSummary(aud, "sum-pub", genCh.Pin); !hit {
				t.Fatal("sum-pub purged before rev2 pending dir-sync")
			}
			if err := os.WriteFile(priorPendPath, priorPendBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			reopenedCh, err := OpenFileStore(fsCh.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if len(reopenedCh.Revocations()) != 1 || reopenedCh.Revocations()[0].ID != rev1.ID {
				t.Fatalf("chained old-dir reopen revocations=%+v, want [%s]", reopenedCh.Revocations(), rev1.ID)
			}
			if _, hit, _ := reopenedCh.GetDerivedSummary(aud, "sum-sec", genCh.Pin); hit {
				t.Fatal("rev1 sum-sec resurrected across rev2 old-dir pending loss")
			}
			if _, hit, _ := reopenedCh.GetDerivedSummary(aud, "sum-pub", genCh.Pin); !hit {
				t.Fatal("sum-pub lost across rev2 old-dir pending loss")
			}
		})

		t.Run("compound_revocations_pre_rename_then_pending_remove_dirsync_no_divergence", func(t *testing.T) {
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "compound_rm_syncdir")
			defer stopView()
			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			errRev := errors.New("memory: injected revocations pre-rename fault")
			errSync := errors.New("memory: injected pending-remove dir-sync fault")
			rev := Revocation{ID: "rev-compound-1", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileRevocations, durable.PhaseRename, errRev)
			ffs.armDirAfterRemove(filePendingRevoke, durable.PhaseSyncDir, errSync)

			err := fs.Revoke(rev)
			if !errors.Is(err, errRev) || !errors.Is(err, errSync) || !durable.IsDurabilityUnknown(err) {
				t.Fatalf("compound Revoke err=%v, want joined rev+sync DurabilityUnknown", err)
			}
			if obsCalls.Load() != 0 || fs.RevocationEpoch() != 0 || len(fs.Revocations()) != 0 {
				t.Fatalf("applied/dispatched despite pending WAL removal: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, ok := v.Current(); !ok {
				t.Fatal("attached FencedView invalidated despite pending WAL already unlinked")
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
				t.Fatal("live sum-sec purged despite both disk records absent")
			}
			if _, serr := os.Stat(filepath.Join(fs.Root(), filePendingRevoke)); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("expected %s already unlinked: %v", filePendingRevoke, serr)
			}
			if _, serr := os.Stat(filepath.Join(fs.Root(), fileRevocations)); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("expected %s uncreated: %v", fileRevocations, serr)
			}

			// Immediate reopen without power loss MUST match live memory (zero divergence).
			reopened, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatalf("immediate reopen after compound remove+dirsync: %v", rerr)
			}
			if len(reopened.Revocations()) != 0 || reopened.RevocationEpoch() != 0 {
				t.Fatalf("reopened mismatch: revs=%+v ep=%d", reopened.Revocations(), reopened.RevocationEpoch())
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); !hit {
				t.Fatal("immediate reopen diverged on sum-sec")
			}
			if evs, eerr := reopened.QueryEvidence(aud, gen.Pin); eerr != nil || len(evs) != 2 {
				t.Fatalf("immediate reopen evidence=(%+v, %v), want both records", evs, eerr)
			}

			// Retry succeeds cleanly and commits revocation.
			if rerr := fs.Revoke(rev); rerr != nil {
				t.Fatalf("retry Revoke after compound fault: %v", rerr)
			}
			if obsCalls.Load() != 1 {
				t.Fatalf("obsCalls=%d after retry, want 1", obsCalls.Load())
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)
		})

		t.Run("compound_revocations_pre_rename_then_pending_remove_fails_fails_closed", func(t *testing.T) {
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "compound_rm_fail")
			defer stopView()
			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			errRev := errors.New("memory: injected revocations pre-rename fault")
			errRem := errors.New("memory: injected pending Remove failure")
			rev := Revocation{ID: "rev-compound-rmfail", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileRevocations, durable.PhaseRename, errRev)
			ffs.armRemoveFail(filePendingRevoke, errRem)

			err := fs.Revoke(rev)
			if !errors.Is(err, errRev) || !errors.Is(err, errRem) {
				t.Fatalf("compound remove-fail err=%v, want joined rev+remove errors", err)
			}
			// Synced pending WAL was NOT removed, so Revoke must fail closed and suppress on reopen.
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 || len(fs.Revocations()) != 1 {
				t.Fatalf("remove-fail did not fail closed: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, ok := v.Current(); ok {
				t.Fatal("view stayed published when synced pending WAL could not be removed")
			}
			pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
			if _, serr := os.Stat(pendingPath); serr != nil {
				t.Fatalf("expected %s still present after failed Remove: %v", filePendingRevoke, serr)
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)
			if _, serr := os.Stat(pendingPath); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("%s left after clean reopen: %v", filePendingRevoke, serr)
			}
		})

		t.Run("chained_rev2_pre_rename_then_restore_prev_SyncDir_no_divergence", func(t *testing.T) {
			fs, ffs, gen, _, stopView := seedStoreWithAttachedView(t, "chain_restore_syncdir")
			defer stopView()
			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			rev1 := Revocation{ID: "rev-chain-s1", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileSummaries, durable.PhaseRename, errInjectedFileFault)
			if err := fs.Revoke(rev1); !errors.Is(err, errInjectedFileFault) {
				t.Fatalf("rev1 err=%v", err)
			}

			errRev := errors.New("memory: injected rev2 pre-rename fault")
			errSync := errors.New("memory: injected pending restore SyncDir fault")
			rev2 := Revocation{ID: "rev-chain-s2", Tenant: "demo", Subject: "observer", AccessLabel: "public"}
			ffs.armPhase(fileRevocations, durable.PhaseRename, errRev)
			ffs.armQueuedPhase(filePendingRevoke, durable.PhaseSyncDir, errSync)
			err2 := fs.Revoke(rev2)
			if !errors.Is(err2, errRev) || !errors.Is(err2, errSync) || !durable.IsDurabilityUnknown(err2) {
				t.Fatalf("rev2 err=%v, want joined rev+restore-syncdir errors", err2)
			}
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 || len(fs.Revocations()) != 1 || fs.Revocations()[0].ID != rev1.ID {
				t.Fatalf("rev2 leaked into memory despite restore Rename: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("sum-pub purged live despite restore Rename")
			}

			reopened, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatalf("immediate reopen after chained restore SyncDir: %v", rerr)
			}
			if len(reopened.Revocations()) != 1 || reopened.Revocations()[0].ID != rev1.ID {
				t.Fatalf("reopened revs=%+v, want [%s]", reopened.Revocations(), rev1.ID)
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("rev1 sum-sec resurrected")
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("sum-pub diverged on immediate reopen")
			}
		})

		t.Run("clean_revoke_clears_pending_wal", func(t *testing.T) {
			fs, _, gen, _, stopView := seedStoreWithAttachedView(t, "pend_clean")
			defer stopView()
			rev := Revocation{ID: "rev-clean-wal", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			if err := fs.Revoke(rev); err != nil {
				t.Fatalf("clean Revoke: %v", err)
			}
			if _, serr := os.Stat(filepath.Join(fs.Root(), filePendingRevoke)); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("%s still present after clean Revoke: %v", filePendingRevoke, serr)
			}
			assertSuppressedLiveAndReopened(t, fs, gen, rev.ID)
		})

		t.Run("chained_rev2_pre_rename_rollback_preserves_pending_rev1", func(t *testing.T) {
			fs, ffs, gen, _, stopView := seedStoreWithAttachedView(t, "pend_chain")
			defer stopView()
			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			// rev1 persists revocations.pending.json + revocations.json, fails on summaries.json.
			rev1 := Revocation{ID: "rev-chain-1", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(fileSummaries, durable.PhaseRename, errInjectedFileFault)
			err1 := fs.Revoke(rev1)
			if !errors.Is(err1, errInjectedFileFault) {
				t.Fatalf("rev1 err=%v, want injected fault", err1)
			}
			pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
			if _, serr := os.Stat(pendingPath); serr != nil {
				t.Fatalf("expected %s after rev1 summary failure: %v", filePendingRevoke, serr)
			}

			// rev2 fails pre-rename at revocations.json -> OutcomeNotReplaced restores previous pending [rev1].
			rev2 := Revocation{ID: "rev-chain-2", Tenant: "demo", Subject: "observer", AccessLabel: "public"}
			ffs.armPhase(fileRevocations, durable.PhaseRename, errInjectedFileFault)
			err2 := fs.Revoke(rev2)
			if !durable.IsNotReplaced(err2) || !errors.Is(err2, errInjectedFileFault) {
				t.Fatalf("rev2 err=%v, want OutcomeNotReplaced", err2)
			}
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 1 || len(fs.Revocations()) != 1 || fs.Revocations()[0].ID != rev1.ID {
				t.Fatalf("rev2 leaked or corrupted rev1: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("rev2 rolled-back fault purged sum-pub live")
			}
			var diskPend []Revocation
			if ok, perr := readOptionalJSON(pendingPath, &diskPend); perr != nil || !ok || len(diskPend) != 1 || diskPend[0].ID != rev1.ID {
				t.Fatalf("pending WAL after rev2 rollback = (%+v, ok=%v, err=%v), want [%s]", diskPend, ok, perr, rev1.ID)
			}

			reopened, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatalf("reopen after chained rollback: %v", rerr)
			}
			if len(reopened.Revocations()) != 1 || reopened.Revocations()[0].ID != rev1.ID {
				t.Fatalf("reopened revocations=%+v, want [%s]", reopened.Revocations(), rev1.ID)
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("rev1 sum-sec resurrected on reopen")
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("sum-pub lost on reopen after rev2 rollback")
			}
			if _, serr := os.Stat(pendingPath); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("%s left after clean reopen: %v", filePendingRevoke, serr)
			}
		})

		t.Run("pending_A_wal_sync_fault_then_B_retry_preserves_A_and_reopen", func(t *testing.T) {
			fs, ffs, gen, v, stopView := seedStoreWithAttachedView(t, "A_fault_B_retry")
			defer stopView()

			revB := Revocation{ID: "rev-B-prior", Tenant: "demo", Subject: "observer", Principal: "other", AccessLabel: "unrelated"}
			if err := fs.Revoke(revB); err != nil {
				t.Fatalf("seed prior revB: %v", err)
			}
			if _, ok := v.Current(); !ok {
				t.Fatal("unrelated revB invalidated view")
			}

			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			// A fails WAL SyncDir, leaving visible revocations.pending.json absent from memory.
			revA := Revocation{ID: "rev-A-pend", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			if err := fs.Revoke(revA); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("Revoke(A) err=%v, want OutcomeDurabilityUnknown", err)
			}
			if obsCalls.Load() != 0 || len(fs.Revocations()) != 1 {
				t.Fatalf("A mutated memory before WAL sync: calls=%d revs=%+v", obsCalls.Load(), fs.Revocations())
			}

			// Retry unrelated already-committed B: MUST replay A into live & durable state before cleanup.
			if err := fs.Revoke(revB); err != nil {
				t.Fatalf("Revoke(B) retry after pending A fault: %v", err)
			}
			if obsCalls.Load() != 1 || fs.RevocationEpoch() != 2 {
				t.Fatalf("A invalidation missing on B retry: calls=%d ep=%d", obsCalls.Load(), fs.RevocationEpoch())
			}
			if _, ok := v.Current(); ok {
				t.Fatal("view stayed valid after B retry replayed A")
			}
			liveRevs := fs.Revocations()
			if len(liveRevs) != 2 || liveRevs[0].ID != revB.ID || liveRevs[1].ID != revA.ID {
				t.Fatalf("live revocations=%+v, want [%s, %s]", liveRevs, revB.ID, revA.ID)
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("live sum-sec not purged on B retry")
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("live sum-pub lost on B retry")
			}
			if _, serr := os.Stat(filepath.Join(fs.Root(), filePendingRevoke)); !errors.Is(serr, os.ErrNotExist) {
				t.Fatalf("%s left behind after B retry reconciliation: %v", filePendingRevoke, serr)
			}

			// Reopen after B MUST retain both B and A (no silent loss of A).
			reopened, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatalf("reopen after B retry: %v", rerr)
			}
			reRevs := reopened.Revocations()
			if len(reRevs) != 2 || reRevs[0].ID != revB.ID || reRevs[1].ID != revA.ID {
				t.Fatalf("reopened revocations=%+v, want [%s, %s]", reRevs, revB.ID, revA.ID)
			}
			if reopened.RevocationEpoch() != 2 {
				t.Fatalf("reopened epoch=%d, want 2", reopened.RevocationEpoch())
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("reopened sum-sec resurrected after B retry")
			}
			if evs, eerr := reopened.QueryEvidence(aud, gen.Pin); eerr != nil || len(evs) != 1 || evs[0].RecordKey != "rk-pub" {
				t.Fatalf("reopened evidence=(%+v, %v), want only rk-pub", evs, eerr)
			}
		})

		t.Run("pending_A_wal_sync_fault_then_C_includes_A_and_survives_C_pre_rename_fault", func(t *testing.T) {
			fs, ffs, gen, _, stopView := seedStoreWithAttachedView(t, "A_fault_C_new")
			defer stopView()

			var obsCalls atomic.Int32
			_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
			defer det()

			revA := Revocation{ID: "rev-A-newc", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			if err := fs.Revoke(revA); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("Revoke(A) err=%v", err)
			}

			// Clean revoke C after pending A: reconciles A and includes both [A, C] in revocations.json.
			revClean := Revocation{ID: "rev-C-clean", Tenant: "demo", Subject: "observer", AccessLabel: "other-lbl"}
			if err := fs.Revoke(revClean); err != nil {
				t.Fatalf("Revoke(revClean) after pending A: %v", err)
			}
			if obsCalls.Load() != 2 || fs.RevocationEpoch() != 2 {
				t.Fatalf("unexpected calls=%d ep=%d", obsCalls.Load(), fs.RevocationEpoch())
			}
			revs := fs.Revocations()
			if len(revs) != 2 || revs[0].ID != revA.ID || revs[1].ID != revClean.ID {
				t.Fatalf("revocations=%+v, want [%s, %s]", revs, revA.ID, revClean.ID)
			}
			reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if len(reopened.Revocations()) != 2 || reopened.Revocations()[0].ID != revA.ID {
				t.Fatalf("reopened revs=%+v, want [%s, %s]", reopened.Revocations(), revA.ID, revClean.ID)
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("A lost after C")
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
				t.Fatal("sum-pub lost")
			}
		})

		t.Run("pending_A_wal_sync_fault_then_B_retry_rev_fault_keeps_pending_A", func(t *testing.T) {
			fs, ffs, gen, _, stopView := seedStoreWithAttachedView(t, "A_fault_B_fail")
			defer stopView()

			revB := Revocation{ID: "rev-B-prior2", Tenant: "demo", Subject: "observer", Principal: "other", AccessLabel: "unrelated"}
			if err := fs.Revoke(revB); err != nil {
				t.Fatal(err)
			}

			revA := Revocation{ID: "rev-A-keep", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
			ffs.armPhase(filePendingRevoke, durable.PhaseSyncDir, errInjectedFileFault)
			if err := fs.Revoke(revA); !durable.IsDurabilityUnknown(err) {
				t.Fatalf("Revoke(A) err=%v", err)
			}

			// Reconciling A during B retry hits pre-rename fault on revocations.json:
			// pending A MUST stay on disk so reopen enforces A.
			ffs.armPhase(fileRevocations, durable.PhaseRename, errInjectedFileFault)
			errB := fs.Revoke(revB)
			if !errors.Is(errB, errInjectedFileFault) {
				t.Fatalf("Revoke(B) err=%v, want injected fault", errB)
			}
			pendingPath := filepath.Join(fs.Root(), filePendingRevoke)
			if _, serr := os.Stat(pendingPath); serr != nil {
				t.Fatalf("%s deleted despite failed reconciliation during B: %v", filePendingRevoke, serr)
			}
			reopened, err := OpenFileStore(fs.Root(), "demo", "observer")
			if err != nil {
				t.Fatal(err)
			}
			if len(reopened.Revocations()) != 2 || reopened.Revocations()[1].ID != revA.ID {
				t.Fatalf("reopened revs=%+v, want [%s, %s]", reopened.Revocations(), revB.ID, revA.ID)
			}
			if _, hit, _ := reopened.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit {
				t.Fatal("reopened sum-sec resurrected")
			}
		})
	})

	// 4. Conflicting rev.ID, symlinked revocations.json, and path traversal fail closed.
	t.Run("conflicting_id_symlink_and_corruption_fail_closed", func(t *testing.T) {
		fs, _, gen, _, stopView := seedStoreWithAttachedView(t, "conflict")
		defer stopView()
		var obsCalls atomic.Int32
		_, det := fs.SubscribeRevocation(aud, func() { obsCalls.Add(1) })
		defer det()

		rev1 := Revocation{ID: "fixed-id", Tenant: "demo", Subject: "observer", AccessLabel: "secret"}
		if err := fs.Revoke(rev1); err != nil {
			t.Fatal(err)
		}
		if err := fs.Revoke(Revocation{ID: "fixed-id", Tenant: "demo", Subject: "observer", AccessLabel: "public"}); !errors.Is(err, ErrAudienceMismatch) {
			t.Fatalf("conflicting rev.ID err=%v, want ErrAudienceMismatch", err)
		}
		if fs.RevocationEpoch() != 1 || obsCalls.Load() != 1 {
			t.Fatalf("conflicting rev.ID mutated epoch=%d calls=%d", fs.RevocationEpoch(), obsCalls.Load())
		}
		if _, hit, _ := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit {
			t.Fatal("conflicting rev.ID purged sum-pub")
		}

		// Symlinked revocations.json fails pre-rename with ErrPathViolation and zero memory mutation.
		revPath := filepath.Join(fs.Root(), fileRevocations)
		decoy := filepath.Join(t.TempDir(), "decoy.json")
		if err := os.WriteFile(decoy, []byte(`[]`), 0o600); err != nil {
			t.Fatal(err)
		}
		origRev, err := os.ReadFile(revPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(revPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(decoy, revPath); err == nil {
			revErr := fs.Revoke(Revocation{ID: "rev-sym", Tenant: "demo", Subject: "observer", AccessLabel: "public"})
			_ = os.Remove(revPath)
			_ = os.WriteFile(revPath, origRev, 0o600)
			if !errors.Is(revErr, ErrPathViolation) {
				t.Fatalf("symlinked revocations.json err=%v, want ErrPathViolation", revErr)
			}
			if fs.RevocationEpoch() != 1 || obsCalls.Load() != 1 || len(fs.Revocations()) != 1 {
				t.Fatalf("symlinked write mutated memory: ep=%d calls=%d revs=%+v", fs.RevocationEpoch(), obsCalls.Load(), fs.Revocations())
			}
		} else {
			_ = os.WriteFile(revPath, origRev, 0o600)
		}

		// Symlinked summaries.json during Revoke still persists revocations.json, commits in-memory revocation,
		// propagates invalidation, fails closed with ErrPathViolation, and never resurrects on reopen.
		sumPath := filepath.Join(fs.Root(), fileSummaries)
		origSum, err := os.ReadFile(sumPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(sumPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(decoy, sumPath); err == nil {
			revPub := Revocation{ID: "rev-sum-sym", Tenant: "demo", Subject: "observer", AccessLabel: "public"}
			sumErr := fs.Revoke(revPub)
			_ = os.Remove(sumPath)
			_ = os.WriteFile(sumPath, origSum, 0o600)
			if !errors.Is(sumErr, ErrPathViolation) {
				t.Fatalf("symlinked summaries.json Revoke err=%v, want ErrPathViolation", sumErr)
			}
			if obsCalls.Load() != 2 || fs.RevocationEpoch() != 2 || len(fs.Revocations()) != 2 {
				t.Fatalf("symlinked summaries.json did not propagate/keep revoke: calls=%d ep=%d revs=%+v", obsCalls.Load(), fs.RevocationEpoch(), fs.Revocations())
			}
			if _, hit, _ := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); hit {
				t.Fatal("symlinked summaries.json resurrected sum-pub live")
			}
			reSym, rerr := OpenFileStore(fs.Root(), "demo", "observer")
			if rerr != nil {
				t.Fatalf("reopen after symlinked summaries.json: %v", rerr)
			}
			if _, hit, _ := reSym.GetDerivedSummary(aud, "sum-pub", gen.Pin); hit {
				t.Fatal("symlinked summaries.json resurrected sum-pub on reopen")
			}
		} else {
			_ = os.WriteFile(sumPath, origSum, 0o600)
		}

		// Unsafe atomic filename fails closed with ErrPathViolation.
		if _, uerr := writeFileAtomicWith(nil, fs.Root(), "../escape", []byte("x")); !errors.Is(uerr, ErrPathViolation) {
			t.Fatalf("unsafe target write err=%v, want ErrPathViolation", uerr)
		}

		// Cross-tenant, cross-subject, CURRENT traversal, and corrupt JSON files fail closed on reopen.
		if _, idErr := OpenFileStore(fs.Root(), "other-tenant", "observer"); !errors.Is(idErr, ErrIdentityMismatch) {
			t.Fatalf("wrong tenant err=%v, want ErrIdentityMismatch", idErr)
		}
		if _, idErr := OpenFileStore(fs.Root(), "demo", "other-subject"); !errors.Is(idErr, ErrIdentityMismatch) {
			t.Fatalf("wrong subject err=%v, want ErrIdentityMismatch", idErr)
		}

		corruptCheck := func(label, path string, data []byte, wantSentinel error) {
			t.Helper()
			orig, rerr := os.ReadFile(path)
			if rerr != nil {
				t.Fatalf("%s read: %v", label, rerr)
			}
			defer func() { _ = os.WriteFile(path, orig, 0o600) }()
			if werr := os.WriteFile(path, data, 0o600); werr != nil {
				t.Fatalf("%s write: %v", label, werr)
			}
			_, oerr := OpenFileStore(fs.Root(), "demo", "observer")
			if oerr == nil {
				t.Fatalf("%s expected error on reopen, got nil", label)
			}
			if wantSentinel != nil && !errors.Is(oerr, wantSentinel) {
				t.Fatalf("%s err=%v, want %v", label, oerr, wantSentinel)
			}
		}

		curPath := filepath.Join(fs.Root(), fileCurrent)
		escapePtr := fmt.Sprintf(`{"generationId":"../escape","pin":%q,"policyRevision":"pol-1","logicalDigest":%q,"sequence":1}`, gen.Pin, gen.Report.LogicalDigest)
		corruptCheck("traversal CURRENT", curPath, []byte(escapePtr), ErrPathViolation)
		corruptCheck("truncated CURRENT", curPath, []byte(`{"generationId":`), ErrGenerationNotReady)
		corruptCheck("tampered generation.json", filepath.Join(fs.Root(), dirGenerations, gen.ID, fileGeneration), []byte(`{"id":"tampered"}`), ErrGenerationNotReady)
		corruptCheck("truncated revocations.json", filepath.Join(fs.Root(), fileRevocations), []byte(`[{"id":`), nil)
		corruptCheck("truncated ledger.json", filepath.Join(fs.Root(), fileLedger), []byte(`{"checkpoint":`), nil)
		corruptCheck("truncated identity.json", filepath.Join(fs.Root(), fileIdentity), []byte(`{"tenant":`), ErrIdentityMismatch)
	})
}

func TestFileStoreCompatibilityModesJSONBytesAndOldFixtures(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "legacy-compat")

	genDir := filepath.Join(root, dirGenerations, "gen-0001-pol-v1")
	if err := os.MkdirAll(genDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, dirStaging), 0o700); err != nil {
		t.Fatal(err)
	}
	aud := Audience{Tenant: "legacy-t", Subject: "legacy-s", Principal: "op", Conversation: "conv-1", Purpose: "inspect"}
	gen := Generation{
		ID:             "gen-0001-pol-v1",
		Tenant:         "legacy-t",
		Subject:        "legacy-s",
		Pin:            "sha256:legacy-pin-1",
		PolicyRevision: "pol-v1",
		Sequence:       1,
		Evidence: []Evidence{
			{
				ID: "ev-sec", Tenant: "legacy-t", Subject: "legacy-s", Principal: "op", Conversation: "conv-1", Purpose: "inspect",
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary, RecordKey: "rk-sec", LogicalID: "log-sec",
				Version: 1, Seq: 1, ContentDigest: "sha256:d1", Author: "ed", Attribution: AttributionSelf, Body: "revoked body",
				AccessLabels: []string{"secret"},
			},
			{
				ID: "ev-pub", Tenant: "legacy-t", Subject: "legacy-s", Principal: "op", Conversation: "conv-1", Purpose: "inspect",
				SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary, RecordKey: "rk-pub", LogicalID: "log-pub",
				Version: 1, Seq: 2, ContentDigest: "sha256:d2", Author: "ed", Attribution: AttributionSelf, Body: "surviving body",
				ClaimRef: "claim-1", Build: 5, AccessLabels: []string{"public"},
			},
		},
		Report: GenerationReport{
			Status:        GenerationActive,
			CorpusSize:    2,
			Total:         2,
			Indexed:       2,
			LogicalDigest: "sha256:logical-1",
		},
	}

	rawGen, err := json.MarshalIndent(gen, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	rawGen = append(rawGen, '\n')
	sum := sha256.Sum256(rawGen)
	if err := os.WriteFile(filepath.Join(genDir, fileGeneration), rawGen, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(genDir, fileSHA256SUMS), []byte(fmt.Sprintf("%s  generation.json\n", hex.EncodeToString(sum[:]))), 0o600); err != nil {
		t.Fatal(err)
	}
	writeFixture := func(name string, v any) {
		b, merr := json.MarshalIndent(v, "", "  ")
		if merr != nil {
			t.Fatal(merr)
		}
		if werr := os.WriteFile(filepath.Join(root, name), append(b, '\n'), 0o600); werr != nil {
			t.Fatal(werr)
		}
	}
	writeFixture(fileIdentity, identityRecord{Tenant: "legacy-t", Subject: "legacy-s"})
	writeFixture(fileCurrent, currentPointer{GenerationID: gen.ID, Pin: gen.Pin, PolicyRevision: gen.PolicyRevision, LogicalDigest: gen.Report.LogicalDigest, Sequence: 1})
	writeFixture(fileLedger, Ledger{Checkpoint: "cp-legacy-1", OpenDuty: "duty-legacy"})
	writeFixture(fileRevocations, []Revocation{{ID: "rev-legacy", Tenant: "legacy-t", Subject: "legacy-s", AccessLabel: "secret"}})
	writeFixture(fileSummaries, []DerivedSummary{
		{Key: "sum-sec", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, Summary: "stale secret", AccessLabels: []string{"secret"}},
		{Key: "sum-pub", Audience: aud, GenerationID: gen.ID, Pin: gen.Pin, Summary: "ok summary", AccessLabels: []string{"public"}},
	})
	writeFixture(fileForecasts, []AdvisoryForecast{{ID: "fc-legacy", Tenant: "legacy-t", Subject: "legacy-s", Domain: "risk", Pin: gen.Pin, Reason: "old"}})

	fs, err := OpenFileStore(root, "legacy-t", "legacy-s")
	if err != nil {
		t.Fatalf("OpenFileStore(legacy fixture): %v", err)
	}
	if fs.RevocationEpoch() != 1 || fs.PolicyRevision() != "rev-1" {
		t.Fatalf("legacy revEpoch=%d policyRev=%q, want 1/rev-1", fs.RevocationEpoch(), fs.PolicyRevision())
	}
	if _, hit, err := fs.GetDerivedSummary(aud, "sum-sec", gen.Pin); hit || err != nil {
		t.Fatalf("legacy revoked summary resurfaced: hit=%v err=%v", hit, err)
	}
	if s, hit, err := fs.GetDerivedSummary(aud, "sum-pub", gen.Pin); !hit || err != nil || s.Summary != "ok summary" {
		t.Fatalf("legacy valid summary missing: (%+v, hit=%v, err=%v)", s, hit, err)
	}
	if evs, err := fs.QueryEvidence(aud, gen.Pin); err != nil || len(evs) != 1 || evs[0].RecordKey != "rk-pub" {
		t.Fatalf("legacy QueryEvidence=(%+v, %v), want [rk-pub]", evs, err)
	}

	entry := SourceEntry{SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary, Writer: "ed", Required: true}
	man2 := SourceManifest{ManifestID: "man-2", Tenant: "legacy-t", Subject: "legacy-s", PolicyRevision: "pol-v2", Sources: []SourceEntry{entry}}
	rec2 := SourceRecord{
		SourceID: "journal", Placement: "seat-a", Lineage: "lin-1", Role: RolePrimary,
		RecordKey: "rk-v2", LogicalID: "log-v2", Version: 1, Seq: 3, Status: RecordClosed,
		Tenant: "legacy-t", Subject: "legacy-s", Principal: "op", Conversation: "conv-1", Purpose: "inspect",
		Author: "ed", Attribution: AttributionSelf, Body: "v2 body", ClaimRef: "claim-2", Build: 6, AccessLabels: []string{"public"},
	}
	gen2, err := fs.BuildGeneration(ctx, man2, map[string]PagedSource{SourceKey(entry.SourceID, entry.Placement): NewStaticSource(rec2)}, BuildOptions{AutoActivate: true})
	if err != nil {
		t.Fatalf("BuildGeneration g2: %v", err)
	}
	if err := fs.UpdateLedger(Ledger{Checkpoint: "cp-legacy-2"}); err != nil {
		t.Fatal(err)
	}
	if err := fs.PutDerivedSummary(DerivedSummary{Key: "sum-v2", Audience: aud, GenerationID: gen2.ID, Pin: gen2.Pin, Summary: "v2 summary", AccessLabels: []string{"public"}}); err != nil {
		t.Fatal(err)
	}
	if err := fs.RecordForecast(AdvisoryForecast{ID: "fc-v2", Tenant: "legacy-t", Subject: "legacy-s", Domain: "risk", Pin: gen2.Pin}); err != nil {
		t.Fatal(err)
	}
	if err := fs.Revoke(Revocation{ID: "rev-2", Tenant: "legacy-t", Subject: "legacy-s", AccessLabel: "other"}); err != nil {
		t.Fatal(err)
	}

	filesToCheck := []string{
		filepath.Join(root, fileIdentity),
		filepath.Join(root, fileCurrent),
		filepath.Join(root, fileLedger),
		filepath.Join(root, fileRevocations),
		filepath.Join(root, fileSummaries),
		filepath.Join(root, fileForecasts),
		filepath.Join(root, dirGenerations, gen2.ID, fileGeneration),
		filepath.Join(root, dirGenerations, gen2.ID, fileSHA256SUMS),
	}
	for _, p := range filesToCheck {
		info, serr := os.Stat(p)
		if serr != nil {
			t.Fatalf("stat %s: %v", p, serr)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("%s perm = %o, want 0600", p, perm)
		}
		raw, rerr := os.ReadFile(p)
		if rerr != nil || len(raw) == 0 || raw[len(raw)-1] != '\n' {
			t.Fatalf("%s missing trailing newline (err=%v, len=%d)", p, rerr, len(raw))
		}
		if filepath.Base(p) != fileSHA256SUMS {
			var dummy any
			if jerr := json.Unmarshal(raw, &dummy); jerr != nil {
				t.Fatalf("%s invalid JSON: %v", p, jerr)
			}
		}
	}
	genDirInfo, err := os.Stat(filepath.Join(root, dirGenerations, gen2.ID))
	if err != nil || genDirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("gen2 dir mode=(%+v, %v), want 0700", genDirInfo, err)
	}
}
