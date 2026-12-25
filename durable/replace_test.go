package durable_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/mater/durable"
)

type faultFS struct {
	base durable.FS

	createTempErr   error
	returnNilTemp   bool
	returnEmptyName bool
	chmodErr        error
	writeFn         func(inner durable.TempFile, p []byte) (int, error)
	syncTempErr     error
	closeTempErr    error
	renameErr       error
	removeErr       error
	openDirErr      error
	returnNilDir    bool
	syncDirErr      error
	closeDirErr     error

	mu            sync.Mutex
	chmodModes    []os.FileMode
	tempCloses    int
	renameCalls   int
	removeCalls   []string
	dirSyncCalls  int
	dirCloseCalls int
	lastTempPath  string
}

func newFaultFS() *faultFS {
	return &faultFS{base: durable.OSFS{}}
}

func (f *faultFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	if f.createTempErr != nil {
		return nil, f.createTempErr
	}
	if f.returnNilTemp {
		return nil, nil
	}
	inner, err := f.base.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.lastTempPath = inner.Name()
	f.mu.Unlock()
	return &faultTempFile{parent: f, inner: inner}, nil
}

func (f *faultFS) Rename(oldpath, newpath string) error {
	f.mu.Lock()
	f.renameCalls++
	f.mu.Unlock()
	if f.renameErr != nil {
		return f.renameErr
	}
	return f.base.Rename(oldpath, newpath)
}

func (f *faultFS) Remove(name string) error {
	f.mu.Lock()
	f.removeCalls = append(f.removeCalls, name)
	f.mu.Unlock()
	if f.removeErr != nil {
		return f.removeErr
	}
	return f.base.Remove(name)
}

func (f *faultFS) OpenDir(dir string) (durable.SyncCloser, error) {
	if f.openDirErr != nil {
		return nil, f.openDirErr
	}
	if f.returnNilDir {
		return nil, nil
	}
	inner, err := f.base.OpenDir(dir)
	if err != nil {
		return nil, err
	}
	return &faultDir{parent: f, inner: inner}, nil
}

type faultTempFile struct {
	parent *faultFS
	inner  durable.TempFile
}

func (tf *faultTempFile) Name() string {
	if tf.parent.returnEmptyName {
		return ""
	}
	return tf.inner.Name()
}

func (tf *faultTempFile) Chmod(mode os.FileMode) error {
	tf.parent.mu.Lock()
	tf.parent.chmodModes = append(tf.parent.chmodModes, mode)
	tf.parent.mu.Unlock()
	if tf.parent.chmodErr != nil {
		return tf.parent.chmodErr
	}
	return tf.inner.Chmod(mode)
}

func (tf *faultTempFile) Write(p []byte) (int, error) {
	if tf.parent.writeFn != nil {
		return tf.parent.writeFn(tf.inner, p)
	}
	return tf.inner.Write(p)
}

func (tf *faultTempFile) Sync() error {
	if tf.parent.syncTempErr != nil {
		return tf.parent.syncTempErr
	}
	return tf.inner.Sync()
}

func (tf *faultTempFile) Close() error {
	tf.parent.mu.Lock()
	tf.parent.tempCloses++
	tf.parent.mu.Unlock()
	err := tf.inner.Close()
	if tf.parent.closeTempErr != nil {
		return tf.parent.closeTempErr
	}
	return err
}

type faultDir struct {
	parent *faultFS
	inner  durable.SyncCloser
}

func (d *faultDir) Sync() error {
	d.parent.mu.Lock()
	d.parent.dirSyncCalls++
	d.parent.mu.Unlock()
	if d.parent.syncDirErr != nil {
		return d.parent.syncDirErr
	}
	return d.inner.Sync()
}

func (d *faultDir) Close() error {
	d.parent.mu.Lock()
	d.parent.dirCloseCalls++
	d.parent.mu.Unlock()
	err := d.inner.Close()
	if d.parent.closeDirErr != nil {
		return d.parent.closeDirErr
	}
	return err
}

func assertDirOnlyContains(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	got := make([]string, 0, len(entries))
	for _, e := range entries {
		got = append(got, e.Name())
	}
	if len(got) != len(want) {
		t.Fatalf("dir %s entries = %v, want %v", dir, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("dir %s entries = %v, want %v", dir, got, want)
		}
	}
}

func TestReplaceFileHappyPathPermissionsAndEmptyPayload(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "state.json")

	res, err := durable.ReplaceFile(target, []byte(`{"v":1}`+"\n"), durable.Options{})
	if err != nil {
		t.Fatalf("initial ReplaceFile: %v", err)
	}
	if res.Outcome != durable.OutcomeDurable || res.Phase != durable.PhaseComplete || !res.Replaced() || !res.Durable() {
		t.Fatalf("unexpected initial result: %+v", res)
	}
	if res.BytesWritten != 8 || res.Target != target || res.Dir != dir {
		t.Fatalf("unexpected result metadata: %+v", res)
	}
	if out, ok := durable.ClassifyError(nil); !ok || out != durable.OutcomeDurable {
		t.Fatalf("ClassifyError(nil) = (%q, %v), want (%q, true)", out, ok, durable.OutcomeDurable)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("Stat(%s): %v", target, err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o, want 0600", info.Mode().Perm())
	}
	assertDirOnlyContains(t, dir, "state.json")

	// Replace existing file with custom perm and temp pattern via nil *Replacer.
	var nilReplacer *durable.Replacer
	res2, err := nilReplacer.ReplaceFile(target, []byte(`{"v":2}`), durable.Options{
		TempPattern: ".custom-*",
		Perm:        0o640,
	})
	if err != nil {
		t.Fatalf("second ReplaceFile: %v", err)
	}
	if !res2.Durable() || !strings.HasPrefix(filepath.Base(res2.TempPath), ".custom-") {
		t.Fatalf("unexpected second result: %+v", res2)
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != `{"v":2}` {
		t.Fatalf("target bytes = %q err=%v", got, err)
	}
	info2, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info2.Mode().Perm() != 0o640 {
		t.Fatalf("custom mode = %o, want 0640", info2.Mode().Perm())
	}
	assertDirOnlyContains(t, dir, "state.json")

	// Empty payload cleanly replaces non-empty file.
	res3, err := durable.ReplaceFile(target, nil, durable.Options{})
	if err != nil || !res3.Durable() || res3.BytesWritten != 0 {
		t.Fatalf("empty ReplaceFile = (%+v, %v)", res3, err)
	}
	got3, err := os.ReadFile(target)
	if err != nil || len(got3) != 0 {
		t.Fatalf("expected empty file, got %q err=%v", got3, err)
	}

	if err := durable.SyncDir(dir); err != nil {
		t.Fatalf("SyncDir(%s): %v", dir, err)
	}
}

func TestReplaceFileValidationFailures(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name   string
		target string
		opts   durable.Options
	}{
		{name: "empty_target", target: ""},
		{name: "whitespace_target", target: "   "},
		{name: "nul_target", target: filepath.Join(dir, "a\x00b")},
		{name: "trailing_slash", target: dir + "/"},
		{name: "dot_target", target: "."},
		{name: "dotdot_target", target: ".."},
		{name: "nested_dot", target: dir + "/."},
		{name: "nested_dotdot", target: dir + "/.."},
		{name: "bad_pattern_slash", target: filepath.Join(dir, "a.json"), opts: durable.Options{TempPattern: "sub/tmp-*"}},
		{name: "bad_pattern_backslash", target: filepath.Join(dir, "a.json"), opts: durable.Options{TempPattern: `sub\tmp-*`}},
		{name: "bad_pattern_dotdot", target: filepath.Join(dir, "a.json"), opts: durable.Options{TempPattern: "..tmp-*"}},
		{name: "bad_pattern_nul", target: filepath.Join(dir, "a.json"), opts: durable.Options{TempPattern: "tmp\x00*"}},
		{name: "bad_perm_bits", target: filepath.Join(dir, "a.json"), opts: durable.Options{Perm: os.ModeDir | 0o600}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := durable.ReplaceFile(tc.target, []byte("x"), tc.opts)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if res.Outcome != durable.OutcomeNotReplaced || res.Phase != durable.PhaseValidate || res.Replaced() {
				t.Fatalf("unexpected result: %+v", res)
			}
			if !durable.IsNotReplaced(err) || durable.IsDurabilityUnknown(err) {
				t.Fatalf("unexpected classification for %v", err)
			}
			if !errors.Is(err, durable.ErrInvalidTarget) || !errors.Is(err, durable.ErrNotReplaced) {
				t.Fatalf("expected ErrInvalidTarget and ErrNotReplaced, got %v", err)
			}
		})
	}
}

func TestReplaceFileShortWriteLoopRecovers(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "chunked.json")
	payload := []byte("0123456789abcdef-chunked-payload")

	ffs := newFaultFS()
	var writeCalls int
	ffs.writeFn = func(inner durable.TempFile, p []byte) (int, error) {
		writeCalls++
		chunk := min(len(p), 3)
		return inner.Write(p[:chunk])
	}

	r := &durable.Replacer{FS: ffs}
	res, err := r.ReplaceFile(target, payload, durable.Options{})
	if err != nil {
		t.Fatalf("short-write ReplaceFile failed: %v", err)
	}
	if !res.Durable() || res.BytesWritten != len(payload) {
		t.Fatalf("unexpected result: %+v", res)
	}
	if writeCalls <= 1 {
		t.Fatalf("expected multiple chunk writes, got %d", writeCalls)
	}
	got, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("disk content mismatch: got %q err=%v", got, err)
	}
	if len(ffs.chmodModes) != 1 || ffs.chmodModes[0] != 0o600 {
		t.Fatalf("expected single Chmod(0600), got %v", ffs.chmodModes)
	}
	assertDirOnlyContains(t, dir, "chunked.json")
}

func TestReplaceFilePreRenameFaultsPreserveTargetAndCleanup(t *testing.T) {
	injected := errors.New("injected disk fault")
	oldBytes := []byte("original-committed-state")
	newBytes := []byte("tentative-replacement-state")

	type faultCase struct {
		name           string
		setup          func(*faultFS)
		wantPhase      durable.Phase
		wantErr        error
		wantCloses     int
		wantRemovals   int
		wantMinWritten int
	}

	cases := []faultCase{
		{
			name:         "create_temp_error",
			setup:        func(f *faultFS) { f.createTempErr = injected },
			wantPhase:    durable.PhaseCreateTemp,
			wantErr:      injected,
			wantCloses:   0,
			wantRemovals: 0,
		},
		{
			name:         "create_temp_nil_handle",
			setup:        func(f *faultFS) { f.returnNilTemp = true },
			wantPhase:    durable.PhaseCreateTemp,
			wantCloses:   0,
			wantRemovals: 0,
		},
		{
			name:         "create_temp_empty_name",
			setup:        func(f *faultFS) { f.returnEmptyName = true },
			wantPhase:    durable.PhaseCreateTemp,
			wantCloses:   1,
			wantRemovals: 0,
		},
		{
			name:         "chmod_error",
			setup:        func(f *faultFS) { f.chmodErr = injected },
			wantPhase:    durable.PhaseChmod,
			wantErr:      injected,
			wantCloses:   1,
			wantRemovals: 1,
		},
		{
			name: "partial_write_then_error",
			setup: func(f *faultFS) {
				calls := 0
				f.writeFn = func(inner durable.TempFile, p []byte) (int, error) {
					calls++
					if calls == 1 {
						return inner.Write(p[:5])
					}
					n, _ := inner.Write(p[:2])
					return n, injected
				}
			},
			wantPhase:      durable.PhaseWrite,
			wantErr:        injected,
			wantCloses:     1,
			wantRemovals:   1,
			wantMinWritten: 7,
		},
		{
			name: "zero_write_nil_error",
			setup: func(f *faultFS) {
				calls := 0
				f.writeFn = func(inner durable.TempFile, p []byte) (int, error) {
					calls++
					if calls == 1 {
						return inner.Write(p[:4])
					}
					return 0, nil
				}
			},
			wantPhase:      durable.PhaseWrite,
			wantErr:        io.ErrShortWrite,
			wantCloses:     1,
			wantRemovals:   1,
			wantMinWritten: 4,
		},
		{
			name: "negative_write_count",
			setup: func(f *faultFS) {
				f.writeFn = func(_ durable.TempFile, _ []byte) (int, error) {
					return -1, nil
				}
			},
			wantPhase:    durable.PhaseWrite,
			wantErr:      io.ErrShortWrite,
			wantCloses:   1,
			wantRemovals: 1,
		},
		{
			name: "overlong_write_count",
			setup: func(f *faultFS) {
				f.writeFn = func(_ durable.TempFile, p []byte) (int, error) {
					return len(p) + 1, nil
				}
			},
			wantPhase:    durable.PhaseWrite,
			wantErr:      io.ErrShortWrite,
			wantCloses:   1,
			wantRemovals: 1,
		},
		{
			name:           "sync_temp_error",
			setup:          func(f *faultFS) { f.syncTempErr = injected },
			wantPhase:      durable.PhaseSyncTemp,
			wantErr:        injected,
			wantCloses:     1,
			wantRemovals:   1,
			wantMinWritten: len(newBytes),
		},
		{
			name:           "close_temp_error",
			setup:          func(f *faultFS) { f.closeTempErr = injected },
			wantPhase:      durable.PhaseCloseTemp,
			wantErr:        injected,
			wantCloses:     1,
			wantRemovals:   1,
			wantMinWritten: len(newBytes),
		},
		{
			name:           "rename_error",
			setup:          func(f *faultFS) { f.renameErr = injected },
			wantPhase:      durable.PhaseRename,
			wantErr:        injected,
			wantCloses:     1,
			wantRemovals:   1,
			wantMinWritten: len(newBytes),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "target.json")
			if err := os.WriteFile(target, oldBytes, 0o600); err != nil {
				t.Fatal(err)
			}

			ffs := newFaultFS()
			tc.setup(ffs)
			r := &durable.Replacer{FS: ffs}

			res, err := r.ReplaceFile(target, newBytes, durable.Options{})
			if err == nil {
				t.Fatalf("expected failure at %s", tc.wantPhase)
			}
			if res.Outcome != durable.OutcomeNotReplaced || res.Phase != tc.wantPhase || res.Replaced() || res.Durable() {
				t.Fatalf("unexpected result: %+v", res)
			}
			if !durable.IsNotReplaced(err) || durable.IsDurabilityUnknown(err) {
				t.Fatalf("expected OutcomeNotReplaced classification, got %v", err)
			}
			if !errors.Is(err, durable.ErrNotReplaced) {
				t.Fatalf("errors.Is(ErrNotReplaced) false for %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("errors.Is(%v) false for %v", tc.wantErr, err)
			}
			var de *durable.Error
			if !errors.As(err, &de) || de.Phase != tc.wantPhase || de.Outcome != durable.OutcomeNotReplaced {
				t.Fatalf("errors.As(*durable.Error) mismatch: %+v", de)
			}
			if res.BytesWritten < tc.wantMinWritten {
				t.Fatalf("BytesWritten = %d, want >= %d", res.BytesWritten, tc.wantMinWritten)
			}
			if ffs.tempCloses != tc.wantCloses {
				t.Fatalf("tempCloses = %d, want %d", ffs.tempCloses, tc.wantCloses)
			}
			if len(ffs.removeCalls) != tc.wantRemovals {
				t.Fatalf("removeCalls = %v, want count %d", ffs.removeCalls, tc.wantRemovals)
			}

			// Target on disk must remain strictly untouched.
			got, rerr := os.ReadFile(target)
			if rerr != nil || !bytes.Equal(got, oldBytes) {
				t.Fatalf("target mutated on pre-rename failure: got %q err=%v", got, rerr)
			}
			// Remove stray file if empty-name test bypassed path tracking.
			if tc.name == "create_temp_empty_name" && ffs.lastTempPath != "" {
				_ = os.Remove(ffs.lastTempPath)
			}
			assertDirOnlyContains(t, dir, "target.json")

			// Retry with clean FS must succeed cleanly.
			retryRes, retryErr := durable.ReplaceFile(target, newBytes, durable.Options{})
			if retryErr != nil || !retryRes.Durable() {
				t.Fatalf("retry after %s failed: (%+v, %v)", tc.name, retryRes, retryErr)
			}
			gotAfter, rerr := os.ReadFile(target)
			if rerr != nil || !bytes.Equal(gotAfter, newBytes) {
				t.Fatalf("target after retry = %q err=%v", gotAfter, rerr)
			}
			assertDirOnlyContains(t, dir, "target.json")
		})
	}
}

func TestReplaceFileCleanupErrorPreservedAlongsidePrimaryError(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "state.json")
	oldBytes := []byte("prior")
	if err := os.WriteFile(target, oldBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	primaryErr := errors.New("sync failed")
	cleanupErr := errors.New("remove failed")
	ffs := newFaultFS()
	ffs.syncTempErr = primaryErr
	ffs.removeErr = cleanupErr

	res, err := (&durable.Replacer{FS: ffs}).ReplaceFile(target, []byte("next"), durable.Options{})
	if err == nil {
		t.Fatal("expected error")
	}
	if res.Outcome != durable.OutcomeNotReplaced || res.Phase != durable.PhaseSyncTemp {
		t.Fatalf("unexpected result: %+v", res)
	}
	if !errors.Is(err, durable.ErrNotReplaced) || !errors.Is(err, primaryErr) || !errors.Is(err, cleanupErr) {
		t.Fatalf("expected ErrNotReplaced + primaryErr + cleanupErr in unwrap chain, got %v", err)
	}
	if !errors.Is(res.CleanupErr, cleanupErr) {
		t.Fatalf("Result.CleanupErr = %v, want %v", res.CleanupErr, cleanupErr)
	}
	if !strings.Contains(err.Error(), "cleanup:") {
		t.Fatalf("expected cleanup context in error string: %q", err.Error())
	}
	got, _ := os.ReadFile(target)
	if !bytes.Equal(got, oldBytes) {
		t.Fatalf("target changed despite pre-rename fault: %q", got)
	}
}

func TestReplaceFilePostRenameDirSyncFaultsClassifyDurabilityUnknown(t *testing.T) {
	injected := errors.New("dir sync fault")
	closeFault := errors.New("dir close fault")
	oldBytes := []byte("old-state")
	newBytes := []byte("new-visible-state")

	cases := []struct {
		name           string
		setup          func(*faultFS)
		wantPhase      durable.Phase
		wantErr        error
		wantCleanupErr error
		wantDirCloses  int
	}{
		{
			name:          "open_dir_error",
			setup:         func(f *faultFS) { f.openDirErr = injected },
			wantPhase:     durable.PhaseOpenDir,
			wantErr:       injected,
			wantDirCloses: 0,
		},
		{
			name:          "open_dir_nil_handle",
			setup:         func(f *faultFS) { f.returnNilDir = true },
			wantPhase:     durable.PhaseOpenDir,
			wantDirCloses: 0,
		},
		{
			name:          "sync_dir_error",
			setup:         func(f *faultFS) { f.syncDirErr = injected },
			wantPhase:     durable.PhaseSyncDir,
			wantErr:       injected,
			wantDirCloses: 1,
		},
		{
			name: "sync_dir_and_close_dir_errors",
			setup: func(f *faultFS) {
				f.syncDirErr = injected
				f.closeDirErr = closeFault
			},
			wantPhase:      durable.PhaseSyncDir,
			wantErr:        injected,
			wantCleanupErr: closeFault,
			wantDirCloses:  1,
		},
		{
			name:          "close_dir_error",
			setup:         func(f *faultFS) { f.closeDirErr = closeFault },
			wantPhase:     durable.PhaseCloseDir,
			wantErr:       closeFault,
			wantDirCloses: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "state.json")
			if err := os.WriteFile(target, oldBytes, 0o600); err != nil {
				t.Fatal(err)
			}

			ffs := newFaultFS()
			tc.setup(ffs)
			res, err := (&durable.Replacer{FS: ffs}).ReplaceFile(target, newBytes, durable.Options{})
			if err == nil {
				t.Fatalf("expected error at %s", tc.wantPhase)
			}
			if res.Outcome != durable.OutcomeDurabilityUnknown || res.Phase != tc.wantPhase || !res.Replaced() || res.Durable() {
				t.Fatalf("unexpected result: %+v", res)
			}
			if !durable.IsDurabilityUnknown(err) || durable.IsNotReplaced(err) {
				t.Fatalf("expected OutcomeDurabilityUnknown, got %v", err)
			}
			if !errors.Is(err, durable.ErrDurabilityUnknown) {
				t.Fatalf("errors.Is(ErrDurabilityUnknown) false for %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("errors.Is(%v) false for %v", tc.wantErr, err)
			}
			if tc.wantCleanupErr != nil && (!errors.Is(err, tc.wantCleanupErr) || !errors.Is(res.CleanupErr, tc.wantCleanupErr)) {
				t.Fatalf("expected cleanup err %v, got err=%v cleanup=%v", tc.wantCleanupErr, err, res.CleanupErr)
			}
			// Must NEVER remove temp/target after rename succeeded.
			if len(ffs.removeCalls) != 0 {
				t.Fatalf("unexpected Remove after rename: %v", ffs.removeCalls)
			}
			if ffs.dirCloseCalls != tc.wantDirCloses {
				t.Fatalf("dirCloseCalls = %d, want %d", ffs.dirCloseCalls, tc.wantDirCloses)
			}

			// Target MUST already contain the new visible bytes.
			got, rerr := os.ReadFile(target)
			if rerr != nil || !bytes.Equal(got, newBytes) {
				t.Fatalf("expected new visible bytes on disk after post-rename fault, got %q err=%v", got, rerr)
			}
			assertDirOnlyContains(t, dir, "state.json")

			// Reconciling directory durability succeeds cleanly.
			if err := durable.SyncDir(dir); err != nil {
				t.Fatalf("reconcile SyncDir: %v", err)
			}
		})
	}
}

func TestClassifyErrorFailClosedOnUnrecognizedErrors(t *testing.T) {
	unknown := errors.New("plain error")
	if out, ok := durable.ClassifyError(unknown); ok || out != "" {
		t.Fatalf("ClassifyError(unknown) = (%q, %v), want (\"\", false)", out, ok)
	}
	if durable.IsNotReplaced(unknown) || durable.IsDurabilityUnknown(unknown) {
		t.Fatal("unrecognized error must fail closed for both IsNotReplaced and IsDurabilityUnknown")
	}

	wrappedNotRep := fmt.Errorf("wrap: %w", durable.ErrNotReplaced)
	if !durable.IsNotReplaced(wrappedNotRep) || durable.IsDurabilityUnknown(wrappedNotRep) {
		t.Fatalf("wrapped ErrNotReplaced misclassified")
	}
	wrappedUnknownDur := fmt.Errorf("wrap: %w", durable.ErrDurabilityUnknown)
	if !durable.IsDurabilityUnknown(wrappedUnknownDur) || durable.IsNotReplaced(wrappedUnknownDur) {
		t.Fatalf("wrapped ErrDurabilityUnknown misclassified")
	}
}

func TestSyncDirFaults(t *testing.T) {
	if err := durable.SyncDir(""); !errors.Is(err, durable.ErrInvalidTarget) {
		t.Fatalf("SyncDir(\"\") = %v, want ErrInvalidTarget", err)
	}
	dir := t.TempDir()
	syncErr := errors.New("sync boom")
	closeErr := errors.New("close boom")

	ffs := newFaultFS()
	ffs.openDirErr = syncErr
	if err := (&durable.Replacer{FS: ffs}).SyncDir(dir); !errors.Is(err, syncErr) {
		t.Fatalf("OpenDir fault = %v, want %v", err, syncErr)
	}

	ffs = newFaultFS()
	ffs.returnNilDir = true
	if err := (&durable.Replacer{FS: ffs}).SyncDir(dir); err == nil {
		t.Fatal("expected error for nil dir handle")
	}

	ffs = newFaultFS()
	ffs.syncDirErr = syncErr
	ffs.closeDirErr = closeErr
	err := (&durable.Replacer{FS: ffs}).SyncDir(dir)
	if !errors.Is(err, syncErr) || !errors.Is(err, closeErr) {
		t.Fatalf("expected joined sync+close err, got %v", err)
	}

	ffs = newFaultFS()
	ffs.closeDirErr = closeErr
	if err := (&durable.Replacer{FS: ffs}).SyncDir(dir); !errors.Is(err, closeErr) {
		t.Fatalf("CloseDir fault = %v, want %v", err, closeErr)
	}
}

func TestReplaceFileConcurrentReadersNeverSeeTornJSON(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "snapshot.json")

	type doc struct {
		Seq  int    `json:"seq"`
		Body string `json:"body"`
	}
	encode := func(seq int) []byte {
		b, err := json.Marshal(doc{Seq: seq, Body: strings.Repeat(fmt.Sprintf("%04d-", seq), 64)})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if _, err := durable.ReplaceFile(target, encode(0), durable.Options{}); err != nil {
		t.Fatal(err)
	}

	var done atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for range 4 {
		wg.Go(func() {
			for !done.Load() {
				raw, err := os.ReadFile(target)
				if err != nil {
					errCh <- fmt.Errorf("ReadFile: %w", err)
					return
				}
				var got doc
				if err := json.Unmarshal(raw, &got); err != nil {
					errCh <- fmt.Errorf("torn JSON: %w (%q)", err, string(raw))
					return
				}
				wantPrefix := fmt.Sprintf("%04d-", got.Seq)
				if !strings.HasPrefix(got.Body, wantPrefix) {
					errCh <- fmt.Errorf("inconsistent body for seq %d", got.Seq)
					return
				}
			}
		})
	}

	for seq := 1; seq <= 25; seq++ {
		res, err := durable.ReplaceFile(target, encode(seq), durable.Options{})
		if err != nil || !res.Durable() {
			done.Store(true)
			wg.Wait()
			t.Fatalf("ReplaceFile seq=%d: (%+v, %v)", seq, res, err)
		}
	}
	done.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	assertDirOnlyContains(t, dir, "snapshot.json")
}
