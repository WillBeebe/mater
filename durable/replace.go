// Package durable provides a stdlib-only host primitive for single-file atomic
// replacement with explicit phase and durability outcome classification.
//
// Callers retain ownership of domain encoding, path and symlink restrictions,
// locking, staged directories, and multi-file transaction or recovery policy.
package durable

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// Outcome classifies the visibility and durability state of a single-file
// replacement attempt around the atomic rename boundary.
type Outcome string

const (
	// OutcomeNotReplaced indicates the replacement failed before rename
	// succeeded (or rename itself failed). The prior target file was not
	// replaced by this call, so callers may safely undo tentative state.
	OutcomeNotReplaced Outcome = "not_replaced"

	// OutcomeDurabilityUnknown indicates rename succeeded—making the new file
	// visible at the target path—but parent directory synchronization failed.
	// Callers must NOT blindly roll back visible mutations, refund reservations,
	// or undo revocations; quarantine and reconcile against disk state instead.
	OutcomeDurabilityUnknown Outcome = "durability_unknown"

	// OutcomeDurable indicates temp write, file sync, close, atomic rename,
	// and parent directory sync all completed without error.
	OutcomeDurable Outcome = "durable"
)

// Phase identifies the exact step of a single-file atomic replacement.
type Phase string

const (
	PhaseValidate   Phase = "validate"
	PhaseCreateTemp Phase = "create_temp"
	PhaseChmod      Phase = "chmod"
	PhaseWrite      Phase = "write"
	PhaseSyncTemp   Phase = "sync_temp"
	PhaseCloseTemp  Phase = "close_temp"
	PhaseRename     Phase = "rename"
	PhaseOpenDir    Phase = "open_dir"
	PhaseSyncDir    Phase = "sync_dir"
	PhaseCloseDir   Phase = "close_dir"
	PhaseComplete   Phase = "complete"
)

// Sentinel errors returned and wrapped by Error for explicit outcome checks.
var (
	ErrInvalidTarget     = errors.New("durable: invalid target path, temp pattern, or file mode")
	ErrNotReplaced       = errors.New("durable: target file not replaced")
	ErrDurabilityUnknown = errors.New("durable: target replaced but directory durability unknown")
)

const defaultFilePerm os.FileMode = 0o600

// TempFile is the minimal file handle required during staged replacement.
type TempFile interface {
	Name() string
	Chmod(mode os.FileMode) error
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// SyncCloser is the minimal directory handle required to fsync parent entries.
type SyncCloser interface {
	Sync() error
	Close() error
}

// FS abstracts host filesystem calls for deterministic fault injection.
// Production callers use OSFS (the default when Replacer.FS is nil).
type FS interface {
	CreateTemp(dir, pattern string) (TempFile, error)
	Rename(oldpath, newpath string) error
	Remove(name string) error
	OpenDir(dir string) (SyncCloser, error)
}

// OSFS implements FS using the Go standard library os package.
type OSFS struct{}

// CreateTemp creates a temporary file in dir matching pattern.
func (OSFS) CreateTemp(dir, pattern string) (TempFile, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// Rename atomically replaces newpath with oldpath on the same filesystem.
func (OSFS) Rename(oldpath, newpath string) error {
	return os.Rename(oldpath, newpath)
}

// Remove deletes the named file.
func (OSFS) Remove(name string) error {
	return os.Remove(name)
}

// OpenDir opens dir for Sync.
func (OSFS) OpenDir(dir string) (SyncCloser, error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	return d, nil
}

// Options configures a single-file atomic replacement.
type Options struct {
	// TempPattern is passed to FS.CreateTemp in filepath.Dir(target).
	// When empty, it defaults to ".tmp-" + filepath.Base(target) + "-*".
	TempPattern string

	// Perm sets the replacement file mode via TempFile.Chmod.
	// When zero, it defaults to 0o600.
	Perm os.FileMode
}

// Result describes the outcome and phase reached by ReplaceFile.
type Result struct {
	Outcome      Outcome
	Phase        Phase
	Target       string
	Dir          string
	TempPath     string
	BytesWritten int
	CleanupErr   error
}

// Replaced reports whether the target path was replaced by atomic rename.
func (r Result) Replaced() bool {
	return r.Outcome == OutcomeDurable || r.Outcome == OutcomeDurabilityUnknown
}

// Durable reports whether replacement and parent directory sync both succeeded.
func (r Result) Durable() bool {
	return r.Outcome == OutcomeDurable
}

// Error records a failed replacement with its classified Outcome and Phase.
type Error struct {
	Outcome      Outcome
	Phase        Phase
	Target       string
	Dir          string
	TempPath     string
	BytesWritten int
	Err          error
	CleanupErr   error
}

// Error formats the failure outcome, phase, target, and underlying error.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.CleanupErr != nil {
		return fmt.Sprintf("durable: %s at %s for %q: %v (cleanup: %v)", e.Outcome, e.Phase, e.Target, e.Err, e.CleanupErr)
	}
	return fmt.Sprintf("durable: %s at %s for %q: %v", e.Outcome, e.Phase, e.Target, e.Err)
}

// Unwrap exposes the outcome sentinel, primary phase error, and any cleanup
// error so callers can inspect all of them with errors.Is and errors.As.
func (e *Error) Unwrap() []error {
	if e == nil {
		return nil
	}
	errs := make([]error, 0, 3)
	switch e.Outcome {
	case OutcomeNotReplaced:
		errs = append(errs, ErrNotReplaced)
	case OutcomeDurabilityUnknown:
		errs = append(errs, ErrDurabilityUnknown)
	}
	if e.Err != nil {
		errs = append(errs, e.Err)
	}
	if e.CleanupErr != nil {
		errs = append(errs, e.CleanupErr)
	}
	return errs
}

// ClassifyError extracts the replacement Outcome from err.
// A nil error classifies as (OutcomeDurable, true). Unrecognized non-nil
// errors fail closed and return ("", false).
func ClassifyError(err error) (Outcome, bool) {
	if err == nil {
		return OutcomeDurable, true
	}
	var de *Error
	if errors.As(err, &de) && de.Outcome != "" {
		return de.Outcome, true
	}
	if errors.Is(err, ErrDurabilityUnknown) {
		return OutcomeDurabilityUnknown, true
	}
	if errors.Is(err, ErrNotReplaced) {
		return OutcomeNotReplaced, true
	}
	return "", false
}

// IsNotReplaced reports whether err proves the target file was not replaced.
// It returns false for nil and for unrecognized errors (fail closed).
func IsNotReplaced(err error) bool {
	out, ok := ClassifyError(err)
	return ok && out == OutcomeNotReplaced
}

// IsDurabilityUnknown reports whether err indicates the target file was
// replaced by rename but parent directory durability could not be confirmed.
func IsDurabilityUnknown(err error) bool {
	out, ok := ClassifyError(err)
	return ok && out == OutcomeDurabilityUnknown
}

// Replacer performs atomic single-file replacements over an injectable FS.
// A nil Replacer or zero-value Replacer uses OSFS.
type Replacer struct {
	FS FS
}

func (r *Replacer) fs() FS {
	if r == nil || r.FS == nil {
		return OSFS{}
	}
	return r.FS
}

// ReplaceFile atomically replaces target using the host OS filesystem.
func ReplaceFile(target string, data []byte, opts Options) (Result, error) {
	return (&Replacer{}).ReplaceFile(target, data, opts)
}

// SyncDir opens dir, fsyncs its directory entry table, and closes it using OSFS.
func SyncDir(dir string) error {
	return (&Replacer{}).SyncDir(dir)
}

// SyncDir opens dir, fsyncs its directory entry table, and closes it.
func (r *Replacer) SyncDir(dir string) error {
	if strings.TrimSpace(dir) == "" || strings.ContainsRune(dir, '\x00') {
		return fmt.Errorf("%w: empty or invalid dir %q", ErrInvalidTarget, dir)
	}
	fs := r.fs()
	d, err := fs.OpenDir(dir)
	if err != nil {
		return fmt.Errorf("durable: open dir %q: %w", dir, err)
	}
	if d == nil {
		return fmt.Errorf("durable: open dir %q: nil directory handle", dir)
	}
	if err := d.Sync(); err != nil {
		closeErr := d.Close()
		if closeErr != nil {
			return errors.Join(fmt.Errorf("durable: sync dir %q: %w", dir, err), fmt.Errorf("durable: close dir %q: %w", dir, closeErr))
		}
		return fmt.Errorf("durable: sync dir %q: %w", dir, err)
	}
	if err := d.Close(); err != nil {
		return fmt.Errorf("durable: close dir %q: %w", dir, err)
	}
	return nil
}

// ReplaceFile stages data into a sibling temp file (create, chmod, full write
// loop, sync, close), atomically renames it onto target, and syncs the parent
// directory.
//
// Any failure before Rename succeeds cleans up the temp file and returns
// OutcomeNotReplaced. Any failure after Rename succeeds leaves the replaced
// target intact and returns OutcomeDurabilityUnknown.
func (r *Replacer) ReplaceFile(target string, data []byte, opts Options) (Result, error) {
	dir, pattern, perm, err := validateReplaceInputs(target, opts)
	if err != nil {
		return failResult(OutcomeNotReplaced, PhaseValidate, target, dir, "", 0, err, nil)
	}

	fs := r.fs()
	tmp, err := fs.CreateTemp(dir, pattern)
	if err != nil {
		return failResult(OutcomeNotReplaced, PhaseCreateTemp, target, dir, "", 0, err, nil)
	}
	if tmp == nil {
		return failResult(OutcomeNotReplaced, PhaseCreateTemp, target, dir, "", 0, errors.New("nil temp file handle"), nil)
	}
	tmpPath := tmp.Name()
	if strings.TrimSpace(tmpPath) == "" {
		closeErr := tmp.Close()
		return failResult(OutcomeNotReplaced, PhaseCreateTemp, target, dir, "", 0, errors.New("empty temp file path"), closeErr)
	}

	cleanupPreRename := func(closeTemp bool) error {
		var closeErr error
		if closeTemp {
			closeErr = tmp.Close()
		}
		remErr := fs.Remove(tmpPath)
		return errors.Join(closeErr, remErr)
	}

	if err := tmp.Chmod(perm); err != nil {
		cleanupErr := cleanupPreRename(true)
		return failResult(OutcomeNotReplaced, PhaseChmod, target, dir, tmpPath, 0, err, cleanupErr)
	}

	written := 0
	for written < len(data) {
		remaining := data[written:]
		n, werr := tmp.Write(remaining)
		if n < 0 || n > len(remaining) {
			cleanupErr := cleanupPreRename(true)
			badErr := fmt.Errorf("%w: invalid write count %d for %d remaining bytes", io.ErrShortWrite, n, len(remaining))
			return failResult(OutcomeNotReplaced, PhaseWrite, target, dir, tmpPath, written, badErr, cleanupErr)
		}
		written += n
		if werr != nil {
			cleanupErr := cleanupPreRename(true)
			return failResult(OutcomeNotReplaced, PhaseWrite, target, dir, tmpPath, written, werr, cleanupErr)
		}
		if n == 0 {
			cleanupErr := cleanupPreRename(true)
			return failResult(OutcomeNotReplaced, PhaseWrite, target, dir, tmpPath, written, io.ErrShortWrite, cleanupErr)
		}
	}

	if err := tmp.Sync(); err != nil {
		cleanupErr := cleanupPreRename(true)
		return failResult(OutcomeNotReplaced, PhaseSyncTemp, target, dir, tmpPath, written, err, cleanupErr)
	}

	if err := tmp.Close(); err != nil {
		cleanupErr := cleanupPreRename(false)
		return failResult(OutcomeNotReplaced, PhaseCloseTemp, target, dir, tmpPath, written, err, cleanupErr)
	}

	if err := fs.Rename(tmpPath, target); err != nil {
		cleanupErr := cleanupPreRename(false)
		return failResult(OutcomeNotReplaced, PhaseRename, target, dir, tmpPath, written, err, cleanupErr)
	}

	// Commit boundary crossed: target now points to the newly written file.
	// Never remove tmpPath or classify as OutcomeNotReplaced beyond this point.
	d, err := fs.OpenDir(dir)
	if err != nil {
		return failResult(OutcomeDurabilityUnknown, PhaseOpenDir, target, dir, tmpPath, written, err, nil)
	}
	if d == nil {
		return failResult(OutcomeDurabilityUnknown, PhaseOpenDir, target, dir, tmpPath, written, errors.New("nil directory handle"), nil)
	}
	if err := d.Sync(); err != nil {
		closeErr := d.Close()
		return failResult(OutcomeDurabilityUnknown, PhaseSyncDir, target, dir, tmpPath, written, err, closeErr)
	}
	if err := d.Close(); err != nil {
		return failResult(OutcomeDurabilityUnknown, PhaseCloseDir, target, dir, tmpPath, written, err, nil)
	}

	return Result{
		Outcome:      OutcomeDurable,
		Phase:        PhaseComplete,
		Target:       target,
		Dir:          dir,
		TempPath:     tmpPath,
		BytesWritten: written,
	}, nil
}

func validateReplaceInputs(target string, opts Options) (dir, pattern string, perm os.FileMode, err error) {
	if strings.TrimSpace(target) == "" || strings.ContainsRune(target, '\x00') {
		return "", "", 0, fmt.Errorf("%w: empty or NUL target", ErrInvalidTarget)
	}
	if strings.HasSuffix(target, "/") || strings.HasSuffix(target, string(os.PathSeparator)) {
		return "", "", 0, fmt.Errorf("%w: target %q ends with path separator", ErrInvalidTarget, target)
	}
	base := filepath.Base(target)
	if base == "" || base == "." || base == ".." || base == string(os.PathSeparator) {
		return "", "", 0, fmt.Errorf("%w: target %q has invalid base name %q", ErrInvalidTarget, target, base)
	}
	dir = filepath.Dir(target)
	pattern = opts.TempPattern
	if pattern == "" {
		pattern = ".tmp-" + base + "-*"
	}
	if strings.TrimSpace(pattern) == "" || strings.ContainsAny(pattern, `/\`) || strings.Contains(pattern, "..") || strings.ContainsRune(pattern, '\x00') {
		return "", "", 0, fmt.Errorf("%w: invalid temp pattern %q", ErrInvalidTarget, pattern)
	}
	perm = opts.Perm
	if perm == 0 {
		perm = defaultFilePerm
	}
	if perm&^os.ModePerm != 0 {
		return "", "", 0, fmt.Errorf("%w: invalid non-permission mode bits %v", ErrInvalidTarget, perm)
	}
	return dir, pattern, perm, nil
}

func failResult(outcome Outcome, phase Phase, target, dir, tmpPath string, written int, err, cleanupErr error) (Result, error) {
	res := Result{
		Outcome:      outcome,
		Phase:        phase,
		Target:       target,
		Dir:          dir,
		TempPath:     tmpPath,
		BytesWritten: written,
		CleanupErr:   cleanupErr,
	}
	return res, &Error{
		Outcome:      outcome,
		Phase:        phase,
		Target:       target,
		Dir:          dir,
		TempPath:     tmpPath,
		BytesWritten: written,
		Err:          err,
		CleanupErr:   cleanupErr,
	}
}
