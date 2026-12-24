package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/WillBeebe/mater/memory/internal/faristore"
)

var _ Engine = (*FileStore)(nil)

const (
	fileIdentity    = "identity.json"
	fileCurrent     = "CURRENT"
	fileLedger      = "ledger.json"
	fileRevocations = "revocations.json"
	fileSummaries   = "summaries.json"
	fileForecasts   = "forecasts.json"
	fileGeneration  = "generation.json"
	fileSHA256SUMS  = "SHA256SUMS"
	dirGenerations  = "generations"
	dirStaging      = "staging"
)

type identityRecord struct {
	Tenant  string `json:"tenant"`
	Subject string `json:"subject"`
}

type currentPointer struct {
	GenerationID   string `json:"generationId"`
	Pin            string `json:"pin"`
	PolicyRevision string `json:"policyRevision"`
	LogicalDigest  string `json:"logicalDigest"`
	Sequence       uint64 `json:"sequence"`
}

// FileStore persists identity-bound generations, revocations, summaries, live ledger,
// and advisory forecasts on disk using temp-file write + fsync + atomic rename.
type FileStore struct {
	root   string
	diskMu sync.Mutex
	store  *Store
}

// OpenFileStore opens or initializes a crash-safe FileStore under root bound to (tenant, subject).
// It refuses symlinks, verifies committed generation checksums, sweeps orphaned staging files,
// and immediately suppresses any revoked material before returning.
func OpenFileStore(root, tenant, subject string) (*FileStore, error) {
	if rv, rerr := faristore.TryValidateOpenRoot(root != ""); rerr != nil || !rv.Ok {
		return nil, fmt.Errorf("%w: empty store root", ErrPathViolation)
	}
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPathViolation, err)
	}
	for _, dir := range []string{absRoot, filepath.Join(absRoot, dirGenerations), filepath.Join(absRoot, dirStaging)} {
		if err := ensureDirSafe(dir); err != nil {
			return nil, err
		}
	}

	st, err := NewStore(tenant, subject)
	if err != nil {
		return nil, err
	}
	fs := &FileStore{
		root:  absRoot,
		store: st,
	}

	if err := fs.sweepOrphanedStaging(); err != nil {
		return nil, err
	}
	if err := fs.loadOrInitIdentity(tenant, subject); err != nil {
		return nil, err
	}
	if err := fs.loadStateFromDisk(); err != nil {
		return nil, err
	}
	return fs, nil
}

func (f *FileStore) Root() string                         { return f.root }
func (f *FileStore) Identity() (string, string)           { return f.store.Identity() }
func (f *FileStore) PolicyRevision() string               { return f.store.PolicyRevision() }
func (f *FileStore) CurrentPin() (string, bool)           { return f.store.CurrentPin() }
func (f *FileStore) ActiveGeneration() (Generation, bool) { return f.store.ActiveGeneration() }
func (f *FileStore) GenerationByID(genID string) (Generation, bool) {
	return f.store.GenerationByID(genID)
}
func (f *FileStore) Ledger() (Ledger, bool) { return f.store.Ledger() }
func (f *FileStore) QueryEvidence(a Audience, pin string) ([]Evidence, error) {
	return f.store.QueryEvidence(a, pin)
}
func (f *FileStore) QueryEpisodes(a Audience, pin string) ([]Episode, error) {
	return f.store.QueryEpisodes(a, pin)
}
func (f *FileStore) QueryRelationships(a Audience, pin string) ([]Relationship, error) {
	return f.store.QueryRelationships(a, pin)
}
func (f *FileStore) FirstWake(a Audience, pin string, o FirstWakeOptions) (FirstWakeReading, error) {
	return f.store.FirstWake(a, pin, o)
}
func (f *FileStore) GetDerivedSummary(a Audience, key, pin string) (DerivedSummary, bool, error) {
	return f.store.GetDerivedSummary(a, key, pin)
}
func (f *FileStore) Revocations() []Revocation { return f.store.Revocations() }
func (f *FileStore) Forecasts(domain string) ([]AdvisoryForecast, error) {
	return f.store.Forecasts(domain)
}

// BuildGeneration builds and stages a generation cleanly under staging/<id>.tmp/,
// atomically promotes it to generations/<id>/, and atomically updates CURRENT only
// when AutoActivate is requested and validation succeeds without conflicts.
func (f *FileStore) BuildGeneration(ctx context.Context, manifest SourceManifest, sources map[string]PagedSource, opts BuildOptions) (Generation, error) {
	f.store.mu.Lock()
	tenant, subject, seq, startRevEpoch, revsSnap := f.store.tenant, f.store.subject, f.store.nextSeq+1, f.store.revEpoch, slices.Clone(f.store.revocations)
	f.store.nextSeq = seq
	var priorSnap *Generation
	if opts.Incremental && f.store.activeID != "" {
		if ag, ok := f.store.generations[f.store.activeID]; ok {
			cp := cloneGeneration(ag)
			priorSnap = &cp
		}
	}
	f.store.mu.Unlock()

	gen, buildErr := buildGeneration(ctx, tenant, subject, seq, manifest, sources, priorSnap, revsSnap, opts)
	if gen.ID == "" {
		return Generation{}, buildErr
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	f.store.mu.RLock()
	revEpochNow, revsNow := f.store.revEpoch, slices.Clone(f.store.revocations)
	f.store.mu.RUnlock()
	buildErr = applyConcurrentRevocationBlock(&gen, buildErr, startRevEpoch, revEpochNow, opts.AutoActivate, revsNow)
	if err := f.stageAndCommitGeneration(gen); err != nil {
		return Generation{}, err
	}
	f.store.mu.Lock()
	out, cerr := f.store.commitGenerationLocked(gen)
	f.store.mu.Unlock()
	if cerr != nil {
		return Generation{}, cerr
	}
	return out, buildErr
}

// ActivateGeneration validates a persisted staged generation on disk and atomically flips CURRENT.
func (f *FileStore) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (Generation, error) {
	return f.transitionCurrent(ctx, func() (Generation, error) {
		return f.store.ActivateGeneration(ctx, genID, expectedPolicyRevision)
	})
}

// RollbackGeneration restores an authorized generation pointer atomically on disk
// without ever modifying or reverting the live operational Ledger.
func (f *FileStore) RollbackGeneration(ctx context.Context, genID string) (Generation, error) {
	return f.transitionCurrent(ctx, func() (Generation, error) {
		return f.store.RollbackGeneration(ctx, genID)
	})
}

func (f *FileStore) transitionCurrent(ctx context.Context, fn func() (Generation, error)) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	gen, err := fn()
	if err != nil {
		return Generation{}, err
	}
	if err := f.writeCurrentPointer(gen); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

// UpdateLedger atomically persists live operational duties and receipts in ledger.json.
func (f *FileStore) UpdateLedger(ledger Ledger) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	if err := f.store.UpdateLedger(ledger); err != nil {
		return err
	}
	saved, _ := f.store.Ledger()
	return writeJSONAtomic(f.root, fileLedger, saved)
}

// PutDerivedSummary atomically caches an unrevoked derived summary to disk.
func (f *FileStore) PutDerivedSummary(summary DerivedSummary) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	if err := f.store.PutDerivedSummary(summary); err != nil {
		return err
	}
	return f.persistSummariesLocked()
}

// Revoke synchronously purges dependent excerpts, episode summaries, and cached derived
// summaries in memory AND atomically persists revocations.json + summaries.json on disk.
func (f *FileStore) Revoke(rev Revocation) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	if err := f.store.Revoke(rev); err != nil {
		return err
	}
	if err := writeJSONAtomic(f.root, fileRevocations, f.store.Revocations()); err != nil {
		return err
	}
	return f.persistSummariesLocked()
}

// RecordForecast atomically persists an isolated advisory forecast in forecasts.json.
func (f *FileStore) RecordForecast(fc AdvisoryForecast) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	if err := f.store.RecordForecast(fc); err != nil {
		return err
	}
	all, err := f.store.Forecasts("")
	if err != nil {
		return err
	}
	return writeJSONAtomic(f.root, fileForecasts, all)
}

func (f *FileStore) stageAndCommitGeneration(gen Generation) error {
	sp, sperr := faristore.TryPlanStagePaths(gen.ID)
	if sperr != nil || !sp.Ok {
		return fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, gen.ID)
	}
	stageDir := filepath.Join(f.root, dirStaging, sp.StageName)
	_ = os.RemoveAll(stageDir)
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return err
	}
	committedDir := filepath.Join(f.root, dirGenerations, sp.GenName)
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stageDir)
		}
	}()

	rawGen, err := writeJSONAtomicBytes(stageDir, fileGeneration, gen)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(rawGen)
	manifestText, merr := faristore.TryFormatSha256sumsLine(hex.EncodeToString(sum[:]), fileGeneration)
	if merr != nil {
		return merr
	}
	if err := writeFileAtomic(stageDir, fileSHA256SUMS, []byte(manifestText)); err != nil {
		return err
	}
	if err := syncDir(stageDir); err != nil {
		return err
	}
	if _, err := os.Lstat(committedDir); err == nil {
		if err := os.RemoveAll(committedDir); err != nil {
			return err
		}
	}
	if err := os.Rename(stageDir, committedDir); err != nil {
		return err
	}
	cleanup = false
	if err := syncDir(filepath.Join(f.root, dirGenerations)); err != nil {
		return err
	}
	if gen.Report.Status == GenerationActive {
		return f.writeCurrentPointer(gen)
	}
	return nil
}

func (f *FileStore) writeCurrentPointer(gen Generation) error {
	return writeJSONAtomic(f.root, fileCurrent, currentPointer{gen.ID, gen.Pin, gen.PolicyRevision, gen.Report.LogicalDigest, gen.Sequence})
}

func (f *FileStore) persistSummariesLocked() error {
	f.store.mu.RLock()
	list := make([]DerivedSummary, 0, len(f.store.summaries))
	for _, s := range f.store.summaries {
		list = append(list, cloneSummary(s))
	}
	f.store.mu.RUnlock()
	return writeJSONAtomic(f.root, fileSummaries, list)
}

func (f *FileStore) sweepOrphanedStaging() error {
	stagingDir := filepath.Join(f.root, dirStaging)
	for _, dir := range []string{f.root, filepath.Join(f.root, dirGenerations), stagingDir} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		isStg := dir == stagingDir
		for _, e := range entries {
			name := e.Name()
			ok, oerr := faristore.TryIsOrphanStagingEntry(name, isStg)
			if oerr != nil {
				return oerr
			}
			if ok {
				if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (f *FileStore) loadOrInitIdentity(tenant, subject string) error {
	idPath := filepath.Join(f.root, fileIdentity)
	if err := checkFileSafe(idPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw, err := os.ReadFile(idPath)
	if errors.Is(err, os.ErrNotExist) {
		return writeJSONAtomic(f.root, fileIdentity, identityRecord{Tenant: tenant, Subject: subject})
	}
	if err != nil {
		return err
	}
	var id identityRecord
	if err := json.Unmarshal(raw, &id); err != nil {
		return fmt.Errorf("%w: corrupt identity file: %v", ErrIdentityMismatch, err)
	}
	if v, verr := faristore.TryValidateLoadedIdentity(fariKey(id.Tenant), fariKey(id.Subject), fariKey(tenant), fariKey(subject)); verr != nil || !v.Ok {
		return fmt.Errorf("%w: store locked to (%s,%s), got (%s,%s)", ErrIdentityMismatch, id.Tenant, id.Subject, tenant, subject)
	}
	return nil
}

type jsonDecodeErr struct{ err error }

func (e jsonDecodeErr) Error() string { return e.err.Error() }
func (e jsonDecodeErr) Unwrap() error { return e.err }

func readOptionalJSON[T any](path string, dst *T) (bool, error) {
	if err := checkFileSafe(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, jsonDecodeErr{err}
	}
	return true, nil
}

func (f *FileStore) loadStateFromDisk() error {
	// Load revocations before summaries or generations so suppressed items never surface.
	var revs []Revocation
	if ok, err := readOptionalJSON(filepath.Join(f.root, fileRevocations), &revs); err != nil {
		return err
	} else if ok {
		f.store.revocations = revs
		rp, rperr := faristore.TryPlanRevocationLoad(uint64(len(revs)))
		if rperr != nil {
			return rperr
		}
		f.store.revEpoch = rp.RevEpoch
		if rp.UpdatePolicy {
			f.store.policyRev = rp.PolicyRev
		}
	}

	var l Ledger
	if ok, err := readOptionalJSON(filepath.Join(f.root, fileLedger), &l); err != nil {
		return err
	} else if ok {
		if err := f.store.UpdateLedger(l); err != nil {
			return err
		}
	}

	var fc []AdvisoryForecast
	if ok, err := readOptionalJSON(filepath.Join(f.root, fileForecasts), &fc); err != nil {
		return err
	} else if ok {
		for _, item := range fc {
			item.Observed = false
			if err := f.store.RecordForecast(item); err != nil {
				return err
			}
		}
	}

	var list []DerivedSummary
	if ok, err := readOptionalJSON(filepath.Join(f.root, fileSummaries), &list); err != nil {
		return err
	} else if ok {
		for _, sum := range list {
			_ = f.store.PutDerivedSummary(sum)
		}
	}

	gensDir := filepath.Join(f.root, dirGenerations)
	entries, err := os.ReadDir(gensDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if ok, serr := faristore.TryPlanGenerationDirScan(entry.IsDir(), entry.Name()); serr != nil || !ok {
			continue
		}
		gen, err := loadVerifiedGenerationDir(filepath.Join(gensDir, entry.Name()))
		if err != nil {
			// Unreferenced incomplete/corrupt directory is ignored here; CURRENT check below verifies active generation strictly.
			continue
		}
		gp, gperr := faristore.TryClassifyLoadedGenDir(fariKey(gen.Tenant), fariKey(gen.Subject), fariKey(f.store.tenant), fariKey(f.store.subject), clampEnum(string(gen.Report.Status)), gen.Sequence, f.store.nextSeq)
		if gperr != nil || !gp.Keep {
			continue
		}
		if err := filterGenerationRevocations(&gen, f.store.revocations); err != nil {
			return err
		}
		gen.Report.Status = GenerationStatus(gp.NormalizedStatus)
		f.store.generations[gen.ID] = gen
		f.store.genEpoch[gen.ID] = f.store.revEpoch
		f.store.nextSeq = gp.NextSeq
	}

	var ptr currentPointer
	if ok, err := readOptionalJSON(filepath.Join(f.root, fileCurrent), &ptr); err != nil {
		var jerr jsonDecodeErr
		if errors.As(err, &jerr) {
			return fmt.Errorf("%w: corrupt CURRENT pointer: %v", ErrGenerationNotReady, jerr.err)
		}
		return err
	} else if ok && ptr.GenerationID != "" {
		if err := validateSafeSegment(ptr.GenerationID); err != nil {
			return err
		}
		activeGen, err := loadVerifiedGenerationDir(filepath.Join(gensDir, ptr.GenerationID))
		if err != nil {
			return fmt.Errorf("%w: active generation %q invalid: %v", ErrGenerationNotReady, ptr.GenerationID, err)
		}
		pv, perr := faristore.TryValidateCurrentPointer(ptr.GenerationID, fariKey(ptr.Pin), fariKey(activeGen.Tenant), fariKey(activeGen.Subject), fariKey(f.store.tenant), fariKey(f.store.subject), fariKey(activeGen.Pin), int64(len(activeGen.Report.Conflicts)), int64(len(activeGen.Report.MissingSources)), clampEnum(string(activeGen.Report.Status)))
		if perr != nil {
			return fmt.Errorf("%w: %v", ErrGenerationNotReady, perr)
		}
		if !pv.Ok {
			if pv.Code == "identity_mismatch" {
				return ErrIdentityMismatch
			}
			return fmt.Errorf("%w: %s", ErrGenerationNotReady, pv.Message)
		}
		if err := filterGenerationRevocations(&activeGen, f.store.revocations); err != nil {
			return err
		}
		activeGen.Report.Status = GenerationActive
		f.store.generations[activeGen.ID] = activeGen
		f.store.activeID = activeGen.ID
		if useActive, perr := faristore.TryUseActivePolicyRev(len(f.store.revocations) > 0); perr != nil {
			return perr
		} else if useActive {
			f.store.policyRev = activeGen.PolicyRevision
		}
	}

	return nil
}

func loadVerifiedGenerationDir(dir string) (Generation, error) {
	if err := checkDirSafe(dir); err != nil {
		return Generation{}, err
	}
	genPath, sumPath := filepath.Join(dir, fileGeneration), filepath.Join(dir, fileSHA256SUMS)
	for _, p := range []string{genPath, sumPath} {
		if err := checkFileSafe(p); err != nil {
			return Generation{}, err
		}
	}
	rawGen, err := os.ReadFile(genPath)
	if err != nil {
		return Generation{}, err
	}
	rawSum, err := os.ReadFile(sumPath)
	if err != nil {
		return Generation{}, err
	}
	gotSum := sha256.Sum256(rawGen)
	if match, merr := faristore.TryChecksumLineMatches(string(rawSum), hex.EncodeToString(gotSum[:])); merr != nil || !match {
		return Generation{}, fmt.Errorf("checksum mismatch or invalid SHA256SUMS in %s", dir)
	}
	var gen Generation
	return gen, json.Unmarshal(rawGen, &gen)
}

func writeJSONAtomicBytes(dir, filename string, v any) ([]byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	return raw, writeFileAtomic(dir, filename, raw)
}

func writeJSONAtomic(dir, filename string, v any) error {
	_, err := writeJSONAtomicBytes(dir, filename, v)
	return err
}

func writeFileAtomic(dir, filename string, data []byte) error {
	aw, awerr := faristore.TryPlanAtomicWriteTarget(filename)
	if awerr != nil || !aw.Ok {
		return fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, filename)
	}
	if err := checkDirSafe(dir); err != nil {
		return err
	}
	target := filepath.Join(dir, filename)
	if err := checkFileSafe(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	tmp, err := os.CreateTemp(dir, aw.TmpPattern)
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	for written := 0; written < len(data); {
		n, werr := tmp.Write(data[written:])
		written += n
		if werr != nil {
			return werr
		}
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return err
	}
	success = true
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func checkNodeSafe(path string, info os.FileInfo, expectDir bool) error {
	v, err := faristore.TryValidateFsNode(info.Mode()&os.ModeSymlink != 0, info.IsDir(), expectDir)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrPathViolation, path, err)
	}
	if !v.Ok {
		return fmt.Errorf("%w: %s: %s", ErrPathViolation, path, v.Message)
	}
	return nil
}

func ensureDirSafe(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(dir, 0o700)
	}
	if err != nil {
		return err
	}
	return checkNodeSafe(dir, info, true)
}

func checkDirSafe(dir string) error   { return checkPathSafe(dir, true) }
func checkFileSafe(path string) error { return checkPathSafe(path, false) }
func checkPathSafe(path string, expectDir bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	return checkNodeSafe(path, info, expectDir)
}

func validateSafeSegment(seg string) error {
	if ok, err := faristore.TryValidateSafeSegment(seg); err != nil || !ok {
		return fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, seg)
	}
	return nil
}
