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
	"strconv"
	"strings"
	"sync"
	"time"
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
	if root == "" {
		return nil, fmt.Errorf("%w: empty store root", ErrPathViolation)
	}
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPathViolation, err)
	}
	if err := ensureDirSafe(absRoot); err != nil {
		return nil, err
	}
	if err := ensureChildDir(absRoot, dirGenerations); err != nil {
		return nil, err
	}
	if err := ensureChildDir(absRoot, dirStaging); err != nil {
		return nil, err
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

// Root returns the cleaned absolute filesystem path backing this FileStore.
func (f *FileStore) Root() string {
	return f.root
}

// Identity returns the bound (tenant, subject) identity.
func (f *FileStore) Identity() (string, string) {
	return f.store.Identity()
}

// PolicyRevision returns the current policy revision.
func (f *FileStore) PolicyRevision() string {
	return f.store.PolicyRevision()
}

// CurrentPin returns the active generation pin if active.
func (f *FileStore) CurrentPin() (string, bool) {
	return f.store.CurrentPin()
}

// BuildGeneration builds and stages a generation cleanly under staging/<id>.tmp/,
// atomically promotes it to generations/<id>/, and atomically updates CURRENT only
// when AutoActivate is requested and validation succeeds without conflicts.
func (f *FileStore) BuildGeneration(ctx context.Context, manifest SourceManifest, sources map[string]PagedSource, opts BuildOptions) (Generation, error) {
	f.store.mu.Lock()
	tenant, subject := f.store.tenant, f.store.subject
	seq := f.store.nextSeq + 1
	f.store.nextSeq = seq
	startRevEpoch := f.store.revEpoch
	revsSnap := slices.Clone(f.store.revocations)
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
	revEpochNow := f.store.revEpoch
	revsNow := slices.Clone(f.store.revocations)
	f.store.mu.RUnlock()

	if revEpochNow != startRevEpoch {
		filterGenerationRevocations(&gen, revsNow)
		if opts.AutoActivate && gen.Report.Status == GenerationActive {
			gen.Report.Status = GenerationBlocked
			gen.Report.BlockedReason = "revocation landed during build window"
			gen.ActivatedAt = time.Time{}
			if buildErr == nil {
				buildErr = fmt.Errorf("%w: concurrent revocation during build", ErrRevoked)
			}
		}
	}

	if err := f.stageAndCommitGeneration(gen); err != nil {
		return Generation{}, err
	}

	f.store.mu.Lock()
	if gen.Report.Status == GenerationActive {
		if f.store.activeID != "" && f.store.activeID != gen.ID {
			if prev, ok := f.store.generations[f.store.activeID]; ok {
				prev.Report.Status = GenerationSuperseded
				f.store.generations[f.store.activeID] = prev
			}
		}
		f.store.activeID = gen.ID
		f.store.policyRev = gen.PolicyRevision
	}
	stored := cloneGeneration(gen)
	f.store.generations[gen.ID] = stored
	f.store.genEpoch[gen.ID] = f.store.revEpoch
	f.store.mu.Unlock()

	return cloneGeneration(stored), buildErr
}

// ActivateGeneration validates a persisted staged generation on disk and atomically flips CURRENT.
func (f *FileStore) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	gen, err := f.store.ActivateGeneration(ctx, genID, expectedPolicyRevision)
	if err != nil {
		return Generation{}, err
	}
	if err := f.writeCurrentPointer(gen); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

// RollbackGeneration restores an authorized generation pointer atomically on disk
// without ever modifying or reverting the live operational Ledger.
func (f *FileStore) RollbackGeneration(ctx context.Context, genID string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	gen, err := f.store.RollbackGeneration(ctx, genID)
	if err != nil {
		return Generation{}, err
	}
	if err := f.writeCurrentPointer(gen); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

// ActiveGeneration returns a defensive copy of the active generation.
func (f *FileStore) ActiveGeneration() (Generation, bool) {
	return f.store.ActiveGeneration()
}

// GenerationByID returns a defensive copy of a generation by ID.
func (f *FileStore) GenerationByID(genID string) (Generation, bool) {
	return f.store.GenerationByID(genID)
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

// Ledger returns a defensive copy of the live operational ledger.
func (f *FileStore) Ledger() (Ledger, bool) {
	return f.store.Ledger()
}

// QueryEvidence returns attributed evidence strictly isolated to audience and bound pin.
func (f *FileStore) QueryEvidence(audience Audience, pin string) ([]Evidence, error) {
	return f.store.QueryEvidence(audience, pin)
}

// QueryEpisodes returns coherent episodes strictly isolated to audience and bound pin.
func (f *FileStore) QueryEpisodes(audience Audience, pin string) ([]Episode, error) {
	return f.store.QueryEpisodes(audience, pin)
}

// QueryRelationships returns historical-only relationships isolated to audience and bound pin.
func (f *FileStore) QueryRelationships(audience Audience, pin string) ([]Relationship, error) {
	return f.store.QueryRelationships(audience, pin)
}

// FirstWake composes an authoritative wake reading over active generation and live ledger.
func (f *FileStore) FirstWake(audience Audience, pin string, opts FirstWakeOptions) (FirstWakeReading, error) {
	return f.store.FirstWake(audience, pin, opts)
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

// GetDerivedSummary retrieves a cached derived summary if isolated, bound, and unrevoked.
func (f *FileStore) GetDerivedSummary(audience Audience, key, pin string) (DerivedSummary, bool, error) {
	return f.store.GetDerivedSummary(audience, key, pin)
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

// Revocations returns active revocations.
func (f *FileStore) Revocations() []Revocation {
	return f.store.Revocations()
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

// Forecasts returns stored advisory forecasts filtered by optional domain.
func (f *FileStore) Forecasts(domain string) ([]AdvisoryForecast, error) {
	return f.store.Forecasts(domain)
}

func (f *FileStore) stageAndCommitGeneration(gen Generation) error {
	if err := validateSafeSegment(gen.ID); err != nil {
		return err
	}
	stagingBase := filepath.Join(f.root, dirStaging)
	stageDir := filepath.Join(stagingBase, gen.ID+".tmp")
	_ = os.RemoveAll(stageDir)
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return err
	}
	committedDir := filepath.Join(f.root, dirGenerations, gen.ID)
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stageDir)
		}
	}()

	rawGen, err := json.MarshalIndent(gen, "", "  ")
	if err != nil {
		return err
	}
	rawGen = append(rawGen, '\n')
	if err := writeFileAtomic(stageDir, fileGeneration, rawGen); err != nil {
		return err
	}

	sum := sha256.Sum256(rawGen)
	manifestText := fmt.Sprintf("%s  %s\n", hex.EncodeToString(sum[:]), fileGeneration)
	if err := writeFileAtomic(stageDir, fileSHA256SUMS, []byte(manifestText)); err != nil {
		return err
	}

	if err := syncDir(stageDir); err != nil {
		return err
	}

	// Atomically promote staged generation into generations/<id> without touching CURRENT.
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
	ptr := currentPointer{
		GenerationID:   gen.ID,
		Pin:            gen.Pin,
		PolicyRevision: gen.PolicyRevision,
		LogicalDigest:  gen.Report.LogicalDigest,
		Sequence:       gen.Sequence,
	}
	return writeJSONAtomic(f.root, fileCurrent, ptr)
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
	for _, dir := range []string{f.root, filepath.Join(f.root, dirGenerations), filepath.Join(f.root, dirStaging)} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, ".tmp-") || (dir == filepath.Join(f.root, dirStaging) && strings.HasSuffix(name, ".tmp")) {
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
	if id.Tenant != tenant || id.Subject != subject {
		return fmt.Errorf("%w: store locked to (%s,%s), got (%s,%s)", ErrIdentityMismatch, id.Tenant, id.Subject, tenant, subject)
	}
	return nil
}

func (f *FileStore) loadStateFromDisk() error {
	// Load revocations before summaries or generations so suppressed items never surface.
	if raw, ok, err := readOptionalSafeFile(filepath.Join(f.root, fileRevocations)); err != nil {
		return err
	} else if ok {
		var revs []Revocation
		if err := json.Unmarshal(raw, &revs); err != nil {
			return err
		}
		f.store.revocations = revs
		f.store.revEpoch = uint64(len(revs))
		if len(revs) > 0 {
			f.store.policyRev = "rev-" + strconv.FormatUint(f.store.revEpoch, 10)
		}
	}

	if raw, ok, err := readOptionalSafeFile(filepath.Join(f.root, fileLedger)); err != nil {
		return err
	} else if ok {
		var l Ledger
		if err := json.Unmarshal(raw, &l); err != nil {
			return err
		}
		if err := f.store.UpdateLedger(l); err != nil {
			return err
		}
	}

	if raw, ok, err := readOptionalSafeFile(filepath.Join(f.root, fileForecasts)); err != nil {
		return err
	} else if ok {
		var fc []AdvisoryForecast
		if err := json.Unmarshal(raw, &fc); err != nil {
			return err
		}
		for _, item := range fc {
			item.Observed = false
			if err := f.store.RecordForecast(item); err != nil {
				return err
			}
		}
	}

	if raw, ok, err := readOptionalSafeFile(filepath.Join(f.root, fileSummaries)); err != nil {
		return err
	} else if ok {
		var list []DerivedSummary
		if err := json.Unmarshal(raw, &list); err != nil {
			return err
		}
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
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		gen, err := loadVerifiedGenerationDir(filepath.Join(gensDir, entry.Name()))
		if err != nil {
			// Unreferenced incomplete/corrupt directory is ignored here; CURRENT check below verifies active generation strictly.
			continue
		}
		if gen.Tenant != f.store.tenant || gen.Subject != f.store.subject {
			continue
		}
		filterGenerationRevocations(&gen, f.store.revocations)
		if gen.Report.Status == GenerationActive {
			gen.Report.Status = GenerationSuperseded
		}
		f.store.generations[gen.ID] = gen
		f.store.genEpoch[gen.ID] = f.store.revEpoch
		if gen.Sequence > f.store.nextSeq {
			f.store.nextSeq = gen.Sequence
		}
	}

	if rawPtr, ok, err := readOptionalSafeFile(filepath.Join(f.root, fileCurrent)); err != nil {
		return err
	} else if ok {
		var ptr currentPointer
		if err := json.Unmarshal(rawPtr, &ptr); err != nil {
			return fmt.Errorf("%w: corrupt CURRENT pointer: %v", ErrGenerationNotReady, err)
		}
		if ptr.GenerationID != "" {
			if err := validateSafeSegment(ptr.GenerationID); err != nil {
				return err
			}
			activeGen, err := loadVerifiedGenerationDir(filepath.Join(gensDir, ptr.GenerationID))
			if err != nil {
				return fmt.Errorf("%w: active generation %q invalid: %v", ErrGenerationNotReady, ptr.GenerationID, err)
			}
			if activeGen.Tenant != f.store.tenant || activeGen.Subject != f.store.subject {
				return ErrIdentityMismatch
			}
			if activeGen.Pin != ptr.Pin {
				return fmt.Errorf("%w: CURRENT pin mismatch", ErrGenerationNotReady)
			}
			if len(activeGen.Report.Conflicts) > 0 || len(activeGen.Report.MissingSources) > 0 ||
				activeGen.Report.Status == GenerationBlocked || activeGen.Report.Status == GenerationFailed || activeGen.Report.Status == GenerationRevoked {
				return fmt.Errorf("%w: CURRENT points to invalid/blocked generation %q", ErrGenerationNotReady, ptr.GenerationID)
			}
			filterGenerationRevocations(&activeGen, f.store.revocations)
			activeGen.Report.Status = GenerationActive
			f.store.generations[activeGen.ID] = activeGen
			f.store.activeID = activeGen.ID
			if len(f.store.revocations) == 0 {
				f.store.policyRev = activeGen.PolicyRevision
			}
		}
	}

	return nil
}

func loadVerifiedGenerationDir(dir string) (Generation, error) {
	if err := checkDirSafe(dir); err != nil {
		return Generation{}, err
	}
	genPath := filepath.Join(dir, fileGeneration)
	sumPath := filepath.Join(dir, fileSHA256SUMS)
	if err := checkFileSafe(genPath); err != nil {
		return Generation{}, err
	}
	if err := checkFileSafe(sumPath); err != nil {
		return Generation{}, err
	}
	rawGen, err := os.ReadFile(genPath)
	if err != nil {
		return Generation{}, err
	}
	rawSum, err := os.ReadFile(sumPath)
	if err != nil {
		return Generation{}, err
	}
	wantHex := strings.Fields(strings.TrimSpace(string(rawSum)))
	if len(wantHex) < 1 {
		return Generation{}, fmt.Errorf("empty SHA256SUMS in %s", dir)
	}
	gotSum := sha256.Sum256(rawGen)
	if hex.EncodeToString(gotSum[:]) != wantHex[0] {
		return Generation{}, fmt.Errorf("checksum mismatch in %s", dir)
	}
	var gen Generation
	if err := json.Unmarshal(rawGen, &gen); err != nil {
		return Generation{}, err
	}
	return gen, nil
}

func readOptionalSafeFile(path string) ([]byte, bool, error) {
	if err := checkFileSafe(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return raw, true, nil
}

func writeJSONAtomic(dir, filename string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return writeFileAtomic(dir, filename, raw)
}

func writeFileAtomic(dir, filename string, data []byte) error {
	if err := validateSafeSegment(filename); err != nil {
		return err
	}
	if err := checkDirSafe(dir); err != nil {
		return err
	}
	target := filepath.Join(dir, filename)
	if err := checkFileSafe(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".tmp-"+filename+"-*")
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

func ensureDirSafe(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(dir, 0o700)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %s is symlink or non-directory", ErrPathViolation, dir)
	}
	return nil
}

func ensureChildDir(parent, child string) error {
	if err := validateSafeSegment(child); err != nil {
		return err
	}
	return ensureDirSafe(filepath.Join(parent, child))
}

func checkDirSafe(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %s is symlink or non-directory", ErrPathViolation, dir)
	}
	return nil
}

func checkFileSafe(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return fmt.Errorf("%w: %s is symlink or directory", ErrPathViolation, path)
	}
	return nil
}

func validateSafeSegment(seg string) error {
	if seg == "" || seg == "." || seg == ".." || strings.ContainsAny(seg, `/\`) {
		return fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, seg)
	}
	return nil
}
