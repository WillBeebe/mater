package durable_test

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
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/memory"
)

// opFaultFS injects one-shot pre-rename faults keyed by contracttest.DiskWriteOp
// into durable.Replacer without touching host-global state or requiring root.
type opFaultFS struct {
	base   durable.FS
	mu     sync.Mutex
	faults map[contracttest.DiskWriteOp]error
}

func newOpFaultFS() *opFaultFS {
	return &opFaultFS{
		base:   durable.OSFS{},
		faults: make(map[contracttest.DiskWriteOp]error),
	}
}

func (f *opFaultFS) FailNext(op contracttest.DiskWriteOp, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.faults, op)
		return
	}
	f.faults[op] = err
}

func (f *opFaultFS) Clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.faults)
}

func (f *opFaultFS) popFault(op contracttest.DiskWriteOp) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.faults[op]
	delete(f.faults, op)
	return err
}

func (f *opFaultFS) CreateTemp(dir, pattern string) (durable.TempFile, error) {
	return f.base.CreateTemp(dir, pattern)
}

func (f *opFaultFS) Rename(oldpath, newpath string) error {
	base := filepath.Base(newpath)
	if err := f.popFault(contracttest.DiskWriteOp(base)); err != nil {
		return err
	}
	return f.base.Rename(oldpath, newpath)
}

func (f *opFaultFS) Remove(name string) error {
	return f.base.Remove(name)
}

func (f *opFaultFS) OpenDir(dir string) (durable.SyncCloser, error) {
	return f.base.OpenDir(dir)
}

type refCurrent struct {
	GenerationID   string `json:"generationId"`
	Pin            string `json:"pin"`
	PolicyRevision string `json:"policyRevision"`
	LogicalDigest  string `json:"logicalDigest"`
	Sequence       uint64 `json:"sequence"`
}

func readRefOptionalJSON[T any](path string, dst *T) (bool, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, err
	}
	return true, nil
}

// refEngine wraps memory.FileStore with phase-aware durable.Replacer writes so
// contracttest.MemoryDurability (D01-D06) can be exercised end-to-end inside
// mater/durable without modifying memory/filestore.go (owned by m_files).
type refEngine struct {
	root     string
	tenant   string
	subject  string
	mu       sync.Mutex
	fs       *memory.FileStore
	faults   *opFaultFS
	replacer *durable.Replacer
	revEpoch uint64
	seq      uint64
}

var _ memory.Engine = (*refEngine)(nil)

func openRefEngine(root, tenant, subject string) (*refEngine, error) {
	if strings.TrimSpace(root) == "" {
		return nil, memory.ErrPathViolation
	}
	fs, err := memory.OpenFileStore(root, tenant, subject)
	if err != nil {
		return nil, err
	}
	faults := newOpFaultFS()
	var maxSeq uint64
	if active, ok := fs.ActiveGeneration(); ok {
		maxSeq = active.Sequence
	}
	return &refEngine{
		root:     fs.Root(),
		tenant:   tenant,
		subject:  subject,
		fs:       fs,
		faults:   faults,
		replacer: &durable.Replacer{FS: faults},
		revEpoch: uint64(len(fs.Revocations())),
		seq:      maxSeq,
	}, nil
}

func (e *refEngine) RevocationEpoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.revEpoch
}

func (e *refEngine) reloadFromDiskLocked() error {
	reopened, err := memory.OpenFileStore(e.root, e.tenant, e.subject)
	if err != nil {
		return err
	}
	e.fs = reopened
	return nil
}

func (e *refEngine) writeJSONAtomic(dir, filename string, v any) ([]byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return nil, err
	}
	raw = append(raw, '\n')
	_, err = e.replacer.ReplaceFile(filepath.Join(dir, filename), raw, durable.Options{
		TempPattern: ".tmp-" + filename + "-*",
	})
	return raw, err
}

func (e *refEngine) Identity() (string, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.Identity()
}
func (e *refEngine) PolicyRevision() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.PolicyRevision()
}
func (e *refEngine) CurrentPin() (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.CurrentPin()
}
func (e *refEngine) ActiveGeneration() (memory.Generation, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.ActiveGeneration()
}
func (e *refEngine) GenerationByID(genID string) (memory.Generation, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.GenerationByID(genID)
}
func (e *refEngine) Ledger() (memory.Ledger, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.Ledger()
}
func (e *refEngine) QueryEvidence(a memory.Audience, pin string) ([]memory.Evidence, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.QueryEvidence(a, pin)
}
func (e *refEngine) QueryEpisodes(a memory.Audience, pin string) ([]memory.Episode, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.QueryEpisodes(a, pin)
}
func (e *refEngine) QueryRelationships(a memory.Audience, pin string) ([]memory.Relationship, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.QueryRelationships(a, pin)
}
func (e *refEngine) FirstWake(a memory.Audience, pin string, o memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.FirstWake(a, pin, o)
}
func (e *refEngine) GetDerivedSummary(a memory.Audience, key, pin string) (memory.DerivedSummary, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.GetDerivedSummary(a, key, pin)
}
func (e *refEngine) Revocations() []memory.Revocation {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.Revocations()
}
func (e *refEngine) Forecasts(domain string) ([]memory.AdvisoryForecast, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fs.Forecasts(domain)
}

func (e *refEngine) BuildGeneration(ctx context.Context, manifest memory.SourceManifest, sources map[string]memory.PagedSource, opts memory.BuildOptions) (memory.Generation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	shadowDir, err := os.MkdirTemp("", "ref-shadow-*")
	if err != nil {
		return memory.Generation{}, err
	}
	defer os.RemoveAll(shadowDir)
	shadow, err := memory.OpenFileStore(shadowDir, e.tenant, e.subject)
	if err != nil {
		return memory.Generation{}, err
	}
	for _, rev := range e.fs.Revocations() {
		_ = shadow.Revoke(rev)
	}
	gen, buildErr := shadow.BuildGeneration(ctx, manifest, sources, opts)
	if gen.ID == "" {
		return memory.Generation{}, buildErr
	}
	e.seq++
	gen.Sequence = e.seq
	gen.ID = fmt.Sprintf("gen-%04d-%s", e.seq, gen.PolicyRevision)

	stageDir := filepath.Join(e.root, "staging", gen.ID+".tmp")
	_ = os.RemoveAll(stageDir)
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return memory.Generation{}, err
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	rawGen, err := e.writeJSONAtomic(stageDir, "generation.json", gen)
	if err != nil {
		return memory.Generation{}, err
	}
	sum := sha256.Sum256(rawGen)
	sumLine := fmt.Sprintf("%s  generation.json\n", hex.EncodeToString(sum[:]))
	if _, err := e.replacer.ReplaceFile(filepath.Join(stageDir, "SHA256SUMS"), []byte(sumLine), durable.Options{TempPattern: ".tmp-SHA256SUMS-*"}); err != nil {
		return memory.Generation{}, err
	}
	if err := e.replacer.SyncDir(stageDir); err != nil {
		return memory.Generation{}, err
	}
	if err := e.faults.popFault(contracttest.RenameGeneration); err != nil {
		return memory.Generation{}, err
	}
	committedDir := filepath.Join(e.root, "generations", gen.ID)
	if err := os.Rename(stageDir, committedDir); err != nil {
		return memory.Generation{}, err
	}
	cleanupStage = false
	if err := e.replacer.SyncDir(filepath.Join(e.root, "generations")); err != nil {
		return memory.Generation{}, err
	}
	if gen.Report.Status == memory.GenerationActive {
		if _, err := e.writeJSONAtomic(e.root, "CURRENT", refCurrent{
			GenerationID: gen.ID, Pin: gen.Pin, PolicyRevision: gen.PolicyRevision,
			LogicalDigest: gen.Report.LogicalDigest, Sequence: gen.Sequence,
		}); err != nil {
			return memory.Generation{}, err
		}
	}
	if err := e.reloadFromDiskLocked(); err != nil {
		return memory.Generation{}, err
	}
	loaded, _ := e.fs.GenerationByID(gen.ID)
	return loaded, buildErr
}

func (e *refEngine) ActivateGeneration(ctx context.Context, genID, expectedPolicyRevision string) (memory.Generation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return memory.Generation{}, err
	}
	gen, ok := e.fs.GenerationByID(genID)
	if !ok {
		return memory.Generation{}, memory.ErrGenerationNotReady
	}
	if expectedPolicyRevision != "" && gen.PolicyRevision != expectedPolicyRevision {
		return memory.Generation{}, memory.ErrGenerationNotReady
	}
	if _, err := e.writeJSONAtomic(e.root, "CURRENT", refCurrent{
		GenerationID: gen.ID, Pin: gen.Pin, PolicyRevision: gen.PolicyRevision,
		LogicalDigest: gen.Report.LogicalDigest, Sequence: gen.Sequence,
	}); err != nil {
		return memory.Generation{}, err
	}
	if err := e.reloadFromDiskLocked(); err != nil {
		return memory.Generation{}, err
	}
	active, _ := e.fs.ActiveGeneration()
	return active, nil
}

func (e *refEngine) RollbackGeneration(ctx context.Context, genID string) (memory.Generation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return memory.Generation{}, err
	}
	gen, ok := e.fs.GenerationByID(genID)
	if !ok {
		return memory.Generation{}, memory.ErrGenerationNotReady
	}
	if _, err := e.writeJSONAtomic(e.root, "CURRENT", refCurrent{
		GenerationID: gen.ID, Pin: gen.Pin, PolicyRevision: gen.PolicyRevision,
		LogicalDigest: gen.Report.LogicalDigest, Sequence: gen.Sequence,
	}); err != nil {
		return memory.Generation{}, err
	}
	if err := e.reloadFromDiskLocked(); err != nil {
		return memory.Generation{}, err
	}
	active, _ := e.fs.ActiveGeneration()
	return active, nil
}

func (e *refEngine) UpdateLedger(ledger memory.Ledger) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, err := e.writeJSONAtomic(e.root, "ledger.json", ledger); err != nil {
		return err
	}
	return e.reloadFromDiskLocked()
}

func (e *refEngine) PutDerivedSummary(summary memory.DerivedSummary) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var existing []memory.DerivedSummary
	_, _ = readRefOptionalJSON(filepath.Join(e.root, "summaries.json"), &existing)
	next := make([]memory.DerivedSummary, 0, len(existing)+1)
	replaced := false
	for _, s := range existing {
		if s.Key == summary.Key {
			next = append(next, summary)
			replaced = true
			continue
		}
		next = append(next, s)
	}
	if !replaced {
		next = append(next, summary)
	}
	if _, err := e.writeJSONAtomic(e.root, "summaries.json", next); err != nil {
		return err
	}
	return e.reloadFromDiskLocked()
}

func (e *refEngine) Revoke(rev memory.Revocation) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	curRevs := e.fs.Revocations()
	alreadyPresent := false
	for _, r := range curRevs {
		if rev.ID != "" && r.ID == rev.ID {
			alreadyPresent = true
			break
		}
	}
	if !alreadyPresent {
		nextRevs := append(slices.Clone(curRevs), rev)
		if _, err := e.writeJSONAtomic(e.root, "revocations.json", nextRevs); err != nil {
			if durable.IsNotReplaced(err) {
				return err
			}
			_ = e.reloadFromDiskLocked()
			e.revEpoch++
			return err
		}
		if err := e.reloadFromDiskLocked(); err != nil {
			return err
		}
		e.revEpoch++
	}

	var existing []memory.DerivedSummary
	_, _ = readRefOptionalJSON(filepath.Join(e.root, "summaries.json"), &existing)
	kept := make([]memory.DerivedSummary, 0, len(existing))
	for _, s := range existing {
		if _, ok, _ := e.fs.GetDerivedSummary(s.Audience, s.Key, s.Pin); ok {
			kept = append(kept, s)
		}
	}
	if _, err := e.writeJSONAtomic(e.root, "summaries.json", kept); err != nil {
		return err
	}
	return e.reloadFromDiskLocked()
}

func (e *refEngine) RecordForecast(fc memory.AdvisoryForecast) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fc.Observed {
		return memory.ErrInvalidForecast
	}
	fc.Observed, fc.Promotable = false, false
	cur, err := e.fs.Forecasts("")
	if err != nil {
		return err
	}
	next := append(slices.Clone(cur), fc)
	if _, err := e.writeJSONAtomic(e.root, "forecasts.json", next); err != nil {
		return err
	}
	return e.reloadFromDiskLocked()
}

func TestMemoryDurabilityContractWithDurableReplacer(t *testing.T) {
	contracttest.MemoryDurability(t, contracttest.DurabilityHarness{
		OpenDurable: func(t *testing.T, root, tenant, subject string) (contracttest.DurableEngineInstance, error) {
			t.Helper()
			if root == "" {
				root = t.TempDir()
			}
			eng, err := openRefEngine(root, tenant, subject)
			if err != nil {
				return contracttest.DurableEngineInstance{}, err
			}
			return contracttest.DurableEngineInstance{
				Engine:          eng,
				Root:            eng.root,
				Faults:          eng.faults,
				RevocationEpoch: eng.RevocationEpoch,
			}, nil
		},
	})
}
