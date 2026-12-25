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
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/memory/internal/farimemory"
	"github.com/WillBeebe/mater/memory/internal/faristore"
)

var (
	_ Engine               = (*FileStore)(nil)
	_ RevocationObservable = (*FileStore)(nil)
)

const (
	fileIdentity      = "identity.json"
	fileCurrent       = "CURRENT"
	fileLedger        = "ledger.json"
	fileRevocations   = "revocations.json"
	filePendingRevoke = "revocations.pending.json"
	fileSummaries     = "summaries.json"
	fileForecasts     = "forecasts.json"
	fileGeneration    = "generation.json"
	fileSHA256SUMS    = "SHA256SUMS"
	dirGenerations    = "generations"
	dirStaging        = "staging"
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
// and advisory forecasts on disk using mater/durable.Replacer (temp-file write +
// chmod 0600 + fsync + close + atomic rename + parent directory fsync).
type FileStore struct {
	root           string
	diskMu         sync.Mutex
	store          *Store
	replacer       *durable.Replacer
	revSyncPending bool
}

// OpenFileStore opens or initializes a crash-safe FileStore under root bound to (tenant, subject).
// It refuses symlinks, verifies committed generation checksums, sweeps orphaned staging files,
// and immediately suppresses any revoked material before returning.
func OpenFileStore(root, tenant, subject string) (*FileStore, error) {
	return openFileStoreWithReplacer(root, tenant, subject, nil)
}

func openFileStoreWithReplacer(root, tenant, subject string, replacer *durable.Replacer) (*FileStore, error) {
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
		root:     absRoot,
		store:    st,
		replacer: replacer,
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

func (f *FileStore) setReplacer(r *durable.Replacer) {
	f.diskMu.Lock()
	f.replacer = r
	f.diskMu.Unlock()
}

func (f *FileStore) replacerFS() durable.FS {
	if f.replacer != nil && f.replacer.FS != nil {
		return f.replacer.FS
	}
	return durable.OSFS{}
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
func (f *FileStore) RevocationEpoch() uint64   { return f.store.RevocationEpoch() }
func (f *FileStore) SubscribeRevocation(scope Audience, onInvalidate func()) (epoch func() uint64, detach func()) {
	return f.store.SubscribeRevocation(scope, onInvalidate)
}
func (f *FileStore) RevocationSubscriberCount() int {
	return f.store.RevocationSubscriberCount()
}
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
	currentReplaced, err := f.stageAndCommitGeneration(gen)
	if err != nil {
		if currentReplaced {
			// CURRENT was already replaced on disk before dir sync failed; synchronize
			// live active generation so reads never continue serving superseded/revoked state.
			f.store.mu.Lock()
			_, _ = f.store.commitGenerationLocked(gen)
			f.store.mu.Unlock()
		}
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
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	f.store.mu.RLock()
	gen, ok := f.store.generations[genID]
	v, verr := farimemory.TryCheckActivateGeneration(ok, clampEnum(string(gen.Report.Status)), int64(len(gen.Report.Conflicts)),
		int64(len(gen.Report.MissingSources)), fariKey(gen.PolicyRevision), fariKey(expectedPolicyRevision), f.store.genEpoch[genID], f.store.revEpoch)
	if err := mapStoreVerdict(v, ErrGenerationNotReady, verr); err != nil {
		f.store.mu.RUnlock()
		return Generation{}, err
	}
	_, hasPrev := f.store.generations[f.store.activeID]
	ap, aerr := faristore.TryPlanActivateTransition(fariKey(f.store.activeID), fariKey(genID), hasPrev)
	f.store.mu.RUnlock()
	if aerr != nil {
		return Generation{}, aerr
	}
	candidate := cloneGeneration(gen)
	candidate.Report.Status, candidate.ActivatedAt = GenerationActive, time.Now().UTC()
	return f.commitCurrentTransitionLocked(candidate, ap, false)
}

// RollbackGeneration restores an authorized generation pointer atomically on disk
// without ever modifying or reverting the live operational Ledger.
func (f *FileStore) RollbackGeneration(ctx context.Context, genID string) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	f.store.mu.RLock()
	gen, ok := f.store.generations[genID]
	v, verr := farimemory.TryCheckRollbackGeneration(ok, fariKey(gen.Tenant), fariKey(gen.Subject),
		fariKey(f.store.tenant), fariKey(f.store.subject), clampEnum(string(gen.Report.Status)), int64(len(gen.Report.Conflicts)))
	if err := mapStoreVerdict(v, ErrGenerationNotReady, verr); err != nil {
		f.store.mu.RUnlock()
		return Generation{}, err
	}
	candidate := cloneGeneration(gen)
	if err := filterGenerationRevocations(&candidate, f.store.revocations); err != nil {
		f.store.mu.RUnlock()
		return Generation{}, err
	}
	_, hasPrev := f.store.generations[f.store.activeID]
	rp, rerr := faristore.TryPlanRollbackTransition(fariKey(f.store.activeID), fariKey(genID), hasPrev, len(f.store.revocations) > 0)
	f.store.mu.RUnlock()
	if rerr != nil {
		return Generation{}, rerr
	}
	candidate.Report.Status, candidate.ActivatedAt = GenerationActive, time.Now().UTC()
	return f.commitCurrentTransitionLocked(candidate, rp, true)
}

func (f *FileStore) commitCurrentTransitionLocked(candidate Generation, plan faristore.BuildCommitPlan, setEpoch bool) (Generation, error) {
	outcome, err := f.writeCurrentPointer(candidate)
	if err != nil && outcome == durable.OutcomeNotReplaced {
		return Generation{}, err
	}
	f.store.mu.Lock()
	out := f.store.applyCommitPlanLocked(candidate, plan, setEpoch)
	f.store.mu.Unlock()
	if err != nil {
		return Generation{}, err
	}
	return out, nil
}

// UpdateLedger atomically persists live operational duties and receipts in ledger.json.
func (f *FileStore) UpdateLedger(ledger Ledger) error {
	v, err := farimemory.TryValidateLedger(true, fariKey(ledger.Checkpoint), fariKey(ledger.Acceptance.Ref), fariKey(ledger.Review.Ref))
	if err := mapStoreVerdict(v, ErrInvalidLedger, err); err != nil {
		return err
	}
	saved := cloneLedger(ledger)

	f.diskMu.Lock()
	defer f.diskMu.Unlock()
	outcome, _, werr := f.writeJSONWithOutcome(f.root, fileLedger, saved)
	if werr != nil && outcome == durable.OutcomeNotReplaced {
		return werr
	}
	if err := f.store.UpdateLedger(saved); err != nil {
		return err
	}
	return werr
}

// PutDerivedSummary atomically caches an unrevoked derived summary to disk.
func (f *FileStore) PutDerivedSummary(summary DerivedSummary) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	f.store.mu.RLock()
	v, err := farimemory.TryCheckPutDerivedSummary(fariKey(summary.Key), toFariAudience(summary.Audience),
		fariKey(f.store.tenant), fariKey(f.store.subject), fariKey(summary.Pin), summaryMatchesRevocationsChunked(summary, f.store.revocations))
	if err := mapStoreVerdict(v, ErrAudienceMismatch, err); err != nil {
		f.store.mu.RUnlock()
		return err
	}
	cp := cloneSummary(summary)
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	sumKey := derivedSummaryMapKey(summary.Audience, summary.Key)
	list := make([]DerivedSummary, 0, len(f.store.summaries)+1)
	for k, s := range f.store.summaries {
		if k == sumKey {
			continue
		}
		list = append(list, cloneSummary(s))
	}
	list = append(list, cloneSummary(cp))
	f.store.mu.RUnlock()

	outcome, _, werr := f.writeJSONWithOutcome(f.root, fileSummaries, list)
	if werr != nil && outcome == durable.OutcomeNotReplaced {
		return werr
	}
	f.store.mu.Lock()
	// Re-check against revocations under Lock in case of any intervening state change.
	if !summaryMatchesRevocationsChunked(cp, f.store.revocations) {
		f.store.summaries[sumKey] = cp
	}
	f.store.mu.Unlock()
	return werr
}

func (f *FileStore) prepareRevocationLocked(rev Revocation) (norm Revocation, nextRevs []Revocation, alreadyPresent bool, err error) {
	f.store.mu.RLock()
	defer f.store.mu.RUnlock()
	if err := validateRevocation(f.store.tenant, f.store.subject, rev); err != nil {
		return Revocation{}, nil, false, err
	}
	if rev.ID != "" {
		for _, existing := range f.store.revocations {
			if existing.ID == rev.ID {
				if sameRevocationScope(existing, rev) {
					return existing, nil, true, nil
				}
				return Revocation{}, nil, false, fmt.Errorf("%w: conflicting revocation id %q", ErrAudienceMismatch, rev.ID)
			}
		}
	}
	if f.store.revEpoch == ^uint64(0) {
		return Revocation{}, nil, false, fmt.Errorf("%w: revocation epoch overflow", ErrRevoked)
	}
	if rev.RevokedAt.IsZero() {
		rev.RevokedAt = time.Now().UTC()
	} else {
		rev.RevokedAt = rev.RevokedAt.UTC()
	}
	if rev.ID == "" {
		rev.ID = tupleDigest("rev/v1", f.store.tenant, f.store.subject, rev.SourceID, rev.RecordKey, rev.EvidenceID, rev.Principal, rev.Conversation, rev.AccessLabel, strconv.FormatUint(f.store.revEpoch+1, 10))[:20]
	}
	if _, err := faristore.TryRevocationPolicyRevision(f.store.revEpoch + 1); err != nil {
		return Revocation{}, nil, false, err
	}
	nextRevs = append(slices.Clone(f.store.revocations), rev)
	return rev, nextRevs, false, nil
}

func mergeRevocations(base []Revocation, extra []Revocation, tenant, subject string) ([]Revocation, error) {
	merged := slices.Clone(base)
	for _, r := range extra {
		if err := validateRevocation(tenant, subject, r); err != nil {
			return nil, err
		}
		if r.RevokedAt.IsZero() {
			r.RevokedAt = time.Now().UTC()
		} else {
			r.RevokedAt = r.RevokedAt.UTC()
		}
		matched := false
		if r.ID != "" {
			for _, existing := range merged {
				if existing.ID == r.ID {
					if !sameRevocationScope(existing, r) {
						return nil, fmt.Errorf("%w: conflicting revocation id %q", ErrAudienceMismatch, r.ID)
					}
					matched = true
					break
				}
			}
		}
		if !matched {
			merged = append(merged, r)
		}
	}
	return merged, nil
}

func (f *FileStore) restorePendingRevokesLocked(prev []Revocation) (mutatedDir bool, err error) {
	pendingPath := filepath.Join(f.root, filePendingRevoke)
	if len(prev) == 0 {
		if err := checkFileSafe(pendingPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return true, nil
			}
			return false, err
		}
		if err := f.replacerFS().Remove(pendingPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return true, nil
			}
			return false, err
		}
		if err := f.syncDirUnknown(f.root); err != nil {
			return true, err
		}
		return true, nil
	}
	outcome, _, err := f.writeJSONWithOutcome(f.root, filePendingRevoke, prev)
	if err != nil {
		return outcome != durable.OutcomeNotReplaced, err
	}
	return true, nil
}

func composeDispatch(a, b func()) func() {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func() {
		a()
		b()
	}
}

func (f *FileStore) reconcilePendingWALLocked() (func(), error) {
	var pending []Revocation
	hasPending, err := readOptionalJSON(filepath.Join(f.root, filePendingRevoke), &pending)
	if err != nil {
		return nil, err
	}
	if !hasPending {
		return nil, nil
	}
	if len(pending) == 0 {
		return nil, fmt.Errorf("%w: empty pending revocation intent %s", ErrAudienceMismatch, filePendingRevoke)
	}

	baseRevs := f.store.Revocations()
	mergedRevs, err := mergeRevocations(baseRevs, pending, f.store.tenant, f.store.subject)
	if err != nil {
		return nil, err
	}
	missingRevs := mergedRevs[len(baseRevs):]
	if len(missingRevs) == 0 {
		return nil, nil
	}

	f.store.mu.RLock()
	curEpoch := f.store.revEpoch
	f.store.mu.RUnlock()
	need := uint64(len(missingRevs))
	if curEpoch > ^uint64(0)-need {
		return nil, fmt.Errorf("%w: revocation epoch overflow", ErrRevoked)
	}
	if _, err := faristore.TryRevocationPolicyRevision(curEpoch + need); err != nil {
		return nil, err
	}

	// Confirm directory durability of revocations.pending.json before mutating
	// revocations.json or in-memory state. Preserve the pending file on failure.
	if _, _, pendErr := f.writeJSONWithOutcome(f.root, filePendingRevoke, mergedRevs); pendErr != nil {
		return nil, pendErr
	}

	revOutcome, _, revErr := f.writeJSONWithOutcome(f.root, fileRevocations, mergedRevs)
	if revErr != nil && revOutcome == durable.OutcomeNotReplaced {
		return nil, revErr
	}

	var recDispatch func()
	for _, m := range missingRevs {
		d, cerr := f.store.revokeAndCollect(m)
		if cerr != nil {
			if revErr != nil {
				return recDispatch, errors.Join(revErr, cerr)
			}
			return recDispatch, cerr
		}
		recDispatch = composeDispatch(recDispatch, d)
	}

	if revErr != nil {
		f.revSyncPending = true
		return recDispatch, revErr
	}
	f.revSyncPending = false
	if _, sumErr := f.persistSummariesLocked(); sumErr != nil {
		return recDispatch, sumErr
	}
	if _, clrErr := f.restorePendingRevokesLocked(nil); clrErr != nil {
		return recDispatch, clrErr
	}
	return recDispatch, nil
}

// Revoke synchronously purges dependent excerpts, episode summaries, and cached derived
// summaries in memory, propagates scoped RevocationObservable invalidation, and
// atomically persists a durable pending-revoke intent, revocations.json, and summaries.json.
//
// Any prior unresolved pending-only entries in revocations.pending.json are replayed into
// live and durable state before handling subsequent revokes (including idempotent retries
// of already-committed revocations), preventing cleanup or nextRevs writes from dropping
// an ambiguous WAL entry. Pre-sync pending WAL faults leave memory untouched so
// old-directory-image power loss cannot lose committed state, and confirmed pre-rename
// revocations.json failures roll back pending WAL cleanly (never applying after unlink).
func (f *FileStore) Revoke(rev Revocation) error {
	dispatch := func() {}
	defer func() { dispatch() }()

	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	recDispatch, recErr := f.reconcilePendingWALLocked()
	dispatch = composeDispatch(dispatch, recDispatch)
	if recErr != nil {
		return recErr
	}

	normRev, nextRevs, alreadyPresent, err := f.prepareRevocationLocked(rev)
	if err != nil {
		return err
	}
	if alreadyPresent {
		if f.revSyncPending {
			if _, _, rerr := f.writeJSONWithOutcome(f.root, fileRevocations, f.store.Revocations()); rerr != nil {
				return rerr
			}
			f.revSyncPending = false
		}
		if _, sumErr := f.persistSummariesLocked(); sumErr != nil {
			return sumErr
		}
		_, rerr := f.restorePendingRevokesLocked(nil)
		return rerr
	}

	var prevPending []Revocation
	if ok, perr := readOptionalJSON(filepath.Join(f.root, filePendingRevoke), &prevPending); perr != nil {
		return perr
	} else if !ok {
		prevPending = nil
	}
	nextPending, merr := mergeRevocations(prevPending, []Revocation{normRev}, f.store.tenant, f.store.subject)
	if merr != nil {
		return merr
	}
	if _, _, pendErr := f.writeJSONWithOutcome(f.root, filePendingRevoke, nextPending); pendErr != nil {
		// Pending directory sync has not confirmed; leave memory and subscribers
		// untouched so old-directory-image power loss cannot drop a committed revoke.
		return pendErr
	}

	revOutcome, _, revErr := f.writeJSONWithOutcome(f.root, fileRevocations, nextRevs)
	if revErr != nil && revOutcome == durable.OutcomeNotReplaced {
		mutatedDir, rerr := f.restorePendingRevokesLocked(prevPending)
		if rerr != nil {
			if mutatedDir {
				// Rollback already removed/replaced revocations.pending.json in the
				// directory while revocations.json remained untouched; do not apply or
				// dispatch in memory so immediate reopen does not resurrect state.
				return errors.Join(rerr, revErr)
			}
			// Pending intent could not be removed/replaced and stays durably synced
			// on disk; fail closed with in-memory revocation + invalidation.
			d, cerr := f.store.revokeAndCollect(normRev)
			if cerr == nil {
				dispatch = composeDispatch(dispatch, d)
				f.revSyncPending = true
			}
			if !durable.IsDurabilityUnknown(rerr) {
				rerr = &durable.Error{
					Outcome: durable.OutcomeDurabilityUnknown,
					Phase:   durable.Phase("remove"),
					Target:  filepath.Join(f.root, filePendingRevoke),
					Dir:     f.root,
					Err:     rerr,
				}
			}
			return errors.Join(rerr, revErr, cerr)
		}
		return revErr
	}

	d, cerr := f.store.revokeAndCollect(normRev)
	if cerr != nil {
		if revErr != nil {
			return errors.Join(revErr, cerr)
		}
		return cerr
	}
	dispatch = composeDispatch(dispatch, d)

	if revErr != nil {
		f.revSyncPending = true
		return revErr
	}
	f.revSyncPending = false
	if _, sumErr := f.persistSummariesLocked(); sumErr != nil {
		return sumErr
	}
	_, rerr := f.restorePendingRevokesLocked(nil)
	return rerr
}

// RecordForecast atomically persists an isolated advisory forecast in forecasts.json.
func (f *FileStore) RecordForecast(fc AdvisoryForecast) error {
	f.diskMu.Lock()
	defer f.diskMu.Unlock()

	f.store.mu.RLock()
	v, err := farimemory.TryValidateForecast(fariKey(fc.ID), fariKey(fc.Tenant), fariKey(fc.Subject), fariKey(fc.Domain), fc.Observed, fariKey(f.store.tenant), fariKey(f.store.subject))
	f.store.mu.RUnlock()
	if err := mapStoreVerdict(v, ErrInvalidForecast, err); err != nil {
		return err
	}
	cp := fc
	cp.Counts, cp.Observed, cp.Promotable = slices.Clone(fc.Counts), false, false
	if cp.RecordedAt.IsZero() {
		cp.RecordedAt = time.Now().UTC()
	}

	cur, err := f.store.Forecasts("")
	if err != nil {
		return err
	}
	all := append(cur, cp)
	sort.Slice(all, func(i, j int) bool {
		c, cerr := faristore.TryCompareForecastOrder(cmpStr(all[i].Domain, all[j].Domain), cmpStr(all[i].ID, all[j].ID))
		return cerr == nil && c < 0
	})

	outcome, _, werr := f.writeJSONWithOutcome(f.root, fileForecasts, all)
	if werr != nil && outcome == durable.OutcomeNotReplaced {
		return werr
	}
	if err := f.store.RecordForecast(cp); err != nil {
		return err
	}
	return werr
}

func (f *FileStore) stageAndCommitGeneration(gen Generation) (currentReplaced bool, err error) {
	sp, sperr := faristore.TryPlanStagePaths(gen.ID)
	if sperr != nil || !sp.Ok {
		return false, fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, gen.ID)
	}
	stagingRoot := filepath.Join(f.root, dirStaging)
	if err := checkDirSafe(stagingRoot); err != nil {
		return false, err
	}
	gensRoot := filepath.Join(f.root, dirGenerations)
	if err := checkDirSafe(gensRoot); err != nil {
		return false, err
	}
	stageDir := filepath.Join(stagingRoot, sp.StageName)
	_ = os.RemoveAll(stageDir)
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		return false, err
	}
	committedDir := filepath.Join(gensRoot, sp.GenName)
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(stageDir)
		}
	}()

	_, rawGen, err := f.writeJSONWithOutcome(stageDir, fileGeneration, gen)
	if err != nil {
		return false, err
	}
	sum := sha256.Sum256(rawGen)
	manifestText, merr := faristore.TryFormatSha256sumsLine(hex.EncodeToString(sum[:]), fileGeneration)
	if merr != nil {
		return false, merr
	}
	if _, err := f.writeFileWithOutcome(stageDir, fileSHA256SUMS, []byte(manifestText)); err != nil {
		return false, err
	}
	if err := f.replacer.SyncDir(stageDir); err != nil {
		return false, err
	}
	if info, lerr := os.Lstat(committedDir); lerr == nil {
		if cerr := checkNodeSafe(committedDir, info, true); cerr != nil {
			return false, cerr
		}
		if rerr := os.RemoveAll(committedDir); rerr != nil {
			return false, rerr
		}
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return false, lerr
	}
	if err := f.replacerFS().Rename(stageDir, committedDir); err != nil {
		return false, err
	}
	cleanup = false
	if err := f.syncDirUnknown(gensRoot); err != nil {
		return false, err
	}
	if gen.Report.Status == GenerationActive {
		outcome, cerr := f.writeCurrentPointer(gen)
		if cerr != nil {
			return outcome != durable.OutcomeNotReplaced, cerr
		}
		return true, nil
	}
	return false, nil
}

func (f *FileStore) writeCurrentPointer(gen Generation) (durable.Outcome, error) {
	outcome, _, err := f.writeJSONWithOutcome(f.root, fileCurrent, currentPointer{gen.ID, gen.Pin, gen.PolicyRevision, gen.Report.LogicalDigest, gen.Sequence})
	return outcome, err
}

func (f *FileStore) persistSummariesLocked() (durable.Outcome, error) {
	f.store.mu.RLock()
	list := make([]DerivedSummary, 0, len(f.store.summaries))
	for _, s := range f.store.summaries {
		list = append(list, cloneSummary(s))
	}
	f.store.mu.RUnlock()
	outcome, _, err := f.writeJSONWithOutcome(f.root, fileSummaries, list)
	return outcome, err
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
		_, _, err := f.writeJSONWithOutcome(f.root, fileIdentity, identityRecord{Tenant: tenant, Subject: subject})
		return err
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
	// Load revocations and any unresolved pending-revoke WAL BEFORE summaries or generations
	// so suppressed items never surface even if power loss restored an older revocations.json.
	var revs []Revocation
	hasRevs, err := readOptionalJSON(filepath.Join(f.root, fileRevocations), &revs)
	if err != nil {
		return err
	}
	var pendingRevs []Revocation
	hasPending, err := readOptionalJSON(filepath.Join(f.root, filePendingRevoke), &pendingRevs)
	if err != nil {
		return err
	}
	if hasPending {
		if len(pendingRevs) == 0 {
			return fmt.Errorf("%w: empty pending revocation intent %s", ErrAudienceMismatch, filePendingRevoke)
		}
		revs, err = mergeRevocations(revs, pendingRevs, f.store.tenant, f.store.subject)
		if err != nil {
			return err
		}
		hasRevs = len(revs) > 0
	}
	if hasRevs {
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
	if hasPending {
		if _, _, rerr := f.writeJSONWithOutcome(f.root, fileRevocations, revs); rerr != nil {
			return fmt.Errorf("replay %s: %w", filePendingRevoke, rerr)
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
	if hasPending {
		if _, serr := f.persistSummariesLocked(); serr != nil {
			return fmt.Errorf("replay %s summaries: %w", filePendingRevoke, serr)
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

	if hasPending {
		if _, rerr := f.restorePendingRevokesLocked(nil); rerr != nil {
			return fmt.Errorf("clear %s: %w", filePendingRevoke, rerr)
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

func (f *FileStore) writeJSONWithOutcome(dir, filename string, v any) (durable.Outcome, []byte, error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return durable.OutcomeNotReplaced, nil, err
	}
	raw = append(raw, '\n')
	outcome, werr := f.writeFileWithOutcome(dir, filename, raw)
	return outcome, raw, werr
}

func (f *FileStore) writeFileWithOutcome(dir, filename string, data []byte) (durable.Outcome, error) {
	return writeFileAtomicWith(f.replacer, dir, filename, data)
}

func writeJSONAtomic(dir, filename string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	_, werr := writeFileAtomicWith(nil, dir, filename, raw)
	return werr
}

func writeFileAtomicWith(replacer *durable.Replacer, dir, filename string, data []byte) (durable.Outcome, error) {
	aw, awerr := faristore.TryPlanAtomicWriteTarget(filename)
	if awerr != nil || !aw.Ok {
		return durable.OutcomeNotReplaced, fmt.Errorf("%w: unsafe path segment %q", ErrPathViolation, filename)
	}
	if err := checkDirSafe(dir); err != nil {
		return durable.OutcomeNotReplaced, err
	}
	target := filepath.Join(dir, filename)
	if err := checkFileSafe(target); err != nil && !errors.Is(err, os.ErrNotExist) {
		return durable.OutcomeNotReplaced, err
	}

	res, err := replacer.ReplaceFile(target, data, durable.Options{
		TempPattern: aw.TmpPattern,
		Perm:        0o600,
	})
	if err == nil {
		return durable.OutcomeDurable, nil
	}
	if res.Outcome == durable.OutcomeNotReplaced || durable.IsNotReplaced(err) {
		return durable.OutcomeNotReplaced, err
	}
	return durable.OutcomeDurabilityUnknown, err
}

func (f *FileStore) syncDirUnknown(dir string) error {
	if err := f.replacer.SyncDir(dir); err != nil {
		return &durable.Error{
			Outcome: durable.OutcomeDurabilityUnknown,
			Phase:   durable.PhaseSyncDir,
			Target:  dir,
			Dir:     dir,
			Err:     err,
		}
	}
	return nil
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
