package contracttest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/pgwire/cas"
)

// CheckpointHarness supplies fresh cas.Store instances for FencedCheckpoints
// conformance checks (FC01-FC08).
type CheckpointHarness struct {
	// OpenStore opens a fresh, empty cas.Store for one subtest.
	OpenStore func(t *testing.T) cas.Store

	// OpenClockedStore optionally opens a fresh cas.Store paired with a
	// controllable clock for deterministic lease-expiry testing (FC04).
	// When nil, FC04 uses OpenStore with a short real-time TTL.
	OpenClockedStore func(t *testing.T) (store cas.Store, advance func(time.Duration), now func() time.Time)

	// OpenDurableStore optionally opens or reopens a durable cas.Store at dir
	// (FC08 reopen durability). When nil, FC08 runs concurrency checks only.
	OpenDurableStore func(t *testing.T, dir string) (store cas.Store, closeFn func() error)
}

// FencedCheckpoints runs the 8 additive fenced-checkpoint conformance checks
// (FC01-FC08) against any cas.Store backend without altering the 53 core checks.
func FencedCheckpoints(t *testing.T, h CheckpointHarness) {
	t.Helper()
	if h.OpenStore == nil {
		t.Fatal("contracttest.FencedCheckpoints: CheckpointHarness.OpenStore is required")
	}

	scopeA := mater.Scope{Tenant: "demo", Application: "alpha", Subject: "seat-a", Kind: mater.Obligation}
	scopeB := mater.Scope{Tenant: "demo", Application: "beta", Subject: "seat-b", Kind: mater.Obligation}

	t.Run("FC01_MissingInsertUpdateBatchLoadAndDefensiveCopy", func(t *testing.T) {
		ctx := context.Background()
		st, err := checkpoint.New(h.OpenStore(t))
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}

		// Missing scope returns ErrMissing distinctly.
		if _, err := st.Load(ctx, scopeA); !errors.Is(err, checkpoint.ErrMissing) {
			t.Fatalf("Load(missing) err = %v, want ErrMissing", err)
		}

		// Acquire lease without creating a checkpoint entry yet.
		lease, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}
		if lease.Epoch != 1 || !lease.HasToken() {
			t.Fatalf("unexpected lease metadata: epoch=%d hasToken=%v", lease.Epoch, lease.HasToken())
		}
		if _, err := st.Load(ctx, scopeA); !errors.Is(err, checkpoint.ErrMissing) {
			t.Fatalf("Load after AcquireLease without write err = %v, want ErrMissing", err)
		}

		// Insert with inline payload and verify defensive copy semantics.
		p1 := []byte(`{"step":"alpha-1"}`)
		d1 := checkpoint.DigestPayload(p1)
		op1 := mater.OperationID("dec-alpha-1", "slot-a")
		res1, err := st.Commit(ctx, lease, checkpoint.Write{
			Scope:           scopeA,
			ExpectedVersion: 0,
			LogicalRevision: 1,
			PayloadDigest:   d1,
			LastOperation:   op1,
			Payload:         p1,
		})
		if err != nil {
			t.Fatalf("Commit(insert): %v", err)
		}
		if res1.Outcome != checkpoint.OutcomeApplied || res1.Snapshot.Version != 1 || res1.Snapshot.Record.PreviousVersion != 0 || res1.Snapshot.Epoch != lease.Epoch {
			t.Fatalf("unexpected insert result: %+v", res1)
		}
		// Mutate caller slice and returned slice; stored value must stay intact.
		p1[0] = 'X'
		res1.Snapshot.Record.Payload[1] = 'Y'

		got1, err := st.Load(ctx, scopeA)
		if err != nil {
			t.Fatalf("Load(v1): %v", err)
		}
		if !bytes.Equal(got1.Record.Payload, []byte(`{"step":"alpha-1"}`)) || got1.Record.PayloadDigest != d1 || got1.Record.LastOperation != op1 {
			t.Fatalf("Load(v1) mutated or mismatched: %+v", got1)
		}

		// Update with metadata-only checkpoint (Payload == nil, digest of external blob).
		d2 := checkpoint.DigestPayload([]byte("external-artifact-beta"))
		op2 := mater.OperationID("dec-alpha-2", "slot-a")
		res2, err := st.Commit(ctx, lease, checkpoint.Write{
			Scope:           scopeA,
			ExpectedVersion: got1.Version,
			LogicalRevision: 2,
			PayloadDigest:   d2,
			LastOperation:   op2,
		})
		if err != nil {
			t.Fatalf("Commit(update): %v", err)
		}
		if res2.Outcome != checkpoint.OutcomeApplied || res2.Snapshot.Version != 2 || res2.Snapshot.Record.PreviousVersion != 1 || res2.Snapshot.Record.LogicalRevision != 2 {
			t.Fatalf("unexpected update result: %+v", res2)
		}

		// BatchLoad returns only existing scopes and isolates scopeB.
		batch, err := st.BatchLoad(ctx, []mater.Scope{scopeA, scopeB, scopeA})
		if err != nil {
			t.Fatalf("BatchLoad: %v", err)
		}
		if len(batch) != 1 || batch[scopeA].Version != 2 || batch[scopeA].Record.LastOperation != op2 {
			t.Fatalf("unexpected BatchLoad result: %+v", batch)
		}
	})

	t.Run("FC02_VersionConflict", func(t *testing.T) {
		ctx := context.Background()
		st, err := checkpoint.New(h.OpenStore(t))
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		lease, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}
		d1 := checkpoint.DigestPayload([]byte("v1"))
		if _, err := st.Commit(ctx, lease, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: d1, LastOperation: mater.OperationID("dec-1", "s"),
		}); err != nil {
			t.Fatalf("initial commit: %v", err)
		}

		// Duplicate insert (ExpectedVersion=0) must fail with ErrVersionConflict.
		dupRes, err := st.Commit(ctx, lease, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 2,
			PayloadDigest: checkpoint.DigestPayload([]byte("dup")), LastOperation: mater.OperationID("dec-dup", "s"),
		})
		if !errors.Is(err, checkpoint.ErrVersionConflict) || dupRes.Outcome != checkpoint.OutcomeVersionConflict {
			t.Fatalf("duplicate insert = (%+v, %v), want OutcomeVersionConflict/ErrVersionConflict", dupRes, err)
		}
		if errors.Is(err, checkpoint.ErrFenced) || errors.Is(err, checkpoint.ErrExpiredLease) || errors.Is(err, checkpoint.ErrMissing) {
			t.Fatalf("version conflict err aliases another class: %v", err)
		}

		// Wrong future ExpectedVersion also yields ErrVersionConflict.
		staleRes, err := st.Commit(ctx, lease, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 99, LogicalRevision: 2,
			PayloadDigest: checkpoint.DigestPayload([]byte("wrong")), LastOperation: mater.OperationID("dec-99", "s"),
		})
		if !errors.Is(err, checkpoint.ErrVersionConflict) || staleRes.Outcome != checkpoint.OutcomeVersionConflict {
			t.Fatalf("wrong expected version = (%+v, %v), want OutcomeVersionConflict/ErrVersionConflict", staleRes, err)
		}
	})

	t.Run("FC03_FencedByNewerEpoch", func(t *testing.T) {
		ctx := context.Background()
		st, err := checkpoint.New(h.OpenStore(t))
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		leaseA, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "peer-a", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease(peer-a): %v", err)
		}
		if _, err := st.Commit(ctx, leaseA, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: checkpoint.DigestPayload([]byte("a1")), LastOperation: mater.OperationID("dec-a1", "s"),
		}); err != nil {
			t.Fatalf("Commit(a1): %v", err)
		}

		leaseB, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "peer-b", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease(peer-b): %v", err)
		}
		if leaseB.Epoch <= leaseA.Epoch {
			t.Fatalf("leaseB.Epoch=%d <= leaseA.Epoch=%d", leaseB.Epoch, leaseA.Epoch)
		}

		// Stale peer-a write MUST fail with OutcomeFenced / ErrFenced distinctly.
		resA, err := st.Commit(ctx, leaseA, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 1, LogicalRevision: 2,
			PayloadDigest: checkpoint.DigestPayload([]byte("a2")), LastOperation: mater.OperationID("dec-a2", "s"),
		})
		if !errors.Is(err, checkpoint.ErrFenced) || resA.Outcome != checkpoint.OutcomeFenced {
			t.Fatalf("stale peer-a commit = (%+v, %v), want OutcomeFenced/ErrFenced", resA, err)
		}
		if errors.Is(err, checkpoint.ErrExpiredLease) || errors.Is(err, checkpoint.ErrVersionConflict) || errors.Is(err, checkpoint.ErrUncertainCommit) {
			t.Fatalf("fenced err aliases another class: %v", err)
		}

		// Current peer-b succeeds.
		resB, err := st.Commit(ctx, leaseB, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 1, LogicalRevision: 2,
			PayloadDigest: checkpoint.DigestPayload([]byte("b2")), LastOperation: mater.OperationID("dec-b2", "s"),
		})
		if err != nil || resB.Outcome != checkpoint.OutcomeApplied || resB.Snapshot.Version != 2 || resB.Snapshot.Epoch != leaseB.Epoch {
			t.Fatalf("peer-b commit = (%+v, %v), want applied v2", resB, err)
		}
	})

	t.Run("FC04_ExpiredLeaseDistinctFromFenced", func(t *testing.T) {
		ctx := context.Background()
		var (
			rawStore cas.Store
			opts     []checkpoint.Option
			expire   func()
			ttl      time.Duration
		)
		if h.OpenClockedStore != nil {
			var advance func(time.Duration)
			var now func() time.Time
			rawStore, advance, now = h.OpenClockedStore(t)
			opts = append(opts, checkpoint.WithClock(now))
			ttl = time.Second
			expire = func() { advance(2 * time.Second) }
		} else {
			rawStore = h.OpenStore(t)
			ttl = 40 * time.Millisecond
			expire = func() { time.Sleep(80 * time.Millisecond) }
		}
		st, err := checkpoint.New(rawStore, opts...)
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		lease1, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: ttl,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}

		expire()

		// Expired lease (with NO newer writer fencing it) yields ErrExpiredLease.
		expRes, err := st.Commit(ctx, lease1, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: checkpoint.DigestPayload([]byte("late")), LastOperation: mater.OperationID("dec-late", "s"),
		})
		if !errors.Is(err, checkpoint.ErrExpiredLease) || expRes.Outcome != checkpoint.OutcomeExpiredLease {
			t.Fatalf("expired lease commit = (%+v, %v), want OutcomeExpiredLease/ErrExpiredLease", expRes, err)
		}
		if errors.Is(err, checkpoint.ErrFenced) || errors.Is(err, checkpoint.ErrVersionConflict) || errors.Is(err, checkpoint.ErrInvalidLease) {
			t.Fatalf("expired lease err aliases another class: %v", err)
		}

		// Re-acquiring lease advances epoch and commits cleanly.
		lease2, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("re-AcquireLease: %v", err)
		}
		if lease2.Epoch <= lease1.Epoch {
			t.Fatalf("re-acquired epoch %d <= %d", lease2.Epoch, lease1.Epoch)
		}
		okRes, err := st.Commit(ctx, lease2, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: checkpoint.DigestPayload([]byte("fresh")), LastOperation: mater.OperationID("dec-fresh", "s"),
		})
		if err != nil || okRes.Outcome != checkpoint.OutcomeApplied || okRes.Snapshot.Version != 1 {
			t.Fatalf("commit after re-acquire = (%+v, %v)", okRes, err)
		}
	})

	t.Run("FC05_TimedOutWriteReconcilesMatchingOperationAndDigest", func(t *testing.T) {
		ctx := context.Background()
		fault := &faultCASStore{inner: h.OpenStore(t)}
		st, err := checkpoint.New(fault)
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		lease, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}

		// Arm timeout AFTER commit succeeds in underlying store (lost reply).
		fault.arm(faultCommitThenErr, context.DeadlineExceeded)
		payload := []byte(`{"checkpoint":"reconcile-ok"}`)
		w := checkpoint.Write{
			Scope:           scopeA,
			ExpectedVersion: 0,
			LogicalRevision: 1,
			PayloadDigest:   checkpoint.DigestPayload(payload),
			LastOperation:   mater.OperationID("dec-timeout-ok", "slot-1"),
			Payload:         payload,
		}
		res, err := st.Commit(ctx, lease, w)
		if err != nil {
			t.Fatalf("Commit with commit-then-timeout err = %v, want nil (reconciled)", err)
		}
		if res.Outcome != checkpoint.OutcomeReconciled || res.Snapshot.Version != 1 || res.Snapshot.Record.LastOperation != w.LastOperation || res.Snapshot.Record.PayloadDigest != w.PayloadDigest {
			t.Fatalf("unexpected reconciled result: %+v", res)
		}

		// Explicit Reconcile also confirms exact match, and refuses mismatched digest/op.
		recOK, err := st.Reconcile(ctx, w)
		if err != nil || recOK.Outcome != checkpoint.OutcomeReconciled {
			t.Fatalf("Reconcile(same) = (%+v, %v), want OutcomeReconciled", recOK, err)
		}
		wrongDigest := w.Clone()
		wrongDigest.Payload = []byte(`{"checkpoint":"different"}`)
		wrongDigest.PayloadDigest = checkpoint.DigestPayload(wrongDigest.Payload)
		recMismatch, err := st.Reconcile(ctx, wrongDigest)
		if !errors.Is(err, checkpoint.ErrUncertainCommit) || recMismatch.Outcome != checkpoint.OutcomeUncertainCommit || recMismatch.Observed == nil {
			t.Fatalf("Reconcile(wrong digest) = (%+v, %v), want OutcomeUncertainCommit with Observed", recMismatch, err)
		}
	})

	t.Run("FC06_TimedOutWriteHoldsNeverTreatedAsAbsence", func(t *testing.T) {
		ctx := context.Background()
		fault := &faultCASStore{inner: h.OpenStore(t)}
		st, err := checkpoint.New(fault)
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		lease, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "editor", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}

		// Timeout BEFORE commit on an empty key: read-back sees ErrNotFound,
		// but Commit MUST return OutcomeUncertainCommit / ErrUncertainCommit — NEVER ErrMissing!
		fault.arm(faultErrBeforeCommit, context.DeadlineExceeded)
		w := checkpoint.Write{
			Scope:           scopeA,
			ExpectedVersion: 0,
			LogicalRevision: 1,
			PayloadDigest:   checkpoint.DigestPayload([]byte("uncommitted")),
			LastOperation:   mater.OperationID("dec-uncommitted", "slot-1"),
		}
		res, err := st.Commit(ctx, lease, w)
		if !errors.Is(err, checkpoint.ErrUncertainCommit) || res.Outcome != checkpoint.OutcomeUncertainCommit || !res.ObservedMissing {
			t.Fatalf("pre-commit timeout = (%+v, %v), want OutcomeUncertainCommit + ObservedMissing", res, err)
		}
		if errors.Is(err, checkpoint.ErrMissing) || res.Outcome == checkpoint.OutcomeMissing {
			t.Fatalf("timed-out write MUST NEVER be classified as absence: (%+v, %v)", res, err)
		}

		// Explicit Reconcile against absent key also holds as ErrUncertainCommit.
		recAbsent, err := st.Reconcile(ctx, w)
		if !errors.Is(err, checkpoint.ErrUncertainCommit) || errors.Is(err, checkpoint.ErrMissing) || !recAbsent.ObservedMissing {
			t.Fatalf("Reconcile(absent) = (%+v, %v), want ErrUncertainCommit (not ErrMissing)", recAbsent, err)
		}

		// Timeout with automatic read-back disabled (WithReconcileTimeout(0)) holds immediately.
		stNoAuto, err := checkpoint.New(fault, checkpoint.WithReconcileTimeout(0))
		if err != nil {
			t.Fatalf("checkpoint.New(noAuto): %v", err)
		}
		fault.arm(faultCommitThenErr, context.DeadlineExceeded)
		resHold, err := stNoAuto.Commit(ctx, lease, w)
		if !errors.Is(err, checkpoint.ErrUncertainCommit) || resHold.Outcome != checkpoint.OutcomeUncertainCommit {
			t.Fatalf("Commit(reconcileTimeout=0) = (%+v, %v), want OutcomeUncertainCommit", resHold, err)
		}
		// Subsequent explicit Reconcile resolves the committed write cleanly.
		resLater, err := stNoAuto.Reconcile(ctx, w)
		if err != nil || resLater.Outcome != checkpoint.OutcomeReconciled || resLater.Snapshot.Version != 1 {
			t.Fatalf("later Reconcile = (%+v, %v), want OutcomeReconciled v1", resLater, err)
		}
	})

	t.Run("FC07_ZeroLeaseLeakAndFailClosedCorruption", func(t *testing.T) {
		ctx := context.Background()
		spy := &leaseSpyStore{inner: h.OpenStore(t)}
		st, err := checkpoint.New(spy)
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}
		lease, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
			Scope: scopeA, Owner: "reviewer", TTL: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}
		secret := spy.lastToken()
		if secret == "" {
			t.Fatal("expected non-empty token captured by test spy")
		}

		// Verify formatting, slog, and JSON never expose lease token.
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		logger.Info("acquired", "lease", lease)
		jsonBytes, err := json.Marshal(lease)
		if err != nil {
			t.Fatalf("json.Marshal(lease): %v", err)
		}
		for label, text := range map[string]string{
			"String":   lease.String(),
			"SprintfV": fmt.Sprintf("%+v", lease),
			"GoString": fmt.Sprintf("%#v", lease),
			"SlogJSON": logBuf.String(),
			"JSON":     string(jsonBytes),
		} {
			if strings.Contains(text, secret) {
				t.Fatalf("lease material leaked in %s: %s", label, text)
			}
		}

		// Even if a hostile underlying error echoes the lease token, Commit redacts it.
		spy.echoTokenErr = true
		_, echoErr := st.Commit(ctx, lease, checkpoint.Write{
			Scope: scopeA, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: checkpoint.DigestPayload([]byte("x")), LastOperation: mater.OperationID("dec-echo", "s"),
		})
		spy.echoTokenErr = false
		if !errors.Is(echoErr, checkpoint.ErrUncertainCommit) {
			t.Fatalf("echoErr = %v, want ErrUncertainCommit", echoErr)
		}
		if strings.Contains(echoErr.Error(), secret) {
			t.Fatalf("lease token leaked in error string: %v", echoErr)
		}

		// Corrupt stored JSON and tampered digest fail closed with ErrCorruptRecord / ErrScopeMismatch.
		key, err := checkpoint.KeyForScope(scopeA)
		if err != nil {
			t.Fatalf("KeyForScope: %v", err)
		}
		if _, err := spy.inner.CompareAndSwap(ctx, cas.CASRequest{
			Key: key, ExpectedVersion: 0, Value: []byte(`{"schema_version":1,"unknown_field":true}`),
			LeaseToken: secret, FenceEpoch: lease.Epoch,
		}); err != nil {
			t.Fatalf("seed corrupt json: %v", err)
		}
		if _, err := st.Load(ctx, scopeA); !errors.Is(err, checkpoint.ErrCorruptRecord) {
			t.Fatalf("Load(unknown field) err = %v, want ErrCorruptRecord", err)
		}

		wrongScopeRec := checkpoint.Record{
			SchemaVersion:   checkpoint.SchemaVersionV1,
			Scope:           scopeB,
			LogicalRevision: 1,
			PayloadDigest:   checkpoint.DigestPayload([]byte("ok")),
			LastOperation:   mater.OperationID("dec-ws", "s"),
			PreviousVersion: 0,
		}
		rawWrongScope, _ := json.Marshal(wrongScopeRec)
		if _, err := spy.inner.CompareAndSwap(ctx, cas.CASRequest{
			Key: key, ExpectedVersion: 1, Value: rawWrongScope,
			LeaseToken: secret, FenceEpoch: lease.Epoch,
		}); err != nil {
			t.Fatalf("seed wrong scope: %v", err)
		}
		if _, err := st.Load(ctx, scopeA); !errors.Is(err, checkpoint.ErrScopeMismatch) {
			t.Fatalf("Load(wrong scope) err = %v, want ErrScopeMismatch", err)
		}
	})

	t.Run("FC08_ConcurrentStaleWritersAndDurableReopen", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		var (
			raw     cas.Store
			closeFn func() error
		)
		if h.OpenDurableStore != nil {
			raw, closeFn = h.OpenDurableStore(t, dir)
		} else {
			raw = h.OpenStore(t)
		}
		st, err := checkpoint.New(raw)
		if err != nil {
			t.Fatalf("checkpoint.New: %v", err)
		}

		const workers = 6
		const rounds = 6
		var (
			wg          sync.WaitGroup
			mu          sync.Mutex
			seenEpochs  = make(map[uint64]bool)
			appliedCnt  atomic.Int64
			fencedCnt   atomic.Int64
			conflictCnt atomic.Int64
		)
		wg.Add(workers)
		for i := range workers {
			go func(id int) {
				defer wg.Done()
				owner := fmt.Sprintf("peer-%d", id)
				for r := range rounds {
					l, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{
						Scope: scopeA, Owner: owner, TTL: 10 * time.Second,
					})
					if err != nil {
						t.Errorf("AcquireLease(%s): %v", owner, err)
						return
					}
					mu.Lock()
					if seenEpochs[l.Epoch] {
						t.Errorf("duplicate epoch %d issued", l.Epoch)
					}
					seenEpochs[l.Epoch] = true
					mu.Unlock()

					var expVer, nextRev uint64
					snap, err := st.Load(ctx, scopeA)
					if err == nil {
						expVer = snap.Version
						nextRev = snap.Record.LogicalRevision + 1
					} else if errors.Is(err, checkpoint.ErrMissing) {
						expVer = 0
						nextRev = 1
					} else {
						t.Errorf("Load(%s): %v", owner, err)
						return
					}
					payload := []byte(fmt.Sprintf(`{"owner":%q,"round":%d,"epoch":%d}`, owner, r, l.Epoch))
					res, err := st.Commit(ctx, l, checkpoint.Write{
						Scope:           scopeA,
						ExpectedVersion: expVer,
						LogicalRevision: nextRev,
						PayloadDigest:   checkpoint.DigestPayload(payload),
						LastOperation:   mater.OperationID(fmt.Sprintf("dec-%s-%d", owner, r), "slot-a"),
						Payload:         payload,
					})
					switch {
					case err == nil && res.Outcome == checkpoint.OutcomeApplied:
						appliedCnt.Add(1)
					case errors.Is(err, checkpoint.ErrFenced):
						fencedCnt.Add(1)
					case errors.Is(err, checkpoint.ErrVersionConflict):
						conflictCnt.Add(1)
					default:
						t.Errorf("unexpected concurrent Commit outcome=(%+v, %v)", res, err)
						return
					}
				}
			}(i)
		}
		wg.Wait()

		if len(seenEpochs) != workers*rounds {
			t.Fatalf("distinct epochs = %d, want %d", len(seenEpochs), workers*rounds)
		}
		if appliedCnt.Load() == 0 {
			t.Fatal("expected at least one successful concurrent commit")
		}
		before, err := st.Load(ctx, scopeA)
		if err != nil {
			t.Fatalf("Load after race: %v", err)
		}
		if before.Version != uint64(appliedCnt.Load()) {
			t.Fatalf("final version %d != applied count %d", before.Version, appliedCnt.Load())
		}

		// Durable reopen verification when supported by backend (e.g. WAL).
		if h.OpenDurableStore != nil {
			if closeFn != nil {
				if err := closeFn(); err != nil {
					t.Fatalf("close durable store: %v", err)
				}
			}
			raw2, closeFn2 := h.OpenDurableStore(t, dir)
			defer func() {
				if closeFn2 != nil {
					_ = closeFn2()
				}
			}()
			st2, err := checkpoint.New(raw2)
			if err != nil {
				t.Fatalf("checkpoint.New(reopen): %v", err)
			}
			after, err := st2.Load(ctx, scopeA)
			if err != nil {
				t.Fatalf("Load after reopen: %v", err)
			}
			if after.Version != before.Version || after.Epoch != before.Epoch || after.Record.PayloadDigest != before.Record.PayloadDigest || after.Record.LastOperation != before.Record.LastOperation {
				t.Fatalf("reopen mismatch: before=%+v after=%+v", before, after)
			}
			// New lease after reopen MUST have strictly higher epoch.
			lNew, err := st2.AcquireLease(ctx, checkpoint.LeaseRequest{
				Scope: scopeA, Owner: "observer", TTL: 5 * time.Second,
			})
			if err != nil {
				t.Fatalf("AcquireLease after reopen: %v", err)
			}
			if lNew.Epoch <= before.Epoch {
				t.Fatalf("post-reopen epoch %d <= pre-reopen epoch %d", lNew.Epoch, before.Epoch)
			}
		}
	})
}

type faultMode uint8

const (
	faultNone faultMode = iota
	faultErrBeforeCommit
	faultCommitThenErr
)

type faultCASStore struct {
	inner cas.Store
	mu    sync.Mutex
	mode  faultMode
	err   error
}

func (f *faultCASStore) arm(mode faultMode, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mode = mode
	f.err = err
}

func (f *faultCASStore) Get(ctx context.Context, key string) (cas.Entry, error) {
	return f.inner.Get(ctx, key)
}

func (f *faultCASStore) BatchGet(ctx context.Context, keys []string) (map[string]cas.Entry, error) {
	return f.inner.BatchGet(ctx, keys)
}

func (f *faultCASStore) FenceLease(ctx context.Context, req cas.FenceRequest) (cas.Lease, error) {
	return f.inner.FenceLease(ctx, req)
}

func (f *faultCASStore) CompareAndSwap(ctx context.Context, req cas.CASRequest) (cas.Entry, error) {
	f.mu.Lock()
	mode := f.mode
	err := f.err
	f.mode = faultNone
	f.err = nil
	f.mu.Unlock()

	switch mode {
	case faultErrBeforeCommit:
		return cas.Entry{}, err
	case faultCommitThenErr:
		if _, commitErr := f.inner.CompareAndSwap(ctx, req); commitErr != nil {
			return cas.Entry{}, commitErr
		}
		return cas.Entry{}, err
	default:
		return f.inner.CompareAndSwap(ctx, req)
	}
}

type leaseSpyStore struct {
	inner        cas.Store
	mu           sync.Mutex
	token        string
	echoTokenErr bool
}

func (s *leaseSpyStore) lastToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token
}

func (s *leaseSpyStore) Get(ctx context.Context, key string) (cas.Entry, error) {
	return s.inner.Get(ctx, key)
}

func (s *leaseSpyStore) BatchGet(ctx context.Context, keys []string) (map[string]cas.Entry, error) {
	return s.inner.BatchGet(ctx, keys)
}

func (s *leaseSpyStore) FenceLease(ctx context.Context, req cas.FenceRequest) (cas.Lease, error) {
	l, err := s.inner.FenceLease(ctx, req)
	if err == nil {
		s.mu.Lock()
		s.token = l.Token
		s.mu.Unlock()
	}
	return l, err
}

func (s *leaseSpyStore) CompareAndSwap(ctx context.Context, req cas.CASRequest) (cas.Entry, error) {
	if s.echoTokenErr {
		return cas.Entry{}, fmt.Errorf("simulated transport failure carrying token=%s", req.LeaseToken)
	}
	return s.inner.CompareAndSwap(ctx, req)
}
