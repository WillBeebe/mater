package checkpoint_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/mem"
	"github.com/WillBeebe/pgwire/cas/wal"
)

func TestPGWireCASConformance_Memory(t *testing.T) {
	cas.RunStoreConformance(t, func(t *testing.T) cas.Store {
		t.Helper()
		s := mem.New()
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestPGWireCASConformance_WAL(t *testing.T) {
	cas.RunStoreConformance(t, func(t *testing.T) cas.Store {
		t.Helper()
		s, err := wal.OpenCASStore(t.TempDir())
		if err != nil {
			t.Fatalf("wal.OpenCASStore: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})
}

func TestFencedCheckpointsConformance_Memory(t *testing.T) {
	contracttest.FencedCheckpoints(t, contracttest.CheckpointHarness{
		OpenStore: func(t *testing.T) cas.Store {
			t.Helper()
			s := mem.New()
			t.Cleanup(func() { _ = s.Close() })
			return s
		},
		OpenClockedStore: func(t *testing.T) (cas.Store, func(time.Duration), func() time.Time) {
			t.Helper()
			var cur atomic.Int64
			cur.Store(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC).UnixNano())
			nowFn := func() time.Time { return time.Unix(0, cur.Load()).UTC() }
			advance := func(d time.Duration) { cur.Add(d.Nanoseconds()) }
			s := mem.New(mem.WithClock(nowFn))
			t.Cleanup(func() { _ = s.Close() })
			return s, advance, nowFn
		},
	})
}

func TestFencedCheckpointsConformance_WAL(t *testing.T) {
	contracttest.FencedCheckpoints(t, contracttest.CheckpointHarness{
		OpenStore: func(t *testing.T) cas.Store {
			t.Helper()
			s, err := wal.OpenCASStore(t.TempDir())
			if err != nil {
				t.Fatalf("wal.OpenCASStore: %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		},
		OpenClockedStore: func(t *testing.T) (cas.Store, func(time.Duration), func() time.Time) {
			t.Helper()
			var cur atomic.Int64
			cur.Store(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC).UnixNano())
			nowFn := func() time.Time { return time.Unix(0, cur.Load()).UTC() }
			advance := func(d time.Duration) { cur.Add(d.Nanoseconds()) }
			s, err := wal.OpenCASStore(t.TempDir(), wal.WithClock(nowFn))
			if err != nil {
				t.Fatalf("wal.OpenCASStore(clocked): %v", err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s, advance, nowFn
		},
		OpenDurableStore: func(t *testing.T, dir string) (cas.Store, func() error) {
			t.Helper()
			s, err := wal.OpenCASStore(dir)
			if err != nil {
				t.Fatalf("wal.OpenCASStore(%q): %v", dir, err)
			}
			return s, s.Close
		},
	})
}

func TestStoreHostOwnsLifecycleAndNilRejection(t *testing.T) {
	if _, err := checkpoint.New(nil); !errors.Is(err, checkpoint.ErrNilStore) {
		t.Fatalf("checkpoint.New(nil) err = %v, want ErrNilStore", err)
	}
	raw := mem.New()
	defer func() { _ = raw.Close() }()
	st, err := checkpoint.New(raw)
	if err != nil {
		t.Fatalf("checkpoint.New: %v", err)
	}
	if _, isCloser := any(st).(io.Closer); isCloser {
		t.Fatal("checkpoint.Store must not implement io.Closer; host owns store lifecycle")
	}

	// Host closing the injected store causes fail-closed ErrStoreClosed.
	_ = raw.Close()
	scope := mater.Scope{Tenant: "demo", Application: "alpha", Subject: "seat-a", Kind: mater.Obligation}
	if _, err := st.Load(context.Background(), scope); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("Load after host Close err = %v, want ErrStoreClosed", err)
	}
}

func TestWALReopenInterruptedCommitReconciliation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	scope := mater.Scope{Tenant: "demo", Application: "alpha", Subject: "seat-a", Kind: mater.Obligation}

	wal1, err := wal.OpenCASStore(dir)
	if err != nil {
		t.Fatalf("wal.OpenCASStore(1): %v", err)
	}
	dropReply := &commitThenTimeoutStore{inner: wal1}
	st1, err := checkpoint.New(dropReply, checkpoint.WithReconcileTimeout(0))
	if err != nil {
		t.Fatalf("checkpoint.New(1): %v", err)
	}

	lease1, err := st1.AcquireLease(ctx, checkpoint.LeaseRequest{
		Scope: scope, Owner: "peer-a", TTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireLease(1): %v", err)
	}

	payload := []byte(`{"state":"committed-before-crash"}`)
	write := checkpoint.Write{
		Scope:           scope,
		ExpectedVersion: 0,
		LogicalRevision: 1,
		PayloadDigest:   checkpoint.DigestPayload(payload),
		LastOperation:   mater.OperationID("dec-crash-1", "slot-a"),
		Payload:         payload,
	}

	// Simulate commit landing on disk followed by lost reply / process crash.
	res, err := st1.Commit(ctx, lease1, write)
	if !errors.Is(err, checkpoint.ErrUncertainCommit) || res.Outcome != checkpoint.OutcomeUncertainCommit {
		t.Fatalf("Commit(crash) = (%+v, %v), want OutcomeUncertainCommit", res, err)
	}
	if err := wal1.Close(); err != nil {
		t.Fatalf("wal1.Close: %v", err)
	}

	// Reopen WAL in a fresh Store instance and reconcile by original (op, digest).
	wal2, err := wal.OpenCASStore(dir)
	if err != nil {
		t.Fatalf("wal.OpenCASStore(2): %v", err)
	}
	defer func() { _ = wal2.Close() }()
	st2, err := checkpoint.New(wal2)
	if err != nil {
		t.Fatalf("checkpoint.New(2): %v", err)
	}

	reconciled, err := st2.Reconcile(ctx, write)
	if err != nil {
		t.Fatalf("Reconcile after WAL reopen err = %v", err)
	}
	if reconciled.Outcome != checkpoint.OutcomeReconciled || reconciled.Snapshot.Version != 1 || reconciled.Snapshot.Epoch != lease1.Epoch {
		t.Fatalf("unexpected post-reopen reconciled result: %+v", reconciled)
	}

	// New owner fences pre-crash lease; pre-crash lease fails with ErrFenced.
	lease2, err := st2.AcquireLease(ctx, checkpoint.LeaseRequest{
		Scope: scope, Owner: "peer-b", TTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("AcquireLease(2): %v", err)
	}
	if lease2.Epoch <= lease1.Epoch {
		t.Fatalf("lease2.Epoch=%d <= lease1.Epoch=%d", lease2.Epoch, lease1.Epoch)
	}
	staleRes, err := st2.Commit(ctx, lease1, checkpoint.Write{
		Scope:           scope,
		ExpectedVersion: 1,
		LogicalRevision: 2,
		PayloadDigest:   checkpoint.DigestPayload([]byte("stale")),
		LastOperation:   mater.OperationID("dec-stale", "slot-a"),
	})
	if !errors.Is(err, checkpoint.ErrFenced) || staleRes.Outcome != checkpoint.OutcomeFenced {
		t.Fatalf("pre-crash lease after reopen = (%+v, %v), want OutcomeFenced", staleRes, err)
	}
}

func TestLeaseFromCASAndValidationRejections(t *testing.T) {
	ctx := context.Background()
	raw := mem.New()
	defer func() { _ = raw.Close() }()
	st, err := checkpoint.New(raw)
	if err != nil {
		t.Fatalf("checkpoint.New: %v", err)
	}
	scope := mater.Scope{Tenant: "demo", Application: "alpha", Subject: "seat-a", Kind: mater.Obligation}
	key, err := checkpoint.KeyForScope(scope)
	if err != nil {
		t.Fatalf("KeyForScope: %v", err)
	}

	// Forged external lease (not expired) classifies distinctly as ErrInvalidLease.
	if _, err := raw.FenceLease(ctx, cas.FenceRequest{Key: key, Owner: "editor", TTL: 5 * time.Second}); err != nil {
		t.Fatalf("raw.FenceLease: %v", err)
	}
	forged, err := checkpoint.LeaseFromCAS(scope, cas.Lease{
		Key: key, Owner: "editor", Epoch: 1, Token: "forged-secret-token",
		ExpiresAt: time.Now().UTC().Add(5 * time.Second),
	})
	if err != nil {
		t.Fatalf("LeaseFromCAS: %v", err)
	}
	res, err := st.Commit(ctx, forged, checkpoint.Write{
		Scope:           scope,
		ExpectedVersion: 0,
		LogicalRevision: 1,
		PayloadDigest:   checkpoint.DigestPayload([]byte("x")),
		LastOperation:   mater.OperationID("dec-forged", "s"),
	})
	if !errors.Is(err, checkpoint.ErrInvalidLease) || res.Outcome != checkpoint.OutcomeInvalidLease {
		t.Fatalf("forged lease = (%+v, %v), want OutcomeInvalidLease/ErrInvalidLease", res, err)
	}
	if errors.Is(err, checkpoint.ErrExpiredLease) || errors.Is(err, checkpoint.ErrFenced) {
		t.Fatalf("forged lease err aliases expired/fenced: %v", err)
	}

	// Mismatched inline payload vs PayloadDigest fails closed.
	if err := (checkpoint.Write{
		Scope:           scope,
		ExpectedVersion: 0,
		LogicalRevision: 1,
		PayloadDigest:   checkpoint.DigestPayload([]byte("expected")),
		LastOperation:   mater.OperationID("dec-bad", "s"),
		Payload:         []byte("tampered"),
	}).Validate(); !errors.Is(err, checkpoint.ErrInvalidRecord) {
		t.Fatalf("mismatched payload digest err = %v, want ErrInvalidRecord", err)
	}
}

func TestConcurrentStaleWriterSingleWinnerPerVersionWAL(t *testing.T) {
	ctx := context.Background()
	raw, err := wal.OpenCASStore(t.TempDir())
	if err != nil {
		t.Fatalf("wal.OpenCASStore: %v", err)
	}
	defer func() { _ = raw.Close() }()
	st, err := checkpoint.New(raw)
	if err != nil {
		t.Fatalf("checkpoint.New: %v", err)
	}
	scope := mater.Scope{Tenant: "demo", Application: "beta", Subject: "seat-b", Kind: mater.Obligation}

	// Acquire two leases sequentially; only the latest epoch can win v1.
	leaseStale, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{Scope: scope, Owner: "peer-a", TTL: 5 * time.Second})
	if err != nil {
		t.Fatalf("AcquireLease(stale): %v", err)
	}
	leaseActive, err := st.AcquireLease(ctx, checkpoint.LeaseRequest{Scope: scope, Owner: "peer-b", TTL: 5 * time.Second})
	if err != nil {
		t.Fatalf("AcquireLease(active): %v", err)
	}

	const contenders = 8
	var (
		wg      sync.WaitGroup
		winners atomic.Int64
		fenced  atomic.Int64
		start   = make(chan struct{})
	)
	wg.Add(contenders + 1)
	for i := range contenders {
		go func(id int) {
			defer wg.Done()
			<-start
			_, err := st.Commit(ctx, leaseStale, checkpoint.Write{
				Scope: scope, ExpectedVersion: 0, LogicalRevision: 1,
				PayloadDigest: checkpoint.DigestPayload([]byte(fmt.Sprintf("stale-%d", id))),
				LastOperation: mater.OperationID(fmt.Sprintf("dec-stale-%d", id), "s"),
			})
			if errors.Is(err, checkpoint.ErrFenced) {
				fenced.Add(1)
			} else {
				t.Errorf("stale contender %d err = %v, want ErrFenced", id, err)
			}
		}(i)
	}
	go func() {
		defer wg.Done()
		<-start
		res, err := st.Commit(ctx, leaseActive, checkpoint.Write{
			Scope: scope, ExpectedVersion: 0, LogicalRevision: 1,
			PayloadDigest: checkpoint.DigestPayload([]byte("winner")),
			LastOperation: mater.OperationID("dec-winner", "s"),
		})
		if err == nil && res.Outcome == checkpoint.OutcomeApplied {
			winners.Add(1)
		} else {
			t.Errorf("active writer = (%+v, %v), want applied", res, err)
		}
	}()
	close(start)
	wg.Wait()

	if winners.Load() != 1 || fenced.Load() != contenders {
		t.Fatalf("winners=%d (want 1), fenced=%d (want %d)", winners.Load(), fenced.Load(), contenders)
	}
}

type commitThenTimeoutStore struct {
	inner cas.Store
}

func (s *commitThenTimeoutStore) Get(ctx context.Context, key string) (cas.Entry, error) {
	return s.inner.Get(ctx, key)
}

func (s *commitThenTimeoutStore) BatchGet(ctx context.Context, keys []string) (map[string]cas.Entry, error) {
	return s.inner.BatchGet(ctx, keys)
}

func (s *commitThenTimeoutStore) FenceLease(ctx context.Context, req cas.FenceRequest) (cas.Lease, error) {
	return s.inner.FenceLease(ctx, req)
}

func (s *commitThenTimeoutStore) CompareAndSwap(ctx context.Context, req cas.CASRequest) (cas.Entry, error) {
	if _, err := s.inner.CompareAndSwap(ctx, req); err != nil {
		return cas.Entry{}, err
	}
	return cas.Entry{}, context.DeadlineExceeded
}
