package contracttest

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
)

// ProjectionView is the narrow host-provided projection surface tested by P01-P03.
type ProjectionView interface {
	mater.Ada
	// Approve synchronously invalidates any cached view, sets the desired pin
	// (empty revokes access), and signals the loop.
	Approve(pin string)
	// ApproveSilent updates the desired pin without sending a wake signal so
	// P03 can verify periodic reconciliation recovers missed wake hints.
	ApproveSilent(pin string)
	// Current returns the currently published pin, value, unavailable flag, and
	// whether a current publication exists.
	Current() (pin string, value string, unavailable bool, ok bool)
	// Published returns a coalesced notification channel signaled on publication.
	Published() <-chan struct{}
}

// ProjectionHooks injects deterministic pauses, damaged pins, and counters into
// a host's projection view during P01-P03.
type ProjectionHooks struct {
	Limits       mater.Limits
	ValidPins    map[string]string
	DamagedPins  map[string]bool
	OnCompute    func(pin string, pass int)
	BlockPassOne <-chan struct{}
	PassOneReady chan<- struct{}
}

// ProjectionHarness constructs host-backed views and optional bounded batch
// hosts for the P01-P04 projection conformance checks.
type ProjectionHarness struct {
	// NewView constructs a fresh ProjectionView honoring hooks. Required for P01-P03.
	NewView func(t *testing.T, hooks ProjectionHooks) ProjectionView
	// NewBatchHost optionally supplies a bounded queue host for P04; when nil,
	// Projections uses Mater's reference in-memory queue host.
	NewBatchHost func(t *testing.T, limits mater.Limits) ObligationHost
}

func waitCond(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// Projections runs the 4 projection conformance checks (P01-P04).
func Projections(t *testing.T, h ProjectionHarness) {
	t.Helper()
	if h.NewView == nil {
		t.Fatal("contracttest.Projections: ProjectionHarness.NewView is required")
	}

	t.Run("P01", func(t *testing.T) {
		resume := make(chan struct{})
		entered := make(chan struct{}, 1)
		var passes atomic.Int32
		limits := mater.Limits{
			MaxItems:     16,
			MaxBytes:     4096,
			PassTimeout:  2 * time.Second,
			Reconcile:    time.Hour,
			Yield:        2 * time.Millisecond,
			StaleRetries: 2,
		}
		view := h.NewView(t, ProjectionHooks{
			Limits:       limits,
			ValidPins:    map[string]string{"pin-a": "answer-a", "pin-b": "answer-b"},
			BlockPassOne: resume,
			PassOneReady: entered,
			OnCompute: func(_ string, _ int) {
				passes.Add(1)
			},
		})
		view.Approve("pin-a")
		runErr := make(chan error, 1)
		go func() { runErr <- view.Run(t.Context()) }()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("P01: pass 1 did not enter compute")
		}

		// Supersede pin-a with pin-b and fire a burst of 99 concurrent signals.
		view.Approve("pin-b")
		var wg sync.WaitGroup
		for range 99 {
			wg.Go(view.Signal)
		}
		wg.Wait()
		if got := passes.Load(); got != 1 {
			t.Fatalf("P01: concurrent overlap while blocked: passes=%d, want 1", got)
		}

		close(resume)
		waitCond(t, 2*time.Second, "P01 pin-b publication", func() bool {
			pin, val, unavailable, ok := view.Current()
			if ok && pin == "pin-a" {
				t.Errorf("P01: stale pin-a published (%q)", val)
			}
			return ok && pin == "pin-b" && val == "answer-b" && !unavailable
		})
		if err := view.Drain(t.Context()); err != nil {
			t.Fatalf("P01 drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("P01 run: %v", err)
		}
		if got := passes.Load(); got != 2 {
			t.Fatalf("P01: passes=%d, want 2", got)
		}
		if view.State() != mater.StateStopped {
			t.Fatalf("P01: state=%v, want stopped", view.State())
		}
	})

	t.Run("P02", func(t *testing.T) {
		limits := mater.Limits{
			MaxItems:     16,
			MaxBytes:     4096,
			PassTimeout:  2 * time.Second,
			Reconcile:    time.Hour,
			Yield:        2 * time.Millisecond,
			StaleRetries: 1,
		}
		view := h.NewView(t, ProjectionHooks{
			Limits:      limits,
			ValidPins:   map[string]string{"pin-a": "answer-a"},
			DamagedPins: map[string]bool{"pin-damaged": true},
		})
		view.Approve("pin-a")
		runErr := make(chan error, 1)
		go func() { runErr <- view.Run(t.Context()) }()

		waitCond(t, 2*time.Second, "P02 pin-a publication", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-a" && val == "answer-a" && !unavail
		})

		view.Approve("pin-damaged")
		waitCond(t, 2*time.Second, "P02 damaged abstention", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-damaged" && unavail && val != "answer-a"
		})

		// Empty approval revokes synchronously before any loop tick.
		view.Approve("")
		if _, _, _, ok := view.Current(); ok {
			t.Fatal("P02: retained view after synchronous revocation")
		}
		if err := view.Drain(t.Context()); err != nil {
			t.Fatalf("P02 drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("P02 run: %v", err)
		}
	})

	t.Run("P03", func(t *testing.T) {
		var computes atomic.Int32
		limits := mater.Limits{
			MaxItems:     16,
			MaxBytes:     4096,
			PassTimeout:  2 * time.Second,
			Reconcile:    15 * time.Millisecond,
			Yield:        2 * time.Millisecond,
			StaleRetries: 1,
		}
		view := h.NewView(t, ProjectionHooks{
			Limits:    limits,
			ValidPins: map[string]string{"pin-silent": "answer-silent"},
			OnCompute: func(_ string, _ int) {
				computes.Add(1)
			},
		})
		runErr := make(chan error, 1)
		go func() { runErr <- view.Run(t.Context()) }()

		// Wait multiple reconciliation periods while idle: zero reducer calls allowed.
		time.Sleep(5 * limits.Reconcile)
		if got := computes.Load(); got != 0 {
			t.Fatalf("P03: idle computes=%d, want 0", got)
		}

		// Persist pin without signaling; periodic reconcile must catch it.
		view.ApproveSilent("pin-silent")
		waitCond(t, 2*time.Second, "P03 reconciled pin-silent", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-silent" && val == "answer-silent" && !unavail
		})
		if got := computes.Load(); got != 1 {
			t.Fatalf("P03: computes=%d, want 1", got)
		}
		if err := view.Drain(t.Context()); err != nil {
			t.Fatalf("P03 drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("P03 run: %v", err)
		}
	})

	t.Run("P04", func(t *testing.T) {
		limits := mater.Limits{
			MaxItems:     16,
			MaxBytes:     1024,
			PassTimeout:  2 * time.Second,
			Reconcile:    time.Hour,
			Yield:        time.Millisecond,
			StaleRetries: 1,
		}
		var q ObligationHost
		if h.NewBatchHost != nil {
			q = h.NewBatchHost(t, limits)
		} else {
			q = newRefQueueHost()
		}
		unblock := make(chan struct{})
		entered := make(chan struct{}, 1)
		q.SetBlockFirstRead(entered, unblock)

		var decisions atomic.Int32
		scope := mater.Scope{Tenant: "conformance", Application: "p04-queue", Subject: "batch", Kind: mater.Obligation}
		ada, err := mater.New(scope, q, func(in []int) ([]int, error) {
			decisions.Add(1)
			return slices.Clone(in), nil
		}, limits)
		if err != nil {
			t.Fatalf("P04 mater.New: %v", err)
		}

		runErr := make(chan error, 1)
		go func() { runErr <- ada.Run(t.Context()) }()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("P04: initial read did not start")
		}

		want := make([]int, 100)
		var wg sync.WaitGroup
		for i := range 100 {
			want[i] = i
			q.Enqueue(i)
			wg.Go(ada.Signal)
		}
		wg.Wait()
		if reads := q.Reads(); reads != 1 {
			t.Fatalf("P04: concurrent reads while blocked=%d, want 1", reads)
		}

		close(unblock)
		waitCond(t, 2*time.Second, "P04 all 100 items flushed", func() bool {
			return len(q.Outbox()) == 100
		})
		if err := ada.Drain(t.Context()); err != nil {
			t.Fatalf("P04 drain: %v", err)
		}
		if err := <-runErr; err != nil {
			t.Fatalf("P04 run: %v", err)
		}
		if !slices.Equal(q.Outbox(), want) {
			t.Fatalf("P04: outbox mismatch: len=%d", len(q.Outbox()))
		}
		if got := decisions.Load(); got != 7 {
			t.Fatalf("P04: decisions=%d, want 7 (ceil(100/16))", got)
		}
	})
}

// ObligationHost is a bounded durable queue host used by P04 and O06-O09.
type ObligationHost interface {
	mater.Host[[]int, []int]
	Enqueue(items ...int)
	Outbox() []int
	Reads() int
	Attempts() int
	Releases() int
	Active() bool
	OwnerEpoch() uint64
	SetBlockFirstRead(entered chan<- struct{}, unblock <-chan struct{})
	SetStale(stale bool)
	SetLoseReply(lose bool, err error)
	SetBadSnapshot(wrongOwner, oversize bool, readErr error)
	SetReleaseErr(err error)
}

type refQueueHost struct {
	mu           sync.Mutex
	owner        mater.Owner
	active       bool
	inbox        []int
	outbox       []int
	reads        int
	attempts     int
	releases     int
	entered      chan<- struct{}
	unblock      <-chan struct{}
	stale        bool
	loseReply    bool
	loseErr      error
	wrongOwner   bool
	oversize     bool
	readErr      error
	releaseErr   error
}

func newRefQueueHost() *refQueueHost { return &refQueueHost{} }

func (q *refQueueHost) Enqueue(items ...int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.inbox = append(q.inbox, items...)
}

func (q *refQueueHost) Outbox() []int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return slices.Clone(q.outbox)
}

func (q *refQueueHost) Reads() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.reads
}

func (q *refQueueHost) Attempts() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.attempts
}

func (q *refQueueHost) Releases() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.releases
}

func (q *refQueueHost) Active() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.active
}

func (q *refQueueHost) OwnerEpoch() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.owner.Epoch
}

func (q *refQueueHost) SetBlockFirstRead(entered chan<- struct{}, unblock <-chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.entered = entered
	q.unblock = unblock
}

func (q *refQueueHost) SetStale(stale bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.stale = stale
}

func (q *refQueueHost) SetLoseReply(lose bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.loseReply = lose
	q.loseErr = err
}

func (q *refQueueHost) SetBadSnapshot(wrongOwner, oversize bool, readErr error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.wrongOwner = wrongOwner
	q.oversize = oversize
	q.readErr = readErr
}

func (q *refQueueHost) SetReleaseErr(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.releaseErr = err
}

func (q *refQueueHost) Recover(_ context.Context, s mater.Scope) (uint64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.active {
		return 0, context.DeadlineExceeded
	}
	q.active = true
	q.owner = mater.Owner{Scope: s, Epoch: q.owner.Epoch + 1}
	return q.owner.Epoch, nil
}

func (q *refQueueHost) Next(_ context.Context, o mater.Owner, l mater.Limits) (mater.Snapshot[[]int], bool, error) {
	q.mu.Lock()
	q.reads++
	cursor := len(q.outbox)
	batch := slices.Clone(q.inbox[cursor:min(len(q.inbox), cursor+l.MaxItems)])
	entered := q.entered
	unblock := q.unblock
	q.entered = nil
	q.unblock = nil
	wrongOwner := q.wrongOwner
	oversize := q.oversize
	readErr := q.readErr
	q.mu.Unlock()

	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if unblock != nil {
		<-unblock
	}
	if wrongOwner {
		o.Epoch++
	}
	g := mater.Guard{Owner: o, Revision: uint64(cursor), Trigger: strconv.Itoa(cursor), Version: "v1"}
	s := mater.Snapshot[[]int]{Guard: g, Input: batch, Items: len(batch), Bytes: len(batch) * 8}
	if oversize {
		s.Bytes = l.MaxBytes + 1
	}
	return s, len(batch) > 0, readErr
}

func (q *refQueueHost) Commit(_ context.Context, g mater.Guard, p []int) (mater.Result, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.attempts++
	if q.stale || g.Owner != q.owner || !q.active || g.Revision != uint64(len(q.outbox)) {
		return mater.Result{Status: mater.Stale}, nil
	}
	q.outbox = append(q.outbox, p...)
	if q.loseReply {
		return mater.Result{}, q.loseErr
	}
	return mater.Result{Status: mater.Applied, More: len(q.outbox) < len(q.inbox)}, nil
}

func (q *refQueueHost) Release(ctx context.Context, o mater.Owner) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if o != q.owner || ctx.Err() != nil {
		return context.Canceled
	}
	q.active = false
	q.releases++
	return q.releaseErr
}
