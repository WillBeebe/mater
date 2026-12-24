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
	"github.com/WillBeebe/mater/contracttest/internal/faricontract"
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

	runAda := func(a mater.Ada) <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- a.Run(t.Context()) }()
		return ch
	}
	drainAda := func(t *testing.T, label string, a mater.Ada, ch <-chan error) {
		t.Helper()
		if err := a.Drain(t.Context()); err != nil {
			t.Fatalf("%s drain: %v", label, err)
		}
		if err := <-ch; err != nil {
			t.Fatalf("%s run: %v", label, err)
		}
	}
	baseLimits := mater.Limits{MaxItems: 16, MaxBytes: 4096, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: 2 * time.Millisecond, StaleRetries: 1}

	t.Run("P01", func(t *testing.T) {
		resume, entered := make(chan struct{}), make(chan struct{}, 1)
		var passes atomic.Int32
		limits := baseLimits
		limits.StaleRetries = 2
		view := h.NewView(t, ProjectionHooks{
			Limits: limits, ValidPins: map[string]string{"pin-a": "answer-a", "pin-b": "answer-b"},
			BlockPassOne: resume, PassOneReady: entered, OnCompute: func(_ string, _ int) { passes.Add(1) },
		})
		view.Approve("pin-a")
		runErr := runAda(view)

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
		drainAda(t, "P01", view, runErr)
		if v, verr := faricontract.TryVerifyP01Outcome(int64(passes.Load()), view.State() == mater.StateStopped); verr != nil || !v.Ok {
			t.Fatalf("P01: passes=%d state=%v (%s)", passes.Load(), view.State(), v.Message)
		}
	})

	t.Run("P02", func(t *testing.T) {
		view := h.NewView(t, ProjectionHooks{
			Limits: baseLimits, ValidPins: map[string]string{"pin-a": "answer-a"}, DamagedPins: map[string]bool{"pin-damaged": true},
		})
		view.Approve("pin-a")
		runErr := runAda(view)

		waitCond(t, 2*time.Second, "P02 pin-a publication", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-a" && val == "answer-a" && !unavail
		})
		aPin, aVal, aUnavail, aOk := view.Current()

		view.Approve("pin-damaged")
		waitCond(t, 2*time.Second, "P02 damaged abstention", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-damaged" && unavail && val != "answer-a"
		})
		dPin, dVal, dUnavail, dOk := view.Current()

		// Empty approval revokes synchronously before any loop tick.
		view.Approve("")
		_, _, _, revokedOk := view.Current()
		drainAda(t, "P02", view, runErr)
		v, verr := faricontract.TryVerifyP02Abstention(aPin, aVal, aUnavail, aOk, dPin, dVal == "answer-a", dUnavail, dOk, revokedOk)
		checkVerdict(t, "P02", v, verr)
	})

	t.Run("P03", func(t *testing.T) {
		var computes atomic.Int32
		limits := baseLimits
		limits.Reconcile = 15 * time.Millisecond
		view := h.NewView(t, ProjectionHooks{Limits: limits, ValidPins: map[string]string{"pin-silent": "answer-silent"}, OnCompute: func(_ string, _ int) { computes.Add(1) }})
		runErr := runAda(view)

		// Wait multiple reconciliation periods while idle: zero reducer calls allowed.
		time.Sleep(5 * limits.Reconcile)
		idleComputes := int64(computes.Load())

		// Persist pin without signaling; periodic reconcile must catch it.
		view.ApproveSilent("pin-silent")
		waitCond(t, 2*time.Second, "P03 reconciled pin-silent", func() bool {
			pin, val, unavail, ok := view.Current()
			return ok && pin == "pin-silent" && val == "answer-silent" && !unavail
		})
		pin, val, unavail, ok := view.Current()
		drainAda(t, "P03", view, runErr)
		v, verr := faricontract.TryVerifyP03Reconcile(idleComputes, pin, val, unavail, ok, int64(computes.Load()))
		checkVerdict(t, "P03", v, verr)
	})

	t.Run("P04", func(t *testing.T) {
		limits := baseLimits
		limits.MaxBytes, limits.Yield = 1024, time.Millisecond
		q := ObligationHost(newRefQueueHost())
		if h.NewBatchHost != nil {
			q = h.NewBatchHost(t, limits)
		}
		unblock, entered := make(chan struct{}), make(chan struct{}, 1)
		q.SetBlockFirstRead(entered, unblock)

		var decisions atomic.Int32
		scope := mater.Scope{Tenant: "conformance", Application: "p04-queue", Subject: "batch", Kind: mater.Obligation}
		ada, err := mater.New(scope, q, func(in []int) ([]int, error) { decisions.Add(1); return slices.Clone(in), nil }, limits)
		if err != nil {
			t.Fatalf("P04 mater.New: %v", err)
		}
		runErr := runAda(ada)

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("P04: initial read did not start")
		}

		seq64, serr := faricontract.TryP04ExpectedSequence(100)
		if serr != nil {
			t.Fatalf("P04 sequence: %v", serr)
		}
		want := make([]int, len(seq64))
		var wg sync.WaitGroup
		for i, v := range seq64 {
			want[i] = int(v)
			q.Enqueue(int(v))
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
		drainAda(t, "P04", ada, runErr)
		if v, verr := faricontract.TryVerifyP04Flush(int64(len(q.Outbox())), int64(len(want)), slices.Equal(q.Outbox(), want), int64(decisions.Load()), int64(limits.MaxItems)); verr != nil || !v.Ok {
			t.Fatalf("P04: outbox len=%d decisions=%d (%s)", len(q.Outbox()), decisions.Load(), v.Message)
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
	mu         sync.Mutex
	owner      mater.Owner
	state      faricontract.RefQueueState
	entered    chan<- struct{}
	unblock    <-chan struct{}
	stale      bool
	loseReply  bool
	loseErr    error
	wrongOwner bool
	oversize   bool
	readErr    error
	releaseErr error
}

func newRefQueueHost() *refQueueHost {
	st, _ := faricontract.TryQueueInit()
	return &refQueueHost{state: st}
}

func (q *refQueueHost) Enqueue(items ...int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	in := make([]int64, len(items))
	for i, v := range items {
		in[i] = int64(v)
	}
	next, err := faricontract.TryQueueEnqueue(q.state, in)
	if err != nil {
		panic(err)
	}
	q.state = next
}

func (q *refQueueHost) Outbox() []int {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]int, len(q.state.Outbox))
	for i, v := range q.state.Outbox {
		out[i] = int(v)
	}
	return out
}

func (q *refQueueHost) Reads() int         { q.mu.Lock(); defer q.mu.Unlock(); return int(q.state.Reads) }
func (q *refQueueHost) Attempts() int      { q.mu.Lock(); defer q.mu.Unlock(); return int(q.state.Attempts) }
func (q *refQueueHost) Releases() int      { q.mu.Lock(); defer q.mu.Unlock(); return int(q.state.Releases) }
func (q *refQueueHost) Active() bool       { q.mu.Lock(); defer q.mu.Unlock(); return q.state.Active }
func (q *refQueueHost) OwnerEpoch() uint64 { q.mu.Lock(); defer q.mu.Unlock(); return q.owner.Epoch }
func (q *refQueueHost) SetBlockFirstRead(entered chan<- struct{}, unblock <-chan struct{}) {
	q.mu.Lock()
	q.entered, q.unblock = entered, unblock
	q.mu.Unlock()
}
func (q *refQueueHost) SetStale(stale bool) { q.mu.Lock(); q.stale = stale; q.mu.Unlock() }
func (q *refQueueHost) SetLoseReply(lose bool, err error) {
	q.mu.Lock()
	q.loseReply, q.loseErr = lose, err
	q.mu.Unlock()
}
func (q *refQueueHost) SetBadSnapshot(w, o bool, readErr error) {
	q.mu.Lock()
	q.wrongOwner, q.oversize, q.readErr = w, o, readErr
	q.mu.Unlock()
}
func (q *refQueueHost) SetReleaseErr(err error) { q.mu.Lock(); q.releaseErr = err; q.mu.Unlock() }

func (q *refQueueHost) Recover(_ context.Context, s mater.Scope) (uint64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	out, err := faricontract.TryQueueRecover(q.state)
	if err != nil || !out.Ok {
		return 0, context.DeadlineExceeded
	}
	q.state = out.State
	q.owner = mater.Owner{Scope: s, Epoch: out.Epoch}
	return out.Epoch, nil
}

func (q *refQueueHost) Next(_ context.Context, o mater.Owner, l mater.Limits) (mater.Snapshot[[]int], bool, error) {
	q.mu.Lock()
	out, err := faricontract.TryQueueNext(q.state, o.Epoch, int64(l.MaxItems), int64(l.MaxBytes), q.wrongOwner, q.oversize)
	if err != nil {
		q.mu.Unlock()
		return mater.Snapshot[[]int]{}, false, err
	}
	q.state = out.State
	entered, unblock, readErr := q.entered, q.unblock, q.readErr
	q.entered, q.unblock = nil, nil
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
	batch := make([]int, len(out.Batch))
	for i, v := range out.Batch {
		batch[i] = int(v)
	}
	o.Epoch = out.GuardEpoch
	g := mater.Guard{Owner: o, Revision: uint64(out.Cursor), Trigger: strconv.Itoa(int(out.Cursor)), Version: "v1"}
	return mater.Snapshot[[]int]{Guard: g, Input: batch, Items: len(batch), Bytes: int(out.Bytes)}, out.HasWork, readErr
}

func (q *refQueueHost) Commit(_ context.Context, g mater.Guard, p []int) (mater.Result, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	prop := make([]int64, len(p))
	for i, v := range p {
		prop[i] = int64(v)
	}
	out, err := faricontract.TryQueueCommit(q.state, g.Owner == q.owner, g.Revision, prop, q.stale, q.loseReply)
	if err != nil {
		return mater.Result{}, err
	}
	q.state = out.State
	if out.EmitLoseErr {
		return mater.Result{}, q.loseErr
	}
	return mater.Result{Status: mater.Status(out.Status), More: out.More}, nil
}

func (q *refQueueHost) Release(ctx context.Context, o mater.Owner) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	out, err := faricontract.TryQueueRelease(q.state, o == q.owner, ctx.Err() != nil)
	if err != nil || !out.Ok {
		return context.Canceled
	}
	q.state = out.State
	return q.releaseErr
}
