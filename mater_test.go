package mater_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/mater"
)

var (
	scope   = mater.Scope{Tenant: "test", Application: "queue", Subject: "one", Kind: mater.Obligation}
	limits  = mater.Limits{MaxItems: 16, MaxBytes: 128, PassTimeout: 5 * time.Second, Reconcile: time.Minute, Yield: time.Millisecond, StaleRetries: 1}
	errLost = errors.New("lost commit response")
)

// queue models a retained inbox and a transaction boundary. Virtual clock
// advancement alone does not order a test write before a later timer read.
type queue struct {
	mu                                     sync.Mutex // serializes changes to the live inbox and stale flag
	owner                                  mater.Owner
	active                                 bool
	inbox, outbox                          []int
	reads, decisions, attempts, releases   int
	block                                  chan struct{}
	readErr, releaseErr                    error
	loseReply, stale, wrongOwner, oversize bool
}

func (q *queue) Recover(_ context.Context, s mater.Scope) (uint64, error) {
	if q.active {
		return 0, errors.New("writer busy")
	}
	q.active = true
	q.owner = mater.Owner{Scope: s, Epoch: q.owner.Epoch + 1}
	return q.owner.Epoch, nil
}
func (q *queue) Release(ctx context.Context, o mater.Owner) error {
	if o != q.owner || ctx.Err() != nil {
		return errors.New("unsafe release")
	}
	q.active = false
	q.releases++
	return q.releaseErr
}
func (q *queue) Next(_ context.Context, o mater.Owner, l mater.Limits) (mater.Snapshot[[]int], bool, error) {
	q.mu.Lock()
	q.reads++
	cursor := len(q.outbox)
	batch := slices.Clone(q.inbox[cursor:min(len(q.inbox), cursor+l.MaxItems)])
	q.mu.Unlock()
	if q.block != nil {
		<-q.block
		q.block = nil
	}
	if q.wrongOwner {
		o.Epoch++
	}
	g := mater.Guard{Owner: o, Revision: uint64(cursor), Trigger: strconv.Itoa(cursor), Version: "v1"}
	s := mater.Snapshot[[]int]{Guard: g, Input: batch, Items: len(batch), Bytes: len(batch) * 8}
	if q.oversize {
		s.Bytes++
	}
	return s, len(batch) > 0, q.readErr
}
func (q *queue) Commit(_ context.Context, g mater.Guard, p []int) (mater.Result, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.attempts++
	if q.stale || g.Owner != q.owner || !q.active || g.Revision != uint64(len(q.outbox)) {
		return mater.Result{Status: mater.Stale}, nil
	}
	q.outbox = append(q.outbox, p...)
	if q.loseReply {
		return mater.Result{}, errLost
	}
	return mater.Result{Status: mater.Applied, More: len(q.outbox) < len(q.inbox)}, nil
}
func (q *queue) new(t *testing.T) mater.Ada {
	t.Helper()
	a, err := mater.New(scope, q, func(in []int) ([]int, error) {
		q.mu.Lock()
		q.decisions++
		q.mu.Unlock()
		return in, nil
	}, limits)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func (q *queue) start(t *testing.T) mater.Ada {
	t.Helper()
	a := q.new(t)
	go func() {
		if err := a.Run(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	synctest.Wait()
	return a
}
func drain(t *testing.T, a mater.Ada) {
	t.Helper()
	if err := a.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestP03ReconcileMissedWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := new(queue)
		a := q.start(t)
		defer drain(t, a)
		time.Sleep(10 * limits.Reconcile)
		synctest.Wait()
		q.mu.Lock()
		reads, decisions := q.reads, q.decisions
		q.inbox = []int{1}
		q.mu.Unlock()
		if reads != 11 || decisions != 0 {
			t.Fatalf("idle reads=%d decisions=%d", reads, decisions)
		}
		time.Sleep(limits.Reconcile)
		synctest.Wait()
		if q.decisions != 1 || !slices.Equal(q.outbox, q.inbox) {
			t.Fatal("missed durable change")
		}
	})
}

func TestP04SignalsMergeRequestsDoNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queue{block: make(chan struct{})}
		a := q.start(t)
		for i := range 100 {
			q.mu.Lock()
			q.inbox = append(q.inbox, i)
			q.mu.Unlock()
			go a.Signal()
		}
		synctest.Wait()
		if q.reads != 1 {
			t.Fatal("concurrent passes")
		}
		close(q.block)
		time.Sleep(10 * limits.Yield)
		synctest.Wait()
		drain(t, a)
		if q.reads != 8 || q.decisions != 7 || !slices.Equal(q.outbox, q.inbox) {
			t.Fatalf("reads=%d decisions=%d outbox=%v", q.reads, q.decisions, q.outbox)
		}
	})
}

func TestLostCommitAckRequiresFreshRecovery(t *testing.T) {
	q := &queue{inbox: []int{8}, loseReply: true}
	a := q.new(t)
	if err := a.Run(t.Context()); !errors.Is(err, errLost) {
		t.Fatal(err)
	}
	if err := a.Run(t.Context()); err == nil {
		t.Fatal("second Run accepted")
	}
	if q.attempts != 1 || q.active || q.releases != 1 {
		t.Fatal("ambiguous commit retried or not checkpointed")
	}
	q.loseReply = false
	synctest.Test(t, func(t *testing.T) {
		fresh := q.start(t)
		drain(t, fresh)
		if q.owner.Epoch != 2 || q.decisions != 1 || !slices.Equal(q.outbox, []int{8}) {
			t.Fatalf("replayed: %+v", q)
		}
	})
}

func TestContentionBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queue{inbox: []int{1}, stale: true}
		a := q.start(t)
		defer drain(t, a)
		time.Sleep(limits.Reconcile / 2)
		synctest.Wait()
		q.mu.Lock()
		attempts, published := q.attempts, len(q.outbox)
		q.stale = false
		q.mu.Unlock()
		if attempts != 2 || published != 0 {
			t.Fatalf("stale retry budget: attempts=%d published=%d", attempts, published)
		}
		time.Sleep(limits.Reconcile)
		synctest.Wait()
		if q.attempts != 3 || !slices.Equal(q.inbox, q.outbox) {
			t.Fatal("no recovery after contention")
		}
	})
}

func TestDrainTimeoutDoesNotReleaseOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queue{inbox: []int{1}, block: make(chan struct{})}
		a := q.start(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := a.Drain(ctx); !errors.Is(err, context.DeadlineExceeded) || !q.active {
			t.Fatal("premature release")
		}
		a.Signal()
		close(q.block)
		drain(t, a)
		drain(t, a)
		if q.active || q.releases != 1 || q.reads != 1 || len(q.outbox) != 1 {
			t.Fatalf("bad drain: %+v", q)
		}
	})
}

func TestBadSnapshotsStopBeforeDecision(t *testing.T) {
	for _, q := range []*queue{{wrongOwner: true}, {oversize: true}, {readErr: errors.New("missing source")}} {
		q.inbox = make([]int, limits.MaxItems)
		if err := q.new(t).Run(t.Context()); err == nil || q.decisions != 0 || q.active {
			t.Fatalf("accepted %+v", q)
		}
	}
}

func TestReleaseFailureReachesDrainer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queue{releaseErr: errors.New("checkpoint failed")}
		a := q.new(t)
		finished := make(chan error, 1)
		go func() { finished <- a.Run(t.Context()) }()
		synctest.Wait()
		if err := a.Drain(t.Context()); !errors.Is(err, q.releaseErr) {
			t.Fatal(err)
		}
		if err := <-finished; !errors.Is(err, q.releaseErr) {
			t.Fatal(err)
		}
	})
}

func TestLifecycleStateTransitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := &queue{inbox: []int{1}}
		var mu sync.Mutex
		var got []mater.LifecycleState
		var recoverState, decideState, releaseState mater.LifecycleState

		host := &hookedHost{
			queue: q,
			onRecover: func(a func() mater.LifecycleState) {
				recoverState = a()
			},
			onRelease: func(a func() mater.LifecycleState) {
				releaseState = a()
			},
		}

		var a mater.Ada
		var err error
		a, err = mater.NewWithOptions(scope, host, func(in []int) ([]int, error) {
			decideState = a.State()
			q.mu.Lock()
			q.decisions++
			q.mu.Unlock()
			return in, nil
		}, limits, mater.Options{
			OnTransition: func(s mater.LifecycleState) {
				mu.Lock()
				got = append(got, s)
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		host.stateFn = a.State

		if a.State() != mater.StateIdle {
			t.Fatalf("initial state=%v, want idle", a.State())
		}
		if err := a.Drain(t.Context()); err == nil || a.State() != mater.StateIdle {
			t.Fatalf("drain before run: err=%v state=%v", err, a.State())
		}

		finished := make(chan error, 1)
		go func() { finished <- a.Run(t.Context()) }()
		synctest.Wait()

		if a.State() != mater.StateReady {
			t.Fatalf("running state=%v, want ready", a.State())
		}
		if err := a.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := a.Drain(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		if a.State() != mater.StateStopped {
			t.Fatalf("final state=%v, want stopped", a.State())
		}
		if recoverState != mater.StateRecovering || decideState != mater.StateReady || releaseState != mater.StateDraining {
			t.Fatalf("callback states: recover=%v decide=%v release=%v", recoverState, decideState, releaseState)
		}
		want := []mater.LifecycleState{mater.StateRecovering, mater.StateReady, mater.StateDraining, mater.StateStopped}
		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(got, want) {
			t.Fatalf("transitions=%v, want %v", got, want)
		}
	})
}

type hookedHost struct {
	*queue
	stateFn   func() mater.LifecycleState
	onRecover func(func() mater.LifecycleState)
	onRelease func(func() mater.LifecycleState)
}

func (h *hookedHost) Recover(ctx context.Context, s mater.Scope) (uint64, error) {
	if h.onRecover != nil && h.stateFn != nil {
		h.onRecover(h.stateFn)
	}
	return h.queue.Recover(ctx, s)
}

func (h *hookedHost) Release(ctx context.Context, o mater.Owner) error {
	if h.onRelease != nil && h.stateFn != nil {
		h.onRelease(h.stateFn)
	}
	return h.queue.Release(ctx, o)
}

func TestLifecycleFailureAndDrainDuringRecover(t *testing.T) {
	// 1. Pre-canceled context moves directly to StateStopped without Recover.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	q1 := new(queue)
	var seq1 []mater.LifecycleState
	a1, err := mater.NewWithOptions(scope, q1, func(in []int) ([]int, error) { return in, nil }, limits, mater.Options{
		OnTransition: func(s mater.LifecycleState) { seq1 = append(seq1, s) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a1.Run(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled run err=%v", err)
	}
	if a1.State() != mater.StateStopped || !slices.Equal(seq1, []mater.LifecycleState{mater.StateStopped}) {
		t.Fatalf("state=%v seq=%v", a1.State(), seq1)
	}

	// 2. Recover failure (epoch=0) transitions StateRecovering -> StateStopped.
	q2 := &failRecoverHost{err: errors.New("boom")}
	var seq2 []mater.LifecycleState
	a2, err := mater.NewWithOptions(scope, q2, func(in []int) ([]int, error) { return in, nil }, limits, mater.Options{
		OnTransition: func(s mater.LifecycleState) { seq2 = append(seq2, s) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.Run(t.Context()); err == nil {
		t.Fatal("expected recover error")
	}
	if a2.State() != mater.StateStopped || !slices.Equal(seq2, []mater.LifecycleState{mater.StateRecovering, mater.StateStopped}) {
		t.Fatalf("state=%v seq=%v", a2.State(), seq2)
	}

	// 3. Drain during Recover transitions Recovering -> Draining -> Stopped without entering Ready.
	entered := make(chan struct{})
	proceed := make(chan struct{})
	var mu sync.Mutex
	var seq3 []mater.LifecycleState
	h3 := &blockingRecoverHost{queue: new(queue), entered: entered, proceed: proceed}
	a3, err := mater.NewWithOptions(scope, h3, func(in []int) ([]int, error) { return in, nil }, limits, mater.Options{
		OnTransition: func(s mater.LifecycleState) {
			mu.Lock()
			seq3 = append(seq3, s)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- a3.Run(t.Context()) }()
	<-entered
	drainDone := make(chan error, 1)
	go func() { drainDone <- a3.Drain(t.Context()) }()
	// Allow Drain to call stop() and transition to StateDraining before Recover unblocks.
	deadline := time.Now().Add(2 * time.Second)
	for a3.State() != mater.StateDraining && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(proceed)
	if err := <-drainDone; err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want3 := []mater.LifecycleState{mater.StateRecovering, mater.StateDraining, mater.StateStopped}
	if a3.State() != mater.StateStopped || !slices.Equal(seq3, want3) {
		t.Fatalf("state=%v seq=%v, want %v", a3.State(), seq3, want3)
	}
}

type failRecoverHost struct {
	queue
	err error
}

func (h *failRecoverHost) Recover(context.Context, mater.Scope) (uint64, error) {
	return 0, h.err
}

type blockingRecoverHost struct {
	*queue
	entered chan struct{}
	proceed chan struct{}
}

func (h *blockingRecoverHost) Recover(ctx context.Context, s mater.Scope) (uint64, error) {
	close(h.entered)
	<-h.proceed
	return h.queue.Recover(ctx, s)
}

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []chan time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.waiters = append(c.waiters, ch)
	return ch
}

func (c *fakeClock) fireAll() {
	c.mu.Lock()
	waiters := c.waiters
	c.waiters = nil
	now := c.now
	c.mu.Unlock()
	for _, ch := range waiters {
		ch <- now
	}
}

func TestLifecycleCustomClockAndReducer(t *testing.T) {
	if _, err := mater.NewWithReducer[[]int, []int](scope, new(queue), nil, limits, mater.Options{}); err == nil {
		t.Fatal("accepted nil reducer")
	}

	q := &queue{inbox: []int{1, 2}, stale: true}
	clk := &fakeClock{now: time.Unix(100, 0)}
	red := mater.ReducerFunc[[]int, []int](func(in []int) ([]int, error) {
		q.mu.Lock()
		q.decisions++
		q.mu.Unlock()
		return in, nil
	})
	// Use a large Reconcile so only fakeClock drives the retry wake.
	customLimits := limits
	customLimits.Reconcile = time.Hour
	customLimits.StaleRetries = 3

	a, err := mater.NewWithReducer(scope, q, red, customLimits, mater.Options{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(t.Context()) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		clk.mu.Lock()
		n := len(clk.waiters)
		clk.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	q.mu.Lock()
	q.stale = false
	q.mu.Unlock()
	clk.fireAll()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		q.mu.Lock()
		done := slices.Equal(q.outbox, q.inbox)
		q.mu.Unlock()
		if done {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err := a.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-runErr; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(q.outbox, q.inbox) {
		t.Fatalf("outbox=%v want %v", q.outbox, q.inbox)
	}
}
