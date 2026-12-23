package activity

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStartupAndCoalescing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	l := New()
	l.Signal()
	passes := 0
	err := l.Run(ctx, time.Hour, func(ctx context.Context, c Cause) {
		if c != Changed {
			t.Fatal("unexpected timer")
		}
		passes++
		switch passes {
		case 1:
			if err := l.Run(ctx, time.Hour, func(context.Context, Cause) { t.Fatal("nested pass") }); err == nil {
				t.Fatal("double start")
			}
			var wg sync.WaitGroup
			for range 100 {
				wg.Go(l.Signal)
			}
			wg.Wait()
		case 2:
			if len(l.pending) != 0 {
				t.Fatal("uncoalesced burst")
			}
			l.Signal()
			cancel()
		default:
			t.Fatal("pass after cancellation")
		}
	})
	if !errors.Is(err, context.Canceled) || passes != 2 {
		t.Fatalf("passes=%d err=%v", passes, err)
	}
}

type manualClock struct {
	waits []time.Duration
	tick  chan time.Time
}

func (c *manualClock) After(d time.Duration) <-chan time.Time {
	c.waits = append(c.waits, d)
	c.tick = make(chan time.Time, 1)
	return c.tick
}

func TestClockPreservesPendingTickAcrossSignals(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	clock := new(manualClock)
	loop := NewWithClock(clock)
	want := []Cause{Changed, Changed, Reconcile, Reconcile}
	passes := 0
	var first chan time.Time
	err := loop.Run(ctx, time.Hour, func(_ context.Context, cause Cause) {
		if passes >= len(want) || cause != want[passes] {
			t.Fatalf("unexpected pass %d: %v", passes, cause)
		}
		passes++
		switch passes {
		case 1:
			first = clock.tick
			loop.Signal()
		case 2:
			if first == nil || clock.tick != first {
				t.Fatal("signal postponed reconciliation")
			}
			first <- time.Time{}
		case 3:
			if clock.tick == first {
				t.Fatal("reconciliation did not rearm before handling")
			}
			clock.tick <- time.Time{}
		case 4:
			cancel()
		}
	})
	if !errors.Is(err, context.Canceled) || passes != len(want) {
		t.Fatalf("passes=%d err=%v", passes, err)
	}
	for _, d := range clock.waits {
		if d != time.Hour {
			t.Fatalf("reconciliation interval=%v, want 1h", d)
		}
	}
	before := len(clock.waits)
	if err := loop.Run(context.Background(), 0, func(context.Context, Cause) {}); err == nil {
		t.Fatal("non-positive interval accepted with custom clock")
	}
	if len(clock.waits) != before {
		t.Fatalf("custom clock called on invalid interval: waits=%v", clock.waits)
	}
}

func TestReconcileAndStop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	loop := New()
	tick := false
	startup := false
	err := loop.Run(ctx, 10*time.Millisecond, func(_ context.Context, c Cause) {
		if c == Reconcile {
			tick = true
		} else {
			startup = true
		}
		if tick && startup {
			cancel()
		}
	})
	if !errors.Is(err, context.Canceled) || !tick || !startup {
		t.Errorf("tick=%t startup=%t err=%v", tick, startup, err)
	}
	if err := loop.Run(ctx, time.Hour, func(context.Context, Cause) { t.Fatal("canceled") }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := loop.Run(context.Background(), 0, nil); err == nil {
		t.Fatal("invalid configuration accepted")
	}
}
