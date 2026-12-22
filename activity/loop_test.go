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
