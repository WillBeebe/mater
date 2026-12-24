package taskpoll

import (
	"testing"
	"time"
	"unsafe"
)

func rollWallBackOneHour(t time.Time) time.Time {
	type timeLayout struct {
		wall uint64
		ext  int64
		loc  unsafe.Pointer
	}
	raw := *(*timeLayout)(unsafe.Pointer(&t))
	const hasMonotonic = uint64(1) << 63
	if raw.wall&hasMonotonic == 0 {
		return t.Add(-time.Hour)
	}
	const nsecShift = 30
	sec := (raw.wall &^ hasMonotonic) >> nsecShift
	nsec := raw.wall & ((uint64(1) << nsecShift) - 1)
	if sec < 3600 {
		sec = 0
	} else {
		sec -= 3600
	}
	raw.wall = hasMonotonic | (sec << nsecShift) | nsec
	return *(*time.Time)(unsafe.Pointer(&raw))
}

func TestClockMonotonicRollBackWallClock(t *testing.T) {
	t0 := time.Now()
	t1 := t0.Add(10 * time.Second)
	t1RolledBack := rollWallBackOneHour(t1)
	if t1RolledBack.Sub(t0) != 10*time.Second {
		t.Fatalf("expected monotonic Sub to stay 10s, got %v", t1RolledBack.Sub(t0))
	}

	var clk Clock
	p := Progress{Active: t0}
	clk.Observe(t0, p)
	limits := Limits{SilentMax: 5 * time.Second, LiveMax: time.Minute}
	if !clk.TimedOut(t1RolledBack, p, limits) {
		t.Fatal("clock failed to honor monotonic elapsed time across wall-clock rollback")
	}

	// Advancing remote Active past t0 should advance LastProgress via monotonic After.
	p2 := Progress{Active: t0.Add(2 * time.Second)}
	clk2 := Clock{}
	clk2.Observe(t0, Progress{Active: t0})
	clk2.Observe(t0.Add(3*time.Second), p2)
	if clk2.TimedOut(t0.Add(6*time.Second), p2, limits) {
		t.Fatal("advancing LastActive should extend deadline to t0+3s+5s")
	}
}
