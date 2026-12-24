// Package taskpoll tracks silence and live progress in an asynchronous task.
// Limits belong to the caller. Neither a clock nor a session is shared across tasks.
package taskpoll

import (
	"time"

	"github.com/WillBeebe/mater/taskpoll/internal/faripoll"
)

type Progress struct {
	Streaming    bool
	FirstTokenAt string
	TtftS        int
	Active       time.Time
}

// Live retains first-token evidence even when a poll misses a streaming flag.
func (p Progress) Live() bool {
	in := DefaultDecideProgressLiveInput()
	if p.Streaming {
		in.Streaming = []uint16{1}
	}
	if p.FirstTokenAt != "" {
		if norm, err := faripoll.TryNormalizeFirstTokenAt(p.FirstTokenAt); err == nil {
			in.FirstTokenAt = norm
		} else {
			in.FirstTokenAt = "nonempty"
		}
	}
	res, err := DecideProgressLive(in)
	return err == nil && res == "yes"
}

type Limits struct {
	SilentMax time.Duration
	LiveMax   time.Duration
}

func (l Limits) Cap(p Progress) time.Duration {
	if ns, err := faripoll.TryLimitCapNs(p.Live(), int64(l.SilentMax), int64(l.LiveMax)); err == nil {
		return time.Duration(ns)
	}
	return l.SilentMax
}

// Clock uses locally observed times for deadlines. Remote timestamps are
// compared only with one another to detect advancing activity.
type Clock struct {
	Start        time.Time
	LastProgress time.Time
	LastActive   time.Time
}

func (c *Clock) Observe(now time.Time, p Progress) {
	act, err := faripoll.TryObserveClockActions(c.Start.IsZero(), p.Active.After(c.LastActive), p.Live())
	if err != nil {
		return
	}
	if act.SetStart {
		c.Start = now
	}
	if act.SetLastActive {
		c.LastActive = p.Active
	}
	if act.SetLastProgress {
		c.LastProgress = now
	}
}

// TimedOut enforces the hard limit even while tokens stream. Set LiveMax
// to the host's outer timebox when first-token evidence suppresses silence.
func (c Clock) TimedOut(now time.Time, p Progress, l Limits) bool {
	to, err := faripoll.TryClockTimedOut(
		!c.Start.IsZero(), now.Before(c.Start), !c.LastProgress.IsZero(),
		int64(now.Sub(c.Start)), int64(now.Sub(c.LastProgress)),
		p.Live(), int64(l.SilentMax), int64(l.LiveMax),
	)
	return err == nil && to
}
