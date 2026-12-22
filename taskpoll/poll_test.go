package taskpoll

import (
	"testing"
	"time"
)

func TestDeadlines(t *testing.T) {
	start := time.Unix(1, 0)
	limits := Limits{time.Minute, 10 * time.Minute}
	var c Clock
	if c.TimedOut(start, Progress{}, limits) {
		t.Fatal("unstarted")
	}
	p := Progress{Active: start.Add(time.Hour)}
	c.Observe(start, p)
	c.Observe(start.Add(59*time.Second), p)
	if !c.TimedOut(start.Add(time.Minute), p, limits) {
		t.Fatal("fixed remote activity extended silence")
	}
	p.Active = p.Active.Add(time.Second)
	c.Observe(start.Add(time.Minute), p)
	if c.TimedOut(start.Add(119*time.Second), p, limits) {
		t.Fatal("advancing activity not observed")
	}
	p.FirstTokenAt = "received"
	if c.TimedOut(start.Add(9*time.Minute), p, limits) || !c.TimedOut(start.Add(10*time.Minute), p, limits) {
		t.Fatal("first token must honor hard limit")
	}
	if limits.Cap(Progress{Streaming: true}) != limits.LiveMax || limits.Cap(Progress{}) != limits.SilentMax {
		t.Fatal("wrong limit")
	}
}
