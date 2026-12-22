package effect_test

import (
	"testing"

	"github.com/WillBeebe/mater/effect"
)

func TestCompare(t *testing.T) {
	for _, d := range []effect.Disposition{
		effect.RecordApplied,
		effect.RecordRejected,
		effect.Observe,
		effect.Hold,
		effect.RetrySame,
	} {
		got := effect.Compare(d, d, "aligned")
		if !got.Match || got.Host != d || got.Mater != d || got.Reason != "aligned" {
			t.Fatalf("expected match for %q, got %+v", d, got)
		}
	}

	mismatch := effect.Compare(effect.RetrySame, effect.Hold, "missing durable dedup")
	if mismatch.Match || mismatch.Host != effect.RetrySame || mismatch.Mater != effect.Hold || mismatch.Reason != "missing durable dedup" {
		t.Fatalf("unexpected mismatch struct: %+v", mismatch)
	}

	for _, invalid := range []effect.Disposition{"", "retry", "unknown"} {
		if got := effect.Compare(invalid, invalid, "invalid"); got.Match {
			t.Fatalf("invalid disposition %q must never match", invalid)
		}
		if got := effect.Compare(invalid, effect.Hold, "host invalid"); got.Match {
			t.Fatalf("invalid host disposition %q must never match", invalid)
		}
	}
}

func TestCompareRecovery(t *testing.T) {
	openNoDedup := effect.Replay{GateCurrent: true, DurableDeduplication: false}
	if c := effect.CompareRecovery(effect.Hold, effect.Uncertain, openNoDedup, "ok"); !c.Match || c.Mater != effect.Hold {
		t.Fatalf("got %+v, want match with hold", c)
	}
	if c := effect.CompareRecovery(effect.RetrySame, effect.Uncertain, openNoDedup, "host retried without dedup"); c.Match || c.Mater != effect.Hold {
		t.Fatalf("got %+v, want mismatch against hold", c)
	}
}
