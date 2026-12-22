package effect_test

import (
	"testing"

	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/effect"
)

func TestRecovery(t *testing.T) { contracttest.Recovery(t, effect.Recover) }

func TestUnknownLookupFailsClosed(t *testing.T) {
	for _, missing := range []effect.Lookup{"", "not_found", "timeout", "canceled"} {
		if got := effect.Recover(missing, effect.Replay{GateCurrent: true, DurableDeduplication: true}); got != effect.Hold {
			t.Errorf("%q: got %q, want hold", missing, got)
		}
	}
}
