package effect

import "github.com/WillBeebe/mater/effect/internal/farieffect"

// Comparison records a shadow comparison between a host's native recovery
// disposition and Mater's pure effect.Recover classification.
type Comparison struct {
	Host   Disposition `json:"host"`
	Mater  Disposition `json:"mater"`
	Match  bool        `json:"match"`
	Reason string      `json:"reason,omitempty"`
}

// IsValidDisposition reports whether d is a defined Disposition constant.
func IsValidDisposition(d Disposition) bool {
	ok, err := farieffect.TryIsValidDisposition(string(d))
	return err == nil && ok
}

// Compare compares a host's recovery disposition against Mater's disposition.
// Both dispositions must be valid constants to count as a match.
func Compare(host, mater Disposition, reason string) Comparison {
	out, err := farieffect.TryCompareDispositions(string(host), string(mater))
	return Comparison{
		Host:   host,
		Mater:  mater,
		Match:  err == nil && out.Matched,
		Reason: reason,
	}
}

// CompareRecovery runs Recover(lookup, replay) and compares it against host.
func CompareRecovery(host Disposition, lookup Lookup, replay Replay, reason string) Comparison {
	out, err := farieffect.TryCompareRecovery(string(host), string(lookup), farieffect.ReplayInput{
		GateCurrent:          replay.GateCurrent,
		DurableDeduplication: replay.DurableDeduplication,
	})
	if err != nil {
		return Comparison{Host: host, Mater: Hold, Match: false, Reason: reason}
	}
	return Comparison{
		Host:   host,
		Mater:  Disposition(out.Mater),
		Match:  out.Matched,
		Reason: reason,
	}
}
