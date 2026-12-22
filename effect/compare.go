package effect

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
	switch d {
	case RecordApplied, RecordRejected, Observe, Hold, RetrySame:
		return true
	default:
		return false
	}
}

// Compare compares a host's recovery disposition against Mater's disposition.
// Both dispositions must be valid constants to count as a match.
func Compare(host, mater Disposition, reason string) Comparison {
	return Comparison{
		Host:   host,
		Mater:  mater,
		Match:  IsValidDisposition(host) && IsValidDisposition(mater) && host == mater,
		Reason: reason,
	}
}

// CompareRecovery runs Recover(lookup, replay) and compares it against host.
func CompareRecovery(host Disposition, lookup Lookup, replay Replay, reason string) Comparison {
	return Compare(host, Recover(lookup, replay), reason)
}
