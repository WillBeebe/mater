// Package effect classifies verified receiver evidence. It cannot send,
// authenticate, settle, infer absence from a timeout, or grant authority.
package effect

type Lookup string

const (
	Applied      Lookup = "applied"
	Rejected     Lookup = "rejected"
	Pending      Lookup = "pending"
	ProvenAbsent Lookup = "proven_absent" // also excludes delayed completion
	Uncertain    Lookup = "uncertain"
)

// Replay concerns the original operation ID and exact request binding only.
// DurableDeduplication must cover the entire interval of uncertainty.
type Replay struct {
	GateCurrent          bool
	DurableDeduplication bool
}

type Disposition string

const (
	RecordApplied  Disposition = "record_applied"
	RecordRejected Disposition = "record_rejected"
	Observe        Disposition = "observe"
	Hold           Disposition = "hold"
	RetrySame      Disposition = "retry_same"
)

// Recover is for an open operation previously marked sending. RetrySame is a
// candidate for a fresh fence, budget and authorization check, not a permit.
// Receipt accounting is valid even if the route has since been revoked.
func Recover(lookup Lookup, replay Replay) Disposition {
	switch lookup {
	case Applied:
		return RecordApplied
	case Rejected:
		return RecordRejected
	case Pending:
		return Observe
	case ProvenAbsent:
		if replay.GateCurrent {
			return RetrySame
		}
	case Uncertain:
		if replay.GateCurrent && replay.DurableDeduplication {
			return RetrySame
		}
	}
	return Hold
}
