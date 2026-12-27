// Package obligation models the pure state machine for a single retained
// obligation slot as specified by docs/kernel/CONTRACT.md §3.
//
// Legal transitions and stable refusal reasons are encoded in the bounded
// Fari 5 policy under internal/fariobligation. Open operations that have
// crossed the durable sending boundary (sending, observing, held) are
// classified exclusively through github.com/WillBeebe/mater/effect.Recover.
//
// Transport slot status (Status) is modeled independently of business-level
// approval (BusinessAcceptance). All zero and unknown numeric or string values
// fail closed. This package performs no I/O, storage, dispatch, grant
// issuance, or clock reads, and remains independent of root mater (preserving
// mater.Projection and mater.Obligation scope kind constants unchanged).
package obligation
