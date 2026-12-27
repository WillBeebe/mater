package mater

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/WillBeebe/mater/budget"
	"github.com/WillBeebe/mater/effect/faripolicy"
)

type canonicalTuple struct {
	Tag    string   `json:"tag"`
	Fields []string `json:"fields"`
}

// TupleDigest returns a canonical SHA-256 hex digest over a versioned tag and
// ordered string fields so callers never rely on ambiguous string delimiters.
func TupleDigest(tag string, fields ...string) string {
	if fields == nil {
		fields = []string{}
	}
	b, _ := json.Marshal(canonicalTuple{Tag: tag, Fields: fields})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// RequestKey identifies an authenticated intake request within a stable Scope.
type RequestKey struct {
	Scope      Scope
	AuthSource string
	RequestID  string
}

// Validate checks that k contains a valid Scope and non-empty source and ID.
func (k RequestKey) Validate() error {
	if err := k.Scope.Validate(); err != nil {
		return err
	}
	ok, err := faripolicy.TryValidateRequestKey(true, k.AuthSource, k.RequestID)
	if err != nil || !ok {
		return errors.New("mater: invalid request key")
	}
	return nil
}

// Digest returns a canonical digest of k suitable for durable indexing.
func (k RequestKey) Digest() string {
	return TupleDigest(
		"mater.request-key/v1",
		k.Scope.Tenant,
		k.Scope.Application,
		k.Scope.Subject,
		k.Scope.Kind.String(),
		k.AuthSource,
		k.RequestID,
	)
}

// RequestBinding captures the immutable intake fields that must remain equal
// across authenticated retries of the same RequestKey.
type RequestBinding struct {
	Destination  string
	Conversation string
	Purpose      string
	BodyDigest   string
}

func toFariBinding(b RequestBinding) faripolicy.RequestBindingInput {
	return faripolicy.RequestBindingInput{Destination: b.Destination, Conversation: b.Conversation, Purpose: b.Purpose, BodyDigest: b.BodyDigest}
}

// Validate checks that all intake binding commitments are non-empty.
func (b RequestBinding) Validate() error {
	if ok, err := faripolicy.TryValidateRequestBinding(toFariBinding(b)); err != nil || !ok {
		return errors.New("mater: incomplete request binding")
	}
	return nil
}

// Digest returns a canonical tuple digest of b.
func (b RequestBinding) Digest() string {
	return TupleDigest("mater.request-binding/v1", b.Destination, b.Conversation, b.Purpose, b.BodyDigest)
}

// RequestReplayVerdict classifies an intake request against prior stored state.
type RequestReplayVerdict string

const (
	ReplayNew       RequestReplayVerdict = "new"
	ReplayIdentical RequestReplayVerdict = "identical"
	ReplayConflict  RequestReplayVerdict = "conflict"
)

// CheckRequestReplay classifies incoming against an optional prior binding.
// Empty or whitespace-only bindings fail closed as ReplayConflict.
func CheckRequestReplay(existing *RequestBinding, incoming RequestBinding) RequestReplayVerdict {
	var prev faripolicy.RequestBindingInput
	if existing != nil {
		prev = toFariBinding(*existing)
	}
	if v, err := faripolicy.TryCheckRequestReplay(existing != nil, prev, toFariBinding(incoming)); err == nil {
		return RequestReplayVerdict(v)
	}
	return ReplayConflict
}

// DecisionKey identifies one committed decision step bound to an evidence pin.
type DecisionKey struct {
	Scope   Scope
	Trigger string
	Step    uint64
	Version string
}

// DecisionKeyFromGuard extracts the durable DecisionKey from g, omitting the
// transient owner epoch and revision.
func DecisionKeyFromGuard(g Guard) DecisionKey {
	return DecisionKey{Scope: g.Owner.Scope, Trigger: g.Trigger, Step: g.Step, Version: g.Version}
}

// Validate checks that k contains a valid Scope and non-empty trigger/version.
func (k DecisionKey) Validate() error {
	if err := k.Scope.Validate(); err != nil {
		return err
	}
	if ok, err := faripolicy.TryValidateDecisionKey(true, k.Trigger, k.Version); err != nil || !ok {
		return errors.New("mater: invalid decision key")
	}
	return nil
}

// Digest returns the canonical deterministic ID for k.
func (k DecisionKey) Digest() string {
	return TupleDigest("mater.decision/v1", k.Scope.Tenant, k.Scope.Application, k.Scope.Subject, k.Scope.Kind.String(), k.Trigger, strconv.FormatUint(k.Step, 10), k.Version)
}

// OperationID returns a stable, retry-invariant ID for (decisionID, slot).
// Missing either input fails closed by returning "".
func OperationID(decisionID, slot string) string {
	if ok, err := faripolicy.TryOperationIdInputsValid(decisionID, slot); err != nil || !ok {
		return ""
	}
	return TupleDigest("mater.operation/v1", decisionID, slot)
}

var (
	ErrInvalidFence = errors.New("mater: invalid fence")
	ErrStaleFence   = errors.New("mater: stale fence")
)

// Fence captures the independent exclusivity tokens checked before durable
// state publication or external side-effect attempts.
type Fence struct {
	OwnerEpoch     uint64
	Revision       uint64
	TaskGeneration uint64
}

// FenceFromGuard constructs a Fence from g and the current task lease generation.
func FenceFromGuard(g Guard, taskGeneration uint64) Fence {
	return Fence{OwnerEpoch: g.Owner.Epoch, Revision: g.Revision, TaskGeneration: taskGeneration}
}

func toFariFence(f Fence) faripolicy.FenceInput {
	return faripolicy.FenceInput{OwnerEpoch: f.OwnerEpoch, Revision: f.Revision, TaskGeneration: f.TaskGeneration}
}

// ValidateFence verifies that actual has a nonzero owner epoch and matches
// expected across OwnerEpoch, Revision, and TaskGeneration.
func ValidateFence(expected, actual Fence) error {
	res, err := faripolicy.TryValidateFence(toFariFence(expected), toFariFence(actual))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFence, err)
	}
	switch res.Code {
	case "ok":
		return nil
	case "invalid_fence":
		return fmt.Errorf("%w: owner epoch must be nonzero (expected=%d actual=%d)", ErrInvalidFence, expected.OwnerEpoch, actual.OwnerEpoch)
	case "stale_epoch":
		return fmt.Errorf("%w: owner epoch mismatch (expected=%d actual=%d)", ErrStaleFence, expected.OwnerEpoch, actual.OwnerEpoch)
	case "stale_revision":
		return fmt.Errorf("%w: revision mismatch (expected=%d actual=%d)", ErrStaleFence, expected.Revision, actual.Revision)
	default:
		return fmt.Errorf("%w: task generation mismatch (expected=%d actual=%d)", ErrStaleFence, expected.TaskGeneration, actual.TaskGeneration)
	}
}

var (
	ErrInvalidBudget      = budget.ErrInvalidBudget
	ErrInsufficientBudget = budget.ErrInsufficientBudget
	ErrReservationExists  = budget.ErrReservationExists
	ErrReservationMissing = budget.ErrReservationMissing
	ErrBudgetOverrun      = budget.ErrBudgetOverrun
)

// DefaultMaxSettledOps bounds the number of settled operation IDs retained
// in BudgetLedger for duplicate-reservation protection, matching the Fari
// policy state map capacity.
const DefaultMaxSettledOps = budget.DefaultMaxSettledOps

// BudgetLedgerSnapshot is a portable, JSON-serializable snapshot of a
// BudgetLedger suitable for atomic persistence and Restore across restarts.
type BudgetLedgerSnapshot = budget.BudgetLedgerSnapshot

// BudgetLedger tracks conservative pre-I/O holds, final settlements, and
// provably unused releases for a fixed total budget. Settled operation IDs are
// retained in FIFO order up to MaxSettledOps so long-running ledgers stay
// bounded without losing Spent conservation.
type BudgetLedger = budget.BudgetLedger

// NewBudgetLedger creates a concurrency-safe BudgetLedger with capacity total
// and the default bounded settled-op retention ceiling (DefaultMaxSettledOps).
func NewBudgetLedger(total int64) (*BudgetLedger, error) {
	return budget.NewBudgetLedger(total)
}

// NewBoundedBudgetLedger creates a concurrency-safe BudgetLedger with capacity
// total and an explicit settled-op retention limit (1 <= maxSettledOps <= DefaultMaxSettledOps).
func NewBoundedBudgetLedger(total int64, maxSettledOps int) (*BudgetLedger, error) {
	return budget.NewBoundedBudgetLedger(total, maxSettledOps)
}

// RestoreBudgetLedger constructs a new BudgetLedger validated from snap.
func RestoreBudgetLedger(snap BudgetLedgerSnapshot) (*BudgetLedger, error) {
	return budget.RestoreBudgetLedger(snap)
}
