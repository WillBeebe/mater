package mater

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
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
	if strings.TrimSpace(k.AuthSource) == "" || strings.TrimSpace(k.RequestID) == "" {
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

// Validate checks that all intake binding commitments are non-empty.
func (b RequestBinding) Validate() error {
	if strings.TrimSpace(b.Destination) == "" ||
		strings.TrimSpace(b.Conversation) == "" ||
		strings.TrimSpace(b.Purpose) == "" ||
		strings.TrimSpace(b.BodyDigest) == "" {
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

func (b RequestBinding) isBlank() bool {
	return strings.TrimSpace(b.Destination) == "" &&
		strings.TrimSpace(b.Conversation) == "" &&
		strings.TrimSpace(b.Purpose) == "" &&
		strings.TrimSpace(b.BodyDigest) == ""
}

// CheckRequestReplay classifies incoming against an optional prior binding.
// Empty or whitespace-only bindings fail closed as ReplayConflict.
func CheckRequestReplay(existing *RequestBinding, incoming RequestBinding) RequestReplayVerdict {
	if incoming.isBlank() {
		return ReplayConflict
	}
	if existing == nil {
		return ReplayNew
	}
	if existing.isBlank() || *existing != incoming {
		return ReplayConflict
	}
	return ReplayIdentical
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
	return DecisionKey{
		Scope:   g.Owner.Scope,
		Trigger: g.Trigger,
		Step:    g.Step,
		Version: g.Version,
	}
}

// Validate checks that k contains a valid Scope and non-empty trigger/version.
func (k DecisionKey) Validate() error {
	if err := k.Scope.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(k.Trigger) == "" || strings.TrimSpace(k.Version) == "" {
		return errors.New("mater: invalid decision key")
	}
	return nil
}

// Digest returns the canonical deterministic ID for k.
func (k DecisionKey) Digest() string {
	return TupleDigest(
		"mater.decision/v1",
		k.Scope.Tenant,
		k.Scope.Application,
		k.Scope.Subject,
		k.Scope.Kind.String(),
		k.Trigger,
		strconv.FormatUint(k.Step, 10),
		k.Version,
	)
}

// OperationID returns a stable, retry-invariant ID for (decisionID, slot).
// Missing either input fails closed by returning "".
func OperationID(decisionID, slot string) string {
	if strings.TrimSpace(decisionID) == "" || strings.TrimSpace(slot) == "" {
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
	return Fence{
		OwnerEpoch:     g.Owner.Epoch,
		Revision:       g.Revision,
		TaskGeneration: taskGeneration,
	}
}

// ValidateFence verifies that actual has a nonzero owner epoch and matches
// expected across OwnerEpoch, Revision, and TaskGeneration.
func ValidateFence(expected, actual Fence) error {
	if expected.OwnerEpoch == 0 || actual.OwnerEpoch == 0 {
		return fmt.Errorf("%w: owner epoch must be nonzero (expected=%d actual=%d)", ErrInvalidFence, expected.OwnerEpoch, actual.OwnerEpoch)
	}
	if actual.OwnerEpoch != expected.OwnerEpoch {
		return fmt.Errorf("%w: owner epoch mismatch (expected=%d actual=%d)", ErrStaleFence, expected.OwnerEpoch, actual.OwnerEpoch)
	}
	if actual.Revision != expected.Revision {
		return fmt.Errorf("%w: revision mismatch (expected=%d actual=%d)", ErrStaleFence, expected.Revision, actual.Revision)
	}
	if actual.TaskGeneration != expected.TaskGeneration {
		return fmt.Errorf("%w: task generation mismatch (expected=%d actual=%d)", ErrStaleFence, expected.TaskGeneration, actual.TaskGeneration)
	}
	return nil
}

var (
	ErrInvalidBudget      = errors.New("mater: invalid budget amount")
	ErrInsufficientBudget = errors.New("mater: insufficient available budget")
	ErrReservationExists  = errors.New("mater: budget reservation already exists")
	ErrReservationMissing = errors.New("mater: budget reservation not found")
	ErrBudgetOverrun      = errors.New("mater: settled cost exceeds reserved ceiling")
)

// BudgetLedger tracks conservative pre-I/O holds, final settlements, and
// provably unused releases for a fixed total budget.
type BudgetLedger struct {
	mu      sync.Mutex
	total   int64
	held    int64
	spent   int64
	holds   map[string]int64
	settled map[string]int64
}

// NewBudgetLedger creates a concurrency-safe BudgetLedger with capacity total.
func NewBudgetLedger(total int64) (*BudgetLedger, error) {
	if total < 0 {
		return nil, fmt.Errorf("%w: total=%d", ErrInvalidBudget, total)
	}
	return &BudgetLedger{
		total:   total,
		holds:   make(map[string]int64),
		settled: make(map[string]int64),
	}, nil
}

// Reserve places a ceiling hold for opID before starting an external operation.
func (l *BudgetLedger) Reserve(opID string, maxCost int64) error {
	if strings.TrimSpace(opID) == "" || maxCost <= 0 {
		return ErrInvalidBudget
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.holds[opID]; ok {
		return fmt.Errorf("%w: %s", ErrReservationExists, opID)
	}
	if _, ok := l.settled[opID]; ok {
		return fmt.Errorf("%w: %s already settled", ErrReservationExists, opID)
	}
	avail := l.total - l.spent - l.held
	if maxCost > avail {
		return fmt.Errorf("%w: need %d, available %d", ErrInsufficientBudget, maxCost, avail)
	}
	l.holds[opID] = maxCost
	l.held += maxCost
	return nil
}

// Settle finalizes a held reservation with actualCost (0 <= actualCost <= held)
// and returns any unused portion of the hold back to Available.
func (l *BudgetLedger) Settle(opID string, actualCost int64) error {
	if strings.TrimSpace(opID) == "" || actualCost < 0 {
		return ErrInvalidBudget
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	reserved, ok := l.holds[opID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrReservationMissing, opID)
	}
	if actualCost > reserved {
		return fmt.Errorf("%w: actual=%d reserved=%d", ErrBudgetOverrun, actualCost, reserved)
	}
	delete(l.holds, opID)
	l.held -= reserved
	l.spent += actualCost
	l.settled[opID] = actualCost
	return nil
}

// Release cancels an active hold when an operation is proven unused.
func (l *BudgetLedger) Release(opID string) error {
	if strings.TrimSpace(opID) == "" {
		return ErrInvalidBudget
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	reserved, ok := l.holds[opID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrReservationMissing, opID)
	}
	delete(l.holds, opID)
	l.held -= reserved
	return nil
}

// Held returns the sum of currently active reservations.
func (l *BudgetLedger) Held() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}

// Available returns the unspent, unheld budget capacity.
func (l *BudgetLedger) Available() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total - l.spent - l.held
}

// Total returns the total configured budget capacity.
func (l *BudgetLedger) Total() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.total
}

// Spent returns the total settled expenditure.
func (l *BudgetLedger) Spent() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.spent
}
