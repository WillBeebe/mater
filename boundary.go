package mater

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"sync"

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
	ErrInvalidBudget      = errors.New("mater: invalid budget amount")
	ErrInsufficientBudget = errors.New("mater: insufficient available budget")
	ErrReservationExists  = errors.New("mater: budget reservation already exists")
	ErrReservationMissing = errors.New("mater: budget reservation not found")
	ErrBudgetOverrun      = errors.New("mater: settled cost exceeds reserved ceiling")
)

const (
	// DefaultMaxSettledOps bounds the number of settled operation IDs retained
	// in BudgetLedger for duplicate-reservation protection, matching the Fari
	// policy state map capacity.
	DefaultMaxSettledOps = 4096

	maxBudgetOpIDBytes = 512
)

// BudgetLedgerSnapshot is a portable, JSON-serializable snapshot of a
// BudgetLedger suitable for atomic persistence and Restore across restarts.
type BudgetLedgerSnapshot struct {
	Total         int64            `json:"total"`
	Held          int64            `json:"held"`
	Spent         int64            `json:"spent"`
	Holds         map[string]int64 `json:"holds,omitempty"`
	Settled       map[string]int64 `json:"settled,omitempty"`
	SettledOrder  []string         `json:"settled_order,omitempty"`
	MaxSettledOps int              `json:"max_settled_ops,omitempty"`
}

// BudgetLedger tracks conservative pre-I/O holds, final settlements, and
// provably unused releases for a fixed total budget. Settled operation IDs are
// retained in FIFO order up to MaxSettledOps so long-running ledgers stay
// bounded without losing Spent conservation.
type BudgetLedger struct {
	mu    sync.Mutex
	state faripolicy.BudgetLedgerState
}

// NewBudgetLedger creates a concurrency-safe BudgetLedger with capacity total
// and the default bounded settled-op retention ceiling (DefaultMaxSettledOps).
func NewBudgetLedger(total int64) (*BudgetLedger, error) {
	return NewBoundedBudgetLedger(total, DefaultMaxSettledOps)
}

// NewBoundedBudgetLedger creates a concurrency-safe BudgetLedger with capacity
// total and an explicit settled-op retention limit (1 <= maxSettledOps <= DefaultMaxSettledOps).
func NewBoundedBudgetLedger(total int64, maxSettledOps int) (*BudgetLedger, error) {
	out, err := faripolicy.TryBudgetLedgerNewBounded(total, int64(maxSettledOps))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidBudget, err)
	}
	if !out.Ok {
		if out.Code == "bad_max_settled" {
			return nil, fmt.Errorf("%w: maxSettledOps=%d", ErrInvalidBudget, maxSettledOps)
		}
		return nil, fmt.Errorf("%w: total=%d", ErrInvalidBudget, total)
	}
	return &BudgetLedger{state: out.State}, nil
}

// RestoreBudgetLedger constructs a new BudgetLedger validated from snap.
func RestoreBudgetLedger(snap BudgetLedgerSnapshot) (*BudgetLedger, error) {
	l := &BudgetLedger{}
	if err := l.Restore(snap); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *BudgetLedger) applyOutcome(opID string, amount int64, out faripolicy.BudgetOutcome, err error) error {
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBudget, err)
	}
	if out.Ok {
		l.state = out.State
		return nil
	}
	switch out.Code {
	case "exists_held":
		return fmt.Errorf("%w: %s", ErrReservationExists, opID)
	case "exists_settled":
		return fmt.Errorf("%w: %s already settled", ErrReservationExists, opID)
	case "insufficient":
		return fmt.Errorf("%w: need %d, available %d", ErrInsufficientBudget, amount, out.DetailI64)
	case "missing":
		return fmt.Errorf("%w: %s", ErrReservationMissing, opID)
	case "overrun":
		return fmt.Errorf("%w: actual=%d reserved=%d", ErrBudgetOverrun, amount, out.DetailI64)
	default:
		return ErrInvalidBudget
	}
}

func sortedMapEntries(m map[string]int64, limit int) []faripolicy.F5MapEntry[string, int64] {
	if len(m) == 0 || len(m) > limit {
		return make([]faripolicy.F5MapEntry[string, int64], 0)
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]faripolicy.F5MapEntry[string, int64], len(keys))
	for i, k := range keys {
		entries[i] = faripolicy.F5MapEntry[string, int64]{Key: k, Val: m[k]}
	}
	return entries
}

// Reserve places a ceiling hold for opID before starting an external operation.
func (l *BudgetLedger) Reserve(opID string, maxCost int64) error {
	return l.mutOp(opID, maxCost, func() (faripolicy.BudgetOutcome, error) {
		return faripolicy.TryBudgetLedgerReserve(l.state, opID, maxCost)
	})
}

// Settle finalizes a held reservation with actualCost (0 <= actualCost <= held)
// and returns any unused portion of the hold back to Available. When retained
// settled IDs reach MaxSettledOps, the oldest settled ID(s) are evicted in FIFO
// order only if settlement succeeds; cumulative Spent is always conserved.
func (l *BudgetLedger) Settle(opID string, actualCost int64) error {
	return l.mutOp(opID, actualCost, func() (faripolicy.BudgetOutcome, error) {
		return faripolicy.TryBudgetLedgerSettle(l.state, opID, actualCost)
	})
}

// Release cancels an active hold when an operation is proven unused.
func (l *BudgetLedger) Release(opID string) error {
	return l.mutOp(opID, 0, func() (faripolicy.BudgetOutcome, error) { return faripolicy.TryBudgetLedgerRelease(l.state, opID) })
}

func (l *BudgetLedger) mutOp(opID string, amount int64, fn func() (faripolicy.BudgetOutcome, error)) error {
	if l == nil {
		return ErrInvalidBudget
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	out, err := fn()
	return l.applyOutcome(opID, amount, out, err)
}

// Snapshot returns a defensive, JSON-serializable copy of the ledger state.
func (l *BudgetLedger) Snapshot() BudgetLedgerSnapshot {
	if l == nil {
		return BudgetLedgerSnapshot{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	holds := make(map[string]int64, len(l.state.Holds.Entries))
	for _, ent := range l.state.Holds.Entries {
		holds[ent.Key] = ent.Val
	}
	settled := make(map[string]int64, len(l.state.Settled.Entries))
	for _, ent := range l.state.Settled.Entries {
		settled[ent.Key] = ent.Val
	}
	maxSettled, _ := faripolicy.TryBudgetLedgerEffectiveMax(l.state)
	return BudgetLedgerSnapshot{
		Total: l.state.Total, Held: l.state.Held, Spent: l.state.Spent, Holds: holds,
		Settled: settled, SettledOrder: slices.Clone(l.state.SettledOrder), MaxSettledOps: int(maxSettled),
	}
}

// Restore atomically validates snap and replaces the ledger's state. If snap
// violates budget conservation, key validity, or capacity limits, Restore fails
// closed and leaves l unchanged.
func (l *BudgetLedger) Restore(snap BudgetLedgerSnapshot) error {
	if l == nil {
		return ErrInvalidBudget
	}
	orderCap := snap.SettledOrder
	if len(orderCap) > DefaultMaxSettledOps {
		orderCap = orderCap[:DefaultMaxSettledOps]
	}
	out, err := faripolicy.TryBudgetLedgerRestore(
		snap.Total, snap.Held, snap.Spent, int64(snap.MaxSettledOps),
		int64(len(snap.Holds)), int64(len(snap.Settled)), int64(len(snap.SettledOrder)),
		faripolicy.F5Map[string, int64]{Entries: sortedMapEntries(snap.Holds, DefaultMaxSettledOps)},
		faripolicy.F5Map[string, int64]{Entries: sortedMapEntries(snap.Settled, DefaultMaxSettledOps)},
		orderCap,
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidBudget, err)
	}
	if !out.Ok {
		switch out.Code {
		case "exists_held":
			return fmt.Errorf("%w: present in both holds and settled", ErrReservationExists)
		case "negative_totals":
			return fmt.Errorf("%w: negative total/spent/held in snapshot", ErrInvalidBudget)
		case "conservation":
			return fmt.Errorf("%w: conservation violated (total=%d spent=%d held=%d)", ErrInvalidBudget, snap.Total, snap.Spent, snap.Held)
		case "bad_max_settled":
			return fmt.Errorf("%w: max_settled_ops=%d", ErrInvalidBudget, snap.MaxSettledOps)
		case "holds_limit":
			return fmt.Errorf("%w: holds length %d exceeds limit %d", ErrInvalidBudget, len(snap.Holds), DefaultMaxSettledOps)
		case "settled_limit":
			return fmt.Errorf("%w: settled length %d exceeds max_settled_ops %d", ErrInvalidBudget, len(snap.Settled), out.DetailI64)
		case "holds_sum_mismatch":
			return fmt.Errorf("%w: holds sum %d != declared held %d", ErrInvalidBudget, out.DetailI64, snap.Held)
		default:
			return fmt.Errorf("%w: %s", ErrInvalidBudget, out.Code)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state = out.State
	return nil
}

func (l *BudgetLedger) readInt64(fn func() int64) int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return fn()
}

// SettledCount returns the number of settled operation IDs currently retained.
func (l *BudgetLedger) SettledCount() int {
	return int(l.readInt64(func() int64 { return int64(len(l.state.Settled.Entries)) }))
}

// MaxSettledOps returns the configured settled-op retention ceiling.
func (l *BudgetLedger) MaxSettledOps() int {
	return int(l.readInt64(func() int64 { v, _ := faripolicy.TryBudgetLedgerEffectiveMax(l.state); return v }))
}

// Held returns the sum of currently active reservations.
func (l *BudgetLedger) Held() int64 { return l.readInt64(func() int64 { return l.state.Held }) }

// Available returns the unspent, unheld budget capacity.
func (l *BudgetLedger) Available() int64 {
	return l.readInt64(func() int64 { v, _ := faripolicy.TryBudgetLedgerAvailable(l.state); return v })
}

// Total returns the total configured budget capacity.
func (l *BudgetLedger) Total() int64 { return l.readInt64(func() int64 { return l.state.Total }) }

// Spent returns the total settled expenditure.
func (l *BudgetLedger) Spent() int64 { return l.readInt64(func() int64 { return l.state.Spent }) }
