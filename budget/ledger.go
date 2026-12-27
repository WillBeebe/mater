package budget

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"

	"github.com/WillBeebe/mater/effect/faripolicy"
)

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
