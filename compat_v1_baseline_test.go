package mater_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/decision"
	"github.com/WillBeebe/mater/effect"
)

// Frozen local interface and struct mirrors for mater v1 baseline (mater.go,
// boundary.go, policy.go, decision/cache.go, effect/recovery.go). Bidirectional
// interface assignments fail if a method is removed, renamed, retyped, OR added.
// Bidirectional struct conversions fail if a field is removed, renamed, reordered,
// retyped, OR added.
type (
	compatUint8[T ~uint8]   struct{}
	compatString[T ~string] struct{}

	// Distinct non-comparable types ensure generic API pins catch I/O swaps
	// and forbid accidental comparable constraints on type parameters.
	compatIn          struct{ _ []byte }
	compatOut         struct{ _ []string }
	compatDecisionVal struct{ _ []byte }

	frozenClock interface {
		Now() time.Time
		After(time.Duration) <-chan time.Time
	}
	frozenReducer[I, O any] interface {
		Decide(I) (O, error)
	}
	frozenHost[I, O any] interface {
		Recover(context.Context, mater.Scope) (uint64, error)
		Next(context.Context, mater.Owner, mater.Limits) (mater.Snapshot[I], bool, error)
		Commit(context.Context, mater.Guard, O) (mater.Result, error)
		Release(context.Context, mater.Owner) error
	}
	frozenAda interface {
		Run(context.Context) error
		Signal()
		Drain(context.Context) error
		State() mater.LifecycleState
	}
	frozenDecisionStore[D any] interface {
		Decision(scope, version string, now time.Time) (D, bool, error)
		DeliveredDecision(scope, version string) (D, bool, error)
		EvidenceEpoch(subject, version string) (int64, error)
		RetryDecisionAttempt(subject string) error
		SaveDecision(scope, version, body string, until time.Time) error
	}

	frozenScope struct {
		Tenant, Application, Subject string
		Kind                         mater.Kind
	}
	frozenOwner struct {
		Scope mater.Scope
		Epoch uint64
	}
	frozenGuard struct {
		Owner            mater.Owner
		Revision         uint64
		Trigger, Version string
		Step             uint64
	}
	frozenLimits struct {
		MaxItems, MaxBytes            int
		PassTimeout, Reconcile, Yield time.Duration
		StaleRetries                  int
	}
	frozenSnapshot[I any] struct {
		Guard        mater.Guard
		Items, Bytes int
		Input        I
	}
	frozenResult struct {
		Status mater.Status
		More   bool
	}
	frozenOptions struct {
		Clock        mater.Clock
		OnTransition func(mater.LifecycleState)
	}
	frozenRequestKey struct {
		Scope      mater.Scope
		AuthSource string
		RequestID  string
	}
	frozenRequestBinding struct {
		Destination  string
		Conversation string
		Purpose      string
		BodyDigest   string
	}
	frozenDecisionKey struct {
		Scope   mater.Scope
		Trigger string
		Step    uint64
		Version string
	}
	frozenFence struct {
		OwnerEpoch     uint64
		Revision       uint64
		TaskGeneration uint64
	}
	frozenBudgetLedgerSnapshot struct {
		Total         int64            `json:"total"`
		Held          int64            `json:"held"`
		Spent         int64            `json:"spent"`
		Holds         map[string]int64 `json:"holds,omitempty"`
		Settled       map[string]int64 `json:"settled,omitempty"`
		SettledOrder  []string         `json:"settled_order,omitempty"`
		MaxSettledOps int              `json:"max_settled_ops,omitempty"`
	}
	frozenPurposeProof struct {
		Scope       mater.Scope
		Purpose     string
		InputDigest string
		ProofDigest string
	}
	frozenCheckpointExtension struct {
		IntentID         string
		ObservedIntentID string
		ExpectedHead     string
		NextHead         string
		ActualHead       string
	}
	frozenSpecialistSpec struct {
		Name         string
		Version      string
		Purpose      string
		OutputSchema string
		MaxCost      int64
	}
	frozenProfileManifest struct {
		Scope             mater.Scope
		ProfileVersion    string
		InputSchema       string
		OutputSchema      string
		Limits            mater.Limits
		PermittedEvidence []string
		PermittedOutputs  []string
		AllowedRights     []string
		Specialists       []mater.SpecialistSpec
	}
	frozenDecisionRequest[D any] struct {
		Scope, Version string
		Now            time.Time
		TTL            time.Duration
		Complete       func(ctx context.Context, attemptID string) (string, error)
		Validate       func(body string) error
		New            func(body string) D
		Retired        func(error) bool
		Hit            func(delivered bool)
		Advanced       func(from, to int64)
	}
	frozenEffectReplay struct {
		GateCurrent          bool
		DurableDeduplication bool
	}
)

const (
	_ int   = mater.DefaultMaxSettledOps
	_ int64 = mater.DefaultMaxSettledOps
)

// Compile-time surface pins for mater v1 baseline. Any signature, constant type,
// underlying kind, struct shape, or method set drift fails compilation here.
var (
	// Underlying types.
	_ compatUint8[mater.Kind]
	_ compatUint8[mater.Status]
	_ compatUint8[mater.LifecycleState]
	_ compatString[mater.RequestReplayVerdict]
	_ compatString[mater.CheckpointDisposition]
	_ compatString[effect.Lookup]
	_ compatString[effect.Disposition]

	// Typed constants.
	_ mater.Kind                  = mater.Projection
	_ mater.Kind                  = mater.Obligation
	_ mater.Status                = mater.Applied
	_ mater.Status                = mater.AlreadyApplied
	_ mater.Status                = mater.Stale
	_ mater.LifecycleState        = mater.StateIdle
	_ mater.LifecycleState        = mater.StateRecovering
	_ mater.LifecycleState        = mater.StateReady
	_ mater.LifecycleState        = mater.StateDraining
	_ mater.LifecycleState        = mater.StateStopped
	_ mater.RequestReplayVerdict  = mater.ReplayNew
	_ mater.RequestReplayVerdict  = mater.ReplayIdentical
	_ mater.RequestReplayVerdict  = mater.ReplayConflict
	_ mater.CheckpointDisposition = mater.RepairCheckpoint
	_ mater.CheckpointDisposition = mater.RetryExtension
	_ mater.CheckpointDisposition = mater.HoldDiverged
	_ mater.CheckpointDisposition = mater.QuarantineInvalid
	_ effect.Lookup               = effect.Applied
	_ effect.Lookup               = effect.Rejected
	_ effect.Lookup               = effect.Pending
	_ effect.Lookup               = effect.ProvenAbsent
	_ effect.Lookup               = effect.Uncertain
	_ effect.Disposition          = effect.RecordApplied
	_ effect.Disposition          = effect.RecordRejected
	_ effect.Disposition          = effect.Observe
	_ effect.Disposition          = effect.Hold
	_ effect.Disposition          = effect.RetrySame

	// Bidirectional interface method-set pins (distinct non-comparable I/O/D).
	_ frozenClock                            = (mater.Clock)(nil)
	_ mater.Clock                            = (frozenClock)(nil)
	_ frozenReducer[compatIn, compatOut]     = (mater.Reducer[compatIn, compatOut])(nil)
	_ mater.Reducer[compatIn, compatOut]     = (frozenReducer[compatIn, compatOut])(nil)
	_ frozenHost[compatIn, compatOut]        = (mater.Host[compatIn, compatOut])(nil)
	_ mater.Host[compatIn, compatOut]        = (frozenHost[compatIn, compatOut])(nil)
	_ frozenAda                              = (mater.Ada)(nil)
	_ mater.Ada                              = (frozenAda)(nil)
	_ frozenDecisionStore[compatDecisionVal] = (decision.Store[compatDecisionVal])(nil)
	_ decision.Store[compatDecisionVal]      = (frozenDecisionStore[compatDecisionVal])(nil)
	_ mater.Clock                            = (*compatClock)(nil)
	_ mater.Reducer[compatIn, compatOut]     = mater.ReducerFunc[compatIn, compatOut](nil)
	_ mater.Host[int, int]                   = (*compatHost)(nil)
	_ decision.Store[string]                 = (*compatDecisionStore)(nil)

	// Bidirectional struct field/type/order pins.
	_ = mater.Scope(frozenScope{})
	_ = frozenScope(mater.Scope{})
	_ = mater.Owner(frozenOwner{})
	_ = frozenOwner(mater.Owner{})
	_ = mater.Guard(frozenGuard{})
	_ = frozenGuard(mater.Guard{})
	_ = mater.Limits(frozenLimits{})
	_ = frozenLimits(mater.Limits{})
	_ = mater.Snapshot[compatIn](frozenSnapshot[compatIn]{})
	_ = frozenSnapshot[compatIn](mater.Snapshot[compatIn]{})
	_ = mater.Result(frozenResult{})
	_ = frozenResult(mater.Result{})
	_ = mater.Options(frozenOptions{})
	_ = frozenOptions(mater.Options{})
	_ = mater.RequestKey(frozenRequestKey{})
	_ = frozenRequestKey(mater.RequestKey{})
	_ = mater.RequestBinding(frozenRequestBinding{})
	_ = frozenRequestBinding(mater.RequestBinding{})
	_ = mater.DecisionKey(frozenDecisionKey{})
	_ = frozenDecisionKey(mater.DecisionKey{})
	_ = mater.Fence(frozenFence{})
	_ = frozenFence(mater.Fence{})
	_ = mater.BudgetLedgerSnapshot(frozenBudgetLedgerSnapshot{})
	_ = frozenBudgetLedgerSnapshot(mater.BudgetLedgerSnapshot{})
	_ = mater.PurposeProof(frozenPurposeProof{})
	_ = frozenPurposeProof(mater.PurposeProof{})
	_ = mater.CheckpointExtension(frozenCheckpointExtension{})
	_ = frozenCheckpointExtension(mater.CheckpointExtension{})
	_ = mater.SpecialistSpec(frozenSpecialistSpec{})
	_ = frozenSpecialistSpec(mater.SpecialistSpec{})
	_ = mater.ProfileManifest(frozenProfileManifest{})
	_ = frozenProfileManifest(mater.ProfileManifest{})
	_ = decision.Request[compatDecisionVal](frozenDecisionRequest[compatDecisionVal]{})
	_ = frozenDecisionRequest[compatDecisionVal](decision.Request[compatDecisionVal]{})
	_ = effect.Replay(frozenEffectReplay{})
	_ = frozenEffectReplay(effect.Replay{})

	// Explicit field-type pins for optional callback fields.
	_ func(mater.LifecycleState) = mater.Options{}.OnTransition
	_ func(error) bool           = decision.Request[compatDecisionVal]{}.Retired
	_ func(bool)                 = decision.Request[compatDecisionVal]{}.Hit
	_ func(int64, int64)         = decision.Request[compatDecisionVal]{}.Advanced

	// Concrete and interface method-expression pins.
	_ func(mater.Kind) string                                                   = mater.Kind.String
	_ func(mater.Scope) error                                                   = mater.Scope.Validate
	_ func(mater.Limits) error                                                  = mater.Limits.Validate
	_ func(mater.LifecycleState) string                                         = mater.LifecycleState.String
	_ func(mater.ReducerFunc[compatIn, compatOut], compatIn) (compatOut, error) = mater.ReducerFunc[compatIn, compatOut].Decide
	_ func(compatIn) (compatOut, error)                                         = (mater.ReducerFunc[compatIn, compatOut])(nil)
	_ func(mater.Ada, context.Context) error                                    = mater.Ada.Run
	_ func(mater.Ada)                                                           = mater.Ada.Signal
	_ func(mater.Ada, context.Context) error                                    = mater.Ada.Drain
	_ func(mater.Ada) mater.LifecycleState                                      = mater.Ada.State

	_ func(mater.RequestKey) error                                = mater.RequestKey.Validate
	_ func(mater.RequestKey) string                               = mater.RequestKey.Digest
	_ func(mater.RequestBinding) error                            = mater.RequestBinding.Validate
	_ func(mater.RequestBinding) string                           = mater.RequestBinding.Digest
	_ func(mater.DecisionKey) error                               = mater.DecisionKey.Validate
	_ func(mater.DecisionKey) string                              = mater.DecisionKey.Digest
	_ func(*mater.BudgetLedger, string, int64) error              = (*mater.BudgetLedger).Reserve
	_ func(*mater.BudgetLedger, string, int64) error              = (*mater.BudgetLedger).Settle
	_ func(*mater.BudgetLedger, string) error                     = (*mater.BudgetLedger).Release
	_ func(*mater.BudgetLedger) mater.BudgetLedgerSnapshot        = (*mater.BudgetLedger).Snapshot
	_ func(*mater.BudgetLedger, mater.BudgetLedgerSnapshot) error = (*mater.BudgetLedger).Restore
	_ func(*mater.BudgetLedger) int                               = (*mater.BudgetLedger).SettledCount
	_ func(*mater.BudgetLedger) int                               = (*mater.BudgetLedger).MaxSettledOps
	_ func(*mater.BudgetLedger) int64                             = (*mater.BudgetLedger).Held
	_ func(*mater.BudgetLedger) int64                             = (*mater.BudgetLedger).Available
	_ func(*mater.BudgetLedger) int64                             = (*mater.BudgetLedger).Total
	_ func(*mater.BudgetLedger) int64                             = (*mater.BudgetLedger).Spent

	_ func(*mater.WindowGate, string) error = (*mater.WindowGate).RecordPreview
	_ func(*mater.WindowGate, string) error = (*mater.WindowGate).RecordFinal
	_ func(*mater.WindowGate) error         = (*mater.WindowGate).TryApply
	_ func(*mater.WindowGate) bool          = (*mater.WindowGate).RawTracksRetained

	// Constructors and exported functions (distinct non-comparable I/O).
	_ func(mater.Scope, mater.Host[compatIn, compatOut], func(compatIn) (compatOut, error), mater.Limits) (mater.Ada, error)                 = mater.New[compatIn, compatOut]
	_ func(mater.Scope, mater.Host[compatIn, compatOut], func(compatIn) (compatOut, error), mater.Limits, mater.Options) (mater.Ada, error)  = mater.NewWithOptions[compatIn, compatOut]
	_ func(mater.Scope, mater.Host[compatIn, compatOut], mater.Reducer[compatIn, compatOut], mater.Limits, mater.Options) (mater.Ada, error) = mater.NewWithReducer[compatIn, compatOut]

	_ func(string, ...string) string                                               = mater.TupleDigest
	_ func(*mater.RequestBinding, mater.RequestBinding) mater.RequestReplayVerdict = mater.CheckRequestReplay
	_ func(mater.Guard) mater.DecisionKey                                          = mater.DecisionKeyFromGuard
	_ func(string, string) string                                                  = mater.OperationID
	_ func(mater.Guard, uint64) mater.Fence                                        = mater.FenceFromGuard
	_ func(mater.Fence, mater.Fence) error                                         = mater.ValidateFence
	_ func(int64) (*mater.BudgetLedger, error)                                     = mater.NewBudgetLedger
	_ func(int64, int) (*mater.BudgetLedger, error)                                = mater.NewBoundedBudgetLedger
	_ func(mater.BudgetLedgerSnapshot) (*mater.BudgetLedger, error)                = mater.RestoreBudgetLedger

	_ func(string, string) error                                  = mater.CheckWitnessSeparation
	_ func(string, string, func(string) string) error             = mater.CheckWitnessSeparationWithNormalizer
	_ func(...string) (*mater.WindowGate, error)                  = mater.NewWindowGate
	_ func(mater.Scope, string, string) mater.PurposeProof        = mater.NewPurposeProof
	_ func(mater.PurposeProof, mater.PurposeProof) error          = mater.VerifyPurpose
	_ func(mater.CheckpointDisposition) bool                      = mater.IsValidCheckpointDisposition
	_ func(mater.CheckpointExtension) mater.CheckpointDisposition = mater.ClassifyCheckpointRepair
	_ func(mater.CheckpointExtension) error                       = mater.VerifyCheckpointRepair
	_ func(mater.ProfileManifest) error                           = mater.ValidateManifest
	_ func([]string, []string) []string                           = mater.NarrowGrant

	_ func(...string) string                                                                                                   = decision.Version
	_ func(context.Context, decision.Store[compatDecisionVal], decision.Request[compatDecisionVal]) (compatDecisionVal, error) = decision.Cached[compatDecisionVal]

	_ func(effect.Lookup, effect.Replay) effect.Disposition = effect.Recover

	_ = compatPinGenericSurface[compatIn, compatOut, compatDecisionVal]
)

// compatPinGenericSurface is a compile-only generic consumer parameterized over
// unconstrained [I, O, D any] using frozen interface/struct mirrors and all three
// Ada constructors, ensuring I/O swaps or added constraints fail compilation.
func compatPinGenericSurface[I, O, D any]() {
	var (
		_ frozenReducer[I, O]     = (mater.Reducer[I, O])(nil)
		_ mater.Reducer[I, O]     = (frozenReducer[I, O])(nil)
		_ frozenHost[I, O]        = (mater.Host[I, O])(nil)
		_ mater.Host[I, O]        = (frozenHost[I, O])(nil)
		_ frozenAda               = (mater.Ada)(nil)
		_ mater.Ada               = (frozenAda)(nil)
		_ frozenDecisionStore[D]  = (decision.Store[D])(nil)
		_ decision.Store[D]       = (frozenDecisionStore[D])(nil)
		_ frozenReducer[I, O]     = mater.ReducerFunc[I, O](nil)
		_ func(I) (O, error)      = (mater.ReducerFunc[I, O])(nil)
		_ mater.ReducerFunc[I, O] = (func(I) (O, error))(nil)

		_ func(mater.ReducerFunc[I, O], I) (O, error)                                                              = mater.ReducerFunc[I, O].Decide
		_ func(mater.Scope, mater.Host[I, O], func(I) (O, error), mater.Limits) (mater.Ada, error)                 = mater.New[I, O]
		_ func(mater.Scope, mater.Host[I, O], func(I) (O, error), mater.Limits, mater.Options) (mater.Ada, error)  = mater.NewWithOptions[I, O]
		_ func(mater.Scope, mater.Host[I, O], mater.Reducer[I, O], mater.Limits, mater.Options) (mater.Ada, error) = mater.NewWithReducer[I, O]
		_ func(context.Context, decision.Store[D], decision.Request[D]) (D, error)                                 = decision.Cached[D]
	)
	_ = mater.Snapshot[I](frozenSnapshot[I]{})
	_ = frozenSnapshot[I](mater.Snapshot[I]{})
	_ = decision.Request[D](frozenDecisionRequest[D]{})
	_ = frozenDecisionRequest[D](decision.Request[D]{})

	var (
		s     mater.Scope
		h     frozenHost[I, O]
		fn    func(I) (O, error)
		red   frozenReducer[I, O]
		lim   mater.Limits
		opts  mater.Options
		a     frozenAda
		store frozenDecisionStore[D]
		req   decision.Request[D]
		got   D
		err   error
	)
	a, err = mater.New[I, O](s, h, fn, lim)
	a, err = mater.NewWithOptions[I, O](s, h, fn, lim, opts)
	a, err = mater.NewWithReducer[I, O](s, h, red, lim, opts)
	got, err = decision.Cached[D](context.Background(), store, req)
	_, _, _ = a, got, err
}

func TestCompatV1PublicSurfaceAndSentinels(t *testing.T) {
	t.Run("mater_types_and_constructors", func(t *testing.T) {
		if mater.Projection != 1 || mater.Obligation != 2 {
			t.Fatalf("Kind constants changed: Projection=%d Obligation=%d", mater.Projection, mater.Obligation)
		}
		if mater.Projection.String() != "projection" || mater.Obligation.String() != "obligation" || mater.Kind(0).String() != "Kind(0)" || mater.Kind(99).String() != "Kind(99)" {
			t.Fatalf("Kind.String drift: proj=%q oblig=%q zero=%q unknown=%q",
				mater.Projection.String(), mater.Obligation.String(), mater.Kind(0).String(), mater.Kind(99).String())
		}
		if mater.Applied != 1 || mater.AlreadyApplied != 2 || mater.Stale != 3 {
			t.Fatalf("Status constants changed: %d %d %d", mater.Applied, mater.AlreadyApplied, mater.Stale)
		}
		if mater.StateIdle != 0 || mater.StateRecovering != 1 || mater.StateReady != 2 || mater.StateDraining != 3 || mater.StateStopped != 4 {
			t.Fatalf("LifecycleState constants changed: %d %d %d %d %d",
				mater.StateIdle, mater.StateRecovering, mater.StateReady, mater.StateDraining, mater.StateStopped)
		}
		wantStates := map[mater.LifecycleState]string{
			mater.StateIdle:          "idle",
			mater.StateRecovering:    "recovering",
			mater.StateReady:         "ready",
			mater.StateDraining:      "draining",
			mater.StateStopped:       "stopped",
			mater.LifecycleState(99): "LifecycleState(99)",
		}
		for st, want := range wantStates {
			if got := st.String(); got != want {
				t.Fatalf("LifecycleState(%d).String() = %q, want %q", st, got, want)
			}
		}

		s := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
		if err := s.Validate(); err != nil {
			t.Fatalf("valid Scope rejected: %v", err)
		}
		if err := (mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: 0}).Validate(); err == nil {
			t.Fatal("invalid Kind=0 Scope accepted")
		}
		lim := mater.Limits{MaxItems: 8, MaxBytes: 64, PassTimeout: time.Second, Reconcile: time.Second, Yield: time.Millisecond, StaleRetries: 0}
		if err := lim.Validate(); err != nil {
			t.Fatalf("valid Limits with StaleRetries=0 rejected: %v", err)
		}
		badLim := lim
		badLim.StaleRetries = -1
		if err := badLim.Validate(); err == nil {
			t.Fatal("negative StaleRetries accepted")
		}

		h := &compatHost{ready: false}
		if _, err := mater.New[int, int](s, nil, func(x int) (int, error) { return x, nil }, lim); err == nil {
			t.Fatal("New accepted nil host")
		}
		if _, err := mater.New[int, int](s, h, nil, lim); err == nil {
			t.Fatal("New accepted nil decide")
		}
		if _, err := mater.NewWithReducer[int, int](s, h, nil, lim, mater.Options{}); err == nil {
			t.Fatal("NewWithReducer accepted nil reducer")
		}
		rf := mater.ReducerFunc[int, int](func(x int) (int, error) { return x + 1, nil })
		if got, err := rf.Decide(41); err != nil || got != 42 {
			t.Fatalf("ReducerFunc.Decide(41) = (%d, %v), want (42, nil)", got, err)
		}
		var transitions []mater.LifecycleState
		ada, err := mater.NewWithReducer(s, h, rf, lim, mater.Options{
			OnTransition: func(st mater.LifecycleState) { transitions = append(transitions, st) },
		})
		if err != nil || ada.State() != mater.StateIdle {
			t.Fatalf("NewWithReducer failed: ada=%v err=%v", ada, err)
		}
		ada.Signal()
		if err := ada.Drain(t.Context()); err == nil || ada.State() != mater.StateIdle {
			t.Fatalf("Drain before Run: err=%v state=%v", err, ada.State())
		}
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := ada.Run(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run err=%v, want context.Canceled", err)
		}
		if !slices.Equal(transitions, []mater.LifecycleState{mater.StateStopped}) {
			t.Fatalf("OnTransition = %v, want [stopped]", transitions)
		}

		// Pin exact exported method counts on concrete types (receiver kind included).
		for name, gotWant := range map[string][2]int{
			"Kind":           {reflect.TypeFor[mater.Kind]().NumMethod(), 1},
			"Scope":          {reflect.TypeFor[mater.Scope]().NumMethod(), 1},
			"Limits":         {reflect.TypeFor[mater.Limits]().NumMethod(), 1},
			"LifecycleState": {reflect.TypeFor[mater.LifecycleState]().NumMethod(), 1},
			"ReducerFunc":    {reflect.TypeFor[mater.ReducerFunc[compatIn, compatOut]]().NumMethod(), 1},
			"RequestKey":     {reflect.TypeFor[mater.RequestKey]().NumMethod(), 2},
			"RequestBinding": {reflect.TypeFor[mater.RequestBinding]().NumMethod(), 2},
			"DecisionKey":    {reflect.TypeFor[mater.DecisionKey]().NumMethod(), 2},
			"BudgetLedger":   {reflect.TypeFor[mater.BudgetLedger]().NumMethod(), 0},
			"*BudgetLedger":  {reflect.TypeFor[*mater.BudgetLedger]().NumMethod(), 11},
			"WindowGate":     {reflect.TypeFor[mater.WindowGate]().NumMethod(), 0},
			"*WindowGate":    {reflect.TypeFor[*mater.WindowGate]().NumMethod(), 4},
		} {
			if gotWant[0] != gotWant[1] {
				t.Fatalf("%s exported method count = %d, want %d", name, gotWant[0], gotWant[1])
			}
		}

		// Pin exact JSON struct tags on BudgetLedgerSnapshot (struct conversion ignores tags).
		snapT := reflect.TypeOf(mater.BudgetLedgerSnapshot{})
		wantTags := [][2]string{
			{"Total", "total"},
			{"Held", "held"},
			{"Spent", "spent"},
			{"Holds", "holds,omitempty"},
			{"Settled", "settled,omitempty"},
			{"SettledOrder", "settled_order,omitempty"},
			{"MaxSettledOps", "max_settled_ops,omitempty"},
		}
		for i, wt := range wantTags {
			f := snapT.Field(i)
			if f.Name != wt[0] || f.Tag.Get("json") != wt[1] {
				t.Fatalf("BudgetLedgerSnapshot field %d = (%s, json:%q), want (%s, json:%q)", i, f.Name, f.Tag.Get("json"), wt[0], wt[1])
			}
		}
	})

	t.Run("sentinel_errors_distinct_and_errors_is", func(t *testing.T) {
		sentinels := []error{
			mater.ErrInvalidFence,
			mater.ErrStaleFence,
			mater.ErrInvalidBudget,
			mater.ErrInsufficientBudget,
			mater.ErrReservationExists,
			mater.ErrReservationMissing,
			mater.ErrBudgetOverrun,
			mater.ErrWitnessSeparation,
			mater.ErrWindowIncomplete,
			mater.ErrPurposeMismatch,
			mater.ErrCheckpointInvalid,
			mater.ErrExtensionNotApplied,
			mater.ErrCheckpointMismatch,
			mater.ErrCheckpointIntentMatch,
			mater.ErrInvalidProfileManifest,
		}
		for i, a := range sentinels {
			if a == nil {
				t.Fatalf("sentinel[%d] is nil", i)
			}
			for j, b := range sentinels {
				if (i == j) != errors.Is(a, b) {
					t.Fatalf("errors.Is(sentinels[%d]=%v, sentinels[%d]=%v) = %v, want %v", i, a, j, b, errors.Is(a, b), i == j)
				}
			}
		}
		if mater.DefaultMaxSettledOps != 4096 {
			t.Fatalf("DefaultMaxSettledOps = %d, want 4096", mater.DefaultMaxSettledOps)
		}
	})

	t.Run("boundary_nil_empty_and_fences", func(t *testing.T) {
		if mater.ReplayNew != "new" || mater.ReplayIdentical != "identical" || mater.ReplayConflict != "conflict" {
			t.Fatalf("Replay verdicts changed: %q %q %q", mater.ReplayNew, mater.ReplayIdentical, mater.ReplayConflict)
		}

		// TupleDigest treats nil and empty variadic slice identically, distinct from a single empty field.
		if mater.TupleDigest("op/v1") != mater.TupleDigest("op/v1", nil...) ||
			mater.TupleDigest("op/v1") != mater.TupleDigest("op/v1", []string{}...) ||
			mater.TupleDigest("op/v1") == mater.TupleDigest("op/v1", "") {
			t.Fatal("TupleDigest nil/empty semantics violated")
		}
		validScope := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
		if err := (mater.RequestKey{Scope: validScope, AuthSource: "", RequestID: "r1"}).Validate(); err == nil {
			t.Fatal("RequestKey with empty AuthSource accepted")
		}
		validBinding := mater.RequestBinding{Destination: "d", Conversation: "c", Purpose: "p", BodyDigest: "h"}
		if err := (mater.RequestBinding{}).Validate(); err == nil {
			t.Fatal("empty RequestBinding accepted")
		}
		partialBinding := mater.RequestBinding{Destination: " ", Conversation: "c", Purpose: "p", BodyDigest: "h"}
		if err := partialBinding.Validate(); err == nil {
			t.Fatal("RequestBinding with blank Destination accepted by Validate")
		}
		if got := mater.CheckRequestReplay(nil, mater.RequestBinding{}); got != mater.ReplayConflict {
			t.Fatalf("CheckRequestReplay(nil, empty) = %q, want conflict", got)
		}
		if got := mater.CheckRequestReplay(nil, mater.RequestBinding{Destination: "   ", Conversation: "\t"}); got != mater.ReplayConflict {
			t.Fatalf("CheckRequestReplay(nil, all-whitespace) = %q, want conflict", got)
		}
		if got := mater.CheckRequestReplay(&mater.RequestBinding{}, validBinding); got != mater.ReplayConflict {
			t.Fatalf("CheckRequestReplay(empty existing, valid) = %q, want conflict", got)
		}
		// CheckRequestReplay only rejects all-blank bindings (Validate enforces all four fields).
		if got := mater.CheckRequestReplay(nil, partialBinding); got != mater.ReplayNew {
			t.Fatalf("CheckRequestReplay(nil, partial) = %q, want new", got)
		}

		emptyLedger, err := mater.NewBudgetLedger(100)
		if err != nil {
			t.Fatal(err)
		}
		if snap := emptyLedger.Snapshot(); snap.Holds == nil || len(snap.Holds) != 0 || snap.Settled == nil || len(snap.Settled) != 0 || len(snap.SettledOrder) != 0 {
			t.Fatalf("empty BudgetLedger.Snapshot map/slice shape drifted: %#v", snap)
		}

		var nilLedger *mater.BudgetLedger
		if err := nilLedger.Reserve("op-1", 1); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("nil Ledger.Reserve err=%v, want ErrInvalidBudget", err)
		}
		if err := nilLedger.Settle("op-1", 1); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("nil Ledger.Settle err=%v, want ErrInvalidBudget", err)
		}
		if err := nilLedger.Release("op-1"); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("nil Ledger.Release err=%v, want ErrInvalidBudget", err)
		}
		if err := nilLedger.Restore(mater.BudgetLedgerSnapshot{Total: 1}); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("nil Ledger.Restore err=%v, want ErrInvalidBudget", err)
		}
		if snap := nilLedger.Snapshot(); snap.Total != 0 || snap.Holds != nil || snap.Settled != nil || snap.SettledOrder != nil {
			t.Fatalf("nil Ledger.Snapshot = %+v, want zero", snap)
		}
		if nilLedger.SettledCount() != 0 || nilLedger.MaxSettledOps() != 0 || nilLedger.Held() != 0 || nilLedger.Available() != 0 || nilLedger.Total() != 0 || nilLedger.Spent() != 0 {
			t.Fatal("nil Ledger getters returned nonzero")
		}

		g := mater.Guard{
			Owner:    mater.Owner{Scope: mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}, Epoch: 3},
			Revision: 7,
			Trigger:  "trig-1",
			Version:  "ver-1",
			Step:     2,
		}
		f := mater.FenceFromGuard(g, 5)
		if f != (mater.Fence{OwnerEpoch: 3, Revision: 7, TaskGeneration: 5}) {
			t.Fatalf("FenceFromGuard = %+v", f)
		}
		if err := mater.ValidateFence(f, f); err != nil {
			t.Fatalf("ValidateFence matching failed: %v", err)
		}
		if err := mater.ValidateFence(f, mater.Fence{OwnerEpoch: 0, Revision: 7, TaskGeneration: 5}); !errors.Is(err, mater.ErrInvalidFence) {
			t.Fatalf("zero epoch fence err=%v, want ErrInvalidFence", err)
		}
		if err := mater.ValidateFence(f, mater.Fence{OwnerEpoch: 2, Revision: 7, TaskGeneration: 5}); !errors.Is(err, mater.ErrStaleFence) {
			t.Fatalf("stale epoch fence err=%v, want ErrStaleFence", err)
		}
	})

	t.Run("policy_surfaces_nil_empty_and_zero_values", func(t *testing.T) {
		if err := mater.CheckWitnessSeparation("alpha", "beta"); err != nil {
			t.Fatalf("distinct families rejected: %v", err)
		}
		if err := mater.CheckWitnessSeparation("Alpha", "alpha"); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("same family err=%v, want ErrWitnessSeparation", err)
		}
		if err := mater.CheckWitnessSeparationWithNormalizer("alpha", "beta", nil); err != nil {
			t.Fatalf("nil normalizer rejected distinct families: %v", err)
		}
		if err := mater.CheckWitnessSeparationWithNormalizer("   ", "beta", func(string) string { return "alpha" }); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("blank raw with fallback normalizer err=%v, want ErrWitnessSeparation", err)
		}
		if err := mater.CheckWitnessSeparationWithNormalizer("alpha", "beta", func(string) string { return "" }); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("empty normalized family err=%v, want ErrWitnessSeparation", err)
		}
		if _, err := mater.NewWindowGate(); !errors.Is(err, mater.ErrWindowIncomplete) {
			t.Fatalf("NewWindowGate() err=%v, want ErrWindowIncomplete", err)
		}
		if _, err := mater.NewWindowGate([]string{}...); !errors.Is(err, mater.ErrWindowIncomplete) {
			t.Fatalf("NewWindowGate([]string{}...) err=%v, want ErrWindowIncomplete", err)
		}

		var nilGate *mater.WindowGate
		var zeroGate mater.WindowGate
		for name, gate := range map[string]*mater.WindowGate{"nil": nilGate, "zero": &zeroGate} {
			if gate.RawTracksRetained() {
				t.Fatalf("%s WindowGate reported RawTracksRetained=true", name)
			}
			if err := gate.RecordPreview("t"); !errors.Is(err, mater.ErrWindowIncomplete) {
				t.Fatalf("%s WindowGate.RecordPreview err=%v, want ErrWindowIncomplete", name, err)
			}
			if err := gate.RecordFinal("t"); !errors.Is(err, mater.ErrWindowIncomplete) {
				t.Fatalf("%s WindowGate.RecordFinal err=%v, want ErrWindowIncomplete", name, err)
			}
			if err := gate.TryApply(); !errors.Is(err, mater.ErrWindowIncomplete) {
				t.Fatalf("%s WindowGate.TryApply err=%v, want ErrWindowIncomplete", name, err)
			}
		}

		wg, err := mater.NewWindowGate("audio")
		if err != nil {
			t.Fatal(err)
		}
		if err := wg.RecordPreview("audio"); err != nil {
			t.Fatal(err)
		}
		if err := wg.TryApply(); !errors.Is(err, mater.ErrWindowIncomplete) {
			t.Fatalf("preview-only gate allowed TryApply: %v", err)
		}
		if err := wg.RecordFinal("audio"); err != nil {
			t.Fatal(err)
		}
		if err := wg.TryApply(); err != nil || !wg.RawTracksRetained() {
			t.Fatalf("finalized gate failed: err=%v retained=%v", err, wg.RawTracksRetained())
		}

		s := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
		pp := mater.NewPurposeProof(s, "check", "sha256:in")
		if err := mater.VerifyPurpose(pp, pp); err != nil {
			t.Fatalf("VerifyPurpose matching failed: %v", err)
		}
		if err := mater.VerifyPurpose(mater.PurposeProof{Scope: mater.Scope{Tenant: "demo"}, Purpose: "check", InputDigest: "x", ProofDigest: "y"}, pp); !errors.Is(err, mater.ErrPurposeMismatch) {
			t.Fatalf("partial scope in VerifyPurpose err=%v, want ErrPurposeMismatch", err)
		}

		if mater.RepairCheckpoint != "repair_checkpoint" || mater.RetryExtension != "retry_extension" ||
			mater.HoldDiverged != "hold_diverged" || mater.QuarantineInvalid != "quarantine_invalid" {
			t.Fatal("CheckpointDisposition constants drifted")
		}
		ext := mater.CheckpointExtension{IntentID: "i1", ObservedIntentID: "i1", ExpectedHead: "h1", NextHead: "h2", ActualHead: "h2"}
		if got := mater.ClassifyCheckpointRepair(ext); got != mater.RepairCheckpoint || !mater.IsValidCheckpointDisposition(got) {
			t.Fatalf("ClassifyCheckpointRepair = %q", got)
		}
		if err := mater.VerifyCheckpointRepair(ext); err != nil {
			t.Fatalf("VerifyCheckpointRepair valid failed: %v", err)
		}
		extMissing := ext
		extMissing.ActualHead = ext.ExpectedHead
		if err := mater.VerifyCheckpointRepair(extMissing); !errors.Is(err, mater.ErrExtensionNotApplied) {
			t.Fatalf("not applied err=%v, want ErrExtensionNotApplied", err)
		}
		extDiv := ext
		extDiv.ActualHead = "h99"
		if err := mater.VerifyCheckpointRepair(extDiv); !errors.Is(err, mater.ErrCheckpointMismatch) {
			t.Fatalf("diverged err=%v, want ErrCheckpointMismatch", err)
		}
		extIntent := ext
		extIntent.ObservedIntentID = "i2"
		if err := mater.VerifyCheckpointRepair(extIntent); !errors.Is(err, mater.ErrCheckpointIntentMatch) {
			t.Fatalf("intent mismatch err=%v, want ErrCheckpointIntentMatch", err)
		}
		extInv := ext
		extInv.IntentID = ""
		if err := mater.VerifyCheckpointRepair(extInv); !errors.Is(err, mater.ErrCheckpointInvalid) {
			t.Fatalf("invalid ext err=%v, want ErrCheckpointInvalid", err)
		}

		man := mater.ProfileManifest{
			Scope:             s,
			ProfileVersion:    "v1",
			InputSchema:       "in_v1",
			Limits:            mater.Limits{MaxItems: 8, MaxBytes: 64, PassTimeout: time.Second, Reconcile: time.Second, Yield: time.Millisecond},
			PermittedEvidence: []string{"alpha"},
			PermittedOutputs:  []string{"result_v1"},
			AllowedRights:     []string{"review"},
			Specialists:       []mater.SpecialistSpec{{Name: "check", Version: "1", Purpose: "check", OutputSchema: "request_v1", MaxCost: 1}},
		}
		if err := mater.ValidateManifest(man); err != nil {
			t.Fatalf("valid manifest with PermittedOutputs rejected: %v", err)
		}
		badMan := man
		badMan.Limits = mater.Limits{}
		if err := mater.ValidateManifest(badMan); !errors.Is(err, mater.ErrInvalidProfileManifest) {
			t.Fatalf("zero-limits manifest err=%v, want ErrInvalidProfileManifest", err)
		}
		if got := mater.NarrowGrant([]string{"a"}, nil); got != nil {
			t.Fatalf("NarrowGrant with nil current = %#v, want nil", got)
		}
		if got := mater.NarrowGrant(nil, []string{"a"}); got != nil {
			t.Fatalf("NarrowGrant with nil admitted = %#v, want nil", got)
		}
		if got := mater.NarrowGrant([]string{}, []string{"a"}); got != nil {
			t.Fatalf("NarrowGrant with empty admitted = %#v, want nil", got)
		}
		if got := mater.NarrowGrant([]string{"b", "a", "b"}, []string{"a", "c"}); !slices.Equal(got, []string{"a"}) {
			t.Fatalf("NarrowGrant intersection = %v, want [a]", got)
		}
	})

	t.Run("decision_and_effect_surfaces", func(t *testing.T) {
		// decision.Version preserves nil vs non-nil empty slice distinction.
		if decision.Version() == decision.Version([]string{}...) {
			t.Fatal("decision.Version collapsed nil and empty slice")
		}
		st := &compatDecisionStore{}
		now := time.Unix(1000, 0)
		req := decision.Request[string]{
			Scope:    "demo/reviewer",
			Version:  decision.Version("demo", "reviewer", "1"),
			Now:      now,
			TTL:      time.Minute,
			Complete: func(context.Context, string) (string, error) { return "ok", nil },
			Validate: func(s string) error {
				if s != "ok" {
					return errors.New("bad")
				}
				return nil
			},
			New: func(s string) string { return s },
		}
		got, err := decision.Cached(t.Context(), st, req)
		if err != nil || got != "ok" || st.saves != 1 {
			t.Fatalf("decision.Cached miss = (%q, %v, saves=%d)", got, err, st.saves)
		}
		var hitDelivered []bool
		req.Hit = func(d bool) { hitDelivered = append(hitDelivered, d) }
		got, err = decision.Cached(t.Context(), st, req)
		if err != nil || got != "ok" || !slices.Equal(hitDelivered, []bool{false}) {
			t.Fatalf("decision.Cached live hit = (%q, %v, hits=%v)", got, err, hitDelivered)
		}
		st.delivered = true
		req.Now = now.Add(2 * time.Minute)
		got, err = decision.Cached(t.Context(), st, req)
		if err != nil || got != "ok" || !slices.Equal(hitDelivered, []bool{false, true}) {
			t.Fatalf("decision.Cached delivered hit = (%q, %v, hits=%v)", got, err, hitDelivered)
		}
		badReq := req
		badReq.Version = decision.Version("demo", "incomplete")
		badReq.Validate = nil
		if _, err := decision.Cached(t.Context(), &compatDecisionStore{}, badReq); err == nil {
			t.Fatal("decision.Cached accepted nil Validate")
		}
		errRet := errors.New("retired")
		var advanced [][2]int64
		retCalls := 0
		retReq := decision.Request[string]{
			Scope:   "demo/reviewer",
			Version: decision.Version("demo", "retry"),
			Now:     now,
			TTL:     time.Minute,
			Complete: func(context.Context, string) (string, error) {
				retCalls++
				if retCalls == 1 {
					return "", errRet
				}
				return "ok", nil
			},
			Validate: func(string) error { return nil },
			New:      func(s string) string { return s },
			Retired:  func(err error) bool { return errors.Is(err, errRet) },
			Advanced: func(from, to int64) { advanced = append(advanced, [2]int64{from, to}) },
		}
		if got, err := decision.Cached(t.Context(), &compatDecisionStore{}, retReq); err != nil || got != "ok" || retCalls != 2 || !slices.Equal(advanced, [][2]int64{{1, 2}}) {
			t.Fatalf("decision.Cached retired retry = (%q, %v, calls=%d, advanced=%v)", got, err, retCalls, advanced)
		}

		// effect.Recover constants and all 20 (Lookup, Replay) outcomes + unknown fail-closed.
		if effect.Applied != "applied" || effect.Rejected != "rejected" || effect.Pending != "pending" ||
			effect.ProvenAbsent != "proven_absent" || effect.Uncertain != "uncertain" {
			t.Fatal("effect.Lookup constants drifted")
		}
		if effect.RecordApplied != "record_applied" || effect.RecordRejected != "record_rejected" ||
			effect.Observe != "observe" || effect.Hold != "hold" || effect.RetrySame != "retry_same" {
			t.Fatal("effect.Disposition constants drifted")
		}
		for _, gate := range []bool{false, true} {
			for _, dedup := range []bool{false, true} {
				rep := effect.Replay{GateCurrent: gate, DurableDeduplication: dedup}
				wantAbsent := effect.Hold
				if gate {
					wantAbsent = effect.RetrySame
				}
				wantUncertain := effect.Hold
				if gate && dedup {
					wantUncertain = effect.RetrySame
				}
				for _, tc := range []struct {
					lookup effect.Lookup
					want   effect.Disposition
				}{
					{effect.Applied, effect.RecordApplied},
					{effect.Rejected, effect.RecordRejected},
					{effect.Pending, effect.Observe},
					{effect.ProvenAbsent, wantAbsent},
					{effect.Uncertain, wantUncertain},
					{"", effect.Hold},
					{"timeout", effect.Hold},
				} {
					if got := effect.Recover(tc.lookup, rep); got != tc.want {
						t.Fatalf("Recover(%q, %+v) = %q, want %q", tc.lookup, rep, got, tc.want)
					}
				}
			}
		}
	})
}

func TestCompatV1BudgetLedgerFixtures(t *testing.T) {
	t.Run("empty_ledger", func(t *testing.T) {
		wantBytes := readV1Fixture(t, "budget_ledger_empty.json")
		l, err := mater.NewBudgetLedger(100)
		if err != nil {
			t.Fatal(err)
		}
		assertBudgetConservation(t, l, 100, 0, 0, 100)
		gotBytes, err := json.Marshal(l.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("empty ledger JSON mismatch:\ngot:  %s\nwant: %s", gotBytes, wantBytes)
		}
		var snap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(wantBytes, &snap); err != nil {
			t.Fatal(err)
		}
		restored, err := mater.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatal(err)
		}
		assertBudgetConservation(t, restored, 100, 0, 0, 100)
		if restored.MaxSettledOps() != mater.DefaultMaxSettledOps || restored.SettledCount() != 0 {
			t.Fatalf("restored empty metadata mismatch: max=%d settled=%d", restored.MaxSettledOps(), restored.SettledCount())
		}
		rtBytes, err := json.Marshal(restored.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rtBytes, wantBytes) {
			t.Fatalf("empty round-trip JSON mismatch:\ngot:  %s\nwant: %s", rtBytes, wantBytes)
		}
	})

	t.Run("hold_settle_bounded_fifo_eviction", func(t *testing.T) {
		wantBytes := readV1Fixture(t, "budget_ledger_hold_settle_evict.json")
		l, err := mater.NewBoundedBudgetLedger(1000, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Reserve("hold-alpha", 50); err != nil {
			t.Fatal(err)
		}
		for _, opID := range []string{"op-z", "op-a", "op-m", "op-b", "op-c"} {
			if err := l.Reserve(opID, 10); err != nil {
				t.Fatalf("reserve %s: %v", opID, err)
			}
			if err := l.Settle(opID, 7); err != nil {
				t.Fatalf("settle %s: %v", opID, err)
			}
		}
		assertBudgetConservation(t, l, 1000, 50, 35, 915)
		gotBytes, err := json.Marshal(l.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("eviction ledger JSON mismatch:\ngot:  %s\nwant: %s", gotBytes, wantBytes)
		}

		var snap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(wantBytes, &snap); err != nil {
			t.Fatal(err)
		}
		restored, err := mater.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatal(err)
		}
		assertBudgetConservation(t, restored, 1000, 50, 35, 915)
		if restored.SettledCount() != 3 || restored.MaxSettledOps() != 3 {
			t.Fatalf("restored counts mismatch: settled=%d max=%d", restored.SettledCount(), restored.MaxSettledOps())
		}
		if gotOrd := restored.Snapshot().SettledOrder; !slices.Equal(gotOrd, []string{"op-m", "op-b", "op-c"}) {
			t.Fatalf("SettledOrder = %v, want [op-m op-b op-c]", gotOrd)
		}
		if err := restored.Reserve("hold-alpha", 1); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("re-reserve active hold err=%v, want ErrReservationExists", err)
		}
		if err := restored.Reserve("op-m", 1); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("re-reserve retained settled err=%v, want ErrReservationExists", err)
		}
		if err := restored.Settle("hold-alpha", 51); !errors.Is(err, mater.ErrBudgetOverrun) {
			t.Fatalf("overrun settle err=%v, want ErrBudgetOverrun", err)
		}
		if err := restored.Settle("missing-op", 1); !errors.Is(err, mater.ErrReservationMissing) {
			t.Fatalf("missing settle err=%v, want ErrReservationMissing", err)
		}
		if err := restored.Reserve("too-big", 916); !errors.Is(err, mater.ErrInsufficientBudget) {
			t.Fatalf("insufficient reserve err=%v, want ErrInsufficientBudget", err)
		}
		rtBytes, err := json.Marshal(restored.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rtBytes, wantBytes) {
			t.Fatalf("eviction round-trip JSON mismatch:\ngot:  %s\nwant: %s", rtBytes, wantBytes)
		}
	})

	t.Run("prior_snapshot_omitted_optional_fields", func(t *testing.T) {
		rawPrior := readV1Fixture(t, "budget_ledger_prior_omitted.json")
		var snap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(rawPrior, &snap); err != nil {
			t.Fatal(err)
		}
		restored, err := mater.RestoreBudgetLedger(snap)
		if err != nil {
			t.Fatal(err)
		}
		assertBudgetConservation(t, restored, 100, 0, 25, 75)
		if restored.MaxSettledOps() != mater.DefaultMaxSettledOps || restored.SettledCount() != 2 {
			t.Fatalf("prior omitted snapshot counts: max=%d settled=%d", restored.MaxSettledOps(), restored.SettledCount())
		}
		if err := restored.Reserve("op-a", 1); !errors.Is(err, mater.ErrReservationExists) {
			t.Fatalf("restored op-a re-reserved: %v", err)
		}
		wantCanonical := []byte(`{"total":100,"held":0,"spent":25,"settled":{"op-a":15,"op-b":10},"settled_order":["op-a","op-b"],"max_settled_ops":4096}`)
		gotBytes, err := json.Marshal(restored.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(gotBytes, wantCanonical) {
			t.Fatalf("prior omitted canonical round-trip mismatch:\ngot:  %s\nwant: %s", gotBytes, wantCanonical)
		}

		rawMinimal := readV1Fixture(t, "budget_ledger_prior_omitted_minimal.json")
		var minSnap mater.BudgetLedgerSnapshot
		if err := json.Unmarshal(rawMinimal, &minSnap); err != nil {
			t.Fatal(err)
		}
		minRestored, err := mater.RestoreBudgetLedger(minSnap)
		if err != nil {
			t.Fatal(err)
		}
		assertBudgetConservation(t, minRestored, 100, 0, 0, 100)
		wantEmpty := readV1Fixture(t, "budget_ledger_empty.json")
		minBytes, err := json.Marshal(minRestored.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(minBytes, wantEmpty) {
			t.Fatalf("minimal prior round-trip mismatch:\ngot:  %s\nwant: %s", minBytes, wantEmpty)
		}
	})
}

func TestCompatV1IdentityVectors(t *testing.T) {
	type scopeJSON struct {
		Tenant      string `json:"tenant"`
		Application string `json:"application"`
		Subject     string `json:"subject"`
		Kind        string `json:"kind"`
	}
	toScope := func(s scopeJSON) mater.Scope {
		k := mater.Projection
		if s.Kind == "obligation" {
			k = mater.Obligation
		}
		return mater.Scope{Tenant: s.Tenant, Application: s.Application, Subject: s.Subject, Kind: k}
	}

	var vectors struct {
		TupleDigests []struct {
			Name   string   `json:"name"`
			Tag    string   `json:"tag"`
			Fields []string `json:"fields"`
			IsNil  bool     `json:"is_nil"`
			Want   string   `json:"want"`
		} `json:"tuple_digests"`
		Request struct {
			Scope                scopeJSON `json:"scope"`
			AuthSource           string    `json:"auth_source"`
			RequestID            string    `json:"request_id"`
			WantRequestKeyDigest string    `json:"want_request_key_digest"`
			Binding              struct {
				Destination  string `json:"destination"`
				Conversation string `json:"conversation"`
				Purpose      string `json:"purpose"`
				BodyDigest   string `json:"body_digest"`
			} `json:"binding"`
			WantBindingDigest string `json:"want_binding_digest"`
			ReplayNew         string `json:"replay_new"`
			ReplayIdentical   string `json:"replay_identical"`
			ReplayConflict    string `json:"replay_conflict"`
		} `json:"request"`
		DecisionAndOperation struct {
			Scope              scopeJSON `json:"scope"`
			Epoch              uint64    `json:"epoch"`
			Revision           uint64    `json:"revision"`
			Trigger            string    `json:"trigger"`
			Version            string    `json:"version"`
			Step               uint64    `json:"step"`
			Slot               string    `json:"slot"`
			WantDecisionDigest string    `json:"want_decision_digest"`
			WantOperationID    string    `json:"want_operation_id"`
		} `json:"decision_and_operation"`
		DecisionVersions []struct {
			Name  string   `json:"name"`
			Parts []string `json:"parts"`
			IsNil bool     `json:"is_nil"`
			Want  string   `json:"want"`
		} `json:"decision_versions"`
	}

	raw := readV1Fixture(t, "identity_vectors.json")
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}

	for _, tc := range vectors.TupleDigests {
		fields := tc.Fields
		if tc.IsNil {
			fields = nil
		} else if fields == nil {
			fields = []string{}
		}
		if got := mater.TupleDigest(tc.Tag, fields...); got != tc.Want {
			t.Fatalf("TupleDigest(%s) = %s, want %s", tc.Name, got, tc.Want)
		}
	}

	reqScope := toScope(vectors.Request.Scope)
	rk := mater.RequestKey{Scope: reqScope, AuthSource: vectors.Request.AuthSource, RequestID: vectors.Request.RequestID}
	if err := rk.Validate(); err != nil {
		t.Fatalf("RequestKey.Validate: %v", err)
	}
	if got := rk.Digest(); got != vectors.Request.WantRequestKeyDigest {
		t.Fatalf("RequestKey.Digest = %s, want %s", got, vectors.Request.WantRequestKeyDigest)
	}
	rb := mater.RequestBinding{
		Destination:  vectors.Request.Binding.Destination,
		Conversation: vectors.Request.Binding.Conversation,
		Purpose:      vectors.Request.Binding.Purpose,
		BodyDigest:   vectors.Request.Binding.BodyDigest,
	}
	if err := rb.Validate(); err != nil {
		t.Fatalf("RequestBinding.Validate: %v", err)
	}
	if got := rb.Digest(); got != vectors.Request.WantBindingDigest {
		t.Fatalf("RequestBinding.Digest = %s, want %s", got, vectors.Request.WantBindingDigest)
	}
	if got := string(mater.CheckRequestReplay(nil, rb)); got != vectors.Request.ReplayNew {
		t.Fatalf("CheckRequestReplay(nil, rb) = %q, want %q", got, vectors.Request.ReplayNew)
	}
	if got := string(mater.CheckRequestReplay(&rb, rb)); got != vectors.Request.ReplayIdentical {
		t.Fatalf("CheckRequestReplay(&rb, rb) = %q, want %q", got, vectors.Request.ReplayIdentical)
	}
	altered := rb
	altered.BodyDigest = "sha256:9999"
	if got := string(mater.CheckRequestReplay(&rb, altered)); got != vectors.Request.ReplayConflict {
		t.Fatalf("CheckRequestReplay(&rb, altered) = %q, want %q", got, vectors.Request.ReplayConflict)
	}

	do := vectors.DecisionAndOperation
	decScope := toScope(do.Scope)
	g1 := mater.Guard{
		Owner:    mater.Owner{Scope: decScope, Epoch: do.Epoch},
		Revision: do.Revision,
		Trigger:  do.Trigger,
		Version:  do.Version,
		Step:     do.Step,
	}
	g2 := g1
	g2.Owner.Epoch += 100
	g2.Revision += 100
	dk1 := mater.DecisionKeyFromGuard(g1)
	dk2 := mater.DecisionKeyFromGuard(g2)
	dkExplicit := mater.DecisionKey{Scope: decScope, Trigger: do.Trigger, Step: do.Step, Version: do.Version}
	if dk1 != dk2 || dk1 != dkExplicit {
		t.Fatalf("DecisionKeyFromGuard mismatch: dk1=%+v dk2=%+v explicit=%+v", dk1, dk2, dkExplicit)
	}
	if err := dk1.Validate(); err != nil {
		t.Fatalf("DecisionKey.Validate: %v", err)
	}
	if got := dk1.Digest(); got != do.WantDecisionDigest {
		t.Fatalf("DecisionKey.Digest = %s, want %s", got, do.WantDecisionDigest)
	}
	if got := mater.OperationID(do.WantDecisionDigest, do.Slot); got != do.WantOperationID {
		t.Fatalf("OperationID = %s, want %s", got, do.WantOperationID)
	}
	if mater.OperationID("", do.Slot) != "" || mater.OperationID(do.WantDecisionDigest, " ") != "" {
		t.Fatal("OperationID failed to reject blank input")
	}

	for _, tc := range vectors.DecisionVersions {
		parts := tc.Parts
		if tc.IsNil {
			parts = nil
		} else if parts == nil {
			parts = []string{}
		}
		if got := decision.Version(parts...); got != tc.Want {
			t.Fatalf("decision.Version(%s) = %s, want %s", tc.Name, got, tc.Want)
		}
	}
}

func readV1Fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "kernel", "v1", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
}

func assertBudgetConservation(t *testing.T, l *mater.BudgetLedger, total, held, spent, available int64) {
	t.Helper()
	if l.Total() != total || l.Held() != held || l.Spent() != spent || l.Available() != available {
		t.Fatalf("ledger mismatch: total=%d held=%d spent=%d avail=%d, want (%d,%d,%d,%d)",
			l.Total(), l.Held(), l.Spent(), l.Available(), total, held, spent, available)
	}
	if l.Held()+l.Spent()+l.Available() != l.Total() {
		t.Fatalf("conservation violated: held(%d)+spent(%d)+avail(%d) != total(%d)",
			l.Held(), l.Spent(), l.Available(), l.Total())
	}
}

var (
	errCompatBenchStop           = errors.New("compat benchmark deliberate stop")
	errCompatBenchUnexpectedNext = errors.New("compat benchmark unexpected second Next call")
)

type compatClock struct {
	ch      chan time.Time
	never   chan time.Time
	calls   int
	stopped bool
	cancel  context.CancelCauseFunc
}

func (c *compatClock) Now() time.Time { return time.Unix(1000, 0) }
func (c *compatClock) After(time.Duration) <-chan time.Time {
	c.calls++
	if c.calls == 1 {
		return c.ch
	}
	c.stopped = true
	if c.cancel != nil {
		c.cancel(errCompatBenchStop)
	}
	return c.never
}

type compatHost struct {
	ready         bool
	clk           *compatClock
	recovers      int
	nexts         int
	commits       int
	releases      int
	releasedOwner mater.Owner
	recoverErr    error
	epoch         uint64
	input         int
}

func (h *compatHost) Recover(context.Context, mater.Scope) (uint64, error) {
	h.recovers++
	if h.recoverErr != nil {
		return 0, h.recoverErr
	}
	h.epoch++
	return h.epoch, nil
}

func (h *compatHost) Next(_ context.Context, owner mater.Owner, _ mater.Limits) (mater.Snapshot[int], bool, error) {
	h.nexts++
	if h.nexts > 1 {
		return mater.Snapshot[int]{}, false, errCompatBenchUnexpectedNext
	}
	if !h.ready {
		if h.clk != nil {
			h.clk.ch <- time.Time{}
		}
		return mater.Snapshot[int]{}, false, nil
	}
	return mater.Snapshot[int]{
		Guard: mater.Guard{Owner: owner, Revision: 1, Trigger: "trig-1", Version: "pin-v1", Step: 1},
		Items: 1,
		Bytes: 8,
		Input: h.input,
	}, true, nil
}

func (h *compatHost) Commit(_ context.Context, _ mater.Guard, _ int) (mater.Result, error) {
	h.commits++
	if h.clk != nil {
		h.clk.ch <- time.Time{}
	}
	return mater.Result{Status: mater.Applied}, nil
}

func (h *compatHost) Release(_ context.Context, owner mater.Owner) error {
	h.releases++
	h.releasedOwner = owner
	return nil
}

type compatDecisionStore struct {
	scope, version, body string
	until                time.Time
	delivered            bool
	epoch                int64
	saves                int
}

func (s *compatDecisionStore) Decision(scope, version string, now time.Time) (string, bool, error) {
	if s.scope == scope && s.version == version && now.Before(s.until) {
		return s.body, true, nil
	}
	return "", false, nil
}
func (s *compatDecisionStore) DeliveredDecision(scope, version string) (string, bool, error) {
	return s.body, s.scope == scope && s.version == version && s.delivered, nil
}
func (s *compatDecisionStore) EvidenceEpoch(string, string) (int64, error) {
	if s.epoch == 0 {
		s.epoch = 1
	}
	return s.epoch, nil
}
func (s *compatDecisionStore) RetryDecisionAttempt(string) error {
	s.epoch++
	return nil
}
func (s *compatDecisionStore) SaveDecision(scope, version, body string, until time.Time) error {
	s.scope, s.version, s.body, s.until = scope, version, body, until
	s.saves++
	return nil
}

func runOneCompatAdaPass(s mater.Scope, lim mater.Limits, never chan time.Time, ready bool, recoverErr error) (err error, cause error, h *compatHost, clk *compatClock, decides int, state mater.LifecycleState) {
	ctx, cancel := context.WithCancelCause(context.Background())
	clk = &compatClock{ch: make(chan time.Time, 1), never: never, cancel: cancel}
	h = &compatHost{ready: ready, clk: clk, input: 1, recoverErr: recoverErr}
	a, newErr := mater.NewWithOptions(s, h, func(v int) (int, error) {
		decides++
		return v + 1, nil
	}, lim, mater.Options{Clock: clk})
	if newErr != nil {
		cancel(nil)
		return newErr, nil, h, clk, decides, mater.StateIdle
	}
	err = a.Run(ctx)
	cause = context.Cause(ctx)
	state = a.State()
	cancel(nil)
	return err, cause, h, clk, decides, state
}

func checkCompatAdaPassResult(s mater.Scope, ready bool, runErr, cause error, h *compatHost, clk *compatClock, decides int, state mater.LifecycleState) string {
	wantCommits := 0
	if ready {
		wantCommits = 1
	}
	switch {
	case !errors.Is(runErr, context.Canceled):
		return "Run error was not context.Canceled"
	case !errors.Is(cause, errCompatBenchStop):
		return "context cancellation cause was not errCompatBenchStop"
	case !clk.stopped:
		return "clock did not trigger deliberate stop"
	case h.recovers != 1 || h.nexts != 1 || h.releases != 1:
		return "unexpected Recover/Next/Release count"
	case h.releasedOwner != (mater.Owner{Scope: s, Epoch: 1}):
		return "Release called with unexpected owner"
	case decides != wantCommits || h.commits != wantCommits:
		return "unexpected Decide/Commit count"
	case state != mater.StateStopped:
		return "Ada did not end in StateStopped"
	default:
		return ""
	}
}

func TestCompatV1AdaPassHarness(t *testing.T) {
	s := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
	lim := mater.Limits{MaxItems: 16, MaxBytes: 256, PassTimeout: time.Second, Reconcile: time.Minute, Yield: time.Millisecond, StaleRetries: 0}
	never := make(chan time.Time)
	for _, ready := range []bool{false, true} {
		runErr, cause, h, clk, decides, state := runOneCompatAdaPass(s, lim, never, ready, nil)
		if msg := checkCompatAdaPassResult(s, ready, runErr, cause, h, clk, decides, state); msg != "" {
			t.Fatalf("ready=%v failed: %s (err=%v cause=%v recovers=%d nexts=%d decides=%d commits=%d releases=%d stopped=%v state=%v)",
				ready, msg, runErr, cause, h.recovers, h.nexts, decides, h.commits, h.releases, clk.stopped, state)
		}
	}
	// A pre-Next Recover failure — even returning context.Canceled — must be rejected
	// rather than mistaken for the deliberate post-pass cancellation.
	for _, recErr := range []error{errors.New("pre-next boom"), context.Canceled} {
		runErr, cause, h, clk, decides, state := runOneCompatAdaPass(s, lim, never, false, recErr)
		if msg := checkCompatAdaPassResult(s, false, runErr, cause, h, clk, decides, state); msg == "" {
			t.Fatalf("pre-Next Recover(%v) unexpectedly passed harness check", recErr)
		}
		if h.recovers != 1 || h.nexts != 0 || h.releases != 0 || clk.stopped || decides != 0 {
			t.Fatalf("pre-Next Recover(%v) counts: recovers=%d nexts=%d releases=%d stopped=%v decides=%d",
				recErr, h.recovers, h.nexts, h.releases, clk.stopped, decides)
		}
	}
}

func runCompatAdaPass(b *testing.B, ready bool) {
	b.Helper()
	s := mater.Scope{Tenant: "demo", Application: "demo", Subject: "reviewer", Kind: mater.Obligation}
	lim := mater.Limits{MaxItems: 16, MaxBytes: 256, PassTimeout: time.Second, Reconcile: time.Minute, Yield: time.Millisecond, StaleRetries: 0}
	never := make(chan time.Time)
	b.ReportAllocs()
	for b.Loop() {
		runErr, cause, h, clk, decides, state := runOneCompatAdaPass(s, lim, never, ready, nil)
		if msg := checkCompatAdaPassResult(s, ready, runErr, cause, h, clk, decides, state); msg != "" {
			b.Fatalf("ready=%v: %s (err=%v cause=%v recovers=%d nexts=%d decides=%d commits=%d releases=%d stopped=%v state=%v)",
				ready, msg, runErr, cause, h.recovers, h.nexts, decides, h.commits, h.releases, clk.stopped, state)
		}
	}
}

func BenchmarkBaselineNoChangePass(b *testing.B) {
	runCompatAdaPass(b, false)
}

func BenchmarkBaselineOneChangePass(b *testing.B) {
	runCompatAdaPass(b, true)
}

func BenchmarkBaselineDecisionCachedHit(b *testing.B) {
	st := &compatDecisionStore{scope: "demo/reviewer", version: "pin-v1", body: "keep", until: time.Unix(2000, 0)}
	req := decision.Request[string]{
		Scope: "demo/reviewer", Version: "pin-v1", Now: time.Unix(1000, 0), TTL: time.Minute,
		Complete: func(context.Context, string) (string, error) { return "keep", nil },
		Validate: func(string) error { return nil },
		New:      func(s string) string { return s },
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := decision.Cached(context.Background(), st, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBaselineDecisionCachedMiss(b *testing.B) {
	req := decision.Request[string]{
		Scope: "demo/reviewer", Version: "pin-v1", Now: time.Unix(1000, 0), TTL: time.Minute,
		Complete: func(context.Context, string) (string, error) { return "keep", nil },
		Validate: func(string) error { return nil },
		New:      func(s string) string { return s },
	}
	b.ReportAllocs()
	for b.Loop() {
		st := &compatDecisionStore{}
		if _, err := decision.Cached(context.Background(), st, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBaselineLedgerReserveSettle(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		l, err := mater.NewBoundedBudgetLedger(100, 4)
		if err != nil {
			b.Fatal(err)
		}
		if err := l.Reserve("op-1", 10); err != nil {
			b.Fatal(err)
		}
		if err := l.Settle("op-1", 7); err != nil {
			b.Fatal(err)
		}
	}
}
