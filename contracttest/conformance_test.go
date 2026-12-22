package contracttest_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

type refProjectionView struct {
	mater.Ada
	state *refProjectionState
}

type refProjectionState struct {
	mu          sync.Mutex
	active      bool
	owner       mater.Owner
	revision    uint64
	pin         string
	ready       bool
	pubPin      string
	pubValue    string
	pubUnavail  bool
	published   chan struct{}
	hooks       contracttest.ProjectionHooks
	passCount   int
}

func newRefProjectionView(t *testing.T, hooks contracttest.ProjectionHooks) contracttest.ProjectionView {
	t.Helper()
	st := &refProjectionState{
		published: make(chan struct{}, 1),
		hooks:     hooks,
	}
	scope := mater.Scope{Tenant: "conformance", Application: "ref-projection", Subject: "view", Kind: mater.Projection}
	ada, err := mater.New(scope, st, st.decide, hooks.Limits)
	if err != nil {
		t.Fatalf("newRefProjectionView: %v", err)
	}
	return &refProjectionView{Ada: ada, state: st}
}

func (v *refProjectionView) Approve(pin string) {
	v.setPin(pin, true)
}

func (v *refProjectionView) ApproveSilent(pin string) {
	v.setPin(pin, false)
}

func (v *refProjectionView) setPin(pin string, signal bool) {
	s := v.state
	s.mu.Lock()
	s.revision++
	s.pin = pin
	s.ready = false
	s.pubPin = ""
	s.pubValue = ""
	s.pubUnavail = false
	s.mu.Unlock()
	if signal {
		v.Signal()
	}
}

func (v *refProjectionView) Current() (string, string, bool, bool) {
	s := v.state
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pubPin, s.pubValue, s.pubUnavail, s.ready
}

func (v *refProjectionView) Published() <-chan struct{} {
	return v.state.published
}

type refProjInput struct {
	pin         string
	value       string
	unavailable bool
}

type refProjOutput struct {
	pin         string
	value       string
	unavailable bool
}

func (s *refProjectionState) Recover(_ context.Context, scope mater.Scope) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active || scope.Kind != mater.Projection {
		return 0, errors.New("ref projection busy")
	}
	s.active = true
	s.owner = mater.Owner{Scope: scope, Epoch: s.owner.Epoch + 1}
	return s.owner.Epoch, nil
}

func (s *refProjectionState) Next(_ context.Context, owner mater.Owner, _ mater.Limits) (mater.Snapshot[refProjInput], bool, error) {
	var zero mater.Snapshot[refProjInput]
	s.mu.Lock()
	if !s.active || s.owner != owner {
		s.mu.Unlock()
		return zero, false, errors.New("stale owner")
	}
	if s.ready || s.pin == "" {
		s.mu.Unlock()
		return zero, false, nil
	}
	pin := s.pin
	rev := s.revision
	s.mu.Unlock()

	val, ok := s.hooks.ValidPins[pin]
	damaged := s.hooks.DamagedPins[pin]
	in := refProjInput{pin: pin, value: val, unavailable: damaged || !ok}
	return mater.Snapshot[refProjInput]{
		Guard: mater.Guard{Owner: owner, Revision: rev, Trigger: "refresh", Version: pin},
		Items: 1,
		Bytes: len(pin) + len(val),
		Input: in,
	}, true, nil
}

func (s *refProjectionState) decide(in refProjInput) (refProjOutput, error) {
	s.mu.Lock()
	s.passCount++
	pass := s.passCount
	s.mu.Unlock()
	if s.hooks.OnCompute != nil {
		s.hooks.OnCompute(in.pin, pass)
	}
	if pass == 1 {
		if s.hooks.PassOneReady != nil {
			select {
			case s.hooks.PassOneReady <- struct{}{}:
			default:
			}
		}
		if s.hooks.BlockPassOne != nil {
			<-s.hooks.BlockPassOne
		}
	}
	if in.unavailable {
		return refProjOutput{pin: in.pin, unavailable: true}, nil
	}
	return refProjOutput{pin: in.pin, value: in.value}, nil
}

func (s *refProjectionState) Commit(ctx context.Context, g mater.Guard, out refProjOutput) (mater.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	if !s.active || s.owner != g.Owner || s.revision != g.Revision || s.pin == "" || s.pin != g.Version {
		return mater.Result{Status: mater.Stale}, nil
	}
	if s.ready {
		return mater.Result{Status: mater.AlreadyApplied}, nil
	}
	s.pubPin = out.pin
	s.pubValue = out.value
	s.pubUnavail = out.unavailable
	s.ready = true
	select {
	case s.published <- struct{}{}:
	default:
	}
	return mater.Result{Status: mater.Applied}, nil
}

func (s *refProjectionState) Release(_ context.Context, owner mater.Owner) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || s.owner != owner {
		return errors.New("owner changed")
	}
	s.active = false
	s.ready = false
	s.pubPin = ""
	s.pubValue = ""
	s.pubUnavail = false
	return nil
}

func TestFullMaterConformance53Checks(t *testing.T) {
	// 3 Compatibility checks (C01-C03)
	t.Run("Compatibility", func(t *testing.T) {
		contracttest.Compatibility(t)
	})
	// 20 Recovery checks (R01-R20)
	t.Run("Recovery", func(t *testing.T) {
		contracttest.Recovery(t, effect.Recover)
	})
	// 4 Projection checks (P01-P04)
	t.Run("Projections", func(t *testing.T) {
		contracttest.Projections(t, contracttest.ProjectionHarness{
			NewView: newRefProjectionView,
		})
	})
	// 12 Operation checks (O01-O12)
	t.Run("Operations", func(t *testing.T) {
		contracttest.Operations(t, contracttest.OperationHarness{})
	})
	// 14 Memory checks (M01-M14) against both in-memory Store and atomic disk FileStore
	t.Run("Memory_Store", func(t *testing.T) {
		contracttest.Memory(t, contracttest.MemoryHarness{
			OpenEngine: func(t *testing.T, tenant, subject string) memory.Engine {
				t.Helper()
				st, err := memory.NewStore(tenant, subject)
				if err != nil {
					t.Fatalf("memory.NewStore: %v", err)
				}
				return st
			},
		})
	})
	t.Run("Memory_FileStore", func(t *testing.T) {
		roots := make(map[memory.Engine]string)
		var mu sync.Mutex
		contracttest.Memory(t, contracttest.MemoryHarness{
			OpenEngine: func(t *testing.T, tenant, subject string) memory.Engine {
				t.Helper()
				root := t.TempDir()
				fs, err := memory.OpenFileStore(root, tenant, subject)
				if err != nil {
					t.Fatalf("memory.OpenFileStore: %v", err)
				}
				mu.Lock()
				roots[fs] = root
				mu.Unlock()
				return fs
			},
			ReopenEngine: func(t *testing.T, existing memory.Engine) memory.Engine {
				t.Helper()
				mu.Lock()
				root := roots[existing]
				mu.Unlock()
				tenant, subject := existing.Identity()
				fs, err := memory.OpenFileStore(root, tenant, subject)
				if err != nil {
					t.Fatalf("reopen FileStore: %v", err)
				}
				return fs
			},
		})
	})
}
