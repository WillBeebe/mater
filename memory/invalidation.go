package memory

import (
	"sync"
	"sync/atomic"
)

var _ RevocationObservable = (*Store)(nil)

// RevocationObservable is an optional capability implemented by memory engines
// that expose a monotonic revocation epoch and scoped lock-free invalidation
// subscriptions without widening the core 20-method Engine interface.
//
// Invariants:
//   - RevocationEpoch returns the monotonic count of accepted logical
//     revocations (unchanged on invalid or idempotently retried revocations).
//   - SubscribeRevocation returns a lock-free per-subscription epoch reader
//     (advanced atomically at the in-memory revocation mutation boundary before
//     the store lock releases) and an idempotent detach callback.
//   - Matching onInvalidate callbacks run synchronously before Revoke returns
//     with zero store or hub locks held. Invalidation never detaches active
//     subscriptions. Empty fields in scope act as wildcards; Audience{}
//     subscribes conservatively to all revocations on the engine.
type RevocationObservable interface {
	RevocationEpoch() uint64
	SubscribeRevocation(scope Audience, onInvalidate func()) (epoch func() uint64, detach func())
}

// RevocationEpoch returns the store's monotonic count of accepted logical
// revocations.
func (s *Store) RevocationEpoch() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	ep := s.revEpoch
	s.mu.RUnlock()
	return ep
}

// SubscribeRevocation registers an invalidation observer scoped to scope on s.
// Empty fields in scope act as wildcards (Audience{} matches all revocations).
// The returned epoch reader is lock-free and advances atomically inside the
// revocation mutation boundary before Store.mu unlocks; onInvalidate runs
// synchronously before Revoke returns with zero store or hub locks held.
// The returned detach callback is idempotent.
func (s *Store) SubscribeRevocation(scope Audience, onInvalidate func()) (epoch func() uint64, detach func()) {
	if s == nil {
		return func() uint64 { return 0 }, func() {}
	}
	return s.subs.subscribe(scope, onInvalidate)
}

// RevocationSubscriberCount returns the exact count of currently attached
// revocation observers on s.
func (s *Store) RevocationSubscriberCount() int {
	if s == nil {
		return 0
	}
	return s.subs.count()
}

// matchRevocationScope implements the sound symmetric-wildcard scope matcher.
// Because empty-purpose records are visible across purposes and purged globally
// on any purpose-scoped revocation, subscriptions are NEVER excluded solely on
// rev.Purpose != scope.Purpose.
func matchRevocationScope(rev Revocation) func(Audience) bool {
	return func(scope Audience) bool {
		if scope.Tenant != "" && rev.Tenant != "" && rev.Tenant != scope.Tenant {
			return false
		}
		if scope.Subject != "" && rev.Subject != "" && rev.Subject != scope.Subject {
			return false
		}
		if scope.Principal != "" && rev.Principal != "" && rev.Principal != scope.Principal {
			return false
		}
		if scope.Conversation != "" && rev.Conversation != "" && rev.Conversation != scope.Conversation {
			return false
		}
		return true
	}
}

func sameRevocationScope(a, b Revocation) bool {
	return a.Tenant == b.Tenant &&
		a.Subject == b.Subject &&
		a.SourceID == b.SourceID &&
		a.RecordKey == b.RecordKey &&
		a.EvidenceID == b.EvidenceID &&
		a.Principal == b.Principal &&
		a.Conversation == b.Conversation &&
		a.Purpose == b.Purpose &&
		a.AccessLabel == b.AccessLabel
}

// revocationHub is a zero-value-ready, leaf-locked scoped invalidation hub.
// Lock ordering: Store.mu -> revocationHub.mu (leaf). Zero callbacks ever run
// while holding revocationHub.mu.
type revocationHub struct {
	mu      sync.Mutex
	nextID  uint64
	entries map[uint64]revocationSubEntry
}

type revocationSubEntry struct {
	scope Audience
	sub   *revocationSub
}

type revocationSub struct {
	epoch        atomic.Uint64
	detached     atomic.Bool
	onInvalidate func()
	detachOnce   sync.Once
}

func (h *revocationHub) subscribe(scope Audience, onInvalidate func()) (func() uint64, func()) {
	h.mu.Lock()
	if h.entries == nil {
		h.entries = make(map[uint64]revocationSubEntry)
	}
	h.nextID++
	id := h.nextID
	sub := &revocationSub{onInvalidate: onInvalidate}
	h.entries[id] = revocationSubEntry{scope: scope, sub: sub}
	h.mu.Unlock()

	detach := func() {
		sub.detachOnce.Do(func() {
			h.mu.Lock()
			sub.detached.Store(true)
			delete(h.entries, id)
			sub.epoch.Add(1)
			h.mu.Unlock()
		})
	}
	return sub.epoch.Load, detach
}

func (h *revocationHub) count() int {
	h.mu.Lock()
	n := len(h.entries)
	h.mu.Unlock()
	return n
}

func (h *revocationHub) prepare(match func(Audience) bool) func() {
	h.mu.Lock()
	var targets []*revocationSub
	for _, entry := range h.entries {
		if match != nil && !match(entry.scope) {
			continue
		}
		entry.sub.epoch.Add(1)
		if entry.sub.onInvalidate != nil {
			targets = append(targets, entry.sub)
		}
	}
	h.mu.Unlock()
	if len(targets) == 0 {
		return func() {}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for _, sub := range targets {
				if !sub.detached.Load() {
					sub.onInvalidate()
				}
			}
		})
	}
}
