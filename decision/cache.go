// Package decision caches a versioned result independently of its effects.
// Callers serialize work on each scope and own the delivery of any effects.
package decision

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

// Version hashes the JSON array of ordered evidence fields. Preserve the
// variadic slice as supplied, including the distinction between nil and empty.
func Version(parts ...string) string {
	b, _ := json.Marshal(parts)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// Store retains application-defined records and persistent attempt counters.
// Decision finds a live record for the exact scope and version. DeliveredDecision
// finds that same version even after expiry if any effect was recorded. An
// expired record with no recorded effects must miss both lookups.
type Store[D any] interface {
	Decision(scope, version string, now time.Time) (D, bool, error)
	DeliveredDecision(scope, version string) (D, bool, error)
	EvidenceEpoch(subject, version string) (int64, error)
	RetryDecisionAttempt(subject string) error
	SaveDecision(scope, version, body string, until time.Time) error
}

// Request supplies application-specific inference and validation. Now is the
// start time of the lookup. TTL runs from that instant, including inference.
type Request[D any] struct {
	Scope, Version string
	Now            time.Time
	TTL            time.Duration

	Complete func(ctx context.Context, attemptID string) (string, error)
	Validate func(body string) error
	New      func(body string) D

	// Retired optionally identifies an attempt that can never be replayed.
	// Other completion failures leave the current attempt ID unchanged.
	Retired func(error) bool
	// Optional observers. Hit reports whether the delivery lookup was needed.
	// Advanced reports a retired attempt immediately before its single retry.
	Hit      func(delivered bool)
	Advanced func(from, to int64)
}

// Cached returns an existing decision or persists a validated new one.
// A retired attempt gets one immediate retry. A rejected result advances the
// counter for the next call and returns its validation error without saving.
func Cached[D any](ctx context.Context, store Store[D], req Request[D]) (D, error) {
	got, hit, err := store.Decision(req.Scope, req.Version, req.Now)
	if err != nil {
		return got, err
	}
	if hit {
		if req.Hit != nil {
			req.Hit(false)
		}
		return got, nil
	}
	delivered, ok, err := store.DeliveredDecision(req.Scope, req.Version)
	if err != nil {
		return got, err
	}
	if ok {
		if req.Hit != nil {
			req.Hit(true)
		}
		return delivered, nil
	}

	if req.Complete == nil || req.Validate == nil || req.New == nil || req.TTL <= 0 || req.Now.IsZero() {
		return got, errors.New("decision: incomplete request")
	}

	subject := "attempt:" + req.Scope
	epoch, err := store.EvidenceEpoch(subject, req.Version)
	if err != nil {
		return got, err
	}
	complete := func(attempt int64) (string, error) {
		return req.Complete(ctx, Version(req.Scope, req.Version, strconv.FormatInt(attempt, 10)))
	}
	body, err := complete(epoch)
	if err != nil && req.Retired != nil && req.Retired(err) {
		if retryErr := store.RetryDecisionAttempt(subject); retryErr != nil {
			return got, retryErr
		}
		next, epochErr := store.EvidenceEpoch(subject, req.Version)
		if epochErr != nil {
			return got, epochErr
		}
		if req.Advanced != nil {
			req.Advanced(epoch, next)
		}
		body, err = complete(next)
	}
	if err != nil {
		return got, err
	}
	if err := req.Validate(body); err != nil {
		if retryErr := store.RetryDecisionAttempt(subject); retryErr != nil {
			return got, retryErr
		}
		return got, err
	}
	if err := store.SaveDecision(req.Scope, req.Version, body, req.Now.Add(req.TTL)); err != nil {
		return got, err
	}
	return req.New(body), nil
}
