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

	"github.com/WillBeebe/mater/decision/internal/faridecision"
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
	var delivered D
	var ok bool
	if !hit {
		delivered, ok, err = store.DeliveredDecision(req.Scope, req.Version)
		if err != nil {
			return got, err
		}
	}
	out, ferr := faridecision.TryEvalLookup(hit, ok, faridecision.DecisionRequestCheck{
		HasComplete: req.Complete != nil, HasValidate: req.Validate != nil, HasNew: req.New != nil,
		TtlNs: int64(req.TTL), HasNow: !req.Now.IsZero(),
	})
	if ferr != nil || out.Action == "incomplete" {
		if ferr != nil {
			return got, ferr
		}
		return got, errors.New("decision: incomplete request")
	}
	if out.NotifyHit {
		if req.Hit != nil {
			req.Hit(out.HitDelivered)
		}
		if out.HitDelivered {
			return delivered, nil
		}
		return got, nil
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
	cStep, cerr := faridecision.TryEvalCompleteStep(err != nil, err != nil && req.Retired != nil && req.Retired(err))
	if cerr != nil {
		return got, cerr
	}
	if cStep.Action == "retry_retired" && cStep.AdvanceEpoch {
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
	vErr := req.Validate(body)
	vStep, verr := faridecision.TryEvalValidateStep(vErr == nil)
	if verr != nil || !vStep.ShouldSave {
		if verr != nil {
			return got, verr
		}
		if vStep.AdvanceEpoch {
			if retryErr := store.RetryDecisionAttempt(subject); retryErr != nil {
				return got, retryErr
			}
		}
		return got, vErr
	}
	if err := store.SaveDecision(req.Scope, req.Version, body, req.Now.Add(req.TTL)); err != nil {
		return got, err
	}
	return req.New(body), nil
}
