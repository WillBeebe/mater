package checkpoint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/pgwire/cas"
)

const (
	// SchemaVersionV1 is the canonical JSON schema version for checkpoint records.
	SchemaVersionV1 uint32 = 1

	// DefaultReconcileTimeout bounds automatic read-back reconciliation after a
	// timed-out or ambiguous CompareAndSwap response.
	DefaultReconcileTimeout = 2 * time.Second

	// DefaultMaxPayloadBytes caps optional inline checkpoint payload bytes.
	DefaultMaxPayloadBytes = 16 << 20

	keyPrefix      = "mater/checkpoint/v1/"
	redactedToken  = "[REDACTED]"
	maxOpIDBytes   = 512
	maxOwnerBytes  = 512
	sha256HexBytes = 64
)

var (
	// ErrNilStore is returned when New is called with a nil cas.Store.
	ErrNilStore = errors.New("mater/checkpoint: nil cas.Store")

	// ErrInvalidScope is returned when a Scope fails mater.Scope.Validate.
	ErrInvalidScope = errors.New("mater/checkpoint: invalid scope")

	// ErrInvalidRecord is returned when a Write or Record fails validation.
	ErrInvalidRecord = errors.New("mater/checkpoint: invalid checkpoint record")

	// ErrMissing is returned by Load when no checkpoint exists for a scope.
	// Timed-out or ambiguous commits NEVER return ErrMissing.
	ErrMissing = errors.New("mater/checkpoint: checkpoint not found")

	// ErrVersionConflict is returned when CompareAndSwap fails due to an
	// ExpectedVersion mismatch.
	ErrVersionConflict = errors.New("mater/checkpoint: version conflict")

	// ErrFenced is returned when a newer fencing epoch has superseded this writer.
	ErrFenced = errors.New("mater/checkpoint: writer fenced by newer epoch")

	// ErrExpiredLease is returned when a write is rejected because the writer's
	// lease expired without a newer epoch fencing it.
	ErrExpiredLease = errors.New("mater/checkpoint: lease expired")

	// ErrInvalidLease is returned when a lease request or lease token is
	// structurally invalid, scoped to a different key, or unrecognized.
	ErrInvalidLease = errors.New("mater/checkpoint: invalid lease")

	// ErrUncertainCommit is returned when a write timed out or failed ambiguously
	// and read-back could not prove that the exact (LastOperation, PayloadDigest)
	// committed. Callers MUST hold and reconcile rather than treating as absence.
	ErrUncertainCommit = errors.New("mater/checkpoint: uncertain commit; hold and reconcile")

	// ErrCorruptRecord is returned when stored checkpoint bytes fail JSON,
	// schema, version, or payload-digest validation.
	ErrCorruptRecord = errors.New("mater/checkpoint: corrupt checkpoint record")

	// ErrScopeMismatch is returned when a stored record's Scope does not match
	// the requested Scope.
	ErrScopeMismatch = errors.New("mater/checkpoint: stored scope mismatch")

	// ErrStoreClosed is returned when the injected cas.Store is closed.
	ErrStoreClosed = errors.New("mater/checkpoint: store closed")
)

// Outcome classifies the observable result of a checkpoint read or write.
type Outcome string

const (
	OutcomeApplied         Outcome = "applied"
	OutcomeReconciled      Outcome = "reconciled"
	OutcomeMissing         Outcome = "missing"
	OutcomeVersionConflict Outcome = "version_conflict"
	OutcomeFenced          Outcome = "fenced"
	OutcomeExpiredLease    Outcome = "expired_lease"
	OutcomeInvalidLease    Outcome = "invalid_lease"
	OutcomeUncertainCommit Outcome = "uncertain_commit"
)

// KeyForScope derives the canonical deterministic single-key CAS key for scope.
func KeyForScope(scope mater.Scope) (string, error) {
	if err := scope.Validate(); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidScope, err)
	}
	digest := mater.TupleDigest(
		"mater.checkpoint-key/v1",
		scope.Tenant,
		scope.Application,
		scope.Subject,
		scope.Kind.String(),
	)
	return keyPrefix + digest, nil
}

// DigestPayload returns the canonical lowercase hex SHA-256 digest of payload.
func DigestPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// ValidateDigest verifies that digest is a lowercase 64-character hex SHA-256 string.
func ValidateDigest(digest string) error {
	if len(digest) != sha256HexBytes {
		return fmt.Errorf("%w: payload digest must be %d lowercase hex chars", ErrInvalidRecord, sha256HexBytes)
	}
	for i := 0; i < len(digest); i++ {
		c := digest[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("%w: payload digest must be lowercase hex", ErrInvalidRecord)
		}
	}
	return nil
}

// Record is the durable single-key checkpoint record stored in cas.Store.
type Record struct {
	SchemaVersion   uint32      `json:"schema_version"`
	Scope           mater.Scope `json:"scope"`
	LogicalRevision uint64      `json:"logical_revision"`
	PayloadDigest   string      `json:"payload_digest"`
	LastOperation   string      `json:"last_operation"`
	PreviousVersion uint64      `json:"previous_version"`
	Payload         []byte      `json:"payload,omitempty"`
}

// Clone returns a defensive copy of r with an independent Payload slice.
func (r Record) Clone() Record {
	r.Payload = cas.CloneBytes(r.Payload)
	return r
}

// Validate checks all structural and digest invariants on r.
func (r Record) Validate() error {
	if r.SchemaVersion != SchemaVersionV1 {
		return fmt.Errorf("%w: unsupported schema_version %d", ErrInvalidRecord, r.SchemaVersion)
	}
	if err := r.Scope.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidScope, err)
	}
	if r.LogicalRevision == 0 {
		return fmt.Errorf("%w: logical_revision must be >= 1", ErrInvalidRecord)
	}
	if err := ValidateDigest(r.PayloadDigest); err != nil {
		return err
	}
	if err := validateOperationID(r.LastOperation); err != nil {
		return err
	}
	if len(r.Payload) > 0 && DigestPayload(r.Payload) != r.PayloadDigest {
		return fmt.Errorf("%w: payload bytes do not match payload_digest", ErrInvalidRecord)
	}
	return nil
}

// Snapshot pairs a decoded, validated Record with its cas.Store version and epoch.
type Snapshot struct {
	Key       string
	Version   uint64
	Epoch     uint64
	UpdatedAt time.Time
	Record    Record
}

// Clone returns a defensive copy of s.
func (s Snapshot) Clone() Snapshot {
	s.Record = s.Record.Clone()
	return s
}

// LeaseRequest specifies parameters to acquire an exclusive fencing lease for Scope.
type LeaseRequest struct {
	Scope    mater.Scope
	Owner    string
	MinEpoch uint64
	TTL      time.Duration
}

// Lease represents an exclusive time-bounded ownership lease for a scope's
// checkpoint key. The secret lease token is unexported and ALWAYS redacted by
// String, GoString, LogValue, and MarshalJSON so lease material is never logged.
type Lease struct {
	Scope     mater.Scope
	Key       string
	Owner     string
	Epoch     uint64
	ExpiresAt time.Time

	token  string
	issued bool
}

// LeaseFromCAS wraps an externally acquired cas.Lease into a redacted Lease
// bound to scope. It verifies that raw.Key matches KeyForScope(scope).
func LeaseFromCAS(scope mater.Scope, raw cas.Lease) (Lease, error) {
	key, err := KeyForScope(scope)
	if err != nil {
		return Lease{}, err
	}
	if raw.Key != key || raw.Owner == "" || raw.Epoch == 0 || raw.Token == "" || raw.ExpiresAt.IsZero() {
		return Lease{}, fmt.Errorf("%w: incomplete or mismatched CAS lease for scope", ErrInvalidLease)
	}
	return Lease{
		Scope:     scope,
		Key:       key,
		Owner:     raw.Owner,
		Epoch:     raw.Epoch,
		ExpiresAt: raw.ExpiresAt.UTC(),
		token:     raw.Token,
		issued:    false,
	}, nil
}

// HasToken reports whether l carries a non-empty opaque lease token without
// revealing the token value.
func (l Lease) HasToken() bool {
	return l.token != ""
}

// String formats l with the lease token permanently redacted.
func (l Lease) String() string {
	return fmt.Sprintf("Lease{key=%q owner=%q epoch=%d expires_at=%s token=%s}",
		l.Key, l.Owner, l.Epoch, l.ExpiresAt.UTC().Format(time.RFC3339Nano), redactedToken)
}

// GoString formats l for %#v with the lease token permanently redacted.
func (l Lease) GoString() string {
	return l.String()
}

// LogValue implements slog.LogValuer so structured logs never emit lease tokens.
func (l Lease) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("key", l.Key),
		slog.String("owner", l.Owner),
		slog.Uint64("epoch", l.Epoch),
		slog.Time("expires_at", l.ExpiresAt.UTC()),
		slog.String("token", redactedToken),
	)
}

type redactedLeaseJSON struct {
	Scope     mater.Scope `json:"scope"`
	Key       string      `json:"key"`
	Owner     string      `json:"owner"`
	Epoch     uint64      `json:"epoch"`
	ExpiresAt time.Time   `json:"expires_at"`
	Token     string      `json:"token"`
}

// MarshalJSON serializes only non-secret lease metadata with token redacted.
func (l Lease) MarshalJSON() ([]byte, error) {
	return json.Marshal(redactedLeaseJSON{
		Scope:     l.Scope,
		Key:       l.Key,
		Owner:     l.Owner,
		Epoch:     l.Epoch,
		ExpiresAt: l.ExpiresAt.UTC(),
		Token:     redactedToken,
	})
}

// Write describes a conditional single-key checkpoint mutation.
type Write struct {
	Scope           mater.Scope
	ExpectedVersion uint64
	LogicalRevision uint64
	PayloadDigest   string
	LastOperation   string
	Payload         []byte
}

// Clone returns a defensive copy of w.
func (w Write) Clone() Write {
	w.Payload = cas.CloneBytes(w.Payload)
	return w
}

// Validate checks that w carries complete, consistent checkpoint fields.
func (w Write) Validate() error {
	if w.ExpectedVersion == math.MaxUint64 {
		return fmt.Errorf("%w: expected_version overflows uint64", ErrInvalidRecord)
	}
	rec := Record{
		SchemaVersion:   SchemaVersionV1,
		Scope:           w.Scope,
		LogicalRevision: w.LogicalRevision,
		PayloadDigest:   w.PayloadDigest,
		LastOperation:   w.LastOperation,
		PreviousVersion: w.ExpectedVersion,
		Payload:         w.Payload,
	}
	return rec.Validate()
}

// CommitResult reports the exact outcome of Commit or Reconcile.
type CommitResult struct {
	Outcome         Outcome
	Snapshot        Snapshot
	Observed        *Snapshot
	ObservedMissing bool
}

// Option configures a Store.
type Option func(*Store)

// WithClock overrides the clock used for lease-expiry classification.
func WithClock(fn func() time.Time) Option {
	return func(s *Store) {
		if fn != nil {
			s.now = fn
		}
	}
}

// WithReconcileTimeout sets the bounded duration for automatic read-back
// reconciliation after a timed-out or ambiguous write. Setting d <= 0 disables
// automatic in-call read-back (callers still hold as OutcomeUncertainCommit
// and may invoke Reconcile explicitly).
func WithReconcileTimeout(d time.Duration) Option {
	return func(s *Store) {
		s.reconcileTimeout = d
	}
}

// WithMaxPayloadBytes overrides the upper bound on inline Payload bytes.
func WithMaxPayloadBytes(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.maxPayloadBytes = n
		}
	}
}

// Store manages single-key fenced checkpoints over an injected cas.Store.
// The caller retains full ownership of opening, configuring, and closing the
// underlying cas.Store.
type Store struct {
	cas              cas.Store
	now              func() time.Time
	reconcileTimeout time.Duration
	maxPayloadBytes  int
}

// New constructs a checkpoint Store wrapping an injected cas.Store.
func New(store cas.Store, opts ...Option) (*Store, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	s := &Store{
		cas:              store,
		now:              func() time.Time { return time.Now().UTC() },
		reconcileTimeout: DefaultReconcileTimeout,
		maxPayloadBytes:  DefaultMaxPayloadBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// AcquireLease advances the monotonic fencing epoch for req.Scope and returns
// a redacted exclusive Lease.
func (s *Store) AcquireLease(ctx context.Context, req LeaseRequest) (Lease, error) {
	if s == nil || s.cas == nil {
		return Lease{}, ErrNilStore
	}
	key, err := KeyForScope(req.Scope)
	if err != nil {
		return Lease{}, err
	}
	if err := validateOwner(req.Owner); err != nil {
		return Lease{}, err
	}
	if req.TTL <= 0 {
		return Lease{}, fmt.Errorf("%w: TTL must be positive", ErrInvalidLease)
	}
	raw, err := s.cas.FenceLease(ctx, cas.FenceRequest{
		Key:      key,
		Owner:    req.Owner,
		MinEpoch: req.MinEpoch,
		TTL:      req.TTL,
	})
	if err != nil {
		return Lease{}, mapLeaseAcquireError(err)
	}
	if raw.Epoch == 0 || raw.Token == "" || raw.ExpiresAt.IsZero() {
		return Lease{}, fmt.Errorf("%w: store returned incomplete lease", ErrInvalidLease)
	}
	return Lease{
		Scope:     req.Scope,
		Key:       key,
		Owner:     req.Owner,
		Epoch:     raw.Epoch,
		ExpiresAt: raw.ExpiresAt.UTC(),
		token:     raw.Token,
		issued:    true,
	}, nil
}

// Load reads and validates the current checkpoint for scope.
// Returns ErrMissing if no checkpoint has been committed for scope.
func (s *Store) Load(ctx context.Context, scope mater.Scope) (Snapshot, error) {
	if s == nil || s.cas == nil {
		return Snapshot{}, ErrNilStore
	}
	key, err := KeyForScope(scope)
	if err != nil {
		return Snapshot{}, err
	}
	entry, err := s.cas.Get(ctx, key)
	if err != nil {
		switch {
		case errors.Is(err, cas.ErrNotFound):
			return Snapshot{}, ErrMissing
		case errors.Is(err, cas.ErrClosed):
			return Snapshot{}, fmt.Errorf("%w: %v", ErrStoreClosed, err)
		default:
			return Snapshot{}, err
		}
	}
	return decodeAndVerifyEntry(scope, key, entry, s.maxPayloadBytes)
}

// BatchLoad reads and validates checkpoints for all scopes that currently exist.
// Missing scopes are omitted without error; invalid scopes or corrupt records
// fail closed.
func (s *Store) BatchLoad(ctx context.Context, scopes []mater.Scope) (map[mater.Scope]Snapshot, error) {
	if s == nil || s.cas == nil {
		return nil, ErrNilStore
	}
	if len(scopes) == 0 {
		return map[mater.Scope]Snapshot{}, nil
	}
	keys := make([]string, 0, len(scopes))
	byKey := make(map[string]mater.Scope, len(scopes))
	for _, sc := range scopes {
		k, err := KeyForScope(sc)
		if err != nil {
			return nil, err
		}
		if _, dup := byKey[k]; dup {
			continue
		}
		byKey[k] = sc
		keys = append(keys, k)
	}
	entries, err := s.cas.BatchGet(ctx, keys)
	if err != nil {
		if errors.Is(err, cas.ErrClosed) {
			return nil, fmt.Errorf("%w: %v", ErrStoreClosed, err)
		}
		return nil, err
	}
	out := make(map[mater.Scope]Snapshot, len(entries))
	for k, entry := range entries {
		sc, ok := byKey[k]
		if !ok {
			return nil, fmt.Errorf("%w: store returned unrequested key %q", ErrCorruptRecord, k)
		}
		snap, err := decodeAndVerifyEntry(sc, k, entry, s.maxPayloadBytes)
		if err != nil {
			return nil, err
		}
		out[sc] = snap
	}
	return out, nil
}

// Commit atomically writes a single-key checkpoint under lease.
//
// Definite rejections are classified distinctly as OutcomeFenced (ErrFenced),
// OutcomeVersionConflict (ErrVersionConflict), OutcomeExpiredLease
// (ErrExpiredLease), or OutcomeInvalidLease (ErrInvalidLease).
//
// Timed-out or ambiguous write errors trigger read-back reconciliation (when
// reconcileTimeout > 0): if read-back proves the exact (Scope, LastOperation,
// PayloadDigest, LogicalRevision, PreviousVersion) at Version == ExpectedVersion+1,
// Commit returns OutcomeReconciled with err == nil; otherwise it returns
// OutcomeUncertainCommit and ErrUncertainCommit (NEVER ErrMissing).
func (s *Store) Commit(ctx context.Context, lease Lease, write Write) (CommitResult, error) {
	if s == nil || s.cas == nil {
		return CommitResult{}, ErrNilStore
	}
	if err := write.Validate(); err != nil {
		return CommitResult{}, err
	}
	if len(write.Payload) > s.maxPayloadBytes {
		return CommitResult{}, fmt.Errorf("%w: payload size %d exceeds max %d", ErrInvalidRecord, len(write.Payload), s.maxPayloadBytes)
	}
	key, err := KeyForScope(write.Scope)
	if err != nil {
		return CommitResult{}, err
	}
	if lease.Key != key || lease.Scope != write.Scope || lease.Epoch == 0 || lease.token == "" {
		return CommitResult{Outcome: OutcomeInvalidLease}, fmt.Errorf("%w: lease does not match scope or lacks active credentials", ErrInvalidLease)
	}

	rec := Record{
		SchemaVersion:   SchemaVersionV1,
		Scope:           write.Scope,
		LogicalRevision: write.LogicalRevision,
		PayloadDigest:   write.PayloadDigest,
		LastOperation:   write.LastOperation,
		PreviousVersion: write.ExpectedVersion,
		Payload:         cas.CloneBytes(write.Payload),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return CommitResult{}, fmt.Errorf("%w: marshal record: %v", ErrInvalidRecord, err)
	}

	entry, casErr := s.cas.CompareAndSwap(ctx, cas.CASRequest{
		Key:             key,
		ExpectedVersion: write.ExpectedVersion,
		Value:           raw,
		LeaseToken:      lease.token,
		FenceEpoch:      lease.Epoch,
	})
	if casErr == nil {
		snap := Snapshot{
			Key:       key,
			Version:   entry.Version,
			Epoch:     entry.Epoch,
			UpdatedAt: entry.UpdatedAt,
			Record:    rec.Clone(),
		}
		return CommitResult{
			Outcome:  OutcomeApplied,
			Snapshot: snap,
		}, nil
	}

	// Definite store rejections: no mutation occurred.
	switch {
	case errors.Is(casErr, cas.ErrFenced):
		return CommitResult{Outcome: OutcomeFenced}, fmt.Errorf("%w: epoch=%d superseded", ErrFenced, lease.Epoch)

	case errors.Is(casErr, cas.ErrCASMismatch):
		return CommitResult{Outcome: OutcomeVersionConflict}, fmt.Errorf("%w: expected_version=%d", ErrVersionConflict, write.ExpectedVersion)

	case errors.Is(casErr, cas.ErrInvalidLease):
		return s.classifyInvalidLease(ctx, key, lease)

	case errors.Is(casErr, cas.ErrInvalidKey):
		return CommitResult{}, fmt.Errorf("%w: invalid key", ErrInvalidRecord)

	case errors.Is(casErr, cas.ErrClosed):
		return CommitResult{}, ErrStoreClosed
	}

	// Ambiguous or timed-out write: NEVER treat as absence. Resolve only by
	// read-back of the exact same operation and payload digest, or hold.
	if s.reconcileTimeout <= 0 {
		return CommitResult{Outcome: OutcomeUncertainCommit}, wrapUncertainError(casErr, lease.token)
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.reconcileTimeout)
	defer cancel()
	return s.reconcileReadBack(rctx, write, casErr, lease.token)
}

// Reconcile resolves a previously timed-out or interrupted Write via read-back.
// If the current stored record proves the exact same (Scope, LastOperation,
// PayloadDigest, LogicalRevision, PreviousVersion) at Version == ExpectedVersion+1,
// Reconcile returns OutcomeReconciled and nil error. Otherwise (including when
// the key is absent on read-back), it returns OutcomeUncertainCommit and
// ErrUncertainCommit — never ErrMissing.
func (s *Store) Reconcile(ctx context.Context, write Write) (CommitResult, error) {
	if s == nil || s.cas == nil {
		return CommitResult{}, ErrNilStore
	}
	if err := write.Validate(); err != nil {
		return CommitResult{}, err
	}
	return s.reconcileReadBack(ctx, write, nil, "")
}

func (s *Store) classifyInvalidLease(ctx context.Context, key string, lease Lease) (CommitResult, error) {
	if !lease.ExpiresAt.IsZero() && !s.now().Before(lease.ExpiresAt) {
		return CommitResult{Outcome: OutcomeExpiredLease}, fmt.Errorf("%w: epoch=%d expired at %s",
			ErrExpiredLease, lease.Epoch, lease.ExpiresAt.UTC().Format(time.RFC3339Nano))
	}
	if lease.issued {
		// Lease credentials originated from AcquireLease; distinguish a newer
		// fencing epoch from store-side clock expiry (e.g. clock skew).
		probeCtx := ctx
		var cancel context.CancelFunc
		if probeCtx == nil || probeCtx.Err() != nil {
			probeCtx, cancel = context.WithTimeout(context.Background(), DefaultReconcileTimeout)
			defer cancel()
		}
		if entry, err := s.cas.Get(probeCtx, key); err == nil && entry.Epoch > lease.Epoch {
			return CommitResult{Outcome: OutcomeFenced}, fmt.Errorf("%w: epoch=%d superseded by epoch=%d", ErrFenced, lease.Epoch, entry.Epoch)
		}
		return CommitResult{Outcome: OutcomeExpiredLease}, fmt.Errorf("%w: epoch=%d expired", ErrExpiredLease, lease.Epoch)
	}
	return CommitResult{Outcome: OutcomeInvalidLease}, fmt.Errorf("%w: lease rejected for epoch=%d", ErrInvalidLease, lease.Epoch)
}

func (s *Store) reconcileReadBack(ctx context.Context, write Write, cause error, redact string) (CommitResult, error) {
	snap, loadErr := s.Load(ctx, write.Scope)
	if loadErr == nil {
		if matchesWrite(snap, write) {
			return CommitResult{
				Outcome:  OutcomeReconciled,
				Snapshot: snap,
			}, nil
		}
		obs := snap.Clone()
		return CommitResult{
			Outcome:  OutcomeUncertainCommit,
			Observed: &obs,
		}, wrapUncertainError(cause, redact)
	}
	if errors.Is(loadErr, ErrMissing) {
		// An absent key after a timed-out write is NOT proof of absence.
		return CommitResult{
			Outcome:         OutcomeUncertainCommit,
			ObservedMissing: true,
		}, wrapUncertainError(cause, redact)
	}
	return CommitResult{
		Outcome: OutcomeUncertainCommit,
	}, wrapUncertainError(cause, redact)
}

func matchesWrite(snap Snapshot, write Write) bool {
	return snap.Version == write.ExpectedVersion+1 &&
		snap.Record.Scope == write.Scope &&
		snap.Record.LastOperation == write.LastOperation &&
		snap.Record.PayloadDigest == write.PayloadDigest &&
		snap.Record.LogicalRevision == write.LogicalRevision &&
		snap.Record.PreviousVersion == write.ExpectedVersion &&
		bytes.Equal(snap.Record.Payload, write.Payload)
}

func decodeAndVerifyEntry(scope mater.Scope, key string, entry cas.Entry, maxPayloadBytes int) (Snapshot, error) {
	if entry.Key != "" && entry.Key != key {
		return Snapshot{}, fmt.Errorf("%w: entry key mismatch", ErrCorruptRecord)
	}
	if entry.Version == 0 {
		return Snapshot{}, fmt.Errorf("%w: entry version must be >= 1", ErrCorruptRecord)
	}
	var rec Record
	dec := json.NewDecoder(bytes.NewReader(entry.Value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return Snapshot{}, fmt.Errorf("%w: decode json: %v", ErrCorruptRecord, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Snapshot{}, fmt.Errorf("%w: trailing data after checkpoint JSON", ErrCorruptRecord)
	}
	if rec.Scope != scope {
		return Snapshot{}, fmt.Errorf("%w: record scope does not match requested scope", ErrScopeMismatch)
	}
	if len(rec.Payload) > maxPayloadBytes {
		return Snapshot{}, fmt.Errorf("%w: stored payload size %d exceeds max %d", ErrCorruptRecord, len(rec.Payload), maxPayloadBytes)
	}
	if err := rec.Validate(); err != nil {
		return Snapshot{}, fmt.Errorf("%w: %v", ErrCorruptRecord, err)
	}
	if rec.PreviousVersion >= entry.Version {
		return Snapshot{}, fmt.Errorf("%w: previous_version %d >= entry version %d", ErrCorruptRecord, rec.PreviousVersion, entry.Version)
	}
	if entry.Version == 1 && rec.PreviousVersion != 0 {
		return Snapshot{}, fmt.Errorf("%w: initial version 1 must have previous_version 0", ErrCorruptRecord)
	}
	return Snapshot{
		Key:       key,
		Version:   entry.Version,
		Epoch:     entry.Epoch,
		UpdatedAt: entry.UpdatedAt,
		Record:    rec.Clone(),
	}, nil
}

func validateOperationID(op string) error {
	if op == "" || len(op) > maxOpIDBytes || strings.TrimSpace(op) != op || strings.IndexByte(op, 0) >= 0 {
		return fmt.Errorf("%w: invalid last_operation", ErrInvalidRecord)
	}
	return nil
}

func validateOwner(owner string) error {
	if owner == "" || len(owner) > maxOwnerBytes || strings.TrimSpace(owner) != owner || strings.IndexByte(owner, 0) >= 0 {
		return fmt.Errorf("%w: invalid owner", ErrInvalidLease)
	}
	return nil
}

func mapLeaseAcquireError(err error) error {
	switch {
	case errors.Is(err, cas.ErrInvalidLease):
		return ErrInvalidLease
	case errors.Is(err, cas.ErrInvalidKey):
		return ErrInvalidScope
	case errors.Is(err, cas.ErrFenced):
		return ErrFenced
	case errors.Is(err, cas.ErrClosed):
		return ErrStoreClosed
	default:
		return err
	}
}

func wrapUncertainError(cause error, secretToken string) error {
	if cause == nil {
		return ErrUncertainCommit
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrUncertainCommit, context.DeadlineExceeded)
	}
	if errors.Is(cause, context.Canceled) {
		return fmt.Errorf("%w: %w", ErrUncertainCommit, context.Canceled)
	}
	msg := cause.Error()
	if secretToken != "" && strings.Contains(msg, secretToken) {
		return fmt.Errorf("%w: %s", ErrUncertainCommit, strings.ReplaceAll(msg, secretToken, redactedToken))
	}
	return fmt.Errorf("%w: %w", ErrUncertainCommit, cause)
}
