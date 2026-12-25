package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Additive snapshot-ingestion sentinel errors. ScanSnapshot wraps drift, invalid
// metadata, and limit failures with existing ErrSourceInaccessible / ErrBudgetExceeded
// sentinels so callers checking either the broad or specific sentinel fail closed.
var (
	ErrInvalidSnapshot       = errors.New("memory: invalid snapshot metadata or boundary")
	ErrSnapshotDrift         = errors.New("memory: snapshot boundary or schema drifted mid-scan")
	ErrSnapshotLimitExceeded = errors.New("memory: snapshot page, item, or byte limit exceeded")
)

const defaultMaxSnapshotPages = 100000

// SourceMode classifies whether a SnapshotSource provides a durable monotonic
// journal (eligible for high-water cursor advancement) or a full-replacement
// snapshot per (SourceID, Placement).
type SourceMode string

const (
	SourceModeUnspecified    SourceMode = ""
	SourceModeDurableJournal SourceMode = "durable_journal"
	SourceModeReplacement    SourceMode = "replacement"
)

// Valid reports whether m is a recognized non-empty SourceMode.
func (m SourceMode) Valid() bool {
	return m == SourceModeDurableJournal || m == SourceModeReplacement
}

// AllowsIncrementalCursor reports whether m permits advancing PageCursor
// (HighWaterSeq and OpenKeys). Only durable monotonic journals qualify.
func (m SourceMode) AllowsIncrementalCursor() bool {
	return m == SourceModeDurableJournal
}

// SnapshotMeta describes the immutable identity and bounds of one build-scoped
// SnapshotSession opened for a single (build, SourceEntry).
type SnapshotMeta struct {
	SourceID      string     `json:"sourceId"`
	Placement     string     `json:"placement"`
	Mode          SourceMode `json:"mode"`
	Boundary      string     `json:"boundary"`
	Epoch         string     `json:"epoch,omitempty"`
	Schema        string     `json:"schema,omitempty"`
	SourceMissing bool       `json:"sourceMissing,omitempty"`
	Inaccessible  bool       `json:"inaccessible,omitempty"`
	MaxPages      int        `json:"maxPages,omitempty"`
	MaxItems      int        `json:"maxItems,omitempty"`
	MaxBytes      int        `json:"maxBytes,omitempty"`
}

// Validate checks that m identifies a valid source mode, non-empty non-count-only
// opaque boundary, matching source/placement identity, and compatible schema.
func (m SnapshotMeta) Validate(entry SourceEntry) error {
	if !m.Mode.Valid() {
		return fmt.Errorf("%w: %w: invalid source mode %q", ErrSourceInaccessible, ErrInvalidSnapshot, m.Mode)
	}
	if m.SourceID != "" && entry.SourceID != "" && m.SourceID != entry.SourceID {
		return fmt.Errorf("%w: %w: sourceId %q != entry %q", ErrSourceInaccessible, ErrInvalidSnapshot, m.SourceID, entry.SourceID)
	}
	if m.Placement != "" && entry.Placement != "" && m.Placement != entry.Placement {
		return fmt.Errorf("%w: %w: placement %q != entry %q", ErrSourceInaccessible, ErrInvalidSnapshot, m.Placement, entry.Placement)
	}
	if m.MaxPages < 0 || m.MaxItems < 0 || m.MaxBytes < 0 {
		return fmt.Errorf("%w: %w: negative snapshot bound", ErrSourceInaccessible, ErrInvalidSnapshot)
	}
	if strings.TrimSpace(m.Boundary) == "" {
		return fmt.Errorf("%w: %w: empty snapshot boundary", ErrSourceInaccessible, ErrInvalidSnapshot)
	}
	if IsCountOnlyBoundary(m.Boundary) {
		return fmt.Errorf("%w: %w: count-only boundary %q rejected", ErrSourceInaccessible, ErrInvalidSnapshot, m.Boundary)
	}
	if entry.SchemaFingerprint != "" && m.Schema != "" && m.Schema != entry.SchemaFingerprint {
		return fmt.Errorf("%w: %w: schema %q != expected %q", ErrSourceInaccessible, ErrSnapshotDrift, m.Schema, entry.SchemaFingerprint)
	}
	return nil
}

// IsCountOnlyBoundary reports whether boundary carries only a row-count marker
// (such as "42", "total=260", "eventum:reviewwatch:total=260", or
// "nectere:turnloop:total=68") without an opaque transaction, LSN, or content
// version identifier.
func IsCountOnlyBoundary(boundary string) bool {
	b := strings.TrimSpace(boundary)
	if b == "" {
		return true
	}
	if isAllDigits(b) {
		return true
	}
	tokens := strings.FieldsFunc(b, func(r rune) bool {
		return r == ':' || r == ';' || r == ',' || r == '/' || r == ' ' || r == '\t'
	})
	if len(tokens) == 0 {
		return true
	}
	hasCountKV := false
	hasStrongIdentity := false
	for i := 0; i < len(tokens); i++ {
		tok := strings.ToLower(strings.TrimSpace(tokens[i]))
		if tok == "" {
			continue
		}
		if k, v, ok := strings.Cut(tok, "="); ok {
			if isCountKey(k) && isAllDigits(v) {
				hasCountKV = true
				continue
			}
			if isIdentityKey(k) && v != "" && !isCountToken(v) {
				hasStrongIdentity = true
				continue
			}
		}
		if isCountDashToken(tok) {
			hasCountKV = true
			continue
		}
		if isAllDigits(tok) && i+1 < len(tokens) && isCountKey(strings.ToLower(strings.TrimSpace(tokens[i+1]))) {
			hasCountKV = true
			i++
			continue
		}
		if isCountKey(tok) && i+1 < len(tokens) && isAllDigits(tokens[i+1]) {
			hasCountKV = true
			i++
			continue
		}
		if isIdentityKey(tok) && i+1 < len(tokens) {
			nextTok := strings.ToLower(strings.TrimSpace(tokens[i+1]))
			if nextTok != "" && !strings.Contains(nextTok, "=") && !isCountKey(nextTok) && !isCountDashToken(nextTok) {
				hasStrongIdentity = true
				i++
				continue
			}
		}
	}
	return hasCountKV && !hasStrongIdentity
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isCountDashToken(tok string) bool {
	if k, v, ok := strings.Cut(tok, "-"); ok {
		if isCountKey(k) && isAllDigits(v) {
			return true
		}
		if isAllDigits(k) && isCountKey(v) {
			return true
		}
	}
	return false
}

func isCountToken(tok string) bool {
	if isCountKey(tok) || isCountDashToken(tok) {
		return true
	}
	if k, v, ok := strings.Cut(tok, "="); ok && isCountKey(k) && isAllDigits(v) {
		return true
	}
	return false
}

func isCountKey(k string) bool {
	switch k {
	case "total", "count", "rows", "row_count", "rowcount", "row-count", "total_rows",
		"items", "item_count", "itemcount", "len", "length", "size",
		"records", "record_count", "recordcount", "num_rows", "num_items", "num_records", "n":
		return true
	default:
		return false
	}
}

func isIdentityKey(k string) bool {
	switch k {
	case "tx", "txid", "xid", "lsn", "sha", "sha256", "digest", "hash", "sig",
		"rev", "revision", "ver", "version", "gen", "generation", "epoch", "etag",
		"commit", "wal", "wal_frame", "data_version", "dataversion", "change_counter", "changecounter",
		"seq", "max_seq", "rowid", "max_rowid", "hw", "high_water", "highwater",
		"cursor", "snap", "snapshot", "mtime_ns", "inode":
		return true
	default:
		return false
	}
}

// SnapshotLimits configures bounded paging and cumulative scan ceilings for one
// snapshot scan. Zero values for MaxPages/MaxItems/MaxBytes mean no caller-side
// cap (subject to defaultMaxSnapshotPages safety guard and session Meta bounds).
type SnapshotLimits struct {
	PageSize        int
	MaxPages        int
	MaxItems        int
	MaxBytes        int
	ExpectedTenant  string
	ExpectedSubject string
}

// SnapshotBudget tracks cumulative scanned items and encoded JSON bytes across
// one or more source scans in a single build pass. Passing a non-nil
// SnapshotBudget avoids the 0==unbounded ambiguity when remaining capacity hits 0.
type SnapshotBudget struct {
	MaxItems  int
	MaxBytes  int
	UsedItems int
	UsedBytes int
}

// SnapshotSession represents one repeatable build-scoped read session opened for
// a single (build, SourceEntry). Callers must invoke Close on all return paths;
// Close must be idempotent. Pages may either echo Meta().Boundary in
// SourcePage.ReadBoundary or leave ReadBoundary empty to inherit Meta().Boundary;
// any non-empty ReadBoundary differing from Meta().Boundary triggers ErrSnapshotDrift.
type SnapshotSession interface {
	Meta() SnapshotMeta
	ReadPage(ctx context.Context, offset int, pageSize int) (SourcePage, error)
	Close() error
}

// SnapshotSource is an optional opt-in capability extending PagedSource with
// repeatable build-scoped snapshot sessions. Existing PagedSource callers remain
// 100% compatible without implementing SnapshotSource.
type SnapshotSource interface {
	PagedSource
	OpenSnapshot(ctx context.Context, entry SourceEntry, cursor PageCursor) (SnapshotSession, error)
}

// SnapshotScanResult captures the bounded records, validated metadata, and
// next-build cursor produced by ScanSnapshot or ScanSnapshotWithBudget.
type SnapshotScanResult struct {
	Meta          SnapshotMeta
	Records       []SourceRecord
	NextCursor    PageCursor
	PagesRead     int
	TotalItems    int
	TotalBytes    int
	SourceMissing bool
}

// EncodedRecordBytes returns the deterministic encoded JSON byte length of rec
// used for cumulative MaxBytes accounting across ingestion checks.
func EncodedRecordBytes(rec SourceRecord) int {
	b, err := json.Marshal(rec)
	if err != nil {
		return len(rec.Body)
	}
	return len(b)
}

// ScanSnapshot opens a single build-scoped SnapshotSession on src, enforces
// boundary/schema stability, cancellation, and bounded page/item/byte limits,
// guarantees idempotent Close on all paths, and returns the scanned records and
// cursor (zeroed for SourceModeReplacement).
func ScanSnapshot(
	ctx context.Context,
	src SnapshotSource,
	entry SourceEntry,
	cursor PageCursor,
	limits SnapshotLimits,
) (SnapshotScanResult, error) {
	var budget *SnapshotBudget
	if limits.MaxItems > 0 || limits.MaxBytes > 0 {
		budget = &SnapshotBudget{
			MaxItems: limits.MaxItems,
			MaxBytes: limits.MaxBytes,
		}
	}
	return ScanSnapshotWithBudget(ctx, src, entry, cursor, limits, budget)
}

// ScanSnapshotWithBudget behaves like ScanSnapshot while accounting scanned
// items and encoded record bytes against a shared multi-source SnapshotBudget.
func ScanSnapshotWithBudget(
	ctx context.Context,
	src SnapshotSource,
	entry SourceEntry,
	cursor PageCursor,
	limits SnapshotLimits,
	budget *SnapshotBudget,
) (SnapshotScanResult, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotScanResult{}, err
	}
	if limits.PageSize < 0 || limits.MaxPages < 0 || limits.MaxItems < 0 || limits.MaxBytes < 0 {
		return SnapshotScanResult{}, fmt.Errorf("%w: %w: negative snapshot limit", ErrSourceInaccessible, ErrInvalidSnapshot)
	}
	if budget != nil && (budget.MaxItems < 0 || budget.MaxBytes < 0 || budget.UsedItems < 0 || budget.UsedBytes < 0) {
		return SnapshotScanResult{}, fmt.Errorf("%w: %w: negative snapshot budget", ErrSourceInaccessible, ErrInvalidSnapshot)
	}
	if src == nil {
		if entry.Required {
			return SnapshotScanResult{}, fmt.Errorf("%w: %s", ErrMissingRequiredSource, SourceKey(entry.SourceID, entry.Placement))
		}
		return SnapshotScanResult{SourceMissing: true}, nil
	}

	sess, openErr := src.OpenSnapshot(ctx, entry, cursor)
	if ctx.Err() != nil {
		if sess != nil {
			_ = sess.Close()
		}
		return SnapshotScanResult{}, ctx.Err()
	}
	if openErr != nil {
		if sess != nil {
			_ = sess.Close()
		}
		if errors.Is(openErr, ErrMissingRequiredSource) || errors.Is(openErr, ErrSourceInaccessible) ||
			errors.Is(openErr, ErrInvalidSnapshot) || errors.Is(openErr, ErrBudgetExceeded) {
			return SnapshotScanResult{}, openErr
		}
		return SnapshotScanResult{}, fmt.Errorf("%w: %s: %v", ErrSourceInaccessible, SourceKey(entry.SourceID, entry.Placement), openErr)
	}
	if sess == nil {
		return SnapshotScanResult{}, fmt.Errorf("%w: %w: nil snapshot session", ErrSourceInaccessible, ErrInvalidSnapshot)
	}

	closed := false
	closeSession := func() error {
		if closed {
			return nil
		}
		closed = true
		return sess.Close()
	}
	defer func() {
		_ = closeSession()
	}()

	meta := sess.Meta()
	var res SnapshotScanResult
	res.Meta = meta
	if meta.SourceMissing {
		if entry.Required {
			return SnapshotScanResult{}, fmt.Errorf("%w: %s", ErrMissingRequiredSource, SourceKey(entry.SourceID, entry.Placement))
		}
		res.SourceMissing = true
		if cerr := closeSession(); cerr != nil {
			return SnapshotScanResult{}, fmt.Errorf("%w: close snapshot session: %v", ErrSourceInaccessible, cerr)
		}
		return res, nil
	}
	if meta.Inaccessible {
		return SnapshotScanResult{}, fmt.Errorf("%w: %s", ErrSourceInaccessible, SourceKey(entry.SourceID, entry.Placement))
	}
	if err := meta.Validate(entry); err != nil {
		return SnapshotScanResult{}, err
	}

	effPageSize := limits.PageSize
	if effPageSize <= 0 {
		effPageSize = defaultPageSize
	}
	if entry.MaxPageSize > 0 && effPageSize > entry.MaxPageSize {
		effPageSize = entry.MaxPageSize
	}

	effMaxPages := tightenBound(limits.MaxPages, meta.MaxPages)
	if effMaxPages <= 0 || effMaxPages > defaultMaxSnapshotPages {
		effMaxPages = defaultMaxSnapshotPages
	}
	sessMaxItems := tightenBound(limits.MaxItems, meta.MaxItems)
	sessMaxBytes := tightenBound(limits.MaxBytes, meta.MaxBytes)

	var openSet map[string]struct{}
	if meta.Mode.AllowsIncrementalCursor() {
		res.NextCursor.HighWaterSeq = cursor.HighWaterSeq
		openSet = make(map[string]struct{}, len(cursor.OpenKeys))
		for _, k := range cursor.OpenKeys {
			openSet[k] = struct{}{}
		}
	}

	pinnedSchema := meta.Schema
	offset := 0
	for {
		if err := ctx.Err(); err != nil {
			return SnapshotScanResult{}, err
		}
		page, readErr := sess.ReadPage(ctx, offset, effPageSize)
		if ctx.Err() != nil {
			return SnapshotScanResult{}, ctx.Err()
		}
		if readErr != nil {
			if errors.Is(readErr, ErrSourceInaccessible) || errors.Is(readErr, ErrMissingRequiredSource) ||
				errors.Is(readErr, ErrSnapshotDrift) || errors.Is(readErr, ErrBudgetExceeded) {
				return SnapshotScanResult{}, readErr
			}
			return SnapshotScanResult{}, fmt.Errorf("%w: %s: %v", ErrSourceInaccessible, SourceKey(entry.SourceID, entry.Placement), readErr)
		}
		if page.Inaccessible {
			return SnapshotScanResult{}, fmt.Errorf("%w: %s", ErrSourceInaccessible, SourceKey(entry.SourceID, entry.Placement))
		}
		if page.SourceMissing {
			if res.PagesRead > 0 {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: source %s disappeared mid-scan at page %d", ErrSourceInaccessible, ErrSnapshotDrift, SourceKey(entry.SourceID, entry.Placement), res.PagesRead+1)
			}
			if entry.Required {
				return SnapshotScanResult{}, fmt.Errorf("%w: %s", ErrMissingRequiredSource, SourceKey(entry.SourceID, entry.Placement))
			}
			res.SourceMissing = true
			if cerr := closeSession(); cerr != nil {
				return SnapshotScanResult{}, fmt.Errorf("%w: close snapshot session: %v", ErrSourceInaccessible, cerr)
			}
			return res, nil
		}

		res.PagesRead++

		// Validate boundary and schema stability on every page.
		if page.ReadBoundary != "" {
			if IsCountOnlyBoundary(page.ReadBoundary) {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: page %d emitted count-only boundary %q", ErrSourceInaccessible, ErrInvalidSnapshot, res.PagesRead, page.ReadBoundary)
			}
			if page.ReadBoundary != meta.Boundary {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: boundary drifted on page %d (%q -> %q)", ErrSourceInaccessible, ErrSnapshotDrift, res.PagesRead, meta.Boundary, page.ReadBoundary)
			}
		}
		if page.Schema != "" {
			if entry.SchemaFingerprint != "" && page.Schema != entry.SchemaFingerprint {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: page %d schema %q != expected %q", ErrSourceInaccessible, ErrSnapshotDrift, res.PagesRead, page.Schema, entry.SchemaFingerprint)
			}
			if pinnedSchema == "" {
				pinnedSchema = page.Schema
				res.Meta.Schema = page.Schema
			} else if page.Schema != pinnedSchema {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: schema drifted on page %d (%q -> %q)", ErrSourceInaccessible, ErrSnapshotDrift, res.PagesRead, pinnedSchema, page.Schema)
			}
		}

		// Reject oversized pages and non-advancing offsets BEFORE admitting records.
		if len(page.Records) > effPageSize {
			return SnapshotScanResult{}, fmt.Errorf("%w: %w: page %d returned %d records > effective page size %d", ErrSourceInaccessible, ErrSnapshotLimitExceeded, res.PagesRead, len(page.Records), effPageSize)
		}
		if page.HasMore && page.NextOffset <= offset {
			return SnapshotScanResult{}, fmt.Errorf("%w: %s: non-advancing page offset %d -> %d", ErrSourceInaccessible, SourceKey(entry.SourceID, entry.Placement), offset, page.NextOffset)
		}

		for _, rawRec := range page.Records {
			rec := rawRec
			if rec.SourceID == "" {
				rec.SourceID = entry.SourceID
			}
			if rec.Placement == "" {
				rec.Placement = entry.Placement
			}
			if rec.Lineage == "" {
				rec.Lineage = entry.Lineage
			}
			if rec.Role == "" {
				rec.Role = entry.Role
			}

			recBytes := EncodedRecordBytes(rec)
			if sessMaxItems > 0 && res.TotalItems+1 > sessMaxItems {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: session item count %d exceeds cap %d on page %d", ErrBudgetExceeded, ErrSnapshotLimitExceeded, res.TotalItems+1, sessMaxItems, res.PagesRead)
			}
			if budget != nil && budget.MaxItems > 0 && budget.UsedItems+1 > budget.MaxItems {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: cumulative item count %d exceeds cap %d on page %d", ErrBudgetExceeded, ErrSnapshotLimitExceeded, budget.UsedItems+1, budget.MaxItems, res.PagesRead)
			}
			if sessMaxBytes > 0 && res.TotalBytes+recBytes > sessMaxBytes {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: session bytes %d exceeds cap %d on page %d", ErrBudgetExceeded, ErrSnapshotLimitExceeded, res.TotalBytes+recBytes, sessMaxBytes, res.PagesRead)
			}
			if budget != nil && budget.MaxBytes > 0 && budget.UsedBytes+recBytes > budget.MaxBytes {
				return SnapshotScanResult{}, fmt.Errorf("%w: %w: cumulative bytes %d exceeds cap %d on page %d", ErrBudgetExceeded, ErrSnapshotLimitExceeded, budget.UsedBytes+recBytes, budget.MaxBytes, res.PagesRead)
			}

			res.TotalItems++
			res.TotalBytes += recBytes
			if budget != nil {
				budget.UsedItems++
				budget.UsedBytes += recBytes
			}
			res.Records = append(res.Records, rec)

			if meta.Mode.AllowsIncrementalCursor() && matchesExpectedScope(rec, limits.ExpectedTenant, limits.ExpectedSubject) {
				if rec.Seq > res.NextCursor.HighWaterSeq {
					res.NextCursor.HighWaterSeq = rec.Seq
				}
				if rk := effectiveRecordKey(rec); rk != "" {
					if rec.Status == RecordOpen {
						openSet[rk] = struct{}{}
					} else {
						delete(openSet, rk)
					}
				}
			}
		}

		if !page.HasMore {
			break
		}
		if res.PagesRead >= effMaxPages {
			return SnapshotScanResult{}, fmt.Errorf("%w: %w: page count reached ceiling %d with HasMore=true", ErrBudgetExceeded, ErrSnapshotLimitExceeded, effMaxPages)
		}
		offset = page.NextOffset
	}

	if err := ctx.Err(); err != nil {
		return SnapshotScanResult{}, err
	}
	if entry.SchemaFingerprint != "" && pinnedSchema != entry.SchemaFingerprint {
		return SnapshotScanResult{}, fmt.Errorf("%w: %w: missing or mismatched schema %q != expected %q", ErrSourceInaccessible, ErrSnapshotDrift, pinnedSchema, entry.SchemaFingerprint)
	}
	if meta.Mode.AllowsIncrementalCursor() && len(openSet) > 0 {
		res.NextCursor.OpenKeys = make([]string, 0, len(openSet))
		for k := range openSet {
			res.NextCursor.OpenKeys = append(res.NextCursor.OpenKeys, k)
		}
		sort.Strings(res.NextCursor.OpenKeys)
	}
	if cerr := closeSession(); cerr != nil {
		return SnapshotScanResult{}, fmt.Errorf("%w: close snapshot session: %v", ErrSourceInaccessible, cerr)
	}
	return res, nil
}

func tightenBound(a, b int) int {
	switch {
	case a > 0 && b > 0:
		return min(a, b)
	case a > 0:
		return a
	case b > 0:
		return b
	default:
		return 0
	}
}

func matchesExpectedScope(rec SourceRecord, tenant, subject string) bool {
	if tenant != "" && rec.Tenant != tenant {
		return false
	}
	if subject != "" && rec.Subject != subject {
		return false
	}
	return true
}

// StaticSnapshotSource is a pure-stdlib thread-safe reference SnapshotSource
// (and PagedSource) supporting both SourceModeDurableJournal and
// SourceModeReplacement with content-addressed opaque boundaries, epoch
// tracking, repeatable build-scoped isolation, and session lifecycle counters.
type StaticSnapshotSource struct {
	mu           sync.RWMutex
	mode         SourceMode
	epoch        string
	schema       string
	rev          uint64
	records      map[string]SourceRecord
	missing      bool
	inaccessible bool

	openCount  atomic.Int64
	closeCount atomic.Int64
}

var _ SnapshotSource = (*StaticSnapshotSource)(nil)

// NewStaticSnapshotSource constructs a StaticSnapshotSource in mode with initial records.
// Empty mode defaults to SourceModeDurableJournal.
func NewStaticSnapshotSource(mode SourceMode, records ...SourceRecord) *StaticSnapshotSource {
	if !mode.Valid() {
		mode = SourceModeDurableJournal
	}
	s := &StaticSnapshotSource{
		mode:    mode,
		epoch:   "epoch-1",
		schema:  "mater.static.snapshot/v1",
		records: make(map[string]SourceRecord, len(records)),
	}
	s.AddOrUpdate(records...)
	return s
}

// SetSchema updates the schema reported by subsequent snapshots.
func (s *StaticSnapshotSource) SetSchema(schema string) {
	s.mu.Lock()
	s.schema = schema
	s.rev++
	s.mu.Unlock()
}

// SetEpoch updates the source epoch (e.g., on journal compaction or reset).
func (s *StaticSnapshotSource) SetEpoch(epoch string) {
	s.mu.Lock()
	s.epoch = epoch
	s.rev++
	s.mu.Unlock()
}

// SetMissing toggles SourceMissing on subsequent opens/reads.
func (s *StaticSnapshotSource) SetMissing(missing bool) {
	s.mu.Lock()
	s.missing = missing
	s.mu.Unlock()
}

// SetInaccessible toggles Inaccessible on subsequent opens/reads.
func (s *StaticSnapshotSource) SetInaccessible(inaccessible bool) {
	s.mu.Lock()
	s.inaccessible = inaccessible
	s.mu.Unlock()
}

// AddOrUpdate upserts records into the live backing map without affecting any
// already-opened SnapshotSession.
func (s *StaticSnapshotSource) AddOrUpdate(records ...SourceRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range records {
		rk := effectiveRecordKey(r)
		if rk == "" {
			rk = strconv.Itoa(len(s.records) + 1)
		}
		s.records[rk] = cloneSourceRecord(r)
	}
	s.rev++
}

// Delete removes recordKey from the live backing map without affecting any
// already-opened SnapshotSession.
func (s *StaticSnapshotSource) Delete(recordKey string) {
	s.mu.Lock()
	delete(s.records, recordKey)
	s.rev++
	s.mu.Unlock()
}

// OpenCount returns the number of OpenSnapshot calls that returned a session.
func (s *StaticSnapshotSource) OpenCount() int { return int(s.openCount.Load()) }

// CloseCount returns the number of distinct opened sessions that were closed.
func (s *StaticSnapshotSource) CloseCount() int { return int(s.closeCount.Load()) }

// OpenSnapshot captures a point-in-time immutable snapshot of s under lock so
// subsequent mutations cannot shift pages or tear records within this session.
func (s *StaticSnapshotSource) OpenSnapshot(ctx context.Context, entry SourceEntry, cursor PageCursor) (SnapshotSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	missing := s.missing
	inacc := s.inaccessible
	mode := s.mode
	epoch := s.epoch
	schema := s.schema
	rev := s.rev

	all := make([]SourceRecord, 0, len(s.records))
	for _, rec := range s.records {
		all = append(all, cloneSourceRecord(rec))
	}
	s.mu.RUnlock()

	sort.Slice(all, func(i, j int) bool {
		if all[i].Seq != all[j].Seq {
			return all[i].Seq < all[j].Seq
		}
		return effectiveRecordKey(all[i]) < effectiveRecordKey(all[j])
	})

	boundary := computeSnapshotBoundary(mode, epoch, rev, all)
	var filtered []SourceRecord
	if mode.AllowsIncrementalCursor() && (cursor.HighWaterSeq > 0 || len(cursor.OpenKeys) > 0) {
		openSet := make(map[string]struct{}, len(cursor.OpenKeys))
		for _, k := range cursor.OpenKeys {
			openSet[k] = struct{}{}
		}
		for _, rec := range all {
			rk := effectiveRecordKey(rec)
			if rec.Seq > cursor.HighWaterSeq {
				filtered = append(filtered, rec)
				continue
			}
			if _, ok := openSet[rk]; ok {
				filtered = append(filtered, rec)
			}
		}
	} else {
		filtered = all
	}

	s.openCount.Add(1)
	meta := SnapshotMeta{
		SourceID:      entry.SourceID,
		Placement:     entry.Placement,
		Mode:          mode,
		Boundary:      boundary,
		Epoch:         epoch,
		Schema:        schema,
		SourceMissing: missing,
		Inaccessible:  inacc,
	}
	return &staticSnapshotSession{
		parent:  s,
		meta:    meta,
		records: filtered,
	}, nil
}

// ReadPage implements legacy PagedSource by opening a single-page snapshot and
// closing it immediately.
func (s *StaticSnapshotSource) ReadPage(ctx context.Context, entry SourceEntry, cursor PageCursor, offset int, pageSize int) (SourcePage, error) {
	sess, err := s.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return SourcePage{}, err
	}
	defer sess.Close()
	meta := sess.Meta()
	if meta.SourceMissing {
		return SourcePage{SourceMissing: true}, nil
	}
	if meta.Inaccessible {
		return SourcePage{Inaccessible: true}, nil
	}
	return sess.ReadPage(ctx, offset, pageSize)
}

type staticSnapshotSession struct {
	parent  *StaticSnapshotSource
	meta    SnapshotMeta
	records []SourceRecord

	mu     sync.Mutex
	closed bool
}

func (sess *staticSnapshotSession) Meta() SnapshotMeta { return sess.meta }

func (sess *staticSnapshotSession) ReadPage(ctx context.Context, offset int, pageSize int) (SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return SourcePage{}, err
	}
	sess.mu.Lock()
	closed := sess.closed
	sess.mu.Unlock()
	if closed {
		return SourcePage{Inaccessible: true}, fmt.Errorf("%w: snapshot session closed", ErrSourceInaccessible)
	}
	if sess.meta.SourceMissing {
		return SourcePage{SourceMissing: true}, nil
	}
	if sess.meta.Inaccessible {
		return SourcePage{Inaccessible: true}, nil
	}
	if offset < 0 {
		return SourcePage{Inaccessible: true}, fmt.Errorf("%w: negative offset %d", ErrSourceInaccessible, offset)
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	if offset >= len(sess.records) {
		return SourcePage{
			NextOffset:   offset,
			HasMore:      false,
			ReadBoundary: sess.meta.Boundary,
			Schema:       sess.meta.Schema,
		}, nil
	}
	end := min(offset+pageSize, len(sess.records))
	batch := make([]SourceRecord, end-offset)
	for i, rec := range sess.records[offset:end] {
		batch[i] = cloneSourceRecord(rec)
	}
	return SourcePage{
		Records:      batch,
		NextOffset:   end,
		HasMore:      end < len(sess.records),
		ReadBoundary: sess.meta.Boundary,
		Schema:       sess.meta.Schema,
	}, nil
}

func (sess *staticSnapshotSession) Close() error {
	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return nil
	}
	sess.closed = true
	sess.records = nil
	sess.mu.Unlock()
	if sess.parent != nil {
		sess.parent.closeCount.Add(1)
	}
	return nil
}

func computeSnapshotBoundary(mode SourceMode, epoch string, rev uint64, records []SourceRecord) string {
	h := sha256.New()
	_, _ = h.Write([]byte(mode))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(epoch))
	_, _ = h.Write([]byte{0})
	for _, rec := range records {
		b, _ := json.Marshal(rec)
		_, _ = h.Write(b)
		_, _ = h.Write([]byte{'\n'})
	}
	digest := hex.EncodeToString(h.Sum(nil))
	return fmt.Sprintf("static:%s:epoch=%s:rev=%d:sha256=%s", mode, epoch, rev, digest[:16])
}

func cloneSourceRecord(r SourceRecord) SourceRecord {
	cp := r
	if r.AccessLabels != nil {
		cp.AccessLabels = append([]string(nil), r.AccessLabels...)
	}
	if r.Metadata != nil {
		cp.Metadata = make(map[string]string, len(r.Metadata))
		for k, v := range r.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}
