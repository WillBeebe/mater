package contracttest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater/memory"
)

// MutableSnapshotSource extends memory.SnapshotSource with mutation and session
// lifecycle hooks for the additive I01-I07 snapshot ingestion conformance suite.
type MutableSnapshotSource interface {
	memory.SnapshotSource
	AddOrUpdate(records ...memory.SourceRecord)
	Delete(recordKey string)
	OpenCount() int
	CloseCount() int
}

// SnapshotIngestionHarness configures the additive I01-I07 snapshot ingestion
// checks without changing the 53 legacy conformance checks.
type SnapshotIngestionHarness struct {
	// NewSource constructs a MutableSnapshotSource in mode with initial records.
	// When nil, SnapshotIngestion defaults to memory.NewStaticSnapshotSource.
	NewSource func(t *testing.T, mode memory.SourceMode, initial ...memory.SourceRecord) MutableSnapshotSource
}

type interceptSnapshotSource struct {
	inner      memory.SnapshotSource
	mutateMeta func(memory.SnapshotMeta) memory.SnapshotMeta
	onReadPage func(call int, offset, pageSize int, next func() (memory.SourcePage, error)) (memory.SourcePage, error)
	readCalls  atomic.Int64
	openCalls  atomic.Int64
	closeCalls atomic.Int64
}

func (s *interceptSnapshotSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset int, pageSize int) (memory.SourcePage, error) {
	return s.inner.ReadPage(ctx, entry, cursor, offset, pageSize)
}

func (s *interceptSnapshotSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor) (memory.SnapshotSession, error) {
	sess, err := s.inner.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return nil, err
	}
	s.openCalls.Add(1)
	return &interceptSnapshotSession{parent: s, inner: sess}, nil
}

type interceptSnapshotSession struct {
	parent *interceptSnapshotSource
	inner  memory.SnapshotSession
	closed atomic.Bool
}

func (s *interceptSnapshotSession) Meta() memory.SnapshotMeta {
	m := s.inner.Meta()
	if s.parent.mutateMeta != nil {
		return s.parent.mutateMeta(m)
	}
	return m
}

func (s *interceptSnapshotSession) ReadPage(ctx context.Context, offset int, pageSize int) (memory.SourcePage, error) {
	call := int(s.parent.readCalls.Add(1))
	next := func() (memory.SourcePage, error) {
		return s.inner.ReadPage(ctx, offset, pageSize)
	}
	if s.parent.onReadPage != nil {
		return s.parent.onReadPage(call, offset, pageSize, next)
	}
	return next()
}

func (s *interceptSnapshotSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		s.parent.closeCalls.Add(1)
	}
	return s.inner.Close()
}

// makeExactSizeRecord constructs a deterministic SourceRecord whose encoded JSON
// length (memory.EncodedRecordBytes) equals wantBytes exactly.
func makeExactSizeRecord(t *testing.T, idx int, seq uint64, wantBytes int) memory.SourceRecord {
	t.Helper()
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	rec := memory.SourceRecord{
		SourceID:     "src-a",
		Placement:    "seat-a",
		Lineage:      "lin-a",
		Role:         memory.RolePrimary,
		RecordKey:    fmt.Sprintf("rk-%02d", idx),
		LogicalID:    fmt.Sprintf("lg-%02d", idx),
		Version:      1,
		Seq:          seq,
		Status:       memory.RecordClosed,
		EventTime:    baseTime,
		RecordedTime: baseTime,
		UpdatedAt:    baseTime,
		Tenant:       "demo",
		Subject:      "observer",
		Principal:    "operator",
		Conversation: "release",
		Purpose:      "inspect",
		Author:       "editor",
		Attribution:  memory.AttributionSelf,
		Body:         "",
	}
	baseSize := memory.EncodedRecordBytes(rec)
	if baseSize > wantBytes {
		t.Fatalf("makeExactSizeRecord: base JSON size %d exceeds target %d", baseSize, wantBytes)
	}
	rec.Body = strings.Repeat("x", wantBytes-baseSize)
	if got := memory.EncodedRecordBytes(rec); got != wantBytes {
		t.Fatalf("makeExactSizeRecord(%d): encoded size = %d, want %d", idx, got, wantBytes)
	}
	return rec
}

// SnapshotIngestion runs the 7 additive snapshot-ingestion conformance checks
// (I01-I07): boundary/schema drift & count-only rejection, mid-scan isolation,
// non-advancing/oversize/MaxPages bounds, single-source and multi-source
// cumulative MaxBytes/MaxItems caps, durable-journal vs replacement cursors,
// and cancellation + idempotent Close cleanup.
func SnapshotIngestion(t *testing.T, h SnapshotIngestionHarness) {
	t.Helper()
	newSource := h.NewSource
	if newSource == nil {
		newSource = func(_ *testing.T, mode memory.SourceMode, initial ...memory.SourceRecord) MutableSnapshotSource {
			return memory.NewStaticSnapshotSource(mode, initial...)
		}
	}

	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entryA := memory.SourceEntry{
		SourceID: "src-a", Placement: "seat-a", Lineage: "lin-a",
		Role: memory.RolePrimary, Writer: "writer-a", Required: true,
	}
	entryB := memory.SourceEntry{
		SourceID: "src-b", Placement: "seat-a", Lineage: "lin-b",
		Role: memory.RolePrimary, Writer: "writer-b", Required: true,
	}
	makeRec := func(rk string, seq uint64, status memory.RecordStatus, body string) memory.SourceRecord {
		return memory.SourceRecord{
			SourceID: "src-a", Placement: "seat-a", Lineage: "lin-a", Role: memory.RolePrimary,
			RecordKey: rk, LogicalID: "log-" + rk, Version: 1, Seq: seq, Status: status,
			EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
			Tenant: "demo", Subject: "observer", Principal: "operator", Conversation: "release",
			Purpose: "inspect", Author: "editor", Attribution: memory.AttributionSelf, Body: body,
		}
	}

	t.Run("I01_BoundarySchemaDriftAndCountOnlyRejection", func(t *testing.T) {
		recs := []memory.SourceRecord{
			makeRec("rk-1", 1, memory.RecordClosed, "b1"),
			makeRec("rk-2", 2, memory.RecordClosed, "b2"),
			makeRec("rk-3", 3, memory.RecordClosed, "b3"),
			makeRec("rk-4", 4, memory.RecordClosed, "b4"),
		}

		// Subcase A: Reject count-only/empty boundaries and invalid SourceMode.
		for _, badBoundary := range []string{"", "4", "total=4", "eventum:reviewwatch:total=4", "nectere:turnloop:total=4", "count:4", "sha256:count-4"} {
			src := newSource(t, memory.SourceModeDurableJournal, recs...)
			wrapped := &interceptSnapshotSource{
				inner: src,
				mutateMeta: func(m memory.SnapshotMeta) memory.SnapshotMeta {
					m.Boundary = badBoundary
					return m
				},
			}
			_, err := memory.ScanSnapshot(t.Context(), wrapped, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
			if !errors.Is(err, memory.ErrInvalidSnapshot) || !errors.Is(err, memory.ErrSourceInaccessible) {
				t.Fatalf("I01 bad boundary %q: err=%v, want ErrInvalidSnapshot+ErrSourceInaccessible", badBoundary, err)
			}
			if src.OpenCount() != src.CloseCount() {
				t.Fatalf("I01 bad boundary %q leaked session: open=%d close=%d", badBoundary, src.OpenCount(), src.CloseCount())
			}
		}
		srcBadMode := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapBadMode := &interceptSnapshotSource{
			inner: srcBadMode,
			mutateMeta: func(m memory.SnapshotMeta) memory.SnapshotMeta {
				m.Mode = memory.SourceModeUnspecified
				return m
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapBadMode, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrInvalidSnapshot) || srcBadMode.OpenCount() != srcBadMode.CloseCount() {
			t.Fatalf("I01 invalid mode: err=%v open=%d close=%d", err, srcBadMode.OpenCount(), srcBadMode.CloseCount())
		}

		// Subcase B: ReadBoundary drift between page 1 and page 2.
		srcDrift := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapDrift := &interceptSnapshotSource{
			inner: srcDrift,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil && call == 2 {
					pg.ReadBoundary = "snap-drifted-page-2"
				}
				return pg, err
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapDrift, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSnapshotDrift) || !errors.Is(err, memory.ErrSourceInaccessible) {
			t.Fatalf("I01 boundary drift: err=%v, want ErrSnapshotDrift+ErrSourceInaccessible", err)
		}
		if srcDrift.OpenCount() != srcDrift.CloseCount() {
			t.Fatalf("I01 boundary drift leaked session: open=%d close=%d", srcDrift.OpenCount(), srcDrift.CloseCount())
		}

		// Subcase C: Schema drift on page 2 + entry.SchemaFingerprint mismatch.
		srcSchema := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapSchema := &interceptSnapshotSource{
			inner: srcSchema,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil && call == 2 {
					pg.Schema = "schema/v2-drifted"
				}
				return pg, err
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapSchema, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSnapshotDrift) {
			t.Fatalf("I01 schema drift: err=%v, want ErrSnapshotDrift", err)
		}

		entryFP := entryA
		entryFP.SchemaFingerprint = "expected-schema/v99"
		if _, err := memory.ScanSnapshot(t.Context(), srcSchema, entryFP, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSnapshotDrift) {
			t.Fatalf("I01 schema fingerprint mismatch: err=%v, want ErrSnapshotDrift", err)
		}
		if srcSchema.OpenCount() != srcSchema.CloseCount() {
			t.Fatalf("I01 schema checks leaked session: open=%d close=%d", srcSchema.OpenCount(), srcSchema.CloseCount())
		}
	})

	t.Run("I02_MidScanKeyShiftAndSameCountReplacementIsolation", func(t *testing.T) {
		initial := []memory.SourceRecord{
			makeRec("rk-2", 2, memory.RecordClosed, "body-2"),
			makeRec("rk-4", 4, memory.RecordClosed, "body-4"),
			makeRec("rk-6", 6, memory.RecordClosed, "body-6"),
			makeRec("rk-8", 8, memory.RecordClosed, "body-8-orig"),
		}

		// Subcase A: Insert earlier closed key (seq=1, rk-1) between page 1 and page 2.
		src := newSource(t, memory.SourceModeDurableJournal, initial...)
		wrapInsert := &interceptSnapshotSource{
			inner: src,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil && call == 1 {
					src.AddOrUpdate(makeRec("rk-1", 1, memory.RecordClosed, "body-1-late"))
				}
				return pg, err
			},
		}
		res1, err := memory.ScanSnapshot(t.Context(), wrapInsert, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
		if err != nil {
			t.Fatalf("I02 insert mid-scan: %v", err)
		}
		gotKeys := make([]string, len(res1.Records))
		for i, r := range res1.Records {
			gotKeys[i] = r.RecordKey
		}
		wantPre := []string{"rk-2", "rk-4", "rk-6", "rk-8"}
		if !slices.Equal(gotKeys, wantPre) {
			t.Fatalf("I02 torn/shifted snapshot: got keys %v, want %v", gotKeys, wantPre)
		}
		if src.OpenCount() != 1 || src.CloseCount() != 1 {
			t.Fatalf("I02 insert session counts open=%d close=%d, want 1/1", src.OpenCount(), src.CloseCount())
		}

		// Follow-up uncontested scan observes all 5 records with distinct boundary.
		resAfterInsert, err := memory.ScanSnapshot(t.Context(), src, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
		if err != nil || len(resAfterInsert.Records) != 5 || resAfterInsert.Meta.Boundary == res1.Meta.Boundary {
			t.Fatalf("I02 follow-up scan: len=%d err=%v boundarySame=%v", len(resAfterInsert.Records), err, resAfterInsert.Meta.Boundary == res1.Meta.Boundary)
		}

		// Subcase B: Replace rk-8 body without changing row count (4 -> 4) mid-scan.
		srcRepl := newSource(t, memory.SourceModeReplacement, initial...)
		wrapRepl := &interceptSnapshotSource{
			inner: srcRepl,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil && call == 1 {
					srcRepl.AddOrUpdate(makeRec("rk-8", 8, memory.RecordClosed, "body-8-mutated"))
				}
				return pg, err
			},
		}
		res2, err := memory.ScanSnapshot(t.Context(), wrapRepl, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
		if err != nil || len(res2.Records) != 4 || res2.Records[3].Body != "body-8-orig" {
			t.Fatalf("I02 same-count replacement leaked mid-scan mutation: res=%+v err=%v", res2.Records, err)
		}
		res2Post, err := memory.ScanSnapshot(t.Context(), srcRepl, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
		if err != nil || len(res2Post.Records) != 4 || res2Post.Records[3].Body != "body-8-mutated" {
			t.Fatalf("I02 post-replacement scan failed: err=%v", err)
		}
		if res2Post.Meta.Boundary == res2.Meta.Boundary {
			t.Fatalf("I02 same-count mutation produced identical boundary %q (count-only bug)", res2Post.Meta.Boundary)
		}
	})

	t.Run("I03_NonAdvancingOversizedMidScanMissingAndMaxPages", func(t *testing.T) {
		recs := []memory.SourceRecord{
			makeRec("rk-1", 1, memory.RecordClosed, "b1"),
			makeRec("rk-2", 2, memory.RecordClosed, "b2"),
			makeRec("rk-3", 3, memory.RecordClosed, "b3"),
			makeRec("rk-4", 4, memory.RecordClosed, "b4"),
			makeRec("rk-5", 5, memory.RecordClosed, "b5"),
		}

		// Subcase A: Non-advancing offset (HasMore=true, NextOffset==offset).
		srcA := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapA := &interceptSnapshotSource{
			inner: srcA,
			onReadPage: func(_ int, offset, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil {
					pg.HasMore = true
					pg.NextOffset = offset
				}
				return pg, err
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapA, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSourceInaccessible) || wrapA.readCalls.Load() != 1 {
			t.Fatalf("I03 non-advancing: err=%v calls=%d, want ErrSourceInaccessible/1", err, wrapA.readCalls.Load())
		}

		// Subcase B: Oversized page (effPageSize = min(4, 2) = 2, returns 3 records).
		entryCap := entryA
		entryCap.MaxPageSize = 2
		srcB := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapB := &interceptSnapshotSource{
			inner: srcB,
			onReadPage: func(_ int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				pg, err := next()
				if err == nil {
					pg.Records = append(pg.Records, makeRec("rk-extra", 99, memory.RecordClosed, "extra"))
				}
				return pg, err
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapB, entryCap, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 4}); !errors.Is(err, memory.ErrSnapshotLimitExceeded) || wrapB.readCalls.Load() != 1 {
			t.Fatalf("I03 oversized page: err=%v calls=%d, want ErrSnapshotLimitExceeded/1", err, wrapB.readCalls.Load())
		}

		// Subcase C: Mid-scan disappearance on optional source fails closed (never silent prefix).
		optEntry := entryA
		optEntry.Required = false
		srcC := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapC := &interceptSnapshotSource{
			inner: srcC,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				if call == 2 {
					return memory.SourcePage{SourceMissing: true}, nil
				}
				return next()
			},
		}
		if _, err := memory.ScanSnapshot(t.Context(), wrapC, optEntry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSnapshotDrift) {
			t.Fatalf("I03 mid-scan disappearance: err=%v, want ErrSnapshotDrift", err)
		}

		// Subcase D: MaxPages=2 on 5 records (PageSize=2 -> ceil(5/2)=3 pages) fails on page 2, retry MaxPages=3 passes.
		srcD := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapD := &interceptSnapshotSource{inner: srcD}
		if _, err := memory.ScanSnapshot(t.Context(), wrapD, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxPages: 2}); !errors.Is(err, memory.ErrBudgetExceeded) || !errors.Is(err, memory.ErrSnapshotLimitExceeded) || wrapD.readCalls.Load() != 2 {
			t.Fatalf("I03 MaxPages=2: err=%v calls=%d, want ErrBudgetExceeded/2", err, wrapD.readCalls.Load())
		}
		resOK, err := memory.ScanSnapshot(t.Context(), srcD, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxPages: 3})
		if err != nil || resOK.PagesRead != 3 || resOK.TotalItems != 5 {
			t.Fatalf("I03 MaxPages=3 retry: res=%+v err=%v", resOK, err)
		}
		if srcD.OpenCount() != srcD.CloseCount() {
			t.Fatalf("I03 leaked session: open=%d close=%d", srcD.OpenCount(), srcD.CloseCount())
		}
	})

	t.Run("I04_SingleSourceCumulativeMaxBytesCap", func(t *testing.T) {
		// Exact R = 512 B/rec, PageSize = 2 -> 1024 B/full page.
		recs4 := make([]memory.SourceRecord, 4)
		for i := range 4 {
			recs4[i] = makeExactSizeRecord(t, i+1, uint64(i+1), 512)
		}
		recs8 := make([]memory.SourceRecord, 8)
		for i := range 8 {
			recs8[i] = makeExactSizeRecord(t, i+1, uint64(i+1), 512)
		}

		// (A) 4 recs (2048 B, 2 pages), MaxBytes=2048 -> passes.
		src4 := newSource(t, memory.SourceModeDurableJournal, recs4...)
		resA, err := memory.ScanSnapshot(t.Context(), src4, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxBytes: 2048})
		if err != nil || resA.PagesRead != 2 || resA.TotalItems != 4 || resA.TotalBytes != 2048 {
			t.Fatalf("I04(A) exact cap 2048: pages=%d items=%d bytes=%d err=%v", resA.PagesRead, resA.TotalItems, resA.TotalBytes, err)
		}

		// (B) 8 recs (4096 B, 4 pages), MaxBytes=2500:
		// Page 1 = 1024 <= 2500; Page 2 = 2048 <= 2500; Page 3 rec #5 pushes 2560 > 2500 -> fails closed ON PAGE 3 (calls==3).
		src8 := newSource(t, memory.SourceModeDurableJournal, recs8...)
		wrap8 := &interceptSnapshotSource{inner: src8}
		_, err = memory.ScanSnapshot(t.Context(), wrap8, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxBytes: 2500})
		if !errors.Is(err, memory.ErrBudgetExceeded) || !errors.Is(err, memory.ErrSnapshotLimitExceeded) {
			t.Fatalf("I04(B) MaxBytes=2500: err=%v, want ErrBudgetExceeded+ErrSnapshotLimitExceeded", err)
		}
		if wrap8.readCalls.Load() != 3 {
			t.Fatalf("I04(B) MaxBytes=2500 readCalls=%d, want 3 (fail on page 3, never fetch page 4)", wrap8.readCalls.Load())
		}
		if src8.OpenCount() != src8.CloseCount() {
			t.Fatalf("I04(B) leaked session: open=%d close=%d", src8.OpenCount(), src8.CloseCount())
		}

		// (C) Retry at MaxBytes=4096 -> passes (4 pages, 8 items, 4096 B).
		resC, err := memory.ScanSnapshot(t.Context(), src8, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxBytes: 4096})
		if err != nil || resC.PagesRead != 4 || resC.TotalItems != 8 || resC.TotalBytes != 4096 {
			t.Fatalf("I04(C) MaxBytes=4096 retry: pages=%d items=%d bytes=%d err=%v", resC.PagesRead, resC.TotalItems, resC.TotalBytes, err)
		}
	})

	t.Run("I05_MultiSourceSharedMaxBytesAndMaxItems", func(t *testing.T) {
		// 2 sources x 4 recs x 512 B = 2048 B each (4096 B total, 2 pages/source at PageSize=2).
		recsA := make([]memory.SourceRecord, 4)
		recsB := make([]memory.SourceRecord, 4)
		for i := range 4 {
			recsA[i] = makeExactSizeRecord(t, i+1, uint64(i+1), 512)
			rB := makeExactSizeRecord(t, i+5, uint64(i+1), 512)
			rB.SourceID = "src-b"
			rB.Lineage = "lin-b"
			// Re-verify exact 512B (same lengths: "src-a"=="src-b", "lin-a"=="lin-b").
			if got := memory.EncodedRecordBytes(rB); got != 512 {
				t.Fatalf("I05 src-b rec size=%d, want 512", got)
			}
			recsB[i] = rB
		}

		// (A) Shared MaxBytes=2500: src-a reads 2 pages (2048 B); src-b fails on page 1 (rec #5 -> 2560 > 2500).
		srcA1 := newSource(t, memory.SourceModeDurableJournal, recsA...)
		srcB1 := newSource(t, memory.SourceModeDurableJournal, recsB...)
		wrapA1, wrapB1 := &interceptSnapshotSource{inner: srcA1}, &interceptSnapshotSource{inner: srcB1}
		budgetBytes := &memory.SnapshotBudget{MaxBytes: 2500}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), wrapA1, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetBytes); err != nil {
			t.Fatalf("I05(A) src-a failed unexpectedly: %v", err)
		}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), wrapB1, entryB, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetBytes); !errors.Is(err, memory.ErrBudgetExceeded) {
			t.Fatalf("I05(A) src-b err=%v, want ErrBudgetExceeded", err)
		}
		if wrapA1.readCalls.Load() != 2 || wrapB1.readCalls.Load() != 1 {
			t.Fatalf("I05(A) reads=(%d,%d), want (2,1)", wrapA1.readCalls.Load(), wrapB1.readCalls.Load())
		}

		// (B) Shared MaxItems=4: src-a consumes 4/4 (2 pages); src-b fails on page 1 (item #5 > 4).
		srcA2 := newSource(t, memory.SourceModeDurableJournal, recsA...)
		srcB2 := newSource(t, memory.SourceModeDurableJournal, recsB...)
		wrapA2, wrapB2 := &interceptSnapshotSource{inner: srcA2}, &interceptSnapshotSource{inner: srcB2}
		budgetItems := &memory.SnapshotBudget{MaxItems: 4}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), wrapA2, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetItems); err != nil {
			t.Fatalf("I05(B) src-a failed unexpectedly: %v", err)
		}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), wrapB2, entryB, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetItems); !errors.Is(err, memory.ErrBudgetExceeded) {
			t.Fatalf("I05(B) src-b err=%v, want ErrBudgetExceeded", err)
		}
		if wrapA2.readCalls.Load() != 2 || wrapB2.readCalls.Load() != 1 {
			t.Fatalf("I05(B) reads=(%d,%d), want (2,1)", wrapA2.readCalls.Load(), wrapB2.readCalls.Load())
		}

		// (C) Shared MaxBytes=4096, MaxItems=8 -> passes (2+2 pages, 8 items, 4096 B).
		budgetOK := &memory.SnapshotBudget{MaxBytes: 4096, MaxItems: 8}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), srcA2, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetOK); err != nil {
			t.Fatalf("I05(C) src-a: %v", err)
		}
		if _, err := memory.ScanSnapshotWithBudget(t.Context(), srcB2, entryB, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, budgetOK); err != nil {
			t.Fatalf("I05(C) src-b: %v", err)
		}
		if budgetOK.UsedItems != 8 || budgetOK.UsedBytes != 4096 {
			t.Fatalf("I05(C) used=(%d items, %d bytes), want (8, 4096)", budgetOK.UsedItems, budgetOK.UsedBytes)
		}
	})

	t.Run("I06_DurableJournalVsReplacementAndIncrementalCapRetry", func(t *testing.T) {
		// (A) Replacement mode MUST ignore any prior cursor and keep NextCursor zeroed (no HighWaterSeq / OpenKeys).
		srcRepl := newSource(t, memory.SourceModeReplacement,
			makeRec("rk-1", 10, memory.RecordOpen, "open-1"),
			makeRec("rk-2", 20, memory.RecordClosed, "closed-2"),
		)
		resRepl, err := memory.ScanSnapshot(t.Context(), srcRepl, entryA, memory.PageCursor{HighWaterSeq: 15, OpenKeys: []string{"rk-1"}}, memory.SnapshotLimits{PageSize: 2})
		if err != nil {
			t.Fatalf("I06(A) replacement scan: %v", err)
		}
		if len(resRepl.Records) != 2 || resRepl.NextCursor.HighWaterSeq != 0 || len(resRepl.NextCursor.OpenKeys) != 0 {
			t.Fatalf("I06(A) replacement mode expected full 2 records and zeroed cursor, got len=%d cursor=%+v", len(resRepl.Records), resRepl.NextCursor)
		}

		// (B) Durable journal incremental cap failure & retry (R=512 B, PageSize=2).
		r1 := makeExactSizeRecord(t, 1, 1, 512)
		r2 := makeExactSizeRecord(t, 2, 2, 512)
		srcJ := newSource(t, memory.SourceModeDurableJournal, r1, r2)
		g1, err := memory.ScanSnapshot(t.Context(), srcJ, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
		if err != nil || g1.NextCursor.HighWaterSeq != 2 || len(g1.NextCursor.OpenKeys) != 0 {
			t.Fatalf("I06(B) baseline: cursor=%+v err=%v", g1.NextCursor, err)
		}
		for i := 3; i <= 8; i++ {
			srcJ.AddOrUpdate(makeExactSizeRecord(t, i, uint64(i), 512))
		}

		// Faulted delta pass: MaxBytes=1500 -> delta page 1 (seq 3..4) = 1024 <= 1500;
		// delta page 2 (seq 5..6) rec #3 pushes 1536 > 1500 -> fails on delta page 2 (calls==2).
		wrapJ := &interceptSnapshotSource{inner: srcJ}
		_, err = memory.ScanSnapshot(t.Context(), wrapJ, entryA, g1.NextCursor, memory.SnapshotLimits{PageSize: 2, MaxBytes: 1500})
		if !errors.Is(err, memory.ErrBudgetExceeded) || wrapJ.readCalls.Load() != 2 {
			t.Fatalf("I06(B) faulted delta: err=%v calls=%d, want ErrBudgetExceeded/2", err, wrapJ.readCalls.Load())
		}
		// Retry at MaxBytes=3072 succeeds across all 3 delta pages (6 delta records, HighWaterSeq=8).
		wrapRetry := &interceptSnapshotSource{inner: srcJ}
		g2, err := memory.ScanSnapshot(t.Context(), wrapRetry, entryA, g1.NextCursor, memory.SnapshotLimits{PageSize: 2, MaxBytes: 3072})
		if err != nil || wrapRetry.readCalls.Load() != 3 || g2.TotalItems != 6 || g2.TotalBytes != 3072 || g2.NextCursor.HighWaterSeq != 8 {
			t.Fatalf("I06(B) retry delta: calls=%d items=%d bytes=%d hw=%d err=%v", wrapRetry.readCalls.Load(), g2.TotalItems, g2.TotalBytes, g2.NextCursor.HighWaterSeq, err)
		}
	})

	t.Run("I07_CancellationIdempotentCloseAndPageSizeDeterminism", func(t *testing.T) {
		recs := make([]memory.SourceRecord, 10)
		for i := range 10 {
			recs[i] = makeRec(fmt.Sprintf("rk-%02d", i+1), uint64(i+1), memory.RecordClosed, fmt.Sprintf("body-%d", i+1))
		}

		// (A) Pre-cancelled ctx aborts with context.Canceled and 0 opens.
		preCtx, preCancel := context.WithCancel(t.Context())
		preCancel()
		srcPre := newSource(t, memory.SourceModeDurableJournal, recs...)
		if _, err := memory.ScanSnapshot(preCtx, srcPre, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, context.Canceled) || srcPre.OpenCount() != 0 {
			t.Fatalf("I07(A) pre-cancel: err=%v opens=%d, want context.Canceled/0", err, srcPre.OpenCount())
		}

		// (B) Mid-scan cancellation closes session cleanly and returns context.Canceled.
		midCtx, midCancel := context.WithCancel(t.Context())
		srcMid := newSource(t, memory.SourceModeDurableJournal, recs...)
		wrapMid := &interceptSnapshotSource{
			inner: srcMid,
			onReadPage: func(call int, _, _ int, next func() (memory.SourcePage, error)) (memory.SourcePage, error) {
				if call == 2 {
					midCancel()
				}
				return next()
			},
		}
		if _, err := memory.ScanSnapshot(midCtx, wrapMid, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, context.Canceled) {
			t.Fatalf("I07(B) mid-cancel err=%v, want context.Canceled", err)
		}
		if srcMid.OpenCount() != 1 || srcMid.CloseCount() != 1 {
			t.Fatalf("I07(B) mid-cancel session leak: open=%d close=%d", srcMid.OpenCount(), srcMid.CloseCount())
		}

		// (C) Idempotent Close() & post-close ReadPage fail-closed.
		sess, err := srcMid.OpenSnapshot(t.Context(), entryA, memory.PageCursor{})
		if err != nil {
			t.Fatalf("I07(C) OpenSnapshot: %v", err)
		}
		for range 3 {
			if cerr := sess.Close(); cerr != nil {
				t.Fatalf("I07(C) Close: %v", cerr)
			}
		}
		if srcMid.OpenCount() != srcMid.CloseCount() {
			t.Fatalf("I07(C) idempotent close mismatch: open=%d close=%d", srcMid.OpenCount(), srcMid.CloseCount())
		}
		if _, rerr := sess.ReadPage(t.Context(), 0, 2); !errors.Is(rerr, memory.ErrSourceInaccessible) {
			t.Fatalf("I07(C) ReadPage after Close err=%v, want ErrSourceInaccessible", rerr)
		}

		// (D) Page-size determinism & single-acquisition sweep across Rows in {0, 1, 501} x PageSize in {1, 32, 256}.
		for _, nRows := range []int{0, 1, 501} {
			corpus := make([]memory.SourceRecord, nRows)
			for i := range nRows {
				corpus[i] = makeRec(fmt.Sprintf("k-%04d", i+1), uint64(i+1), memory.RecordClosed, fmt.Sprintf("v-%d", i+1))
			}
			srcSweep := newSource(t, memory.SourceModeDurableJournal, corpus...)
			var refKeys []string
			for _, ps := range []int{1, 32, 256} {
				beforeOpen := srcSweep.OpenCount()
				res, serr := memory.ScanSnapshot(t.Context(), srcSweep, entryA, memory.PageCursor{}, memory.SnapshotLimits{PageSize: ps})
				if serr != nil {
					t.Fatalf("I07(D) rows=%d ps=%d: %v", nRows, ps, serr)
				}
				if srcSweep.OpenCount()-beforeOpen != 1 || srcSweep.OpenCount() != srcSweep.CloseCount() {
					t.Fatalf("I07(D) rows=%d ps=%d: expected 1 open/close per scan, got open=%d close=%d", nRows, ps, srcSweep.OpenCount(), srcSweep.CloseCount())
				}
				keys := make([]string, len(res.Records))
				for i, r := range res.Records {
					keys[i] = r.RecordKey
				}
				if refKeys == nil {
					refKeys = keys
				} else if !slices.Equal(keys, refKeys) {
					t.Fatalf("I07(D) rows=%d ps=%d key mismatch vs ps=1", nRows, ps)
				}
			}
		}
	})
}
