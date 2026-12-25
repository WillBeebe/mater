package memory_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/memory"
)

func TestSnapshotIngestionContractSuite(t *testing.T) {
	contracttest.SnapshotIngestion(t, contracttest.SnapshotIngestionHarness{})
}

func TestIsCountOnlyBoundary(t *testing.T) {
	countOnly := []string{
		"",
		"   ",
		"0",
		"260",
		"total=260",
		"count=12",
		"rows:5",
		"eventum:reviewwatch:total=260",
		"nectere:turnloop:total=68",
		"adapter/source;size=1024",
		"src:len=0",
		"total-260",
		"count-5",
		"260 rows",
		"260-rows",
		"sha256:total=260",
		"sha256:count-260",
		"tx:rows=10",
		"eventum:row_count=260",
	}
	for _, b := range countOnly {
		if !memory.IsCountOnlyBoundary(b) {
			t.Errorf("IsCountOnlyBoundary(%q) = false, want true", b)
		}
	}

	opaqueValid := []string{
		"snap-1",
		"tx=42",
		"lsn:0/16B3748",
		"static:durable_journal:epoch=epoch-1:rev=3:sha256=abcdef0123456789",
		"eventum:reviewwatch:tx=7:sha256=abcdef01:total=260",
		"eventum:reviewwatch:data_version=14:total=260",
		"sha256:4eaf194c9d41fec2",
	}
	for _, b := range opaqueValid {
		if memory.IsCountOnlyBoundary(b) {
			t.Errorf("IsCountOnlyBoundary(%q) = true, want false", b)
		}
	}
}

func TestStaticSnapshotSourceModesScopeGatingAndRace(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entry := memory.SourceEntry{
		SourceID: "journal", Placement: "local", Lineage: "lin-1",
		Role: memory.RolePrimary, Writer: "w1", Required: true,
	}
	mk := func(tenant, subject, rk string, seq uint64, status memory.RecordStatus) memory.SourceRecord {
		return memory.SourceRecord{
			RecordKey: rk, LogicalID: rk, Version: 1, Seq: seq, Status: status,
			Tenant: tenant, Subject: subject, Principal: "op", Conversation: "c1",
			Purpose: "inspect", Author: "a1", Attribution: memory.AttributionSelf,
			Body: "body-" + rk, EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
		}
	}

	// Foreign-scope rows must not advance durable-journal cursor when ExpectedTenant/Subject are set,
	// and empty Status defaults to closed (removed from OpenKeys).
	src := memory.NewStaticSnapshotSource(
		memory.SourceModeDurableJournal,
		mk("demo", "obs", "rk-1", 1, memory.RecordOpen),
		mk("foreign", "obs", "rk-foreign", 99, memory.RecordOpen),
	)
	res1, err := memory.ScanSnapshot(t.Context(), src, entry, memory.PageCursor{}, memory.SnapshotLimits{
		PageSize:        2,
		ExpectedTenant:  "demo",
		ExpectedSubject: "obs",
	})
	if err != nil {
		t.Fatalf("ScanSnapshot(1): %v", err)
	}
	if res1.NextCursor.HighWaterSeq != 1 || len(res1.NextCursor.OpenKeys) != 1 || res1.NextCursor.OpenKeys[0] != "rk-1" {
		t.Fatalf("cursor contaminated by foreign row: %+v", res1.NextCursor)
	}

	// Empty Status clears rk-1 from OpenKeys on incremental catch-up.
	src.AddOrUpdate(mk("demo", "obs", "rk-1", 1, ""))
	res2, err := memory.ScanSnapshot(t.Context(), src, entry, res1.NextCursor, memory.SnapshotLimits{
		PageSize:        2,
		ExpectedTenant:  "demo",
		ExpectedSubject: "obs",
	})
	if err != nil {
		t.Fatalf("ScanSnapshot(2): %v", err)
	}
	if len(res2.NextCursor.OpenKeys) != 0 {
		t.Fatalf("empty status leaked in OpenKeys: %+v", res2.NextCursor)
	}

	// Missing optional vs required source + inaccessible source.
	src.SetMissing(true)
	if _, err := memory.ScanSnapshot(t.Context(), src, entry, memory.PageCursor{}, memory.SnapshotLimits{}); !errors.Is(err, memory.ErrMissingRequiredSource) {
		t.Fatalf("required missing err=%v, want ErrMissingRequiredSource", err)
	}
	opt := entry
	opt.Required = false
	if rOpt, err := memory.ScanSnapshot(t.Context(), src, opt, memory.PageCursor{}, memory.SnapshotLimits{}); err != nil || !rOpt.SourceMissing {
		t.Fatalf("optional missing = (%+v, %v), want SourceMissing/nil", rOpt, err)
	}
	src.SetMissing(false)
	src.SetInaccessible(true)
	if _, err := memory.ScanSnapshot(t.Context(), src, entry, memory.PageCursor{}, memory.SnapshotLimits{}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("inaccessible err=%v, want ErrSourceInaccessible", err)
	}
	src.SetInaccessible(false)

	// Concurrent readers + writers under -race verify repeatable snapshot isolation and clean close counts.
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			for i := range 20 {
				_, serr := memory.ScanSnapshot(context.Background(), src, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
				if serr != nil {
					t.Errorf("concurrent ScanSnapshot g=%d i=%d: %v", g, i, serr)
				}
			}
		})
	}
	wg.Go(func() {
		for i := range 20 {
			src.AddOrUpdate(mk("demo", "obs", fmt.Sprintf("rk-c-%d", i%5), uint64(10+i), memory.RecordClosed))
			src.Delete(fmt.Sprintf("rk-c-%d", (i+3)%5))
		}
	})
	wg.Wait()
	if src.OpenCount() != src.CloseCount() {
		t.Fatalf("race leaked sessions: open=%d close=%d", src.OpenCount(), src.CloseCount())
	}

	// Legacy PagedSource path stays compatible on StaticSnapshotSource.
	pg, err := src.ReadPage(t.Context(), entry, memory.PageCursor{}, 0, 10)
	if err != nil || pg.SourceMissing || pg.Inaccessible || memory.IsCountOnlyBoundary(pg.ReadBoundary) {
		t.Fatalf("legacy ReadPage failed: pg=%+v err=%v", pg, err)
	}

	// Empty schema must NOT bypass entry.SchemaFingerprint.
	srcNoSchema := memory.NewStaticSnapshotSource(memory.SourceModeDurableJournal, mk("demo", "obs", "rk-s", 1, memory.RecordClosed))
	srcNoSchema.SetSchema("")
	fpEntry := entry
	fpEntry.SchemaFingerprint = "required.schema/v1"
	if _, err := memory.ScanSnapshot(t.Context(), srcNoSchema, fpEntry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrSnapshotDrift) {
		t.Fatalf("empty schema bypassed SchemaFingerprint: err=%v, want ErrSnapshotDrift", err)
	}
}

type metaBoundSource struct {
	*memory.StaticSnapshotSource
	maxPages int
	maxItems int
	maxBytes int
}

func (m *metaBoundSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor) (memory.SnapshotSession, error) {
	sess, err := m.StaticSnapshotSource.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return nil, err
	}
	return &metaBoundSession{SnapshotSession: sess, maxPages: m.maxPages, maxItems: m.maxItems, maxBytes: m.maxBytes}, nil
}

type metaBoundSession struct {
	memory.SnapshotSession
	maxPages int
	maxItems int
	maxBytes int
}

func (s *metaBoundSession) Meta() memory.SnapshotMeta {
	meta := s.SnapshotSession.Meta()
	meta.MaxPages = s.maxPages
	meta.MaxItems = s.maxItems
	meta.MaxBytes = s.maxBytes
	return meta
}

func TestSnapshotMetaTightensCallerBounds(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entry := memory.SourceEntry{SourceID: "j", Placement: "local", Lineage: "l", Role: memory.RolePrimary, Writer: "w", Required: true}
	var recs []memory.SourceRecord
	for i := range 5 {
		recs = append(recs, memory.SourceRecord{
			RecordKey: fmt.Sprintf("rk-%d", i+1), LogicalID: fmt.Sprintf("rk-%d", i+1), Version: 1, Seq: uint64(i + 1),
			Status: memory.RecordClosed, Tenant: "demo", Subject: "obs", Principal: "op", Conversation: "c",
			Purpose: "p", Author: "a", Attribution: memory.AttributionSelf, Body: "payload",
			EventTime: baseTime, RecordedTime: baseTime, UpdatedAt: baseTime,
		})
	}
	base := memory.NewStaticSnapshotSource(memory.SourceModeDurableJournal, recs...)

	// Session Meta.MaxPages=2 tightens unbounded caller limits on 5 records @ PageSize=2 (3 pages needed).
	sPages := &metaBoundSource{StaticSnapshotSource: base, maxPages: 2}
	if _, err := memory.ScanSnapshot(t.Context(), sPages, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrBudgetExceeded) {
		t.Fatalf("Meta.MaxPages=2 err=%v, want ErrBudgetExceeded", err)
	}
	// Session Meta.MaxItems=3 tightens caller MaxItems=10.
	sItems := &metaBoundSource{StaticSnapshotSource: base, maxItems: 3}
	if _, err := memory.ScanSnapshot(t.Context(), sItems, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxItems: 10}); !errors.Is(err, memory.ErrBudgetExceeded) {
		t.Fatalf("Meta.MaxItems=3 err=%v, want ErrBudgetExceeded", err)
	}
	// Session Meta.MaxBytes=100 tightens unbounded caller MaxBytes.
	sBytes := &metaBoundSource{StaticSnapshotSource: base, maxBytes: 100}
	if _, err := memory.ScanSnapshot(t.Context(), sBytes, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}); !errors.Is(err, memory.ErrBudgetExceeded) {
		t.Fatalf("Meta.MaxBytes=100 err=%v, want ErrBudgetExceeded", err)
	}
	// Negative limits/budget fail closed without opening a session, and failed scans
	// return zero SnapshotScanResult (no partial Records or advanced NextCursor).
	beforeNeg := base.OpenCount()
	if _, err := memory.ScanSnapshot(t.Context(), base, entry, memory.PageCursor{}, memory.SnapshotLimits{MaxBytes: -1}); !errors.Is(err, memory.ErrInvalidSnapshot) || base.OpenCount() != beforeNeg {
		t.Fatalf("negative MaxBytes: err=%v openDelta=%d", err, base.OpenCount()-beforeNeg)
	}
	if _, err := memory.ScanSnapshotWithBudget(t.Context(), base, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2}, &memory.SnapshotBudget{MaxItems: -1}); !errors.Is(err, memory.ErrInvalidSnapshot) || base.OpenCount() != beforeNeg {
		t.Fatalf("negative budget: err=%v openDelta=%d", err, base.OpenCount()-beforeNeg)
	}
	if failRes, err := memory.ScanSnapshot(t.Context(), base, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2, MaxItems: 3}); !errors.Is(err, memory.ErrBudgetExceeded) || len(failRes.Records) != 0 || failRes.NextCursor.HighWaterSeq != 0 {
		t.Fatalf("failed scan leaked partial result: res=%+v err=%v", failRes, err)
	}

	// Verify TotalBytes equals exact sum of EncodedRecordBytes after entry default stamping.
	okRes, err := memory.ScanSnapshot(t.Context(), base, entry, memory.PageCursor{}, memory.SnapshotLimits{PageSize: 2})
	if err != nil {
		t.Fatalf("unbounded scan: %v", err)
	}
	sumBytes := 0
	for _, r := range okRes.Records {
		sumBytes += memory.EncodedRecordBytes(r)
	}
	if okRes.TotalBytes != sumBytes {
		t.Fatalf("TotalBytes=%d != sum(EncodedRecordBytes)=%d", okRes.TotalBytes, sumBytes)
	}
	if base.OpenCount() != base.CloseCount() {
		t.Fatalf("meta-bound failures leaked sessions: open=%d close=%d", base.OpenCount(), base.CloseCount())
	}
}
