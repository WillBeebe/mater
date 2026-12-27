package contracttest

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
)

func TestReferenceHostNextSnapshotItemsConservative(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h, err := NewReferenceLifecycleHost(LifecycleConfig{
		Scope:        TwoReviewScope(mater.Obligation),
		Dir:          t.TempDir(),
		ReceiverPath: filepath.Join(t.TempDir(), "recv_snap_items.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rh := h.(*refLifecycleHost)
	if err := rh.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rh.Stop(ctx) }()
	if _, err := rh.InjectFact(ctx, initialFact(false)); err != nil {
		t.Fatal(err)
	}
	snap1, ok1, err := rh.Next(ctx, mater.Owner{Epoch: rh.CurrentFence().OwnerEpoch}, TwoReviewMaterLimits())
	if err != nil || !ok1 || snap1.Items != 2 {
		t.Fatalf("initial Next Snapshot.Items=%d ok=%v err=%v, want 2", snap1.Items, ok1, err)
	}
	if ok, err := rh.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("initial DrivePass failed: ok=%v err=%v", ok, err)
	}
	if _, err := rh.InjectFact(ctx, correctedFact("1", 2, false)); err != nil {
		t.Fatal(err)
	}
	snap2, ok2, err := rh.Next(ctx, mater.Owner{Epoch: rh.CurrentFence().OwnerEpoch}, TwoReviewMaterLimits())
	if err != nil || !ok2 || snap2.Items < 2 {
		t.Fatalf("correction Next Snapshot.Items=%d ok=%v err=%v, want conservative >=2 (both prepared sources)", snap2.Items, ok2, err)
	}
	if snap2.Items != 4 {
		t.Fatalf("correction Next Snapshot.Items=%d, want 4 (Sources+PriorSources)", snap2.Items)
	}
	if ok, err := rh.DrivePass(ctx); err != nil || !ok {
		t.Fatalf("correction DrivePass failed: ok=%v err=%v", ok, err)
	}
}
