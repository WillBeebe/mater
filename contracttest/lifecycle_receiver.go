package contracttest

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/WillBeebe/mater/durable"
)

type receiverDisk struct {
	StoreID         string           `json:"store_id,omitempty"`
	DedupEnabled    bool             `json:"dedup_enabled"`
	DedupEpoch      uint64           `json:"dedup_epoch"`
	SendAttempts    int64            `json:"send_attempts"`
	ReceiverChanges int64            `json:"receiver_changes"`
	AppliedOps      map[string]int64 `json:"applied_ops"`
	OpDedupCovered  map[string]bool  `json:"op_dedup_covered,omitempty"`
}

// persistedReceiver is a separate synthetic receiver store surviving sender restarts.
type persistedReceiver struct {
	mu   sync.Mutex
	path string
}

func newReceiverStoreID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (r *persistedReceiver) loadExistingLocked() (receiverDisk, bool, error) {
	d := receiverDisk{
		AppliedOps:     make(map[string]int64),
		OpDedupCovered: make(map[string]bool),
	}
	raw, err := os.ReadFile(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return d, false, nil
	}
	if err != nil {
		return d, false, err
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return d, false, err
	}
	if d.AppliedOps == nil {
		d.AppliedOps = make(map[string]int64)
	}
	if d.OpDedupCovered == nil {
		d.OpDedupCovered = make(map[string]bool)
	}
	return d, true, nil
}

func (r *persistedReceiver) saveLocked(d receiverDisk) error {
	if d.StoreID == "" {
		id, err := newReceiverStoreID()
		if err != nil {
			return err
		}
		d.StoreID = id
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	_, err = durable.ReplaceFile(r.path, raw, durable.Options{Perm: 0o600})
	return err
}

func (r *persistedReceiver) setDedup(enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadExistingLocked()
	if err != nil {
		return err
	}
	if d.DedupEnabled == enabled && (existed || !enabled) {
		return nil
	}
	d.DedupEnabled = enabled
	d.DedupEpoch++
	if !enabled {
		// Disabling dedup permanently breaks full-interval coverage for all existing ops.
		for id := range d.OpDedupCovered {
			d.OpDedupCovered[id] = false
		}
		for id := range d.AppliedOps {
			d.OpDedupCovered[id] = false
		}
	}
	return r.saveLocked(d)
}

func (r *persistedReceiver) dedupState() (bool, uint64, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadExistingLocked()
	if err != nil {
		return false, 0, "", err
	}
	if !existed || d.StoreID == "" {
		if err := r.saveLocked(d); err != nil {
			return false, 0, "", err
		}
		d, existed, err = r.loadExistingLocked()
		if err != nil || !existed || d.StoreID == "" {
			return false, 0, "", errMissingReceiverState
		}
	}
	return d.DedupEnabled, d.DedupEpoch, d.StoreID, nil
}

func (r *persistedReceiver) isFullIntervalDedupCovered(opID string, startCovered bool, startEpoch uint64, startStoreID string) (bool, error) {
	if !startCovered || startStoreID == "" {
		return false, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadExistingLocked()
	if err != nil {
		return false, err
	}
	if !existed || d.StoreID != startStoreID || !d.DedupEnabled || d.DedupEpoch != startEpoch {
		return false, nil
	}
	if d.AppliedOps[opID] > 0 && !d.OpDedupCovered[opID] {
		return false, nil
	}
	return true, nil
}

func (r *persistedReceiver) hasApplied(opID, startStoreID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadExistingLocked()
	if err != nil {
		return false, err
	}
	if startStoreID == "" || !existed || d.StoreID != startStoreID {
		return false, errMissingReceiverState
	}
	return d.AppliedOps[opID] > 0, nil
}

func (r *persistedReceiver) apply(opID string, forceDup, requireFullIntervalDedup, startCovered bool, startEpoch uint64, startStoreID string) (ReceiverSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, existed, err := r.loadExistingLocked()
	if err != nil {
		return ReceiverSnapshot{}, err
	}
	if !forceDup && (startStoreID == "" || !existed || d.StoreID != startStoreID) {
		return ReceiverSnapshot{}, errMissingReceiverState
	}
	if requireFullIntervalDedup && !forceDup {
		covered := existed && startCovered && startStoreID != "" &&
			d.StoreID == startStoreID && d.DedupEnabled && d.DedupEpoch == startEpoch &&
			(d.AppliedOps[opID] == 0 || d.OpDedupCovered[opID])
		if !covered {
			return ReceiverSnapshot{}, errDedupCoverageLost
		}
	}
	d.SendAttempts++
	if _, seen := d.AppliedOps[opID]; !seen {
		d.OpDedupCovered[opID] = existed && startCovered && startStoreID != "" && d.StoreID == startStoreID && d.DedupEnabled && d.DedupEpoch == startEpoch
		d.AppliedOps[opID]++
		d.ReceiverChanges++
	} else if !d.DedupEnabled || !d.OpDedupCovered[opID] || forceDup {
		d.AppliedOps[opID]++
		d.ReceiverChanges++
	}
	if err := r.saveLocked(d); err != nil {
		return ReceiverSnapshot{}, err
	}
	return ReceiverSnapshot{SendAttempts: d.SendAttempts, ReceiverChanges: d.ReceiverChanges}, nil
}

func (r *persistedReceiver) stats() (ReceiverSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _, err := r.loadExistingLocked()
	if err != nil {
		return ReceiverSnapshot{}, err
	}
	return ReceiverSnapshot{SendAttempts: d.SendAttempts, ReceiverChanges: d.ReceiverChanges}, nil
}

func cloneTraceSlice(in []TraceRecord) []TraceRecord {
	if in == nil {
		return nil
	}
	out := make([]TraceRecord, len(in))
	for i, tr := range in {
		out[i] = TraceRecord{
			Seq:           tr.Seq,
			Trigger:       tr.Trigger,
			Version:       tr.Version,
			Affected:      slices.Clone(tr.Affected),
			Decisions:     slices.Clone(tr.Decisions),
			OutputDigests: slices.Clone(tr.OutputDigests),
			Slots:         slices.Clone(tr.Slots),
		}
	}
	return out
}

func cloneFactSlice(in []FactInput) []FactInput {
	if in == nil {
		return nil
	}
	out := make([]FactInput, len(in))
	for i, f := range in {
		f.Updates = slices.Clone(f.Updates)
		out[i] = f
	}
	return out
}
