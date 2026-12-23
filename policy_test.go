package mater_test

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/mater"
)

func TestCheckWitnessSeparation(t *testing.T) {
	if err := mater.CheckWitnessSeparation("family-a", "family-b"); err != nil {
		t.Fatalf("distinct families rejected: %v", err)
	}
	for _, tc := range [][2]string{
		{"family-a", "family-a"},
		{"Family-A", "family-a"},
		{"", "family-b"},
		{"family-a", "  "},
	} {
		if err := mater.CheckWitnessSeparation(tc[0], tc[1]); !errors.Is(err, mater.ErrWitnessSeparation) {
			t.Fatalf("pair %q/%q: got err=%v, want ErrWitnessSeparation", tc[0], tc[1], err)
		}
	}
}

func TestCheckWitnessSeparationWithNormalizer(t *testing.T) {
	canonicalFamily := func(raw string) string {
		s := strings.ToLower(strings.TrimSpace(raw))
		switch {
		case strings.Contains(s, "gemini") || strings.HasPrefix(s, "google/"):
			return "google"
		case strings.Contains(s, "claude") || strings.HasPrefix(s, "anthropic/"):
			return "anthropic"
		case strings.Contains(s, "gpt") || strings.HasPrefix(s, "openai/"):
			return "openai"
		default:
			return ""
		}
	}

	if err := mater.CheckWitnessSeparationWithNormalizer("gemini-2.5-pro", "claude-opus-4", canonicalFamily); err != nil {
		t.Fatalf("cross-family models rejected: %v", err)
	}
	if err := mater.CheckWitnessSeparationWithNormalizer("google", "anthropic", nil); err != nil {
		t.Fatalf("nil normalizer distinct families rejected: %v", err)
	}

	for name, tc := range map[string]struct {
		worker  string
		witness string
		norm    func(string) string
	}{
		"same_canonical_aliases": {
			worker:  "gemini-2.5-pro",
			witness: "google/gemini-3-flash",
			norm:    canonicalFamily,
		},
		"unknown_worker_fails_closed": {
			worker:  "mystery-model",
			witness: "claude-opus-4",
			norm:    canonicalFamily,
		},
		"unknown_witness_fails_closed": {
			worker:  "gemini-2.5-pro",
			witness: "mystery-model",
			norm:    canonicalFamily,
		},
		"blank_raw_cannot_be_defaulted": {
			worker:  "   ",
			witness: "claude-opus-4",
			norm:    func(s string) string { return "fallback-" + s },
		},
		"nil_normalizer_same_family": {
			worker:  "Anthropic",
			witness: "anthropic",
			norm:    nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := mater.CheckWitnessSeparationWithNormalizer(tc.worker, tc.witness, tc.norm); !errors.Is(err, mater.ErrWitnessSeparation) {
				t.Fatalf("got err=%v, want ErrWitnessSeparation", err)
			}
		})
	}
}

func TestWindowGate(t *testing.T) {
	if _, err := mater.NewWindowGate(); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("empty gate accepted: %v", err)
	}
	if _, err := mater.NewWindowGate("audio", " "); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("blank track accepted: %v", err)
	}
	var zeroGate mater.WindowGate
	if zeroGate.RawTracksRetained() {
		t.Fatal("zero-value WindowGate reported raw tracks retained")
	}
	if err := zeroGate.TryApply(); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("zero-value WindowGate allowed apply: %v", err)
	}
	if err := zeroGate.RecordFinal("audio"); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("zero-value WindowGate accepted RecordFinal: %v", err)
	}

	g, err := mater.NewWindowGate("audio", "frames", "audio")
	if err != nil {
		t.Fatal(err)
	}
	if g.RawTracksRetained() {
		t.Fatal("initial gate reported raw tracks retained")
	}
	if err := g.TryApply(); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("empty gate allowed apply: %v", err)
	}
	if err := g.RecordPreview("audio"); err != nil {
		t.Fatal(err)
	}
	if err := g.RecordFinal("frames"); err != nil {
		t.Fatal(err)
	}
	if g.RawTracksRetained() {
		t.Fatal("preview-only audio satisfied raw track retention")
	}
	if err := g.TryApply(); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("preview-only audio authorized slot: %v", err)
	}

	if err := g.RecordFinal("audio"); err != nil {
		t.Fatal(err)
	}
	// Late preview must not strip finalized raw track retention.
	if err := g.RecordPreview("audio"); err != nil {
		t.Fatal(err)
	}
	if !g.RawTracksRetained() {
		t.Fatal("finalized gate missing raw track retention")
	}
	if err := g.TryApply(); err != nil {
		t.Fatalf("complete gate rejected apply: %v", err)
	}
	if !g.RawTracksRetained() {
		t.Fatal("TryApply lost raw track retention")
	}

	// Concurrent safety under -race.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = g.RecordPreview("frames")
			_ = g.RecordFinal("frames")
			_ = g.RawTracksRetained()
			_ = g.TryApply()
		}()
	}
	wg.Wait()
}

func TestPurposeProofAndVerifyPurpose(t *testing.T) {
	expected := mater.NewPurposeProof(scope, "independent-review", "sha256:in-1")
	if err := mater.VerifyPurpose(expected, expected); err != nil {
		t.Fatalf("identical purpose proof rejected: %v", err)
	}

	for name, mutate := range map[string]func(*mater.PurposeProof){
		"empty_purpose": func(p *mater.PurposeProof) { p.Purpose = "" },
		"wrong_purpose": func(p *mater.PurposeProof) { p.Purpose = "training" },
		"wrong_scope":   func(p *mater.PurposeProof) { p.Scope.Subject = "two" },
		"wrong_input":   func(p *mater.PurposeProof) { p.InputDigest = "sha256:in-2" },
		"wrong_proof":   func(p *mater.PurposeProof) { p.ProofDigest = "tampered" },
		"missing_proof": func(p *mater.PurposeProof) { p.ProofDigest = "" },
	} {
		t.Run(name, func(t *testing.T) {
			actual := expected
			mutate(&actual)
			if err := mater.VerifyPurpose(expected, actual); !errors.Is(err, mater.ErrPurposeMismatch) {
				t.Fatalf("err=%v, want ErrPurposeMismatch", err)
			}
		})
	}
	if err := mater.VerifyPurpose(mater.PurposeProof{}, expected); !errors.Is(err, mater.ErrPurposeMismatch) {
		t.Fatalf("empty expected purpose accepted: %v", err)
	}
}

func TestVerifyCheckpointRepair(t *testing.T) {
	okExt := mater.CheckpointExtension{
		IntentID:         "intent-1",
		ObservedIntentID: "intent-1",
		ExpectedHead:     "head-1",
		NextHead:         "head-2",
		ActualHead:       "head-2",
	}
	if err := mater.VerifyCheckpointRepair(okExt); err != nil {
		t.Fatalf("valid extension rejected: %v", err)
	}
	// ObservedIntentID is optional when the target store exposes only the head.
	okNoObservedIntent := okExt
	okNoObservedIntent.ObservedIntentID = ""
	if err := mater.VerifyCheckpointRepair(okNoObservedIntent); err != nil {
		t.Fatalf("valid head-only extension rejected: %v", err)
	}

	for name, tc := range map[string]struct {
		mutate func(*mater.CheckpointExtension)
		want   error
	}{
		"missing_intent": {
			mutate: func(e *mater.CheckpointExtension) { e.IntentID = "" },
			want:   mater.ErrCheckpointInvalid,
		},
		"same_expected_next": {
			mutate: func(e *mater.CheckpointExtension) { e.NextHead = e.ExpectedHead },
			want:   mater.ErrCheckpointInvalid,
		},
		"intent_mismatch": {
			mutate: func(e *mater.CheckpointExtension) { e.ObservedIntentID = "intent-2" },
			want:   mater.ErrCheckpointIntentMatch,
		},
		"not_applied": {
			mutate: func(e *mater.CheckpointExtension) { e.ActualHead = e.ExpectedHead },
			want:   mater.ErrExtensionNotApplied,
		},
		"diverged": {
			mutate: func(e *mater.CheckpointExtension) { e.ActualHead = "head-99" },
			want:   mater.ErrCheckpointMismatch,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ext := okExt
			tc.mutate(&ext)
			if err := mater.VerifyCheckpointRepair(ext); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
}

func TestClassifyCheckpointRepair(t *testing.T) {
	for _, valid := range []mater.CheckpointDisposition{
		mater.RepairCheckpoint,
		mater.RetryExtension,
		mater.HoldDiverged,
		mater.QuarantineInvalid,
	} {
		if !mater.IsValidCheckpointDisposition(valid) {
			t.Fatalf("expected valid disposition %q", valid)
		}
	}
	if mater.IsValidCheckpointDisposition("") || mater.IsValidCheckpointDisposition("unknown") {
		t.Fatal("invalid disposition accepted")
	}

	base := mater.CheckpointExtension{
		IntentID:         "intent-1",
		ObservedIntentID: "intent-1",
		ExpectedHead:     "head-1",
		NextHead:         "head-2",
		ActualHead:       "head-2",
	}

	for name, tc := range map[string]struct {
		mutate   func(*mater.CheckpointExtension)
		wantDisp mater.CheckpointDisposition
		wantErr  error
	}{
		"exact_extension": {
			mutate:   func(*mater.CheckpointExtension) {},
			wantDisp: mater.RepairCheckpoint,
			wantErr:  nil,
		},
		"exact_extension_head_only": {
			mutate:   func(e *mater.CheckpointExtension) { e.ObservedIntentID = "" },
			wantDisp: mater.RepairCheckpoint,
			wantErr:  nil,
		},
		"not_applied_retry": {
			mutate:   func(e *mater.CheckpointExtension) { e.ActualHead = e.ExpectedHead },
			wantDisp: mater.RetryExtension,
			wantErr:  mater.ErrExtensionNotApplied,
		},
		"head_diverged": {
			mutate:   func(e *mater.CheckpointExtension) { e.ActualHead = "head-99" },
			wantDisp: mater.HoldDiverged,
			wantErr:  mater.ErrCheckpointMismatch,
		},
		"intent_mismatch_diverged": {
			mutate:   func(e *mater.CheckpointExtension) { e.ObservedIntentID = "intent-other" },
			wantDisp: mater.HoldDiverged,
			wantErr:  mater.ErrCheckpointIntentMatch,
		},
		"missing_intent_quarantine": {
			mutate:   func(e *mater.CheckpointExtension) { e.IntentID = "" },
			wantDisp: mater.QuarantineInvalid,
			wantErr:  mater.ErrCheckpointInvalid,
		},
		"missing_actual_head_quarantine": {
			mutate:   func(e *mater.CheckpointExtension) { e.ActualHead = "   " },
			wantDisp: mater.QuarantineInvalid,
			wantErr:  mater.ErrCheckpointInvalid,
		},
		"noop_expected_equals_next_quarantine": {
			mutate:   func(e *mater.CheckpointExtension) { e.NextHead = e.ExpectedHead },
			wantDisp: mater.QuarantineInvalid,
			wantErr:  mater.ErrCheckpointInvalid,
		},
		"oversized_field_quarantine": {
			mutate:   func(e *mater.CheckpointExtension) { e.ActualHead = strings.Repeat("x", 600) },
			wantDisp: mater.QuarantineInvalid,
			wantErr:  mater.ErrCheckpointInvalid,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ext := base
			tc.mutate(&ext)
			if got := mater.ClassifyCheckpointRepair(ext); got != tc.wantDisp {
				t.Fatalf("ClassifyCheckpointRepair=%q, want %q", got, tc.wantDisp)
			}
			err := mater.VerifyCheckpointRepair(ext)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("VerifyCheckpointRepair=%v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("VerifyCheckpointRepair=%v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestProfileManifestAndNarrowGrant(t *testing.T) {
	valid := mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "v1",
		InputSchema:       "release-input/v1",
		OutputSchema:      "release-output/v1",
		Limits:            limits,
		PermittedEvidence: []string{"ledger-head", "review-receipt"},
		AllowedRights:     []string{"read", "propose"},
		Specialists: []mater.SpecialistSpec{
			{Name: "reviewer-a", Version: "1.0", Purpose: "audit", OutputSchema: "verdict/v1", MaxCost: 50},
		},
	}
	if err := mater.ValidateManifest(valid); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}

	for name, mutate := range map[string]func(*mater.ProfileManifest){
		"bad_scope":        func(m *mater.ProfileManifest) { m.Scope.Subject = "" },
		"missing_version":  func(m *mater.ProfileManifest) { m.ProfileVersion = "" },
		"missing_input":    func(m *mater.ProfileManifest) { m.InputSchema = "" },
		"missing_output":   func(m *mater.ProfileManifest) { m.OutputSchema = ""; m.PermittedOutputs = nil },
		"missing_evidence": func(m *mater.ProfileManifest) { m.PermittedEvidence = nil },
		"bad_limits":       func(m *mater.ProfileManifest) { m.Limits.MaxItems = 0 },
		"dup_specialist": func(m *mater.ProfileManifest) {
			m.Specialists = append(m.Specialists, m.Specialists[0])
		},
		"neg_specialist_cost": func(m *mater.ProfileManifest) {
			m.Specialists = []mater.SpecialistSpec{{Name: "s", Version: "1", Purpose: "p", MaxCost: -1}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := valid
			mutate(&m)
			if err := mater.ValidateManifest(m); !errors.Is(err, mater.ErrInvalidProfileManifest) {
				t.Fatalf("err=%v, want ErrInvalidProfileManifest", err)
			}
		})
	}

	// Widening profile cannot widen already-admitted rights.
	gotWidened := mater.NarrowGrant([]string{"read", "propose"}, []string{"read", "propose", "admin"})
	if !slices.Equal(gotWidened, []string{"propose", "read"}) {
		t.Fatalf("widened grant=%v, want [propose read]", gotWidened)
	}
	// Narrowing profile revokes dropped rights.
	gotRevoked := mater.NarrowGrant([]string{"read", "propose", "read"}, []string{"read", "admin"})
	if !slices.Equal(gotRevoked, []string{"read"}) {
		t.Fatalf("revoked grant=%v, want [read]", gotRevoked)
	}
	if got := mater.NarrowGrant([]string{"read"}, nil); len(got) != 0 {
		t.Fatalf("empty current allowed %v", got)
	}
}
