package contracttest

import (
	"testing"

	"github.com/WillBeebe/mater/decision"
)

// Compatibility verifies the 3 golden Nectere v2.0.0 decision.Version SHA-256
// vectors covering nil slice, non-nil empty slice, and JSON HTML escaping.
func Compatibility(t *testing.T) {
	t.Helper()
	vectors := []struct {
		name  string
		parts []string
		want  string
	}{
		{
			name:  "C01_NilSlice",
			parts: nil,
			want:  "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b",
		},
		{
			name:  "C02_EmptySlice",
			parts: []string{},
			want:  "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
		},
		{
			name:  "C03_JSONEscaping",
			parts: []string{"x", "<t>&"},
			want:  "457214b5e9b2c8fa2cc24f943199d41a044eb55b11e48e7bc27c3313f90cd4ae",
		},
	}
	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			if got := decision.Version(tc.parts...); got != tc.want {
				t.Fatalf("decision.Version(%#v) = %s, want %s", tc.parts, got, tc.want)
			}
		})
	}
}
