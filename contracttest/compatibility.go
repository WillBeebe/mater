package contracttest

import (
	"testing"

	"github.com/WillBeebe/mater/contracttest/internal/faricontract"
	"github.com/WillBeebe/mater/decision"
)

// Compatibility verifies the 3 golden Nectere v2.0.0 decision.Version SHA-256
// vectors covering nil slice, non-nil empty slice, and JSON HTML escaping.
func Compatibility(t *testing.T) {
	t.Helper()
	for idx := int64(0); idx < 3; idx++ {
		vec, err := faricontract.TryCompatVectorCase(idx)
		if err != nil {
			t.Fatalf("compat vector %d: %v", idx, err)
		}
		t.Run(vec.Name, func(t *testing.T) {
			parts := vec.Parts
			if vec.IsNil {
				parts = nil
			} else if parts == nil {
				parts = []string{}
			}
			got := decision.Version(parts...)
			if v, verr := faricontract.TryVerifyCompatDigest(idx, got); verr != nil || !v.Ok {
				t.Fatalf("decision.Version(%#v) = %s, want %s", parts, got, vec.WantDigest)
			}
		})
	}
}
