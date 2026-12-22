package taskpoll

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
)

func TestGeneratedPolicySource(t *testing.T) {
	policy, err := os.ReadFile("progress_live.fari")
	if err != nil {
		t.Fatal(err)
	}
	generated, err := os.ReadFile("progress_live_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(generated, fmt.Appendf(nil, "// Source SHA256: %x\n", sha256.Sum256(policy))) {
		t.Fatal("Fari policy and generated Go source pin differ")
	}
}
