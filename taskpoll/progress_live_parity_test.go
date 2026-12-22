package taskpoll

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const progressLiveOraclePath = "testdata/progress_live_oracle.json"

type progressLiveOracleCase struct {
	Streaming    bool   `json:"streaming"`
	FirstTokenAt string `json:"first_token_at"`
	Want         bool   `json:"want"`
}

func origProgressLive(p Progress) bool {
	return p.Streaming || p.FirstTokenAt != ""
}

func TestProgressLiveOracleAndParity(t *testing.T) {
	tokens := []string{"", "2026-12-16T00:00:00Z", "x", "\xff", strings.Repeat("t", 2050)}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var cases []progressLiveOracleCase
		for _, s := range []bool{false, true} {
			for _, tok := range tokens {
				p := Progress{Streaming: s, FirstTokenAt: tok}
				cases = append(cases, progressLiveOracleCase{Streaming: s, FirstTokenAt: tok, Want: origProgressLive(p)})
			}
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(progressLiveOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(progressLiveOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(progressLiveOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", progressLiveOraclePath, err)
	}
	var cases []progressLiveOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		p := Progress{Streaming: tc.Streaming, FirstTokenAt: tc.FirstTokenAt}
		if got := p.Live(); got != tc.Want {
			t.Fatalf("oracle[%d] %+v: got %v, want %v", i, tc, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0xaaaa, 0xbbbb))
	for i := range 2500 {
		p := Progress{
			Streaming:    rng.IntN(2) == 1,
			FirstTokenAt: tokens[rng.IntN(len(tokens))],
		}
		if got, want := p.Live(), origProgressLive(p); got != want {
			t.Fatalf("parity[%d] %+v: got %v, want %v", i, p, got, want)
		}
	}
}

func BenchmarkProgressLive_Old(b *testing.B) {
	p := Progress{Streaming: false, FirstTokenAt: "2026-12-16T00:00:00Z"}
	for i := 0; i < b.N; i++ {
		_ = origProgressLive(p)
	}
}

func BenchmarkProgressLive_New(b *testing.B) {
	p := Progress{Streaming: false, FirstTokenAt: "2026-12-16T00:00:00Z"}
	for i := 0; i < b.N; i++ {
		_ = p.Live()
	}
}
