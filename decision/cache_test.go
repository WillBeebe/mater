package decision

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

var (
	errInvalid = errors.New("invalid result")
	errRetired = errors.New("retired attempt")
	errStore   = errors.New("store failed")
)

type record struct {
	body    string
	effects uint8
}

type memory struct {
	scope, version    string
	value             record
	until             time.Time
	subject, evidence string
	epoch             int64
	saves             int
	fail              string
}

func (s *memory) Decision(scope, version string, now time.Time) (record, bool, error) {
	if s.fail == "lookup" {
		return record{}, false, errStore
	}
	if s.scope == scope && s.version == version && now.Before(s.until) {
		return s.value, true, nil
	}
	return record{}, false, nil
}

func (s *memory) DeliveredDecision(scope, version string) (record, bool, error) {
	if s.fail == "delivered" {
		return record{}, false, errStore
	}
	return s.value, s.scope == scope && s.version == version && s.value.effects != 0, nil
}

func (s *memory) EvidenceEpoch(subject, version string) (int64, error) {
	if s.fail == "epoch" || (s.fail == "next" && s.epoch == 2) {
		return 0, errStore
	}
	if s.subject != subject || s.evidence != version {
		s.subject, s.evidence = subject, version
		s.epoch++
	}
	return s.epoch, nil
}

func (s *memory) RetryDecisionAttempt(subject string) error {
	if subject != s.subject || s.fail == "advance" {
		return errStore
	}
	s.epoch++
	return nil
}

func (s *memory) SaveDecision(scope, version, body string, until time.Time) error {
	if s.fail == "save" {
		return errStore
	}
	s.scope, s.version, s.value, s.until = scope, version, record{body: body}, until
	s.saves++
	return nil
}

func request() Request[record] {
	return Request[record]{
		Scope: "tile", Version: "blue", Now: time.Unix(1000, 0), TTL: 24 * time.Hour,
		Complete: func(context.Context, string) (string, error) { return "draw", nil },
		Validate: func(body string) error {
			if body != "draw" {
				return errInvalid
			}
			return nil
		},
		Retired: func(err error) bool { return errors.Is(err, errRetired) },
		New:     func(body string) record { return record{body: body} },
	}
}

func TestVersion(t *testing.T) {
	// Golden hashes cover JSON escaping and nil versus non-nil empty slices.
	for _, test := range []struct {
		parts []string
		want  string
	}{
		{nil, "74234e98afe7498fb5daf1f36ac2d78acc339464f950703b8c019892f982b90b"},
		{[]string{}, "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"},
		{[]string{"x", "<t>&"}, "457214b5e9b2c8fa2cc24f943199d41a044eb55b11e48e7bc27c3313f90cd4ae"},
	} {
		if got := Version(test.parts...); got != test.want {
			t.Errorf("Version(%q) = %s, want %s", test.parts, got, test.want)
		}
	}
}

func TestDeliveryOutlivesReasoning(t *testing.T) {
	for _, effects := range []uint8{1, 2, 3} {
		s, r := new(memory), request()
		if _, err := Cached(t.Context(), s, r); err != nil {
			t.Fatal(err)
		}
		if !s.until.Equal(r.Now.Add(r.TTL)) || s.subject != "attempt:tile" {
			t.Fatalf("bad initial write: %+v", s)
		}
		s.value.effects = effects
		var hits []bool
		r.Hit = func(delivered bool) { hits = append(hits, delivered) }
		r.Complete = func(context.Context, string) (string, error) {
			t.Fatal("recomputed delivered result")
			return "", nil
		}
		for _, now := range []time.Time{s.until.Add(-time.Second), s.until} {
			r.Now = now
			got, err := Cached(t.Context(), s, r)
			if err != nil || got != (record{"draw", effects}) {
				t.Fatalf("hit = %+v, err = %v", got, err)
			}
		}
		if !slices.Equal(hits, []bool{false, true}) || s.saves != 1 {
			t.Fatalf("hits = %v, saves = %d", hits, s.saves)
		}
		// A changed version invalidates the old result even within its TTL.
		next := request()
		next.Version = "red"
		got, err := Cached(t.Context(), s, next)
		if err != nil || got != (record{body: "draw"}) || s.epoch != 2 || s.saves != 2 {
			t.Fatalf("changed version = %+v, err = %v, store = %+v", got, err, s)
		}
	}
}

const (
	firstID  = "a3772cb709cbae3d330b677843b8e18c698a33e5f992a5cbcd88762a7f91561f"
	secondID = "a6564bf425ae96f392c737ce78e0c4c4b6929289c0e16f3199e0b18b6468ae36"
)

func TestAttemptReplayAndValidation(t *testing.T) {
	s, r := new(memory), request()
	var ids []string
	ctx := t.Context()
	r.Complete = func(got context.Context, id string) (string, error) {
		if got != ctx {
			t.Fatal("context changed")
		}
		ids = append(ids, id)
		switch len(ids) {
		case 1:
			return "", context.DeadlineExceeded
		case 2:
			return "incomplete", nil
		default:
			return "draw", nil
		}
	}
	for _, want := range []error{context.DeadlineExceeded, errInvalid, nil, nil} {
		got, err := Cached(ctx, s, r)
		if err != want {
			t.Fatalf("err = %v, want %v", err, want)
		}
		if want != nil && (s.saves != 0 || got != (record{})) {
			t.Fatal("failed attempt yielded a result")
		}
		r.Now = r.Now.Add(r.TTL) // An expired, undelivered result must retry.
	}
	if !slices.Equal(ids, []string{firstID, firstID, secondID, secondID}) || s.saves != 2 {
		t.Fatalf("attempts = %v, saves = %d", ids, s.saves)
	}
}

func TestRetiredGetsOnlyOneImmediateRetry(t *testing.T) {
	for _, second := range []error{nil, errRetired, context.DeadlineExceeded} {
		s, r := new(memory), request()
		var ids []string
		var advanced [][2]int64
		r.Advanced = func(a, b int64) { advanced = append(advanced, [2]int64{a, b}) }
		r.Complete = func(_ context.Context, id string) (string, error) {
			ids = append(ids, id)
			if len(ids) == 1 {
				return "", errRetired
			}
			return "draw", second
		}
		got, err := Cached(t.Context(), s, r)
		var want record
		saves := 0
		if second == nil {
			want.body, saves = "draw", 1
		}
		if err != second || got != want || s.saves != saves ||
			!slices.Equal(ids, []string{firstID, secondID}) || !slices.Equal(advanced, [][2]int64{{1, 2}}) {
			t.Fatalf("attempts = %v, advances = %v, saves = %d, err = %v", ids, advanced, s.saves, err)
		}
	}
}

func TestStoreErrors(t *testing.T) {
	for _, fail := range []string{"lookup", "delivered", "epoch", "advance", "next", "save"} {
		t.Run(fail, func(t *testing.T) {
			s, r := &memory{fail: fail}, request()
			if fail == "advance" || fail == "next" {
				r.Complete = func(context.Context, string) (string, error) { return "", errRetired }
			}
			got, err := Cached(t.Context(), s, r)
			if err != errStore || s.saves != 0 || got != (record{}) {
				t.Fatalf("got %+v, err = %v, saves = %d", got, err, s.saves)
			}
		})
	}
}

func TestValidationFailureCannotAdvance(t *testing.T) {
	s, r := &memory{fail: "advance"}, request()
	r.Complete = func(context.Context, string) (string, error) { return "invalid", nil }
	if _, err := Cached(t.Context(), s, r); err != errStore || s.saves != 0 || s.epoch != 1 {
		t.Fatalf("err = %v, store = %+v", err, s)
	}
}

func TestMissingValidatorCannotInfer(t *testing.T) {
	s, r := new(memory), request()
	r.Validate = nil
	if _, err := Cached(t.Context(), s, r); err == nil || s.epoch != 0 || s.saves != 0 {
		t.Fatalf("err = %v, store = %+v", err, s)
	}
}
