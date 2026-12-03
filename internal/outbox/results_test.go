package outbox

import (
	"errors"
	"fmt"
	"testing"
)

// TestOutcomes: every Publish result becomes one outcome per message (05.08): nil delivers all, a
// PartialError its prefix, Results each message as reported, and any other error none.
func TestOutcomes(t *testing.T) {
	t.Parallel()
	boom := errors.New("broker down")
	perm := fmt.Errorf("%w: schema_invalid", ErrPermanent)
	cases := []struct {
		name string
		err  error
		want []error
	}{
		{"all delivered", nil, []error{nil, nil, nil}},
		{"a prefix", &PartialError{Published: 2, Err: boom}, []error{nil, nil, boom}},
		{"a short prefix: only the next message failed", &PartialError{Published: 1, Err: perm}, []error{nil, perm, ErrNotAttempted}},
		{"per message", &Results{Errs: []error{nil, perm, ErrNotAttempted}}, []error{nil, perm, ErrNotAttempted}},
		{"wrapped per message", fmt.Errorf("publish: %w", &Results{Errs: []error{perm, nil, nil}}), []error{perm, nil, nil}},
		{"anything else", boom, []error{boom, boom, boom}},
	}
	for _, c := range cases {
		got := Outcomes(c.err, 3)
		for i, want := range c.want {
			if (want == nil) != (got[i] == nil) || (want != nil && !errors.Is(got[i], want)) {
				t.Errorf("%s: outcome %d = %v, want %v", c.name, i, got[i], want)
			}
		}
	}
	// A Results whose length does not match the batch is a bug: nothing counts as delivered.
	for i, err := range Outcomes(&Results{Errs: []error{nil}}, 3) {
		if err == nil {
			t.Errorf("malformed Results: message %d counted delivered", i)
		}
	}
	if Delivered(&Results{Errs: []error{nil, perm, nil}}, 3) != 1 {
		t.Error("Delivered of Results must count only the leading delivered messages (its 03.07 meaning)")
	}
	if (&Results{Errs: []error{nil, perm}}).Error() == "" {
		t.Error("Results has no message")
	}
}
