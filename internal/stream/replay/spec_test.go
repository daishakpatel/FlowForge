package replay

import (
	"errors"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

var t0 = time.Date(2026, 11, 2, 14, 0, 0, 0, time.UTC)

func ptr[T any](v T) *T { return &v }

func TestSpec_Validate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		spec Spec
		ok   bool
	}{
		{"offset", Spec{ID: "r1", Mode: ModeOffset, FromOffset: ptr(int64(0))}, true},
		{"offset with partitions and symbols", Spec{ID: "r1", Mode: ModeOffset, FromOffset: ptr(int64(5)), Partitions: []int32{0, 2}, Symbols: []string{"ACME", "BRK.B"}}, true},
		{"timestamp", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0}, true},
		{"time range", Spec{ID: "r1", Mode: ModeTimeRange, FromTime: t0, ToTime: t0.Add(time.Hour)}, true},
		{"no id", Spec{Mode: ModeOffset, FromOffset: ptr(int64(0))}, false},
		{"id with a space", Spec{ID: "r 1", Mode: ModeOffset, FromOffset: ptr(int64(0))}, false},
		{"unknown mode", Spec{ID: "r1", Mode: "range"}, false},
		{"offset without offset", Spec{ID: "r1", Mode: ModeOffset}, false},
		{"negative offset", Spec{ID: "r1", Mode: ModeOffset, FromOffset: ptr(int64(-1))}, false},
		{"offset with a time", Spec{ID: "r1", Mode: ModeOffset, FromOffset: ptr(int64(0)), FromTime: t0}, false},
		{"timestamp without time", Spec{ID: "r1", Mode: ModeTimestamp}, false},
		{"timestamp with an offset", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0, FromOffset: ptr(int64(0))}, false},
		{"timestamp with an end", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0, ToTime: t0.Add(time.Hour)}, false},
		{"range without end", Spec{ID: "r1", Mode: ModeTimeRange, FromTime: t0}, false},
		{"empty range", Spec{ID: "r1", Mode: ModeTimeRange, FromTime: t0, ToTime: t0}, false},
		{"bad symbol", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0, Symbols: []string{"acme"}}, false},
		{"negative partition", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0, Partitions: []int32{-1}}, false},
		{"duplicate partition", Spec{ID: "r1", Mode: ModeTimestamp, FromTime: t0, Partitions: []int32{1, 1}}, false},
	}
	for _, c := range cases {
		err := c.spec.Validate()
		if (err == nil) != c.ok {
			t.Errorf("%s: Validate() = %v, want ok=%v", c.name, err, c.ok)
		}
		if err != nil && !errors.Is(err, ErrInvalidSpec) {
			t.Errorf("%s: %v does not wrap ErrInvalidSpec", c.name, err)
		}
	}
}

func TestSpec_Keep(t *testing.T) {
	t.Parallel()
	tick := func(sym string, at time.Time) domain.Tick {
		return domain.Tick{Symbol: sym, EventTime: at, Price: decimal.NewFromInt(1)}
	}
	if k := (Spec{Mode: ModeOffset, FromOffset: ptr(int64(0))}).keep(); k != nil {
		t.Error("an unfiltered spec has a Keep func")
	}
	syms := Spec{Mode: ModeTimestamp, FromTime: t0, Symbols: []string{"ACME"}}.keep()
	if !syms(tick("ACME", t0.Add(-time.Hour))) || syms(tick("OTHER", t0)) {
		t.Error("symbol filter: want ACME kept at any time, OTHER dropped")
	}
	rng := Spec{Mode: ModeTimeRange, FromTime: t0, ToTime: t0.Add(time.Minute)}.keep()
	for at, want := range map[time.Time]bool{
		t0.Add(-time.Nanosecond): false, t0: true, t0.Add(59 * time.Second): true, t0.Add(time.Minute): false,
	} {
		if rng(tick("ACME", at)) != want {
			t.Errorf("time range [t0, t0+1m): tick at %s kept=%v, want %v", at.Sub(t0), !want, want)
		}
	}
}

func TestTransition(t *testing.T) {
	t.Parallel()
	allowed := map[[2]Status]bool{
		{StatusPending, StatusRunning}: true, {StatusPending, StatusFailed}: true, {StatusPending, StatusCancelled}: true,
		{StatusRunning, StatusSucceeded}: true, {StatusRunning, StatusFailed}: true, {StatusRunning, StatusCancelled}: true,
	}
	all := []Status{StatusPending, StatusRunning, StatusSucceeded, StatusFailed, StatusCancelled}
	for _, from := range all {
		for _, to := range all {
			got := false
			for _, f := range sources(to) {
				got = got || f == from
			}
			if got != allowed[[2]Status{from, to}] {
				t.Errorf("%s → %s allowed=%v, want %v", from, to, got, !got)
			}
		}
	}
	for _, s := range all {
		if s.Terminal() != (s == StatusSucceeded || s == StatusFailed || s == StatusCancelled) {
			t.Errorf("%s.Terminal() = %v", s, s.Terminal())
		}
	}
}
