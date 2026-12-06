package quality

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// t0 is a Monday.
var t0 = time.Date(2026, 11, 30, 14, 0, 0, 0, time.UTC)

func spec() Spec {
	return Spec{Symbols: []string{"ACME", "BETA"}, Size: domain.Window1m, From: t0, To: t0.Add(10 * time.Minute),
		Now: t0.Add(10*time.Minute + 30*time.Second), Thresholds: DefaultThresholds()}
}

// full is every window of spec for each symbol, as a clean feed gives.
func full(s Spec) Inputs {
	in := Inputs{Windows: map[string][]Window{}, Latest: map[string]time.Time{}}
	for _, sym := range s.Symbols {
		for at := s.From; at.Before(s.To); at = at.Add(time.Minute) {
			in.Windows[sym] = append(in.Windows[sym], Window{Start: at, Count: 10})
		}
		in.Latest[sym] = s.To.Add(-time.Second)
	}
	in.Counts = &Counts{Ingested: 1000, Duplicates: 10, DLQ: 1}
	return in
}

func summary(r Report) []string {
	out := make([]string, len(r.Findings))
	for i, f := range r.Findings {
		out[i] = fmt.Sprintf("%s %s %s", f.Severity, f.Kind, f.Symbol)
	}
	return out
}

func TestCheck_CleanFeedPasses(t *testing.T) {
	t.Parallel()
	r := Check(spec(), full(spec()))
	if !r.Passed || len(r.Findings) != 0 || r.Expected != 20 || r.Present != 20 || r.Completeness != 1 {
		t.Fatalf("report %+v; want a pass with 20 of 20 windows and no findings", r)
	}
}

// TestCheck_SeededProblems (task 05.09 §8): each seeded fault gives exactly its finding.
func TestCheck_SeededProblems(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		seed  func(*Inputs)
		want  []string
		check func(t *testing.T, r Report)
	}{
		{"a gap of 3 windows", func(in *Inputs) {
			in.Windows["ACME"] = slices.Delete(in.Windows["ACME"], 4, 7) // 14:04, 14:05, 14:06
		}, []string{"warning gap ACME"}, func(t *testing.T, r Report) {
			f := r.Findings[0]
			if !f.From.Equal(t0.Add(4*time.Minute)) || !f.To.Equal(t0.Add(7*time.Minute)) || f.Value != 3 {
				t.Errorf("gap finding %+v; want [14:04, 14:07), 3 windows", f)
			}
			if r.Present != 17 || !r.Passed {
				t.Errorf("present %d, passed %v; want 17 and still passing (85%% complete is a warning)", r.Present, r.Passed)
			}
		}},
		{"a single missing window is no gap", func(in *Inputs) {
			in.Windows["BETA"] = slices.Delete(in.Windows["BETA"], 2, 3)
		}, nil, nil},
		{"a stale feed", func(in *Inputs) { in.Latest["BETA"] = t0.Add(time.Minute) },
			[]string{"critical staleness BETA"}, nil},
		{"a symbol with no ticks at all", func(in *Inputs) {
			delete(in.Latest, "BETA")
			delete(in.Windows, "BETA")
		}, []string{"critical completeness ", "critical staleness BETA", "warning gap BETA"}, nil},
		{"a DLQ spike", func(in *Inputs) { in.Counts.DLQ = 50 }, []string{"critical dlq_ratio "}, nil},
		{"duplicates", func(in *Inputs) { in.Counts.Duplicates = 200 }, []string{"warning duplicate_ratio "}, nil},
		{"anomalies", func(in *Inputs) { in.Windows["ACME"][3].Anomaly = true }, []string{"info anomalies ACME"}, nil},
		{"no pipeline counts: ratios skipped", func(in *Inputs) { in.Counts = nil }, nil, nil},
	}
	for _, c := range cases {
		in := full(spec())
		c.seed(&in)
		r := Check(spec(), in)
		if got := summary(r); !slices.Equal(got, c.want) {
			t.Errorf("%s: findings %q; want %q", c.name, got, c.want)
			continue
		}
		if c.check != nil {
			c.check(t, r)
		}
		critical := slices.ContainsFunc(r.Findings, func(f Finding) bool { return f.Severity == SeverityCritical })
		if r.Passed == critical {
			t.Errorf("%s: passed %v with a critical finding %v", c.name, r.Passed, critical)
		}
	}
}

// TestCheck_TradingHoursBoundExpectedWindows: outside trading hours no window is expected, so a
// quiet weekend is complete.
func TestCheck_TradingHoursBoundExpectedWindows(t *testing.T) {
	t.Parallel()
	s := spec()
	s.Hours = TradingHours{Days: []time.Weekday{time.Monday}, Open: 14*time.Hour + 2*time.Minute, Close: 14*time.Hour + 5*time.Minute}
	in := full(s)
	for sym := range in.Windows {
		in.Windows[sym] = in.Windows[sym][2:5] // only 14:02-14:04 traded
	}
	if r := Check(s, in); r.Expected != 6 || r.Present != 6 || len(r.Findings) != 0 {
		t.Fatalf("report %+v; want 6 expected and present, no findings", r)
	}
	s.From, s.To = s.From.AddDate(0, 0, 5), s.To.AddDate(0, 0, 5) // Saturday
	s.Now = s.Now.AddDate(0, 0, 5)
	if r := Check(s, Inputs{Latest: map[string]time.Time{"ACME": s.Now, "BETA": s.Now}}); r.Expected != 0 || !r.Passed || r.Completeness != 1 {
		t.Errorf("a Saturday: %+v; want nothing expected and a pass", r)
	}
}

func TestCheck_LowCompletenessIsCritical(t *testing.T) {
	t.Parallel()
	in := full(spec())
	in.Windows["ACME"] = in.Windows["ACME"][:5]
	in.Windows["BETA"] = in.Windows["BETA"][:5]
	r := Check(spec(), in)
	if r.Passed || r.Completeness != 0.5 || !slices.Contains(summary(r), "critical completeness ") {
		t.Fatalf("report %+v; want a failure at 50%% completeness", r)
	}
}

func TestSpec_Validate(t *testing.T) {
	t.Parallel()
	bad := []func(*Spec){
		func(s *Spec) { s.Symbols = nil },
		func(s *Spec) { s.Symbols = []string{"acme"} },
		func(s *Spec) { s.Size = "2m" },
		func(s *Spec) { s.To = s.From },
		func(s *Spec) { s.To = s.From.Add(8 * 24 * time.Hour) },
		func(s *Spec) { s.Hours.Close = s.Hours.Open - time.Minute; s.Hours.Open = time.Hour },
		func(s *Spec) { s.Thresholds.MinCompleteness = 1.5 },
		func(s *Spec) { // 51 symbols: Load reads at most 50 symbols × 7 days of 1m windows
			s.Symbols = nil
			for i := range 51 {
				s.Symbols = append(s.Symbols, "S"+string(rune('A'+i/26))+string(rune('A'+i%26)))
			}
		},
	}
	if err := spec().Validate(); err != nil {
		t.Fatalf("a valid spec: %v", err)
	}
	for i, f := range bad {
		s := spec()
		f(&s)
		if s.Validate() == nil {
			t.Errorf("case %d: an invalid spec was accepted", i)
		}
	}
}
