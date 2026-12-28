package chaos

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeT records what Run reports instead of failing the real test.
type fakeT struct {
	name     string
	errs     []string
	logs     []string
	cleanups []func()
}

func (f *fakeT) Helper()                        {}
func (f *fakeT) Name() string                   { return f.name }
func (f *fakeT) Failed() bool                   { return len(f.errs) > 0 }
func (f *fakeT) Cleanup(fn func())              { f.cleanups = append(f.cleanups, fn) }
func (f *fakeT) Logf(format string, a ...any)   { f.logs = append(f.logs, fmt.Sprintf(format, a...)) }
func (f *fakeT) Errorf(format string, a ...any) { f.errs = append(f.errs, fmt.Sprintf(format, a...)) }
func (f *fakeT) finish() {
	for i := len(f.cleanups) - 1; i >= 0; i-- {
		f.cleanups[i]()
	}
}

func scenario(steps *[]string, during, verify error) Scenario {
	step := func(name string, err error) func(*Timeline) error {
		return func(tl *Timeline) error { *steps = append(*steps, name); tl.Note("%s noted", name); return err }
	}
	return Scenario{
		ID: "M0", Level: "matrix", Fault: "the thing breaks", Expected: "it copes",
		Workload: step("workload", nil),
		Faults: []Fault{{Name: "f1",
			Inject: func() error { *steps = append(*steps, "inject"); return nil },
			Heal:   func() error { *steps = append(*steps, "heal"); return nil }}},
		Hold:   time.Millisecond,
		During: step("during", during),
		Verify: step("verify", verify),
	}
}

func readResults(t *testing.T, path string) []Result {
	t.Helper()
	raw, err := os.ReadFile(path) //nolint:gosec // the test's own temp file
	if err != nil {
		t.Fatal(err)
	}
	var out []Result
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var r Result
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestRun_StepsInOrderAndAPassingResult(t *testing.T) {
	results := filepath.Join(t.TempDir(), "r.jsonl")
	t.Setenv("FF_CHAOS_RESULTS", results)
	ft := &fakeT{name: "TestX"}
	var steps []string
	Run(ft, scenario(&steps, nil, nil))
	ft.finish()
	if got := strings.Join(steps, ","); got != "workload,inject,during,heal,verify" {
		t.Fatalf("steps %s", got)
	}
	if ft.Failed() {
		t.Fatalf("errors %v", ft.errs)
	}
	rs := readResults(t, results)
	if len(rs) != 1 || !rs[0].Pass || rs[0].ID != "M0" || rs[0].TTRSeconds == nil ||
		!strings.Contains(rs[0].Observed, "during noted") || !strings.Contains(rs[0].Observed, "verify noted") {
		t.Fatalf("results %+v", rs)
	}
}

func TestRun_HealsAndKeepsArtifactsWhenTheDegradedCheckFails(t *testing.T) {
	results := filepath.Join(t.TempDir(), "r.jsonl")
	t.Setenv("FF_CHAOS_RESULTS", results)
	t.Setenv("FF_CHAOS_ARTIFACTS", t.TempDir())
	ft := &fakeT{name: "TestY"}
	var steps []string
	s := scenario(&steps, errors.New("readyz said 200"), nil)
	var artifactDir string
	s.Artifacts = func(dir string) { artifactDir = dir }
	Run(ft, s)
	ft.finish()
	if got := strings.Join(steps, ","); got != "workload,inject,during,heal" {
		t.Fatalf("steps %s: the heal must run, verify must not", got)
	}
	if !ft.Failed() || !strings.Contains(strings.Join(ft.errs, " "), "readyz said 200") {
		t.Fatalf("errors %v", ft.errs)
	}
	if artifactDir == "" {
		t.Fatal("no artifacts collected on failure")
	}
	if _, err := os.Stat(filepath.Join(artifactDir, "timeline.txt")); err != nil {
		t.Fatalf("timeline not kept: %v", err)
	}
	if rs := readResults(t, results); len(rs) != 1 || rs[0].Pass {
		t.Fatalf("results %+v, want one failing", rs)
	}
}

func TestRun_HealsWhenTheTestStopsMidHold(t *testing.T) {
	ft := &fakeT{name: "TestZ"}
	healed := 0
	s := Scenario{ID: "M1", Faults: []Fault{{Name: "f", Inject: func() error { return nil }, Heal: func() error { healed++; return nil }}},
		During: func(*Timeline) error { panic("the test aborted") }}
	func() {
		defer func() { _ = recover() }()
		Run(ft, s)
	}()
	ft.finish()
	if healed != 1 {
		t.Fatalf("healed %d times, want exactly once (by the cleanup)", healed)
	}
}

func TestRun_AFailedWorkloadHealsNothing(t *testing.T) {
	t.Setenv("FF_CHAOS_RESULTS", "")
	ft := &fakeT{name: "TestX"}
	var steps []string
	s := scenario(&steps, nil, nil)
	s.Workload = func(*Timeline) error { return errors.New("no leader") }
	Run(ft, s)
	ft.finish()
	if got := strings.Join(steps, ","); got != "" {
		t.Fatalf("steps %q, want nothing injected or healed", got)
	}
}

func TestRun_AFailedInjectHealsOnlyTheFaultsStarted(t *testing.T) {
	t.Setenv("FF_CHAOS_RESULTS", "")
	ft := &fakeT{name: "TestX"}
	var steps []string
	f := func(name string, injectErr error) Fault {
		return Fault{Name: name,
			Inject: func() error { steps = append(steps, "inject "+name); return injectErr },
			Heal:   func() error { steps = append(steps, "heal "+name); return nil }}
	}
	s := scenario(&steps, nil, nil)
	s.Workload = nil
	s.Faults = []Fault{f("a", nil), f("b", errors.New("half done")), f("c", nil)}
	Run(ft, s)
	ft.finish()
	if got := strings.Join(steps, ","); got != "inject a,inject b,heal b,heal a" {
		t.Fatalf("steps %q, want b (partly injected) and a healed, c untouched", got)
	}
}

func TestRun_APanicIsRecordedAsAFailure(t *testing.T) {
	results := filepath.Join(t.TempDir(), "r.jsonl")
	t.Setenv("FF_CHAOS_RESULTS", results)
	t.Setenv("FF_CHAOS_ARTIFACTS", t.TempDir())
	ft := &fakeT{name: "TestX"}
	var steps []string
	s := scenario(&steps, nil, nil)
	s.Verify = func(*Timeline) error { panic("index out of range") }
	func() {
		defer func() { _ = recover() }()
		Run(ft, s)
	}()
	ft.finish()
	if rs := readResults(t, results); len(rs) != 1 || rs[0].Pass {
		t.Fatalf("results %+v, want one failed result", rs)
	}
}

func TestTimeline_OffsetsFromTheStart(t *testing.T) {
	tl := NewTimeline()
	tl.Note("a")
	if s := tl.String(); !strings.Contains(s, "+0.0") || !strings.Contains(s, "a") {
		t.Fatalf("timeline %q", s)
	}
}
