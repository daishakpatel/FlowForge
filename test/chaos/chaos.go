// Package chaos runs the system chaos suite's scenarios (task 09.04): start a workload, inject
// one or more faults, hold them while checking the expected degraded behavior, heal, then
// verify recovery and the invariants (test/chaos/invariants). Every scenario keeps a timeline;
// on failure it is written next to the scenario's artifacts (service logs, a dump of the key
// tables), and each scenario appends one result line for scripts/chaos (FF_CHAOS_RESULTS).
//
// The faults themselves come from the caller: process signals and Postgres pauses from the e2e
// harness, network latency and cuts from internal/testutil.Proxy, containers from dockerctl.
package chaos

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// T is the part of testing.TB that Run uses.
type T interface {
	Helper()
	Name() string
	Failed() bool
	Cleanup(func())
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
}

// Fault is one injected failure and the action that heals it.
type Fault struct {
	Name   string
	Inject func() error
	Heal   func() error
}

// Scenario is one row of the degraded matrix, a combined scenario or a shutdown check.
type Scenario struct {
	ID       string // M1, C2, S3…: the fault report's row id
	Level    string // matrix, combined, soak or shutdown
	Fault    string // what is injected, for the report
	Expected string // the documented degraded behavior and recovery condition (master spec §6.2)

	Workload func(*Timeline) error // starts the load; returns once it runs
	Faults   []Fault
	Hold     time.Duration         // how long the faults stay in before During
	During   func(*Timeline) error // the degraded-behavior checks, faults still in
	Verify   func(*Timeline) error // after the heal: recovery and invariants

	// Within, when set, bounds the recovery: heal end to Verify's success (TargetMet).
	Within time.Duration
	// Artifacts saves what helps diagnose a failure (logs, table dumps) into dir.
	Artifacts func(dir string)
}

// Result is one scenario run, in the shape scripts/chaos reads (as the Raft suite's).
type Result struct {
	ID         string   `json:"id"`
	Scenario   string   `json:"scenario"`
	Level      string   `json:"level"`
	Fault      string   `json:"fault"`
	Expected   string   `json:"expected"`
	Observed   string   `json:"observed"`
	Pass       bool     `json:"pass"`
	TTRSeconds *float64 `json:"ttr_seconds"`
	Target     string   `json:"target,omitempty"`
	TargetMet  *bool    `json:"target_met"`
	At         string   `json:"at"`
}

// Run runs s. A failing step fails t and skips the later steps, but the faults are always
// healed: right after During, or by a cleanup if the test stops (Fatal, panic) while they hold.
func Run(t T, s Scenario) {
	t.Helper()
	tl := NewTimeline()
	failed := false
	fail := func(step string, err error) {
		t.Errorf("chaos %s: %s: %v", s.ID, step, err)
		tl.Note("%s FAILED: %v", step, err)
		failed = true
	}
	// started counts the faults whose Inject began (a failed Inject may have half-applied its
	// fault, so it is healed too); only those are healed.
	started := 0
	var once sync.Once
	heal := func() {
		once.Do(func() {
			for i := started - 1; i >= 0; i-- {
				f := s.Faults[i]
				if err := f.Heal(); err != nil {
					fail("heal "+f.Name, err)
				}
				tl.Note("healed %s", f.Name)
			}
		})
	}
	t.Cleanup(heal)
	var ttr *float64
	// completed is set only where Run returns normally: a panic or a Fatal (runtime.Goexit) in a
	// step leaves it false, and testing marks the test failed only after these defers run.
	completed := false
	defer func() { record(t, s, tl, completed && !failed && !t.Failed(), ttr) }()

	if s.Workload != nil {
		if err := s.Workload(tl); err != nil {
			fail("workload", err)
			return
		}
	}
	for _, f := range s.Faults {
		started++
		if err := f.Inject(); err != nil {
			fail("inject "+f.Name, err)
			heal()
			return
		}
		tl.Note("injected %s", f.Name)
	}
	time.Sleep(s.Hold)
	if s.During != nil {
		if err := s.During(tl); err != nil {
			fail("during", err)
			heal()
			return
		}
	}
	heal()
	healed := time.Now()
	if s.Verify != nil {
		if err := s.Verify(tl); err != nil {
			fail("verify", err)
			return
		}
	}
	d := time.Since(healed).Seconds()
	ttr = &d
	completed = true
}

// record appends s's result to FF_CHAOS_RESULTS (when set) and, on failure, keeps the
// timeline and the scenario's artifacts.
func record(t T, s Scenario, tl *Timeline, pass bool, ttr *float64) {
	t.Logf("chaos %s timeline:\n%s", s.ID, tl)
	if !pass {
		dir := artifactDir(t.Name(), s.ID)
		if err := os.MkdirAll(dir, 0o750); err == nil {
			_ = os.WriteFile(filepath.Join(dir, "timeline.txt"), []byte(tl.String()), 0o600) //nolint:gosec // a test artifact
			if s.Artifacts != nil {
				s.Artifacts(dir)
			}
			t.Logf("chaos %s: artifacts in %s", s.ID, dir)
		}
	}
	path := os.Getenv("FF_CHAOS_RESULTS")
	if path == "" {
		return
	}
	r := Result{ID: s.ID, Scenario: t.Name(), Level: s.Level, Fault: s.Fault, Expected: s.Expected,
		Observed: tl.Observed(), Pass: pass, TTRSeconds: ttr, At: time.Now().UTC().Format(time.RFC3339)}
	if s.Within > 0 {
		r.Target = "recovers within " + s.Within.String()
		met := ttr != nil && *ttr <= s.Within.Seconds()
		r.TargetMet = &met
	}
	line, _ := json.Marshal(r)                                              //nolint:errchkjson // plain strings and numbers
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // the suite's results file
	if err != nil {
		t.Errorf("chaos %s: results: %v", s.ID, err)
		return
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(append(line, '\n')); err != nil {
		t.Errorf("chaos %s: results: %v", s.ID, err)
	}
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

func artifactDir(test, id string) string {
	root := os.Getenv("FF_CHAOS_ARTIFACTS")
	if root == "" {
		root = filepath.Join(os.TempDir(), "flowforge-chaos")
	}
	return filepath.Join(root, unsafeName.ReplaceAllString(test+"-"+id, "_"))
}

// Timeline is a scenario's log of what happened when, as offsets from its start.
type Timeline struct {
	start time.Time
	mu    sync.Mutex
	lines []string
	notes []string
}

// NewTimeline starts a timeline now.
func NewTimeline() *Timeline { return &Timeline{start: time.Now()} }

// Note records an event; the notes of During and Verify become the result's "observed".
func (tl *Timeline) Note(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	tl.mu.Lock()
	defer tl.mu.Unlock()
	tl.lines = append(tl.lines, fmt.Sprintf("+%.1fs %s", time.Since(tl.start).Seconds(), msg))
	if !strings.HasPrefix(msg, "injected ") && !strings.HasPrefix(msg, "healed ") {
		tl.notes = append(tl.notes, msg)
	}
}

// Observed is the scenario's notes in order, for the fault report.
func (tl *Timeline) Observed() string {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return strings.Join(tl.notes, "; ")
}

func (tl *Timeline) String() string {
	tl.mu.Lock()
	defer tl.mu.Unlock()
	return strings.Join(tl.lines, "\n")
}
