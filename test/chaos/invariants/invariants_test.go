package invariants

import (
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

func at(s int) *time.Time { v := t0.Add(time.Duration(s) * time.Second); return &v }

// healthy is a finished run: a fails once and is retried, b handles a failure of a
// (on_failure) and is skipped, c joins on success; every event reached the outbox.
func healthy() Snapshot {
	return Snapshot{
		Runs: []Run{{ID: "run_1", Status: "SUCCEEDED"}},
		Tasks: []Task{
			{ID: "t_a", RunID: "run_1", Key: "a", Status: "SUCCEEDED", RunIf: "on_success"},
			{ID: "t_b", RunID: "run_1", Key: "b", Status: "SKIPPED", RunIf: "on_failure", DependsOn: []string{"a"}},
			{ID: "t_c", RunID: "run_1", Key: "c", Status: "SUCCEEDED", RunIf: "on_success", DependsOn: []string{"a"}},
		},
		Attempts: []Attempt{
			{ID: "a1", TaskID: "t_a", Status: "FAILED", Token: 1, StartedAt: t0, FinishedAt: at(1)},
			{ID: "a2", TaskID: "t_a", Status: "SUCCEEDED", Token: 2, StartedAt: *at(2), FinishedAt: at(3)},
			{ID: "c1", TaskID: "t_c", Status: "SUCCEEDED", Token: 3, StartedAt: *at(4), FinishedAt: at(5)},
		},
		Events:    []Event{{EventID: "e1", Type: "task.succeeded"}, {EventID: "e2", Type: "approval.executed", ApprovalID: "apr_1"}},
		Outbox:    []Outbox{{EventID: "e1", Published: true}, {EventID: "e2", Published: true}},
		Approvals: []Approval{{ID: "apr_1", Status: "EXECUTED"}},
	}
}

func names(vs []Violation) string {
	out := make([]string, 0, len(vs))
	for _, v := range vs {
		out = append(out, v.Invariant+":"+v.ID)
	}
	return strings.Join(out, " ")
}

func TestCheck_HealthySnapshotHasNoViolations(t *testing.T) {
	if vs := Check(healthy(), Options{RequirePublished: true}); len(vs) != 0 {
		t.Fatalf("violations %v", vs)
	}
}

func TestCheck_DetectsEachBrokenInvariant(t *testing.T) {
	cases := []struct {
		name  string
		opts  Options
		breaK func(s *Snapshot)
		want  string
	}{
		{"I1 two accepted successes", Options{}, func(s *Snapshot) {
			s.Attempts[0].Status = "SUCCEEDED"
		}, "I1:t_a"},
		{"I2 terminal run with a task still running", Options{}, func(s *Snapshot) {
			s.Tasks[2].Status = "RUNNING"
		}, "I2:t_c"},
		{"I2 on_success task ran after its dependency failed", Options{}, func(s *Snapshot) {
			s.Runs[0].Status = "FAILED"
			s.Tasks[0].Status = "FAILED"
			s.Attempts[1].Status = "FAILED"
			s.Tasks[1].Status = "SUCCEEDED"
		}, "I2:t_c"},
		{"I2 on_failure handler skipped although its dependency failed", Options{}, func(s *Snapshot) {
			s.Runs[0].Status = "FAILED"
			s.Tasks[0].Status = "FAILED"
			s.Attempts[1].Status = "FAILED"
			s.Tasks[2].Status = "SKIPPED"
		}, "I2:t_b"},
		{"I2 SUCCEEDED run with an unhandled failure", Options{}, func(s *Snapshot) {
			s.Tasks[2].Status = "FAILED"
		}, "I2:run_1"},
		{"I2 FAILED run whose tasks all succeeded", Options{}, func(s *Snapshot) {
			s.Runs[0].Status = "FAILED"
		}, "I2:run_1"},
		{"I2 FAILED run under the needs_attention policy", Options{}, func(s *Snapshot) {
			s.Runs[0] = Run{ID: "run_1", Status: "FAILED", OnFailure: "needs_attention"}
			s.Tasks[2].Status = "FAILED"
		}, "I2:run_1"},
		{"I3 result accepted after a newer attempt started", Options{}, func(s *Snapshot) {
			s.Attempts[0].FinishedAt = at(9) // the zombie's report landed after attempt 2 began
		}, "I3:a1"},
		{"I4 event without its outbox row", Options{}, func(s *Snapshot) {
			s.Outbox = s.Outbox[1:]
		}, "I4:e1"},
		{"I4 unpublished after the heal", Options{RequirePublished: true}, func(s *Snapshot) {
			s.Outbox[0].Published = false
		}, "I4:e1"},
		{"I6 approval executed twice", Options{}, func(s *Snapshot) {
			s.Events = append(s.Events, Event{EventID: "e3", Type: "approval.executed", ApprovalID: "apr_1"})
			s.Outbox = append(s.Outbox, Outbox{EventID: "e3", Published: true})
		}, "I6:apr_1"},
		{"I6 EXECUTED approval without its execution event", Options{}, func(s *Snapshot) {
			s.Events = s.Events[:1]
			s.Outbox = s.Outbox[:1]
		}, "I6:apr_1"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := healthy()
			c.breaK(&s)
			if got := names(Check(s, c.opts)); !strings.Contains(got, c.want) {
				t.Fatalf("violations %q, want %s among them", got, c.want)
			}
		})
	}
}

func TestCheck_RerunJudgesTheCurrentTaskOfEachKey(t *testing.T) {
	s := healthy()
	// a failed and the run failed; a rerun replaced a with t_a2, which succeeded: the old a no
	// longer decides whether b and c should have run.
	s.Tasks[0].Status = "FAILED"
	s.Attempts[1].Status = "FAILED"
	s.Tasks = append(s.Tasks, Task{ID: "t_a2", RunID: "run_1", Key: "a", Status: "SUCCEEDED", RunIf: "on_success", SupersedesID: "t_a"})
	s.Attempts = append(s.Attempts, Attempt{ID: "a3", TaskID: "t_a2", Status: "SUCCEEDED", Token: 4, StartedAt: *at(6), FinishedAt: at(7)})
	if vs := Check(s, Options{}); len(vs) != 0 {
		t.Fatalf("violations %v", vs)
	}
}

func TestCheck_AnExprDependentHandlesAFailure(t *testing.T) {
	s := healthy()
	s.Tasks[2].Status = "FAILED"
	s.Attempts[2].Status = "FAILED"
	s.Tasks[1] = Task{ID: "t_b", RunID: "run_1", Key: "b", Status: "SUCCEEDED", RunIf: "expr", DependsOn: []string{"c"}}
	if vs := Check(s, Options{}); len(vs) != 0 {
		t.Fatalf("a SUCCEEDED expr dependent handles c's failure (as DeriveRunStatus counts it): violations %v", vs)
	}
}

func TestCheck_AHandlerKeptAcrossARerunIsNotJudgedOnTheReplacement(t *testing.T) {
	// a failed and h handled it; x failed unhandled, so the run FAILED. A rerun of a alone
	// replaced it with a2, which succeeded, and kept the SUCCEEDED h (00E §3.4 reruns): h's
	// run_if no longer holds over a2, but h ran on the a it followed.
	s := Snapshot{
		Runs: []Run{{ID: "run_1", Status: "FAILED"}},
		Tasks: []Task{
			{ID: "t_a", RunID: "run_1", Key: "a", Status: "FAILED", RunIf: "on_success"},
			{ID: "t_a2", RunID: "run_1", Key: "a", Status: "SUCCEEDED", RunIf: "on_success", SupersedesID: "t_a"},
			{ID: "t_h", RunID: "run_1", Key: "h", Status: "SUCCEEDED", RunIf: "on_failure", DependsOn: []string{"a"}},
			{ID: "t_x", RunID: "run_1", Key: "x", Status: "FAILED", RunIf: "on_success"},
		},
	}
	if vs := Check(s, Options{}); len(vs) != 0 {
		t.Fatalf("violations %v", vs)
	}
}

func TestCheck_TheNeedsAttentionPolicyHoldsAFailedRunForAnOperator(t *testing.T) {
	s := healthy()
	s.Runs[0] = Run{ID: "run_1", Status: "NEEDS_ATTENTION", OnFailure: "needs_attention"}
	s.Tasks[2].Status = "FAILED"
	s.Attempts[2].Status = "FAILED"
	if vs := Check(s, Options{}); len(vs) != 0 {
		t.Fatalf("violations %v", vs)
	}
}

func TestCheck_AnAIInvestigationDoesNotHandleAFailure(t *testing.T) {
	s := healthy()
	s.Tasks[2].Status = "FAILED"
	s.Attempts[2].Status = "FAILED"
	s.Tasks[1] = Task{ID: "t_b", RunID: "run_1", Key: "b", Type: "AI_INVESTIGATION", Status: "SUCCEEDED", RunIf: "on_failure", DependsOn: []string{"c"}}
	if got := names(Check(s, Options{})); !strings.Contains(got, "I2:run_1") {
		t.Fatalf("violations %q: a SUCCEEDED run whose only handler of c's failure is an AI investigation", got)
	}
	s.Runs[0].Status = "NEEDS_ATTENTION"
	if vs := Check(s, Options{}); len(vs) != 0 {
		t.Fatalf("NEEDS_ATTENTION run: violations %v", vs)
	}
}

func TestLeaders_AtMostOneAfterSettle(t *testing.T) {
	samples := []Sample{{At: t0, Leaders: 2}, {At: *at(5), Leaders: 1}, {At: *at(6), Leaders: 0}, {At: *at(7), Leaders: 2}}
	vs := Leaders(samples, *at(1))
	if len(vs) != 1 || vs[0].Invariant != "I7" || !strings.Contains(vs[0].Detail, "2 leaders") {
		t.Fatalf("violations %v, want one I7 for the sample at +7s (the one before settle is ignored)", vs)
	}
}

func TestAggregates_DigestMustEqualTheGolden(t *testing.T) {
	if vs := Aggregates("abc", "abc"); len(vs) != 0 {
		t.Fatalf("equal digests: %v", vs)
	}
	if vs := Aggregates("abc", "abd"); len(vs) != 1 || vs[0].Invariant != "I5" {
		t.Fatalf("different digests: %v", vs)
	}
}
