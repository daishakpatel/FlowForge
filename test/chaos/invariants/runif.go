package invariants

import (
	"fmt"
	"slices"
)

var (
	terminalRun  = []string{"SUCCEEDED", "FAILED", "CANCELLED", "NEEDS_ATTENTION"}
	terminalTask = []string{"SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "SKIPPED"}
	ran          = []string{"SUCCEEDED", "FAILED", "TIMED_OUT"}
	failed       = []string{"FAILED", "TIMED_OUT"}
)

// runIfConsistent checks I2 on each run's current tasks (a rerun's replacement stands for the
// task it supersedes), against the run_if semantics of 00E §3.4:
//   - a terminal run has only terminal tasks;
//   - a task whose dependencies are all terminal ran iff its run_if held, and was SKIPPED iff
//     not (an "expr" condition is not re-evaluated here);
//   - a task kept across a rerun (one whose dependency a rerun replaced) is not judged against
//     the replacement: it ran on the predecessor;
//   - a SUCCEEDED, FAILED or NEEDS_ATTENTION run has the status its tasks derive (00E §3.3–3.4,
//     re-stated here rather than calling statemachine.DeriveRunStatus, so a bug there shows): a
//     FAILED/TIMED_OUT task is handled by a SUCCEEDED dependent whose run_if is not on_success,
//     unless that dependent is an AI_INVESTIGATION, which only investigates it (06.06); any
//     CANCELLED task or unhandled failure means NEEDS_ATTENTION under the needs_attention policy
//     or when every such failure is investigated, else FAILED; none means SUCCEEDED.
func runIfConsistent(s Snapshot) []Violation {
	cur := current(s.Tasks)
	var out []Violation
	for _, r := range s.Runs {
		tasks := cur[r.ID]
		terminal := slices.Contains(terminalRun, r.Status)
		for _, key := range sortedKeys(tasks) {
			t := tasks[key]
			if terminal && !slices.Contains(terminalTask, t.Status) {
				out = append(out, Violation{"I2", t.ID, fmt.Sprintf("%s in %s run", t.Status, r.Status)})
				continue
			}
			if v, ok := judged(t, tasks); ok {
				out = append(out, v)
			}
		}
		if slices.Contains([]string{"SUCCEEDED", "FAILED", "NEEDS_ATTENTION"}, r.Status) {
			if want, ok := derived(tasks, r.OnFailure); ok && want != r.Status {
				out = append(out, Violation{"I2", r.ID, fmt.Sprintf("%s although its tasks derive %s", r.Status, want)})
			}
		}
	}
	return out
}

// current maps run → task key → the task not superseded by a rerun.
func current(tasks []Task) map[string]map[string]Task {
	superseded := map[string]bool{}
	for _, t := range tasks {
		if t.SupersedesID != "" {
			superseded[t.SupersedesID] = true
		}
	}
	out := map[string]map[string]Task{}
	for _, t := range tasks {
		if superseded[t.ID] {
			continue
		}
		if out[t.RunID] == nil {
			out[t.RunID] = map[string]Task{}
		}
		out[t.RunID][t.Key] = t
	}
	return out
}

// judged reports t's violation of its run_if, when its dependencies are all terminal.
func judged(t Task, tasks map[string]Task) (Violation, bool) {
	if t.RunIf == "expr" || len(t.DependsOn) == 0 {
		return Violation{}, false
	}
	deps := make([]string, 0, len(t.DependsOn))
	for _, k := range t.DependsOn {
		d, ok := tasks[k]
		if !ok || !slices.Contains(terminalTask, d.Status) {
			return Violation{}, false
		}
		if d.SupersedesID != "" && t.SupersedesID == "" {
			return Violation{}, false // kept across the rerun that replaced d
		}
		deps = append(deps, d.Status)
	}
	held := holds(t.RunIf, deps)
	switch {
	case slices.Contains(ran, t.Status) && !held:
		return Violation{"I2", t.ID, fmt.Sprintf("%s although run_if %s does not hold for %v", t.Status, t.RunIf, deps)}, true
	case t.Status == "SKIPPED" && held:
		return Violation{"I2", t.ID, fmt.Sprintf("SKIPPED although run_if %s holds for %v", t.RunIf, deps)}, true
	}
	return Violation{}, false
}

func holds(runIf string, deps []string) bool {
	switch runIf {
	case "on_failure":
		return slices.ContainsFunc(deps, func(s string) bool { return slices.Contains(failed, s) })
	case "always":
		return true
	default: // on_success
		return !slices.ContainsFunc(deps, func(s string) bool { return s != "SUCCEEDED" })
	}
}

// derived is the run status tasks imply (false while one is not terminal).
func derived(tasks map[string]Task, onFailure string) (string, bool) {
	handled, investigated := map[string]bool{}, map[string]bool{}
	for _, t := range tasks {
		if !slices.Contains(terminalTask, t.Status) {
			return "", false
		}
		if t.Status != "SUCCEEDED" || t.RunIf == "on_success" || t.RunIf == "" {
			continue
		}
		for _, dep := range t.DependsOn {
			if t.Type == "AI_INVESTIGATION" {
				investigated[dep] = true
			} else {
				handled[dep] = true
			}
		}
	}
	status := "SUCCEEDED"
	for _, key := range sortedKeys(tasks) {
		t := tasks[key]
		fail := slices.Contains(failed, t.Status)
		if t.Status != "CANCELLED" && (!fail || handled[key]) {
			continue
		}
		if onFailure == "needs_attention" || (fail && investigated[key]) {
			status = "NEEDS_ATTENTION"
			continue
		}
		return "FAILED", true
	}
	return status, true
}
