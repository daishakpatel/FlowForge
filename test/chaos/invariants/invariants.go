// Package invariants checks the system-wide safety invariants the chaos suite (task 09.04)
// asserts after every fault, over a snapshot of the workflow database:
//
//	I1  no task has two accepted SUCCEEDED attempts
//	I2  every terminal run's tasks are consistent with the DAG and run_if (00E §3.4)
//	I3  fencing: no attempt result was accepted after a newer attempt of the task started
//	I4  every recorded event has its outbox row (and, once healed, is published)
//	I5  the market aggregates equal the golden for the injected data
//	I6  every approval executed at most once (an EXECUTED one exactly once)
//	I7  at most one scheduler leader in every sample taken after the cluster settled
//
// The checks are pure functions of the snapshot, so each is unit-tested on synthetic data;
// Load reads a snapshot from a live database.
package invariants

import (
	"fmt"
	"slices"
	"sort"
	"time"
)

// Run, Task, Attempt, Event, Outbox and Approval are the columns the checks read.
type (
	// Run is a workflow run; OnFailure is its definition's policy ("" meaning fail).
	Run struct{ ID, Status, OnFailure string }
	// Task is one task row; a rerun's replacement names its predecessor in SupersedesID.
	Task struct {
		ID, RunID, Key, Type, Status, RunIf string
		DependsOn                           []string // task keys
		SupersedesID                        string   // a rerun's predecessor; "" for an original task
	}
	// Attempt is one attempt of a task, with its fencing token.
	Attempt struct {
		ID, TaskID, Status string
		Token              int64 // fencing token: a newer attempt has a larger one
		StartedAt          time.Time
		FinishedAt         *time.Time
	}
	// Event is a recorded domain event; ApprovalID is set on approval events.
	Event struct{ EventID, Type, ApprovalID string }
	// Outbox is an event's outbox row.
	Outbox struct {
		EventID   string
		Published bool
	}
	// Approval is an approval request and its status.
	Approval struct{ ID, Status string }
)

// Snapshot is the state the checks judge.
type Snapshot struct {
	Runs      []Run
	Tasks     []Task
	Attempts  []Attempt
	Events    []Event
	Outbox    []Outbox
	Approvals []Approval
}

// Options tunes Check.
type Options struct {
	// RequirePublished also requires every outbox row to be published: set it once the event
	// publisher is healthy again and the relay had time to drain (I4's "eventually").
	RequirePublished bool
}

// Violation is one broken invariant: which, the offending id and why.
type Violation struct{ Invariant, ID, Detail string }

func (v Violation) String() string { return v.Invariant + " " + v.ID + ": " + v.Detail }

// Check returns every violation of I1–I4 and I6 in s, in a stable order.
func Check(s Snapshot, o Options) []Violation {
	var out []Violation
	out = append(out, singleSuccess(s)...)
	out = append(out, runIfConsistent(s)...)
	out = append(out, fenced(s)...)
	out = append(out, outboxed(s, o)...)
	return append(out, executedOnce(s)...)
}

// I1.
func singleSuccess(s Snapshot) []Violation {
	n := map[string]int{}
	for _, a := range s.Attempts {
		if a.Status == "SUCCEEDED" {
			n[a.TaskID]++
		}
	}
	var out []Violation
	for _, id := range sortedKeys(n) {
		if n[id] > 1 {
			out = append(out, Violation{"I1", id, fmt.Sprintf("%d SUCCEEDED attempts", n[id])})
		}
	}
	return out
}

// I3: a result is accepted only from the attempt holding the newest token, so an accepted
// (SUCCEEDED, FAILED or TIMED_OUT) attempt must have finished before any newer one started.
func fenced(s Snapshot) []Violation {
	byTask := map[string][]Attempt{}
	for _, a := range s.Attempts {
		byTask[a.TaskID] = append(byTask[a.TaskID], a)
	}
	var out []Violation
	for _, a := range s.Attempts {
		if a.FinishedAt == nil || !slices.Contains([]string{"SUCCEEDED", "FAILED", "TIMED_OUT"}, a.Status) {
			continue
		}
		for _, b := range byTask[a.TaskID] {
			if b.Token > a.Token && b.StartedAt.Before(*a.FinishedAt) {
				out = append(out, Violation{"I3", a.ID, fmt.Sprintf("%s accepted at %s after newer attempt %s started at %s",
					a.Status, a.FinishedAt.Format(time.RFC3339Nano), b.ID, b.StartedAt.Format(time.RFC3339Nano))})
				break
			}
		}
	}
	return out
}

// I4.
func outboxed(s Snapshot, o Options) []Violation {
	published := make(map[string]bool, len(s.Outbox))
	for _, r := range s.Outbox {
		published[r.EventID] = r.Published
	}
	var out []Violation
	for _, e := range s.Events {
		if _, ok := published[e.EventID]; !ok {
			out = append(out, Violation{"I4", e.EventID, e.Type + " has no outbox row"})
		}
	}
	if o.RequirePublished {
		for _, r := range s.Outbox {
			if !r.Published {
				out = append(out, Violation{"I4", r.EventID, "still unpublished after the heal"})
			}
		}
	}
	return out
}

// I6.
func executedOnce(s Snapshot) []Violation {
	n := map[string]int{}
	for _, e := range s.Events {
		if e.Type == "approval.executed" {
			n[e.ApprovalID]++
		}
	}
	var out []Violation
	for _, id := range sortedKeys(n) {
		if n[id] > 1 {
			out = append(out, Violation{"I6", id, fmt.Sprintf("executed %d times", n[id])})
		}
	}
	for _, a := range s.Approvals {
		if a.Status == "EXECUTED" && n[a.ID] == 0 {
			out = append(out, Violation{"I6", a.ID, "EXECUTED without an approval.executed event"})
		}
	}
	return out
}

// Sample is one reading of how many schedulers report flowforge_scheduler_is_leader 1.
type Sample struct {
	At      time.Time
	Leaders int
}

// Leaders checks I7 on the samples taken at or after settle (an election may be under way
// before it). The elector stops leading a safety margin (TTL/3) before its lease ends, so two
// concurrent scrapes never legitimately see two leaders.
func Leaders(samples []Sample, settle time.Time) []Violation {
	var out []Violation
	for _, s := range samples {
		if !s.At.Before(settle) && s.Leaders > 1 {
			out = append(out, Violation{"I7", s.At.Format(time.RFC3339Nano), fmt.Sprintf("%d leaders", s.Leaders)})
		}
	}
	return out
}

// Aggregates checks I5: the digest of the stored market windows equals the golden one.
func Aggregates(want, got string) []Violation {
	if want == got {
		return nil
	}
	return []Violation{{"I5", "market_aggregates", fmt.Sprintf("digest %s, want the golden %s", got, want)}}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
