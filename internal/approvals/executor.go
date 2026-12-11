package approvals

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// The actions FlowForge executes on approval (00E §10 action_type). Anything else, including the
// AI's scale_workers, never becomes an approval request and never executes.
const (
	ActionRetryTask   = "retry_task"
	ActionReplayRange = "replay_range"
	ActionManualCheck = "manual_check"
	ActionNone        = "none"
)

// Replay limits: an approved replay_range runs this workflow (one REPLAY_RANGE task) over at
// most MaxReplaySpan.
const (
	ReplayWorkflow = "market-data-replay"
	MaxReplaySpan  = 24 * time.Hour
)

// Executable reports whether the executor runs actionType.
func Executable(actionType string) bool {
	return slices.Contains([]string{ActionRetryTask, ActionReplayRange, ActionManualCheck, ActionNone}, actionType)
}

// Runs is what the executor does to runs: service.RunService, through its public methods.
type Runs interface {
	Get(ctx context.Context, id string) (persistence.RunView, error)
	Tasks(ctx context.Context, runID string) ([]persistence.TaskView, error)
	Rerun(ctx context.Context, p service.RerunParams) ([]string, error)
	StartLatest(ctx context.Context, workflow string, input json.RawMessage, idempotencyKey, actor string) (persistence.RunView, error)
}

// Executor runs approved actions, FlowForge-side only: it checks each one against the allow-list
// and the current state of what it touches, and changes nothing when a check fails.
type Executor struct {
	Runs  Runs
	Clock clock.Clock
}

// Execute runs approval a for actor and returns what it did. An error means nothing was done;
// its message (an apperrors message) says why.
func (e *Executor) Execute(ctx context.Context, a persistence.ApprovalView, actor string) (map[string]any, error) {
	var p struct {
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(a.Proposal, &p); err != nil {
		return nil, apperrors.InvalidArgument("the proposal is not a JSON object")
	}
	by := fmt.Sprintf("approval %s by %s", a.ID, actor)
	switch a.ActionType {
	case ActionRetryTask:
		return e.retryTask(ctx, a, p.Params, by)
	case ActionReplayRange:
		return e.replayRange(ctx, a, p.Params, by)
	case ActionManualCheck, ActionNone:
		return map[string]any{"acknowledged": true}, nil
	}
	return nil, apperrors.InvalidArgument(fmt.Sprintf("action_type %q is not on the executor's allow-list", a.ActionType))
}

// retryTask reruns one task of the approval's run (03.06 RunService.Rerun) when the run is
// FAILED or NEEDS_ATTENTION and the task is its current, FAILED or TIMED_OUT row.
func (e *Executor) retryTask(ctx context.Context, a persistence.ApprovalView, params json.RawMessage, by string) (map[string]any, error) {
	var in struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(params, &in); err != nil || in.TaskID == "" {
		return nil, apperrors.InvalidArgument("retry_task needs params.task_id")
	}
	run, err := e.Runs.Get(ctx, a.RunID)
	if err != nil {
		return nil, err
	}
	if (run.Status != model.RunFailed && run.Status != model.RunNeedsAttention) || run.CancelRequested {
		return nil, apperrors.InvalidState(fmt.Sprintf("run %s is %s; a task is retried only in a FAILED or NEEDS_ATTENTION run that is not being cancelled", run.ID, run.Status))
	}
	rows, err := e.Runs.Tasks(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	var target *persistence.TaskView
	for i := range rows {
		if rows[i].ID == in.TaskID {
			target = &rows[i]
		}
	}
	if target == nil {
		return nil, apperrors.InvalidArgument(fmt.Sprintf("task %s is not a task of run %s", in.TaskID, run.ID))
	}
	head := service.Heads(rows)
	if !slices.ContainsFunc(head, func(t persistence.TaskView) bool { return t.ID == target.ID }) {
		return nil, apperrors.InvalidState(fmt.Sprintf("task %s (%s) was rerun already; its current row is another", target.ID, target.Key))
	}
	if target.Status != model.TaskFailed && target.Status != model.TaskTimedOut {
		return nil, apperrors.InvalidState(fmt.Sprintf("task %s (%s) is %s; only a FAILED or TIMED_OUT task is retried", target.ID, target.Key, target.Status))
	}
	created, err := e.Runs.Rerun(ctx, service.RerunParams{
		RunID: run.ID, TaskKeys: []string{target.Key}, Reason: "approved AI proposal (" + by + ")", Actor: by,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"run_id": run.ID, "task_key": target.Key, "rerun_task_ids": created}, nil
}

// replayRange starts a market-data-replay run over an event-time range of at most
// MaxReplaySpan (05.07 replay.Spec, mode time_range). The run's REPLAY_RANGE task checks
// Kafka retention when it starts (REPLAY_EXPIRED); the approval is its idempotency key.
func (e *Executor) replayRange(ctx context.Context, a persistence.ApprovalView, params json.RawMessage, by string) (map[string]any, error) {
	var in struct {
		From    time.Time `json:"from"`
		To      time.Time `json:"to"`
		Symbols []string  `json:"symbols"`
	}
	if err := json.Unmarshal(params, &in); err != nil {
		return nil, apperrors.InvalidArgument("replay_range needs params.from and params.to as RFC 3339 times")
	}
	switch {
	case in.From.IsZero() || !in.To.After(in.From):
		return nil, apperrors.InvalidArgument("replay_range needs params.from before params.to")
	case in.To.Sub(in.From) > MaxReplaySpan:
		return nil, apperrors.InvalidArgument(fmt.Sprintf("replay_range spans %s; at most %s is replayed on approval", in.To.Sub(in.From), MaxReplaySpan))
	case in.From.After(e.Clock.Now()):
		return nil, apperrors.InvalidArgument("replay_range starts in the future")
	}
	spec := replay.Spec{ID: "apr-" + a.ID, Mode: replay.ModeTimeRange, FromTime: in.From.UTC(), ToTime: in.To.UTC(), Symbols: in.Symbols}
	if err := spec.Validate(); err != nil {
		return nil, apperrors.InvalidArgument(err.Error())
	}
	if spec.Symbols == nil {
		spec.Symbols = []string{} // the workflow templates every field; a missing one fails its task
	}
	// The run input is the REPLAY_RANGE config (workflows/market-data-replay.yaml); the task sets
	// the replay id itself.
	input, err := json.Marshal(map[string]any{"mode": spec.Mode, "from_time": spec.FromTime, "to_time": spec.ToTime, "symbols": spec.Symbols})
	if err != nil {
		return nil, apperrors.Internal(err)
	}
	run, err := e.Runs.StartLatest(ctx, ReplayWorkflow, input, "approval-"+a.ID, by)
	if err != nil {
		return nil, err
	}
	return map[string]any{"run_id": run.ID, "workflow": ReplayWorkflow}, nil
}

// RunControl adapts service.RunService and the definitions to Runs.
type RunControl struct {
	Svc  *service.RunService
	Defs persistence.DefinitionRepo
	DB   persistence.Querier
}

// Get implements Runs.
func (r RunControl) Get(ctx context.Context, id string) (persistence.RunView, error) {
	return r.Svc.Get(ctx, id)
}

// Tasks implements Runs.
func (r RunControl) Tasks(ctx context.Context, runID string) ([]persistence.TaskView, error) {
	return r.Svc.Tasks(ctx, runID)
}

// Rerun implements Runs.
func (r RunControl) Rerun(ctx context.Context, p service.RerunParams) ([]string, error) {
	return r.Svc.Rerun(ctx, p)
}

// StartLatest implements Runs: a run of the latest version of workflow.
func (r RunControl) StartLatest(ctx context.Context, workflow string, input json.RawMessage, key, actor string) (persistence.RunView, error) {
	def, err := r.Defs.Latest(ctx, r.DB, workflow)
	if apperrors.CodeOf(err) == apperrors.CodeNotFound {
		return persistence.RunView{}, apperrors.InvalidState(fmt.Sprintf("workflow %s is not registered (flowforgectl workflows create -f workflows/%s.yaml)", workflow, workflow))
	}
	if err != nil {
		return persistence.RunView{}, err
	}
	run, _, err := r.Svc.Start(ctx, service.StartRunParams{DefinitionID: def.ID, Input: input, IdempotencyKey: key, Actor: actor})
	return run, err
}
