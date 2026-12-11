package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/daishakpatel/flowforge/internal/api/sse"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
	"github.com/daishakpatel/flowforge/internal/workflow/statemachine"
)

// taskResponse is the Task schema.
type taskResponse struct {
	ID               string            `json:"id"`
	RunID            string            `json:"run_id"`
	Key              string            `json:"task_key"`
	Type             string            `json:"task_type"`
	Queue            string            `json:"queue"`
	Status           model.TaskStatus  `json:"status"`
	DependsOn        []string          `json:"depends_on"`
	RunIf            model.RunIf       `json:"run_if"`
	RunIfExpr        string            `json:"run_if_expr,omitempty"`
	Config           json.RawMessage   `json:"config"`
	Input            json.RawMessage   `json:"input,omitempty"`
	Result           json.RawMessage   `json:"result,omitempty"`
	RetryPolicy      model.RetryPolicy `json:"retry_policy"`
	TimeoutSeconds   int               `json:"timeout_seconds"`
	AttemptCount     int               `json:"attempt_count"`
	AvailableAt      time.Time         `json:"available_at"`
	SupersedesTaskID string            `json:"supersedes_task_id,omitempty"`
	CreatedAt        time.Time         `json:"created_at"`
	UpdatedAt        time.Time         `json:"updated_at"`
	Version          int64             `json:"version"`
}

func toTask(v persistence.TaskView) taskResponse {
	dependsOn := v.DependsOn
	if dependsOn == nil {
		dependsOn = []string{}
	}
	return taskResponse{
		ID: v.ID, RunID: v.RunID, Key: v.Key, Type: v.Type, Queue: v.Queue, Status: v.Status,
		DependsOn: dependsOn, RunIf: v.RunIf, RunIfExpr: v.RunIfExpr, Config: v.Config,
		Input: v.Input, Result: v.Result, RetryPolicy: v.RetryPolicy, TimeoutSeconds: v.TimeoutSeconds,
		AttemptCount: v.AttemptCount, AvailableAt: v.AvailableAt.UTC(), SupersedesTaskID: v.SupersedesTaskID,
		CreatedAt: v.CreatedAt.UTC(), UpdatedAt: v.UpdatedAt.UTC(), Version: v.Version,
	}
}

// attemptResponse is the Attempt schema. The idempotency key is internal to the worker protocol
// and not exposed. The fencing token is shown on /api/v1 (07.02): it is a sequence number, not a
// credential, and the worker RPCs that present it need a worker's key. /internal/v1 leaves it out
// (toInternalAttempt): its redactor masks every *token key.
type attemptResponse struct {
	ID              string              `json:"id"`
	TaskID          string              `json:"task_id"`
	AttemptNumber   int                 `json:"attempt_number"`
	WorkerID        string              `json:"worker_id,omitempty"`
	Status          model.AttemptStatus `json:"status"`
	FencingToken    *int64              `json:"fencing_token,omitempty"`
	StartedAt       time.Time           `json:"started_at"`
	DeadlineAt      time.Time           `json:"deadline_at"`
	LastHeartbeatAt *time.Time          `json:"last_heartbeat_at,omitempty"`
	FinishedAt      *time.Time          `json:"finished_at,omitempty"`
	ErrorCode       string              `json:"error_code,omitempty"`
	ErrorMessage    string              `json:"error_message,omitempty"`
	Retryable       *bool               `json:"retryable,omitempty"`
	Result          json.RawMessage     `json:"result,omitempty"`
}

func toAttempt(v persistence.AttemptView) attemptResponse {
	return attemptResponse{
		ID: v.ID, TaskID: v.TaskID, AttemptNumber: v.AttemptNumber, WorkerID: v.WorkerID, Status: v.Status,
		FencingToken: &v.FencingToken, StartedAt: v.StartedAt.UTC(), DeadlineAt: v.DeadlineAt.UTC(), LastHeartbeatAt: utc(v.LastHeartbeatAt),
		FinishedAt: utc(v.FinishedAt), ErrorCode: v.ErrorCode, ErrorMessage: v.ErrorMessage,
		Retryable: v.Retryable, Result: v.Result,
	}
}

// toInternalAttempt is toAttempt without the fencing token, for /internal/v1.
func toInternalAttempt(v persistence.AttemptView) attemptResponse {
	a := toAttempt(v)
	a.FencingToken = nil
	return a
}

// eventResponse is the Event schema.
type eventResponse struct {
	ID            int64                  `json:"id"`
	EventID       string                 `json:"event_id"`
	RunID         string                 `json:"run_id"`
	TaskID        string                 `json:"task_id,omitempty"`
	Type          statemachine.EventType `json:"event_type"`
	Version       int                    `json:"event_version"`
	Payload       json.RawMessage        `json:"payload"`
	CorrelationID string                 `json:"correlation_id"`
	CreatedAt     time.Time              `json:"created_at"`
}

func toEvent(v persistence.EventView) eventResponse {
	return eventResponse{
		ID: v.ID, EventID: v.EventID, RunID: v.RunID, TaskID: v.TaskID, Type: v.Type, Version: v.Version,
		Payload: v.Payload, CorrelationID: v.CorrelationID, CreatedAt: v.CreatedAt.UTC(),
	}
}

// listRunTasks lists the head task rows, or every generation with include_superseded=true (03.06).
func (h *handlers) listRunTasks(w http.ResponseWriter, r *http.Request) {
	all, err := includeSuperseded(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	list := h.runs.HeadTasks
	if all {
		list = h.runs.Tasks
	}
	views, err := list(r.Context(), chi.URLParam(r, "run_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newList(mapList(views, toTask), ""))
}

func (h *handlers) listRunEvents(w http.ResponseWriter, r *http.Request) {
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	after, err := decodeEventCursor(page.Cursor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	views, err := h.runs.Events(r.Context(), chi.URLParam(r, "run_id"), after, page.Limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	next := ""
	if len(views) == page.Limit {
		next = encodeEventCursor(views[len(views)-1].ID)
	}
	writeJSON(w, http.StatusOK, newList(mapList(views, toEvent), next))
}

func (h *handlers) getTask(w http.ResponseWriter, r *http.Request) {
	v, err := h.runs.Task(r.Context(), chi.URLParam(r, "task_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toTask(v))
}

// getAttempt is GET /api/v1/attempts/{attempt_id} (07.03): one attempt, so an evidence link to an
// attempt or its log can find the task and run it belongs to.
func (h *handlers) getAttempt(w http.ResponseWriter, r *http.Request) {
	v, err := h.runs.Attempt(r.Context(), chi.URLParam(r, "attempt_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAttempt(v))
}

func (h *handlers) listTaskAttempts(w http.ResponseWriter, r *http.Request) {
	views, err := h.runs.Attempts(r.Context(), chi.URLParam(r, "task_id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, newList(mapList(views, toAttempt), ""))
}

// streamRetryAfter is the Retry-After of a stream refused because the API is at
// FF_SSE_MAX_CONNECTIONS.
const streamRetryAfter = 5 * time.Second

// streamEvents is GET /api/v1/events/stream (task 03.07): the SSE stream of run events, filtered
// by run_id, types and since, resumed after the Last-Event-ID header. Bad parameters are 400 and
// a full stream hub is 503; once streaming, the response is text/event-stream until the client
// leaves.
func (h *handlers) streamEvents(w http.ResponseWriter, r *http.Request) {
	q, err := streamQuery(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if err := h.events.Stream(w, r, q); err != nil {
		if errors.Is(err, sse.ErrTooManyStreams) {
			err = apperrors.Unavailable("too many event streams are open; retry later", streamRetryAfter, err)
		}
		writeError(w, r, err)
	}
}

func streamQuery(r *http.Request) (sse.Query, error) {
	v := r.URL.Query()
	q := sse.Query{RunID: v.Get("run_id")}
	if types := v.Get("types"); types != "" {
		for _, t := range strings.Split(types, ",") {
			t = strings.TrimSpace(t)
			if !slices.Contains(statemachine.EventTypes(), statemachine.EventType(t)) {
				return sse.Query{}, apperrors.InvalidArgument(fmt.Sprintf("types: unknown event type %q", t))
			}
			q.Types = append(q.Types, t)
		}
	}
	if since := v.Get("since"); since != "" {
		t, err := time.Parse(time.RFC3339, since)
		if err != nil {
			return sse.Query{}, apperrors.InvalidArgument("since must be an RFC 3339 time")
		}
		q.Since = t
	}
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		id, err := strconv.ParseInt(last, 10, 64)
		if err != nil || id < 0 {
			return sse.Query{}, apperrors.InvalidArgument("Last-Event-ID must be a workflow event id")
		}
		q.LastEventID, q.Resume = id, true
	}
	return q, nil
}
