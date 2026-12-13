// Package persistence is the contract of the Postgres access layer (task 02.03): the
// transaction manager, the repository interfaces, their parameter types and the read models.
// The Postgres implementations live in internal/persistence/pg.
//
// Rules every caller follows (docs/architecture/persistence.md):
//   - A status changes only through a repository Transition method, which checks the state
//     machine first and then runs a conditional UPDATE … WHERE status = $from (ADR-020).
//   - Every Transition, and every create that emits an event, records workflow_events + outbox in
//     the same transaction, so those methods take a pgx.Tx rather than a Querier (ADR-009).
//   - Scheduler transactions call ClusterRepo.AssertEpoch first, in the same transaction (ADR-003).
package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/persistence/sqlcgen"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// ErrStaleEpoch is wrapped by the NOT_LEADER error AssertEpoch returns when the caller's epoch
// is not the stored one: another scheduler has taken over, or this one never raised the fence.
var ErrStaleEpoch = errors.New("stale scheduler epoch")

// Querier runs single statements: a *pgxpool.Pool or a pgx.Tx.
type Querier = sqlcgen.DBTX

// TxManager runs fn in a transaction. It commits when fn returns nil and rolls back when fn
// returns an error or panics (the panic is re-raised). Serialization failures and deadlocks
// rerun fn, so fn must have no side effects outside tx.
type TxManager interface {
	WithTx(ctx context.Context, opts pgx.TxOptions, fn func(tx pgx.Tx) error) error
}

// DefinitionRepo stores immutable workflow definitions (FR-WF-01).
type DefinitionRepo interface {
	// Create inserts a definition; a duplicate (name, version) is CONFLICT. The caller has
	// already decoded and validated it (model.Decode, dag.Validate).
	Create(ctx context.Context, q Querier, d NewDefinition) (DefinitionView, error)
	Get(ctx context.Context, q Querier, id string) (DefinitionView, error)
	GetByNameVersion(ctx context.Context, q Querier, name string, version int) (DefinitionView, error)
	// Latest returns the highest version of name.
	Latest(ctx context.Context, q Querier, name string) (DefinitionView, error)
	// List returns one keyset page, newest first, and the cursor of the next page ("" at the end).
	List(ctx context.Context, q Querier, page Page) ([]DefinitionView, string, error)
}

// RunRepo stores workflow runs.
type RunRepo interface {
	// CreateWithTasks inserts the run (CREATED), one PENDING task row per definition task in
	// topological order, and the run.created event, all in tx. def must be the definition that
	// run.DefinitionID names.
	CreateWithTasks(ctx context.Context, tx pgx.Tx, run NewRun, def *model.Definition) (RunView, error)
	Get(ctx context.Context, q Querier, id string) (RunView, error)
	// GetByIdempotencyKey returns the run started with key, or NOT_FOUND (task 02.04).
	GetByIdempotencyKey(ctx context.Context, q Querier, key string) (RunView, error)
	List(ctx context.Context, q Querier, f RunFilter, page Page) ([]RunView, string, error)
	Transition(ctx context.Context, tx pgx.Tx, p RunTransitionParams) error
}

// TaskRepo stores workflow tasks.
type TaskRepo interface {
	Get(ctx context.Context, q Querier, id string) (TaskView, error)
	// ListByRun returns all of a run's task rows (including superseded ones) in insertion order.
	ListByRun(ctx context.Context, q Querier, runID string) ([]TaskView, error)
	ListByRunStatus(ctx context.Context, q Querier, runID string, status model.TaskStatus) ([]TaskView, error)
	Transition(ctx context.Context, tx pgx.Tx, p TaskTransitionParams) error
	// ClaimQueued row-locks up to f.Limit claimable QUEUED tasks until tx ends, skipping rows
	// other transactions hold (task 03.01). The caller moves each one QUEUED → RUNNING in tx.
	ClaimQueued(ctx context.Context, tx pgx.Tx, f ClaimFilter) ([]TaskView, error)
}

// ClaimFilter selects claimable tasks: QUEUED, of one of Types, in one of Queues, available at
// Now, and not in a paused or cancel-requested run.
type ClaimFilter struct {
	Types, Queues []string
	Now           time.Time
	Limit         int
}

// AttemptRepo stores task attempts.
type AttemptRepo interface {
	// Create inserts a RUNNING attempt with a fresh fencing token and records
	// task.attempt.started. The caller moves the task QUEUED → RUNNING in the same tx.
	Create(ctx context.Context, tx pgx.Tx, a NewAttempt) (AttemptView, error)
	Get(ctx context.Context, q Querier, id string) (AttemptView, error)
	ListByTask(ctx context.Context, q Querier, taskID string) ([]AttemptView, error)
	Transition(ctx context.Context, tx pgx.Tx, p AttemptTransitionParams) error
	// TouchRunning sets last_heartbeat_at = now on each attempt that is still RUNNING on workerID
	// with the given fencing token (tokens[i] belongs to ids[i]) and returns the ids it touched.
	TouchRunning(ctx context.Context, q Querier, workerID string, ids []string, tokens []int64, now time.Time) ([]string, error)
}

// EventRepo reads a run's recorded history. Events are written by events.Recorder.
type EventRepo interface {
	// ListByRun returns up to limit events with workflow_events.id > afterID, oldest first.
	ListByRun(ctx context.Context, q Querier, runID string, afterID int64, limit int) ([]EventView, error)
}

// EventStreamRepo reads events for the SSE stream (task 03.07).
type EventStreamRepo interface {
	// Stream returns up to limit events with afterID < workflow_events.id <= upTo matching f,
	// oldest first, each with its outbox envelope while that row exists.
	Stream(ctx context.Context, q Querier, f EventStreamFilter, afterID, upTo int64, limit int) ([]EventView, error)
	// Marks returns the next up to limit event ids after afterID, unfiltered, with their creation
	// times, in id order. Ids are assigned at insert, so an id missing between two marks may still
	// commit; the stream uses marks to stay behind such gaps.
	Marks(ctx context.Context, q Querier, afterID int64, limit int) ([]EventMark, error)
	// LastID returns the newest workflow_events.id, or 0.
	LastID(ctx context.Context, q Querier) (int64, error)
}

// ClusterRepo reads and raises the scheduler epoch fence in cluster_state (ADR-003). Epoch 0
// means unfenced single-scheduler mode.
type ClusterRepo interface {
	GetEpoch(ctx context.Context, q Querier) (epoch int64, leaderID string, err error)
	// SetEpochIfGreater stores epoch and leaderID when epoch is above the stored epoch and
	// reports whether it did. It waits for transactions holding AssertEpoch's share lock.
	SetEpochIfGreater(ctx context.Context, q Querier, epoch int64, leaderID string) (bool, error)
	// AssertEpoch share-locks the fence row until tx ends and returns NOT_LEADER (wrapping
	// ErrStaleEpoch) unless the stored epoch equals epoch.
	AssertEpoch(ctx context.Context, tx pgx.Tx, epoch int64) error
}

// The Postgres NOTIFY channels (task 03.02). Their payload is empty: a notification only says
// "look again".
const (
	// TaskQueuedChannel wakes long-polling PollTask calls; the scheduler notifies after queueing.
	TaskQueuedChannel = "ff_task_queued"
	// SchedulerWakeChannel wakes the scheduler loop; flowforge-api notifies after a task finishes.
	SchedulerWakeChannel = "ff_scheduler_wake"
)

// Notifier sends a Postgres notification on channel. Sent in a transaction, it is delivered at
// commit and dropped on rollback, so listeners never see a change that did not happen.
type Notifier interface {
	Notify(ctx context.Context, q Querier, channel string) error
}

// SchedulerRepo holds the scheduler's own reads (task 03.02). It changes no status: every
// decision goes through RunRepo.Transition and TaskRepo.Transition (ADR-020).
type SchedulerRepo interface {
	// ActiveRunIDs returns up to limit ids of CREATED or RUNNING runs greater than afterID, in id
	// order. Pass "" to start from the beginning.
	ActiveRunIDs(ctx context.Context, q Querier, afterID string, limit int) ([]string, error)
	// LockRun reads the run and row-locks it until tx ends, serializing decisions on one run.
	LockRun(ctx context.Context, tx pgx.Tx, id string) (RunView, error)
	// HeadTasks returns up to limit head task rows of the run, in creation order. A row is head
	// when no other row supersedes it (rerun, ADR-008); ListByRun returns superseded rows too.
	HeadTasks(ctx context.Context, q Querier, runID string, limit int) ([]TaskView, error)
	// ActiveByQueue counts QUEUED and RUNNING tasks of each of queues, across all runs. A queue
	// with no such task is absent from the map.
	ActiveByQueue(ctx context.Context, q Querier, queues []string) (map[string]int, error)
	// QueuedByQueue counts QUEUED tasks per queue across all runs.
	QueuedByQueue(ctx context.Context, q Querier) (map[string]int, error)
}

// RecoveryRepo holds the reads of the timeout and worker-loss loops and the worker LOST mark
// (task 03.04). Ending an attempt still goes through AttemptRepo.Transition (ADR-020). Times
// are the caller's injected clock.
type RecoveryRepo interface {
	// OverdueAttempts returns up to limit RUNNING attempts with deadline_at <= now, oldest first.
	OverdueAttempts(ctx context.Context, q Querier, now time.Time, limit int) ([]AttemptView, error)
	// RunningAttemptsOf returns up to limit RUNNING attempts of workerID.
	RunningAttemptsOf(ctx context.Context, q Querier, workerID string, limit int) ([]AttemptView, error)
	// OrphanedAttempts returns up to limit RUNNING attempts whose last heartbeat (or start) is
	// before before, whatever their worker's lease.
	OrphanedAttempts(ctx context.Context, q Querier, before time.Time, limit int) ([]AttemptView, error)
	// MarkWorkerLost marks workerID LOST if it is still ACTIVE and unseen since before, and
	// reports whether it did.
	MarkWorkerLost(ctx context.Context, q Querier, workerID string, before time.Time) (bool, error)
	// ActiveWorkers counts the workers that are ACTIVE.
	ActiveWorkers(ctx context.Context, q Querier) (int, error)
}

// RunControlRepo holds run cancellation and deadline reads (task 03.05). Status still changes
// only through RunRepo.Transition and TaskRepo.Transition (ADR-020).
type RunControlRepo interface {
	// RequestCancel marks a CREATED, RUNNING, PAUSED or NEEDS_ATTENTION run cancel-requested and
	// pulls its deadline in to forceAt at the latest; INVALID_STATE for any other status,
	// NOT_FOUND for no run.
	RequestCancel(ctx context.Context, q Querier, runID string, forceAt time.Time) (RunView, error)
	// CancelRequestedAttempts returns the given attempt ids that are RUNNING in a cancel-requested
	// run.
	CancelRequestedAttempts(ctx context.Context, q Querier, attemptIDs []string) ([]string, error)
	// OverdueRuns returns up to limit RUNNING or PAUSED runs with deadline_at <= now.
	OverdueRuns(ctx context.Context, q Querier, now time.Time, limit int) ([]string, error)
}

// RerunRepo creates remediation rerun rows (ADR-008, task 03.06). The caller decides which
// rows to supersede and moves the run back to RUNNING in the same transaction.
type RerunRepo interface {
	// InsertReruns inserts, for each id in supersede (task rows of runID, dependencies first), a
	// PENDING row that supersedes it, copying its definition fields with attempt_count 0, and
	// returns the new ids in the same order; task ids are increasing, so the new rows keep that
	// order among the heads. The originals are not changed. A row that is already superseded is
	// CONFLICT, a row not in the run NOT_FOUND.
	InsertReruns(ctx context.Context, tx pgx.Tx, runID string, supersede []string) ([]string, error)
}

// OutboxRepo is the outbox relay's access to the outbox table (task 03.07, ADR-009). Rows are
// written by events.Recorder in the transaction of the change they describe.
type OutboxRepo interface {
	// LockUnpublished returns up to limit unpublished rows in id order, row-locked until tx ends
	// (FOR UPDATE SKIP LOCKED).
	LockUnpublished(ctx context.Context, tx pgx.Tx, limit int) ([]OutboxView, error)
	// MarkPublished sets published_at = at on the given rows that are still unpublished.
	MarkPublished(ctx context.Context, tx pgx.Tx, ids []int64, at time.Time) error
	// Backlog counts unpublished rows and returns the oldest one's created_at (nil when none).
	Backlog(ctx context.Context, q Querier) (int64, *time.Time, error)
}

// OutboxFailure is one failed publish attempt of an outbox row (task 05.08).
type OutboxFailure struct {
	ID        int64
	Err       string // the error, clipped; never logged with payloads
	Permanent bool   // publishing it again cannot succeed
}

// OutboxFailureRepo records the relay's failed attempts and dead letters (task 05.08). It is
// separate from OutboxRepo so a relay without it keeps the 03.07 behaviour.
type OutboxFailureRepo interface {
	// LockUnpublishedExcept is OutboxRepo.LockUnpublished leaving out the rows of the given keys.
	LockUnpublishedExcept(ctx context.Context, tx pgx.Tx, keys []string, limit int) ([]OutboxView, error)
	// RecordFailures adds one attempt, with its error, to each still-unpublished row.
	RecordFailures(ctx context.Context, tx pgx.Tx, fs []OutboxFailure) error
	// MarkDead sets dead_at and published_at = at on the given still-unpublished rows: they were
	// dead-lettered and leave the backlog.
	MarkDead(ctx context.Context, tx pgx.Tx, ids []int64, at time.Time) error
}

// RetentionTarget is what a retention pass removes (task 03.07).
type RetentionTarget string

// The retention targets; the values are the flowforge_retention_deleted_rows_total{kind} labels.
const (
	RetainOutbox          RetentionTarget = "outbox"           // published outbox rows
	RetainEvents          RetentionTarget = "workflow_events"  // run history
	RetainTaskLogs        RetentionTarget = "task_logs"        // attempt log lines
	RetainIdempotencyKeys RetentionTarget = "idempotency_keys" // workflow_runs.idempotency_key set to NULL
)

// RetentionRepo removes old rows in bounded batches (task 03.07).
type RetentionRepo interface {
	// Purge removes, or for idempotency keys clears, up to limit rows of target older than
	// before, oldest first, in one statement, and returns how many it touched.
	Purge(ctx context.Context, q Querier, target RetentionTarget, before time.Time, limit int) (int64, error)
}

// TriggerRepo stores cron triggers (task 03.08).
type TriggerRepo interface {
	// Create inserts a trigger with a new id; a duplicate name is CONFLICT.
	Create(ctx context.Context, q Querier, t NewTrigger) (TriggerView, error)
	Get(ctx context.Context, q Querier, id string) (TriggerView, error)
	// List returns one keyset page, newest first, and the cursor of the next page ("" at the end).
	List(ctx context.Context, q Querier, page Page) ([]TriggerView, string, error)
	// Update replaces the mutable fields of trigger id; NOT_FOUND when it does not exist.
	Update(ctx context.Context, q Querier, id string, u TriggerUpdate) (TriggerView, error)
	// Delete removes a trigger; NOT_FOUND when it does not exist. Runs keep their trigger_id.
	Delete(ctx context.Context, q Querier, id string) error
	// LockDue returns up to limit enabled triggers with next_fire_at <= now, oldest fire first,
	// row-locked until tx ends; rows another transaction holds are skipped (SKIP LOCKED).
	LockDue(ctx context.Context, tx pgx.Tx, now time.Time, limit int) ([]TriggerView, error)
	// Advance sets next_fire_at = next (nil stops the trigger) and, when firedAt is set,
	// last_fired_at, only if next_fire_at is still old. It reports whether it did.
	Advance(ctx context.Context, tx pgx.Tx, id string, old time.Time, next, firedAt *time.Time) (bool, error)
}

// NewTrigger is the input of TriggerRepo.Create.
type NewTrigger struct {
	Name            string
	WorkflowName    string
	WorkflowVersion *int // nil: the latest version at each fire
	Schedule        string
	Timezone        string
	Input           json.RawMessage
	MissedPolicy    string
	Enabled         bool
	NextFireAt      *time.Time
	CreatedBy       string
}

// TriggerUpdate is the input of TriggerRepo.Update: the new values of every mutable field.
type TriggerUpdate struct {
	WorkflowVersion *int
	Schedule        string
	Timezone        string
	Input           json.RawMessage
	MissedPolicy    string
	Enabled         bool
	NextFireAt      *time.Time
	// KeepNextFire keeps the stored next_fire_at instead of NextFireAt, so an update that does
	// not reschedule never reverts an advance the cron loop made since the trigger was read.
	KeepNextFire bool
}

// NewDefinition is the input of DefinitionRepo.Create.
type NewDefinition struct {
	Name       string
	Version    int
	Definition json.RawMessage // the validated definition JSON
	CreatedBy  string
}

// NewRun is the input of RunRepo.CreateWithTasks. Empty strings store NULL.
type NewRun struct {
	DefinitionID   string
	Input          json.RawMessage // nil stores {}
	IdempotencyKey string          // a duplicate is CONFLICT
	TriggerID      string
	ParentRunID    string
	CreatedBy      string
}

// RunFilter narrows RunRepo.List (00E §9). Zero values mean "no filter".
type RunFilter struct {
	Status   model.RunStatus
	Workflow string    // definition name
	Since    time.Time // created_at >= Since
	Until    time.Time // created_at < Until
}

// RunTransitionParams is the input of RunRepo.Transition. The UPDATE also requires
// version = Version (optimistic concurrency), so a stale read fails with CONFLICT.
type RunTransitionParams struct {
	RunID       string
	From, To    model.RunStatus
	Version     int64
	LeaderEpoch *int64        // stamped into leader_epoch when set
	DeadlineAt  *time.Time    // sets deadline_at when set: the workflow deadline, at start (03.05)
	Event       *events.Event // replaces the default event derived from (From, To)
}

// TaskMutation holds the column changes a task transition makes besides status. Nil and zero
// fields leave the column unchanged.
type TaskMutation struct {
	Input            json.RawMessage // resolved input (READY → QUEUED)
	Result           json.RawMessage
	IncrementAttempt bool           // attempt_count++ (QUEUED → RUNNING)
	RetryDelay       *time.Duration // available_at = DB now() + delay (ADR-021); also the event's retry_delay_ms
	// AvailableAt sets available_at to this instant, overriding RetryDelay's database-clock time.
	// The retry handler passes clock.Now() + delay so promotion and claiming, which compare
	// available_at with the injected clock, use one time base (03.04).
	AvailableAt *time.Time
}

// TaskTransitionParams is the input of TaskRepo.Transition, the only way to change a task's
// status (design contract of task 02.03 §5).
type TaskTransitionParams struct {
	TaskID   string
	From, To model.TaskStatus
	Mutate   func(*TaskMutation) // optional
	Event    *events.Event       // replaces the default event derived from (From, To)
}

// NewAttempt is the input of AttemptRepo.Create.
type NewAttempt struct {
	TaskID         string
	RunID          string // for the event
	AttemptNumber  int
	WorkerID       string
	TimeoutSeconds int // deadline_at = DB now() + timeout (ADR-021)
}

// AttemptMutation holds what a finished attempt records. Zero fields store NULL.
type AttemptMutation struct {
	ErrorCode    string
	ErrorMessage string // stored on the attempt, never put in an event
	Retryable    *bool
	Result       json.RawMessage
}

// AttemptTransitionParams is the input of AttemptRepo.Transition. The UPDATE also requires
// fencing_token = FencingToken; a mismatch, or an attempt no longer in From, is STALE_ATTEMPT
// (ADR-003, 00E §4).
type AttemptTransitionParams struct {
	AttemptID    string
	From, To     model.AttemptStatus
	FencingToken int64
	Mutate       func(*AttemptMutation) // optional
	Event        *events.Event          // replaces the default event derived from (From, To)
}

// APIKeyRepo stores API keys (task 02.05, ADR-015). Only salted SHA-256 hashes of secrets are
// stored; revocation sets revoked_at and keeps the row.
type APIKeyRepo interface {
	// Create inserts a key; a duplicate id is CONFLICT.
	Create(ctx context.Context, q Querier, k NewAPIKey) (APIKeyView, error)
	// CreateIfAbsent inserts k unless its id exists and reports whether it did (bootstrap).
	CreateIfAbsent(ctx context.Context, q Querier, k NewAPIKey) (bool, error)
	Get(ctx context.Context, q Querier, id string) (APIKeyView, error)
	List(ctx context.Context, q Querier, page Page) ([]APIKeyView, string, error)
	// HasActiveAdmin reports whether an unrevoked, unexpired admin key exists.
	HasActiveAdmin(ctx context.Context, q Querier) (bool, error)
	// Revoke revokes a key (a no-op when already revoked), or returns NOT_FOUND. Revoking the
	// last active admin key is CONFLICT; concurrent revocations are serialized by row locks, so
	// at least one admin always remains.
	Revoke(ctx context.Context, tx pgx.Tx, id string) error
	// Touch records that the key just authenticated (09.01); at most one write a minute per key.
	Touch(ctx context.Context, q Querier, id string) error
	// Expire makes a key that is active at now expire at at, unless it already expires sooner
	// (rotation, 09.01); NOT_FOUND when id is unknown, CONFLICT when the key is revoked or expired,
	// including by a transaction that commits while this one waits.
	Expire(ctx context.Context, tx pgx.Tx, id string, now, at time.Time) error
}

// AuditRepo records audit_log rows (task 02.05, FR-SEC-03). It is the audit recorder that the
// REST middleware and any later code recording a decision (approvals, 06.06) use.
type AuditRepo interface {
	Record(ctx context.Context, q Querier, e AuditEntry) error
}

// NewAPIKey is the input of APIKeyRepo.Create.
type NewAPIKey struct {
	ID         string // the key id inside ff_<id>_<secret>
	Name       string
	Role       string
	SecretHash []byte // SHA-256(salt ‖ secret)
	Salt       []byte
	CreatedBy  string
	ExpiresAt  *time.Time
}

// AuditEntry is one audit_log row. Details must never hold secrets or request bodies.
type AuditEntry struct {
	ActorKeyID   string // "" when the caller was not authenticated
	ActorRole    string
	Action       string // "METHOD /route/pattern"
	ResourceType string
	ResourceID   string
	RequestID    string
	Details      map[string]any
	Outcome      string // ok | denied | error
}

// WorkerRepo stores worker_observations, the operational record of workers (task 03.01). Times
// come from the API clock.
type WorkerRepo interface {
	// Upsert registers or refreshes w and reports false when the id is live (seen at or after
	// liveAfter, ACTIVE) under another API key.
	Upsert(ctx context.Context, q Querier, w WorkerRegistration, now, liveAfter time.Time) (bool, error)
	// Touch records that the worker, registered by keyID, was seen at now; false when it is not
	// an ACTIVE registration of keyID.
	Touch(ctx context.Context, q Querier, workerID, keyID string, activeTasks int, now time.Time) (bool, error)
	// Release marks the worker DEREGISTERED.
	Release(ctx context.Context, q Querier, workerID, keyID string, now time.Time) error
	Get(ctx context.Context, q Querier, workerID string) (WorkerView, error)
	// Expired lists ACTIVE workers last seen before before.
	Expired(ctx context.Context, q Querier, before time.Time) ([]string, error)
	List(ctx context.Context, q Querier) ([]WorkerView, error)
}

// WorkerRegistration is the input of WorkerRepo.Upsert.
type WorkerRegistration struct {
	WorkerID  string
	KeyID     string // API key that registered it
	TaskTypes []string
	Queues    []string
	Capacity  int
	Version   string
}

// TaskLogRepo stores task_logs (task 03.01, ADR-018).
type TaskLogRepo interface {
	// Insert adds lines in one statement (COPY); call it in a transaction for atomic batches.
	Insert(ctx context.Context, q Querier, lines []NewTaskLog) error
	Count(ctx context.Context, q Querier, attemptID string) (int, error)
	// List returns up to limit lines with id > afterID, oldest first.
	List(ctx context.Context, q Querier, attemptID string, afterID int64, limit int) ([]TaskLogView, error)
}

// NewTaskLog is one line to store; Message is already redacted and capped.
type NewTaskLog struct {
	AttemptID, TaskID, RunID string
	TS                       time.Time
	Level                    string // DEBUG | INFO | WARN | ERROR
	Message                  string
	Fields                   json.RawMessage // a JSON object or nil
}

// ApprovalRepo stores AI reports (investigations) and the approval requests made from their
// proposals (task 06.06). Status changes are conditional updates (ADR-020); the approvals
// service records the approval.* events in the same transaction.
type ApprovalRepo interface {
	// UpsertInvestigation stores a report; an existing id keeps its first row (idempotent).
	UpsertInvestigation(ctx context.Context, q Querier, inv NewInvestigation) (InvestigationView, error)
	// FinishInvestigation stores a pending investigation's status, result and completed_at (07.03);
	// false when it was finished already.
	FinishInvestigation(ctx context.Context, q Querier, inv NewInvestigation) (InvestigationView, bool, error)
	GetInvestigation(ctx context.Context, q Querier, id string) (InvestigationView, error)
	// ListInvestigations returns one keyset page, newest first, optionally one run's.
	ListInvestigations(ctx context.Context, q Querier, runID string, page Page) ([]InvestigationView, string, error)
	// ListUnfinishedInvestigations returns up to limit operator-requested investigations not yet
	// stored as finished, oldest first (07.03).
	ListUnfinishedInvestigations(ctx context.Context, q Querier, limit int) ([]InvestigationView, error)
	// InsertApproval creates the request for one proposal; false when (investigation, index)
	// has one already.
	InsertApproval(ctx context.Context, q Querier, a NewApproval) (ApprovalView, bool, error)
	GetApproval(ctx context.Context, q Querier, id string) (ApprovalView, error)
	// ListApprovals returns one keyset page, newest first.
	ListApprovals(ctx context.Context, q Querier, f ApprovalFilter, page Page) ([]ApprovalView, string, error)
	// Decide moves a PENDING request unexpired at now to status (APPROVED or REJECTED); false
	// when it was not PENDING or had expired.
	Decide(ctx context.Context, q Querier, id, status, by, reason string, now time.Time) (ApprovalView, bool, error)
	// Reclaim claims an APPROVED request decided before cutoff for execution again (decided_at
	// becomes now); false when it is not APPROVED or was decided since.
	Reclaim(ctx context.Context, q Querier, id string, cutoff, now time.Time) (ApprovalView, bool, error)
	// PendingStats returns how many requests await a decision at now (unexpired) and how long
	// the oldest has waited, on the database's clock (0 when none) (08.03).
	PendingStats(ctx context.Context, q Querier, now time.Time) (int, time.Duration, error)
	// Expire moves up to limit PENDING requests past their expiry at now to EXPIRED.
	Expire(ctx context.Context, q Querier, now time.Time, limit int) ([]ApprovalView, error)
	// Finish moves an APPROVED request to status (EXECUTED or FAILED) with result; false when
	// it was not APPROVED.
	Finish(ctx context.Context, q Querier, id, status string, result json.RawMessage, now time.Time) (ApprovalView, bool, error)
}

// NewInvestigation is the input of ApprovalRepo.UpsertInvestigation.
type NewInvestigation struct {
	ID          string
	RunID       string
	TaskID      string
	Question    string
	Status      string
	Result      json.RawMessage
	CompletedAt time.Time
	CreatedAt   time.Time // UpsertInvestigation only; zero: the database's now()
}

// NewApproval is the input of ApprovalRepo.InsertApproval.
type NewApproval struct {
	RunID           string
	InvestigationID string
	ProposalIndex   int
	ActionType      string
	Proposal        json.RawMessage
	Risk            string
	ExpiresAt       time.Time
	RequestedBy     string
}

// ApprovalFilter narrows ListApprovals; empty fields match everything.
type ApprovalFilter struct {
	Status          string
	RunID           string
	InvestigationID string
}
