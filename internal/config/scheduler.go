package config

import (
	"strconv"
	"strings"
	"time"
)

// Scheduler configures flowforge-scheduler (00E §6), including the outbox relay it hosts.
type Scheduler struct {
	Common
	TLS           TLS           // FF_TLS_*: dials Raft over mTLS when FF_TLS_CA is set (09.01)
	PGDSN         Secret        `env:"FF_PG_DSN" default:"postgres://flowforge:flowforge@localhost:5432/flowforge?sslmode=disable" validate:"dsn"`
	RaftEndpoints []string      `env:"FF_RAFT_ENDPOINTS" default:"raft-1:7000,raft-2:7000,raft-3:7000" validate:"addr"`
	HTTPAddr      string        `env:"FF_SCHED_HTTP_ADDR" default:":8081" validate:"addr"` // /metrics, /healthz, /readyz
	Tick          time.Duration `env:"FF_SCHED_TICK" default:"500ms" validate:"positive"`
	QueueLimits   []string      `env:"FF_QUEUE_LIMITS" default:"" validate:"queue_limits"` // queue=n,…; see QueueLimitMap
	// WorkerLeaseTTL and WorkerHeartbeat are the workers' settings, which worker-loss recovery
	// (03.04) uses: a lease expires after the TTL, and an attempt with no heartbeat for
	// 3×heartbeat + TTL is abandoned.
	WorkerLeaseTTL  time.Duration `env:"FF_WORKER_LEASE_TTL" default:"15s" validate:"positive"`
	WorkerHeartbeat time.Duration `env:"FF_WORKER_HEARTBEAT" default:"5s" validate:"positive"`
	// Coordination selects leadership (task 04.07): local is single-scheduler mode (always
	// leader at epoch 0, no Raft); raft elects one leader among the schedulers through the Raft
	// KV at FF_RAFT_ENDPOINTS, with epoch fencing in Postgres, and reads worker liveness from
	// Raft leases.
	Coordination string `env:"FF_COORDINATION" default:"local" validate:"oneof=local raft"`
	// NodeID names this scheduler among the candidates (raft mode); empty means the hostname.
	NodeID       string        `env:"FF_SCHED_NODE_ID" default:""`
	LeaderTTL    time.Duration `env:"FF_LEADER_TTL" default:"10s" validate:"positive"`
	LeaderRenew  time.Duration `env:"FF_LEADER_RENEW" default:"3s" validate:"positive"`
	KafkaBrokers []string      `env:"FF_KAFKA_BROKERS" default:"localhost:9092" validate:"addr"` // outbox relay
	// EventPublisher is where the outbox relay publishes events (task 03.07): log (debug log
	// lines), none (discard), or kafka (task 05.01).
	EventPublisher string `env:"FF_EVENT_PUBLISHER" default:"log" validate:"oneof=log kafka none"`
	// OutboxMaxAttempts is how many permanent failures (invalid or too large for Kafka) move an
	// outbox row to flowforge.dlq and mark it dead (task 05.08).
	// Transient failures (Kafka down) are retried for as long as they last.
	OutboxMaxAttempts int `env:"FF_OUTBOX_MAX_ATTEMPTS" default:"10" validate:"positive"`
	// Retention (task 03.07): how long published outbox rows, workflow events and task log lines
	// are kept, and how long a run's Idempotency-Key is honoured.
	RetentionOutbox      time.Duration `env:"FF_RETENTION_OUTBOX" default:"72h" validate:"positive"`
	RetentionEvents      time.Duration `env:"FF_RETENTION_EVENTS" default:"720h" validate:"positive"`
	RetentionTaskLogs    time.Duration `env:"FF_RETENTION_TASK_LOGS" default:"336h" validate:"positive"`
	RetentionIdempotency time.Duration `env:"FF_RETENTION_IDEMPOTENCY" default:"24h" validate:"positive"`
	// CronMissedGrace is how late a cron fire may still start its run; a later fire follows the
	// trigger's missed_policy (task 03.08).
	CronMissedGrace time.Duration `env:"FF_CRON_MISSED_GRACE" default:"60s" validate:"positive"`
}

// QueueLimitMap returns FF_QUEUE_LIMITS as queue → the most QUEUED+RUNNING tasks that queue may
// hold across all runs. A queue not listed is unlimited; a queue listed twice keeps its last
// value. Load has validated every item, so none is skipped here.
func (c Scheduler) QueueLimitMap() map[string]int {
	out := make(map[string]int, len(c.QueueLimits))
	for _, item := range c.QueueLimits {
		if queue, n, ok := parseQueueLimit(item); ok {
			out[queue] = n
		}
	}
	return out
}

// parseQueueLimit parses one "queue=n" item with a non-empty queue and n > 0.
func parseQueueLimit(item string) (string, int, bool) {
	queue, num, found := strings.Cut(item, "=")
	queue = strings.TrimSpace(queue)
	n, err := strconv.Atoi(strings.TrimSpace(num))
	return queue, n, found && queue != "" && err == nil && n > 0
}

// Redacted returns every variable with secrets masked, for the startup log.
func (c Scheduler) Redacted() map[string]string { return redacted(c) }

func (c Scheduler) crossCheck() []FieldError {
	errs := append(renewBelowHalf("FF_LEADER_RENEW", c.LeaderRenew, "FF_LEADER_TTL", c.LeaderTTL),
		renewBelowHalf("FF_WORKER_HEARTBEAT", c.WorkerHeartbeat, "FF_WORKER_LEASE_TTL", c.WorkerLeaseTTL)...)
	errs = append(errs, leaseOutlastsFailover(c.Coordination, c.WorkerLeaseTTL)...)
	errs = append(errs, c.TLS.check()...)
	if c.Coordination == "raft" {
		errs = append(errs, c.TLS.prodClient(c.Env)...)
	}
	return append(errs, prodSecrets(c.Env, c.TLS, map[string]string{"FF_PG_DSN": c.PGDSN.Reveal()})...)
}
