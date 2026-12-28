package config

import "time"

// Worker configures flowforge-worker (00E §6). Identity, queues, capacity and the API target
// have no default: every worker instance sets them.
type Worker struct {
	Common
	TLS           TLS           // FF_TLS_*: dials the worker API (and the AI service) over TLS when FF_TLS_CA is set (09.01)
	ID            string        `env:"FF_WORKER_ID" validate:"required"`
	Queues        []string      `env:"FF_WORKER_QUEUES" validate:"required"`
	Capacity      int           `env:"FF_WORKER_CAPACITY" validate:"positive"`
	APIGRPCTarget string        `env:"FF_API_GRPC_TARGET" validate:"required,addr"`
	Token         Secret        `env:"FF_WORKER_TOKEN" validate:"required_in_prod"`
	LeaseTTL      time.Duration `env:"FF_WORKER_LEASE_TTL" default:"15s" validate:"positive"`
	Heartbeat     time.Duration `env:"FF_WORKER_HEARTBEAT" default:"5s" validate:"positive"`
	HTTPAddr      string        `env:"FF_WORKER_HTTP_ADDR" default:":8082" validate:"addr"` // /metrics, /healthz, /readyz
	// ShutdownGrace is how long running attempts may finish after SIGTERM before they are cancelled.
	ShutdownGrace time.Duration `env:"FF_WORKER_SHUTDOWN_GRACE" default:"30s" validate:"positive"`
	// ShutdownPolicy (09.04) is drain (running attempts get ShutdownGrace to finish) or abandon
	// (they are handed back at once, reported WORKER_SHUTDOWN, retryable).
	ShutdownPolicy string `env:"FF_WORKER_SHUTDOWN_POLICY" default:"drain" validate:"oneof=drain abandon"`
	// EnableCrashHandler ("true"/"false") registers the crash handler, which exits the process,
	// for chaos tests. Rejected when FF_ENV=prod.
	EnableCrashHandler string   `env:"FF_WORKER_ENABLE_CRASH_HANDLER" default:"false" validate:"oneof=true false"`
	KafkaBrokers       []string `env:"FF_KAFKA_BROKERS" default:"localhost:9092" validate:"addr"`
	AIURL              string   `env:"FF_AI_URL" default:"http://ai-ops:8000" validate:"url"`
	AIToken            Secret   `env:"FF_AI_TOKEN"`
	// The market-data handlers (task 05.10), registered only with FF_MD_PG_DSN, so a worker without
	// it is never offered their tasks; Kafka comes from the FF_KAFKA_* settings.
	MDDSN             Secret `env:"FF_MD_PG_DSN"`
	StreamGroup       string `env:"FF_STREAM_GROUP" default:"flowforge-processor" validate:"required"`
	ProcessorReadyURL string `env:"FF_PROCESSOR_READY_URL" default:"http://localhost:8085/readyz" validate:"url"`
}

// Redacted returns every variable with secrets masked, for the startup log.
func (c Worker) Redacted() map[string]string { return redacted(c) }

func (c Worker) crossCheck() []FieldError {
	errs := renewBelowHalf("FF_WORKER_HEARTBEAT", c.Heartbeat, "FF_WORKER_LEASE_TTL", c.LeaseTTL)
	errs = append(errs, c.TLS.check()...)
	errs = append(errs, c.TLS.prodClient(c.Env)...)
	errs = append(errs, c.TLS.prodAIURL(c.Env, c.AIURL, c.AIToken)...)
	errs = append(errs, prodSecrets(c.Env, c.TLS, map[string]string{"FF_MD_PG_DSN": c.MDDSN.Reveal()})...)
	if c.EnableCrashHandler == "true" && c.Env == EnvProd {
		errs = append(errs, FieldError{Env: "FF_WORKER_ENABLE_CRASH_HANDLER", Msg: "must not be true when FF_ENV=prod"})
	}
	return errs
}
