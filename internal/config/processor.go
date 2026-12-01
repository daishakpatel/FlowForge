package config

import "time"

// Processor configures flowforge-processor, the market-data stream processor (00E §6; tasks
// 05.04–05.06).
type Processor struct {
	Common
	Kafka
	MDDSN    Secret `env:"FF_MD_PG_DSN" default:"postgres://md:md@localhost:5433/marketdata?sslmode=disable" validate:"dsn"`
	HTTPAddr string `env:"FF_PROCESSOR_HTTP_ADDR" default:":8085" validate:"addr"` // /metrics, /healthz, /readyz
	// Group is the live consumer group; replays use their own (05.07).
	Group string `env:"FF_STREAM_GROUP" default:"flowforge-processor" validate:"required"`
	// BatchSize and BatchMaxWait bound one batch: at most this many records, waiting at most this
	// long for them.
	BatchSize    int           `env:"FF_STREAM_BATCH_SIZE" default:"500" validate:"positive"`
	BatchMaxWait time.Duration `env:"FF_STREAM_BATCH_MAX_WAIT" default:"200ms" validate:"positive"`
	// AllowedLateness and MaxLateness are the watermark policy (FR-KAFKA-09, domain.Classify).
	AllowedLateness time.Duration `env:"FF_STREAM_ALLOWED_LATENESS" default:"30s" validate:"positive"`
	MaxLateness     time.Duration `env:"FF_STREAM_MAX_LATENESS" default:"10m" validate:"positive"`
	// ProvisionalInterval is how often the aggregator recomputes dirty windows (05.05); DirtyMax
	// is the dirty-set size at which the processor's batches wait (backpressure).
	ProvisionalInterval time.Duration `env:"FF_STREAM_PROVISIONAL_INTERVAL" default:"5s" validate:"positive"`
	DirtyMax            int           `env:"FF_STREAM_DIRTY_MAX" default:"100000" validate:"positive"`
	// The staged pipeline (05.06): queue depth per stage worker (in batches), the worker counts
	// (persist workers bound the concurrent DB writes), how often offsets are committed, the
	// drain's bound on shutdown and on a revoke, and the group session timeout.
	QueueDepth      int           `env:"FF_STREAM_QUEUE_DEPTH" default:"4" validate:"positive"`
	DecodeWorkers   int           `env:"FF_STREAM_DECODE_WORKERS" default:"2" validate:"positive"`
	PersistWorkers  int           `env:"FF_STREAM_PERSIST_WORKERS" default:"4" validate:"positive"`
	CommitInterval  time.Duration `env:"FF_STREAM_COMMIT_INTERVAL" default:"1s" validate:"positive"`
	ShutdownTimeout time.Duration `env:"FF_SHUTDOWN_TIMEOUT" default:"30s" validate:"positive"`
	SessionTimeout  time.Duration `env:"FF_STREAM_SESSION_TIMEOUT" default:"45s" validate:"positive"`
	// KeepRaw stores each record's original value in market_ticks.raw, for debugging.
	KeepRaw string `env:"FF_STREAM_KEEP_RAW" default:"false" validate:"oneof=true false"`
}

// Redacted returns every variable with secrets masked, for the startup log.
func (c Processor) Redacted() map[string]string { return redacted(c) }
