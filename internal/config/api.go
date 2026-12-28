package config

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

// API configures flowforge-api (00E §6).
type API struct {
	Common
	TLS      TLS    // FF_TLS_*, FF_ALLOW_PLAINTEXT (09.01)
	PGDSN    Secret `env:"FF_PG_DSN" default:"postgres://flowforge:flowforge@localhost:5432/flowforge?sslmode=disable" validate:"dsn"`
	MDDSN    Secret `env:"FF_MD_PG_DSN" default:"postgres://md:md@localhost:5433/marketdata?sslmode=disable" validate:"dsn"` // analytics read API
	HTTPAddr string `env:"FF_API_HTTP_ADDR" default:":8080" validate:"addr"`
	GRPCAddr string `env:"FF_API_GRPC_ADDR" default:":9090" validate:"addr"`
	// ShutdownDelay (09.04): after SIGTERM, /readyz answers 503 for this long while requests are
	// still served, so a load balancer stops routing before the listener closes; 0 closes at once.
	ShutdownDelay     time.Duration `env:"FF_API_SHUTDOWN_DELAY" default:"0s"`
	AdminBootstrapKey Secret        `env:"FF_ADMIN_BOOTSTRAP_KEY" validate:"required_in_prod"`
	RaftEndpoints     []string      `env:"FF_RAFT_ENDPOINTS" default:"raft-1:7000,raft-2:7000,raft-3:7000" validate:"addr"`
	// Coordination (task 04.07): local keeps worker leases in Postgres (worker_observations);
	// raft keeps them as Raft leases, with Postgres still recording every heartbeat.
	Coordination    string        `env:"FF_COORDINATION" default:"local" validate:"oneof=local raft"`
	WorkerLeaseTTL  time.Duration `env:"FF_WORKER_LEASE_TTL" default:"15s" validate:"positive"`
	WorkerHeartbeat time.Duration `env:"FF_WORKER_HEARTBEAT" default:"5s" validate:"positive"`
	// CancelGrace is how long workers get to stop a cancelled run's RUNNING attempts before the
	// scheduler force-cancels them (task 03.05).
	CancelGrace time.Duration `env:"FF_CANCEL_GRACE" default:"30s" validate:"positive"`
	// AuthDisabled ("true"/"false") lets every request through as the dev principal (task
	// 02.04). Dev and test only: Load rejects "true" when FF_ENV=prod.
	AuthDisabled string `env:"FF_AUTH_DISABLED" default:"false" validate:"oneof=true false"`
	// RateLimitRPS is each API key's sustained request rate (task 02.05); the burst is twice
	// that, and the service roles (worker, ai-readonly) get four times both.
	RateLimitRPS int `env:"FF_API_RATE_LIMIT_RPS" default:"50" validate:"positive"`
	// SSEMaxConnections caps open GET /api/v1/events/stream streams; more are refused with 503
	// (task 03.07).
	SSEMaxConnections int `env:"FF_SSE_MAX_CONNECTIONS" default:"200" validate:"positive"`
	// The /marketdata routes (task 05.09): the live processor group whose lag they report, and
	// the processor's /stats for the pipeline view. Kafka comes from the FF_KAFKA_* settings.
	StreamGroup       string `env:"FF_STREAM_GROUP" default:"flowforge-processor" validate:"required"`
	ProcessorStatsURL string `env:"FF_PROCESSOR_STATS_URL" default:"http://localhost:8085/stats" validate:"url"`
	// The operator proxy to the AI service (task 07.03, POST /api/v1/investigations), with the
	// worker's settings; unset FF_AI_TOKEN disables it (503).
	AIURL   string `env:"FF_AI_URL" default:"http://ai-ops:8000" validate:"url"`
	AIToken Secret `env:"FF_AI_TOKEN"`
	// The internal read API for the AI tools (task 06.02): each ai-readonly key's sustained rate
	// (burst twice it), and extra RE2 patterns whose matches its responses mask, separated by
	// whitespace (write a space inside a pattern as \s).
	AIReadRateLimitRPS   int    `env:"FF_AI_READ_RATE_LIMIT_RPS" default:"30" validate:"positive"`
	AIReadRedactPatterns string `env:"FF_AI_READ_REDACT_PATTERNS"`
	// AIBootstrapKey is stored at startup as the ai-readonly key "aiops" (auth.BootstrapAIKey), so
	// the demo's AI service has a known key. Refused when FF_ENV=prod: create real ones with
	// flowforgectl api-keys create --role ai-readonly.
	AIBootstrapKey Secret `env:"FF_AI_BOOTSTRAP_KEY"`
}

// RedactPatterns is FF_AI_READ_REDACT_PATTERNS split into patterns.
func (c API) RedactPatterns() []string { return strings.Fields(c.AIReadRedactPatterns) }

// Redacted returns every variable with secrets masked, for the startup log.
func (c API) Redacted() map[string]string { return redacted(c) }

func (c API) crossCheck() []FieldError {
	errs := renewBelowHalf("FF_WORKER_HEARTBEAT", c.WorkerHeartbeat, "FF_WORKER_LEASE_TTL", c.WorkerLeaseTTL)
	errs = append(errs, leaseOutlastsFailover(c.Coordination, c.WorkerLeaseTTL)...)
	if c.AuthDisabled == "true" && c.Env == EnvProd {
		errs = append(errs, FieldError{Env: "FF_AUTH_DISABLED", Msg: "must not be true when FF_ENV=prod"})
	}
	errs = append(errs, c.TLS.check()...)
	errs = append(errs, c.TLS.prodListener(c.Env)...)
	errs = append(errs, c.TLS.prodAIURL(c.Env, c.AIURL, c.AIToken)...)
	errs = append(errs, prodSecrets(c.Env, c.TLS, map[string]string{"FF_PG_DSN": c.PGDSN.Reveal(), "FF_MD_PG_DSN": c.MDDSN.Reveal()})...)
	if devKey(c.AdminBootstrapKey.Reveal()) && c.Env == EnvProd {
		errs = append(errs, FieldError{Env: "FF_ADMIN_BOOTSTRAP_KEY", Msg: "is the published dev key; generate a real one when FF_ENV=prod"})
	}
	if c.AIBootstrapKey != "" && c.Env == EnvProd {
		errs = append(errs, FieldError{Env: "FF_AI_BOOTSTRAP_KEY", Msg: "is for dev and test only; create ai-readonly keys with flowforgectl"})
	}
	for _, p := range c.RedactPatterns() {
		if _, err := regexp.Compile(p); err != nil {
			errs = append(errs, FieldError{Env: "FF_AI_READ_REDACT_PATTERNS", Msg: "invalid pattern " + strconv.Quote(p)})
		}
	}
	return errs
}
