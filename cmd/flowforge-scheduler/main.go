// Command flowforge-scheduler runs the leader loops: the decision loop (task 03.02) promotes
// tasks PENDING → READY/SKIPPED → QUEUED, requeues due retries and drives run status; the
// timeout and recovery loops (03.04) end overdue attempts and recover lost workers' work. It
// never talks to workers.
//
// Leadership follows FF_COORDINATION (task 04.07): local is single-scheduler mode
// (scheduler.AlwaysLeader, epoch 0, worker leases in Postgres); raft elects one leader among the
// schedulers through the Raft KV, fences each term's epoch in Postgres before its loops start, and
// reads worker liveness from Raft leases. A loop that finds its epoch stale stops this process
// (exit 1): it was deposed, and a restart makes it a candidate again. It refuses to start on a schema older than its migrations, serves
// /metrics, /healthz and /readyz on FF_SCHED_HTTP_ADDR, and on SIGTERM or SIGINT stops its loops
// (an open decision transaction rolls back) and exits. Configuration: 00E §6.
package main

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/outbox"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/migrate"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/recovery"
	"github.com/daishakpatel/flowforge/internal/retention"
	"github.com/daishakpatel/flowforge/internal/scheduler"
	"github.com/daishakpatel/flowforge/internal/version"
	"github.com/daishakpatel/flowforge/internal/workerapi"
	"github.com/daishakpatel/flowforge/internal/workflow/expr"
	evschema "github.com/daishakpatel/flowforge/pkg/events"
)

// shutdownTimeout bounds the drain of the operational HTTP server.
const shutdownTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, config.Options{}, os.Stderr, (&net.ListenConfig{}).Listen)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "flowforge-scheduler:", err)
		os.Exit(1)
	}
}

// run is main without process exit, so tests can drive it with their own environment and
// listener. It returns nil when ctx is cancelled and everything has stopped, or the error that
// stopped the scheduler (for example a stale epoch).
func run(ctx context.Context, opts config.Options, logOut io.Writer, listen func(ctx context.Context, network, addr string) (net.Listener, error)) error {
	cfg, err := config.Load[config.Scheduler](opts)
	if err != nil {
		return err
	}
	logger := logging.New(logging.Config{
		Level: cfg.LogLevel, Format: cfg.LogFormat, Service: "flowforge-scheduler", Version: version.Version(), Writer: logOut,
	})
	logger.Info("starting", "config", cfg.Redacted())
	ctx = logging.NewContext(ctx, logger)
	dsn := cfg.PGDSN.Reveal()
	if err := migrate.RequireLatest(ctx, dsn, migrate.Flowforge); err != nil {
		return err
	}
	// A scheduler frozen inside a transaction keeps AssertEpoch's share lock, which a new leader's
	// fence activation waits for: Postgres ends such a session after 10 s (04.07). Scheduler
	// transactions are short; none spans a network call (the outbox publishes outside its transactions).
	reg := obs.NewRegistry()
	dbm, err := pg.NewDBMetrics(reg)
	if err != nil {
		return err
	}
	pool, err := pg.NewPool(ctx, cfg.PGDSN, pg.SessionParam("idle_in_transaction_session_timeout", "10s"), dbm.Option())
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := dbm.Watch(reg, pool); err != nil {
		return err
	}
	stopTracing, err := tracing.Start(ctx, tracing.Config{Endpoint: cfg.OTLPEndpoint, SampleRatio: cfg.SampleRatio(), Service: "flowforge-scheduler", Version: version.Version()}, reg)
	if err != nil {
		return err
	}
	defer stopTracing() // flushes the last spans (08.01)
	metrics, err := scheduler.NewMetrics(reg)
	if err != nil {
		return err
	}
	loopErrors, err := scheduler.NewLoopErrors(reg)
	if err != nil {
		return err
	}
	recoveryMetrics, err := recovery.NewMetrics(reg)
	if err != nil {
		return err
	}
	gen := ids.NewGenerator(clock.Real{}, crand.Reader)
	rec := events.NewRecorder(clock.Real{}, gen, "flowforge-scheduler")
	//nolint:gosec // G404: jitter for transaction retries needs no cryptographic randomness
	rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0))
	waker := workerapi.NewChannelWaker(func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.Connect(ctx, dsn)
	}, clock.Real{}, persistence.SchedulerWakeChannel)
	txm, runs, tasks := pg.NewTxManager(pool, clock.Real{}, rng), pg.NewRunRepo(gen, rec), pg.NewTaskRepo(rec)
	//nolint:gosec // G404: retry jitter needs no cryptographic randomness
	jitter := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 1))
	ender := workerapi.AttemptEnder{
		Attempts: pg.NewAttemptRepo(gen, rec), Tasks: tasks,
		Outcomes: workerapi.NewRetryOutcomeHandler(tasks, runs, clock.Real{}, jitter),
	}
	lead, err := newLeadership(ctx, cfg, reg, logger, pool, txm, rec)
	if err != nil {
		return err
	}
	defer lead.close()
	runner := scheduler.NewRunner(lead.gate)
	runner.RegisterLoop(&scheduler.DecisionLoop{
		DB: pool, Tx: txm, Cluster: pg.ClusterRepo{}, Sched: pg.SchedulerRepo{}, Notify: pg.SchedulerRepo{},
		Runs: runs, Tasks: tasks, Defs: pg.NewDefinitionRepo(gen),
		Inputs: scheduler.TemplateResolver{}, Eval: expr.Evaluator{}, Clock: clock.Real{}, Tick: cfg.Tick,
		QueueLimits: cfg.QueueLimitMap(), Wake: waker, Metrics: metrics, Errors: loopErrors,
	})
	runner.RegisterLoop(&scheduler.TimeoutLoop{
		DB: pool, Tx: txm, Cluster: pg.ClusterRepo{}, Recovery: pg.RecoveryRepo{}, Ender: ender,
		Notify: pg.SchedulerRepo{}, Clock: clock.Real{}, Tick: time.Second, Errors: loopErrors,
		Runs: runs, Sched: pg.SchedulerRepo{}, RunControl: pg.RunControlRepo{},
	})
	runner.RegisterLoop(&recovery.Loop{
		DB: pool, Tx: txm, Cluster: pg.ClusterRepo{}, Recovery: pg.RecoveryRepo{},
		Leases: lead.leases,
		Ender:  ender, Notify: pg.SchedulerRepo{}, Events: rec, Clock: clock.Real{}, Tick: 2 * time.Second,
		LeaseTTL: cfg.WorkerLeaseTTL, Heartbeat: cfg.WorkerHeartbeat, Errors: loopErrors, Metrics: recoveryMetrics,
	})
	closePub, err := registerEventLoops(ctx, runner, cfg, opts, reg, logger, pool, txm, loopErrors)
	if err != nil {
		return err
	}
	defer closePub() // runner.Run, and so the relay, has returned by then
	if err := registerCron(runner, cfg, reg, pool, txm, gen, rec, loopErrors); err != nil {
		return err
	}

	ln, err := listen(ctx, "tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	srv := obs.NewServer("", reg, obs.ReadinessCheck{Name: "postgres", Check: func(ctx context.Context) error {
		if err := pool.Ping(ctx); err != nil {
			return err
		}
		return migrate.RequireLatest(ctx, dsn, migrate.Flowforge)
	}})
	srv.Handler = obs.WithPprof(srv.Handler, cfg.Pprof == "true") // 09.03 profiling, never in prod
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	logger.Info("listening", "addr", ln.Addr().String())

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wakerDone := make(chan struct{})
	go func() {
		defer close(wakerDone)
		_ = waker.Run(ctx) // returns nil once ctx is done; it logs its own reconnects
	}()
	electDone := make(chan struct{})
	go func() {
		defer close(electDone)
		if lead.elect != nil {
			_ = lead.elect(ctx) // returns nil once ctx is done, after giving up any term and the leader key
		}
	}()
	err = runner.Run(ctx)
	cancel()
	<-wakerDone
	<-electDone
	if serr := shutdown(context.WithoutCancel(ctx), srv, served); serr != nil && err == nil {
		err = serr
	}
	logger.Info("stopped", logging.Err(err))
	return err
}

// shutdown stops the operational server, waiting up to shutdownTimeout for open requests.
func shutdown(ctx context.Context, srv *http.Server, served <-chan error) error {
	ctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		return fmt.Errorf("shut down http server: %w", err)
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	return nil
}

// registerEventLoops adds the outbox relay and the retention loop (tasks 03.07, 05.08). The
// returned func closes the publisher, after the loops stop.
func registerEventLoops(ctx context.Context, runner *scheduler.Runner, cfg config.Scheduler, opts config.Options, reg *obs.Registry, logger *slog.Logger,
	pool *pgxpool.Pool, txm *pg.TxManager, loopErrors *prometheus.CounterVec) (func(), error) {
	publisher, closePub, err := newPublisher(ctx, cfg.EventPublisher, logger, opts)
	if err != nil {
		return nil, err
	}
	if cfg.EventPublisher != "kafka" {
		logger.Warn("workflow events are not published outside FlowForge: the outbox relay marks them published "+
			"without sending them anywhere (FF_EVENT_PUBLISHER=kafka sends them to Kafka)", "FF_EVENT_PUBLISHER", cfg.EventPublisher)
	}
	relayMetrics, err := outbox.NewMetrics(reg)
	if err != nil {
		closePub()
		return nil, err
	}
	deleted, err := retention.NewDeletedRows(reg)
	if err != nil {
		closePub()
		return nil, err
	}
	runner.RegisterLoop(&outbox.RelayLoop{
		DB: pool, Tx: txm, Cluster: pg.ClusterRepo{}, Outbox: pg.OutboxRepo{}, Failures: pg.OutboxRepo{}, Publisher: publisher,
		Clock: clock.Real{}, Tick: cfg.Tick, MaxAttempts: cfg.OutboxMaxAttempts, Metrics: relayMetrics, Errors: loopErrors,
	})
	runner.RegisterLoop(&retention.Loop{
		DB: pool, Repo: pg.RetentionRepo{}, Clock: clock.Real{}, Deleted: deleted, Errors: loopErrors,
		Policy: retention.Policy{Outbox: cfg.RetentionOutbox, Events: cfg.RetentionEvents,
			TaskLogs: cfg.RetentionTaskLogs, IdempotencyKeys: cfg.RetentionIdempotency},
	})
	return closePub, nil
}

// newPublisher returns the outbox publisher FF_EVENT_PUBLISHER names, and a func that closes it:
// log, none, or kafka (task 05.08, from the FF_KAFKA_* settings; it connects on first use).
func newPublisher(ctx context.Context, kind string, logger *slog.Logger, opts config.Options) (outbox.Publisher, func(), error) {
	switch kind {
	case "log":
		return outbox.LogPublisher{Logger: logger}, func() {}, nil
	case "none":
		return outbox.DiscardPublisher{}, func() {}, nil
	case "kafka":
		kcfg, err := config.Load[config.Kafka](opts)
		if err != nil {
			return nil, nil, err
		}
		schemas, err := evschema.NewRegistry()
		if err != nil {
			return nil, nil, err
		}
		prod, err := kafkapub.NewProducer(kcfg)
		if err != nil {
			return nil, nil, err
		}
		return kafkapub.New(prod, schemas), func() { prod.Close(context.WithoutCancel(ctx)) }, nil
	}
	return nil, nil, fmt.Errorf("FF_EVENT_PUBLISHER=%s: unknown publisher; use log, kafka or none", kind)
}
