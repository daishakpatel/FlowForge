// Command flowforge-processor is the market-data stream processor (tasks 05.04, 05.05): it
// consumes market.ticks as consumer group FF_STREAM_GROUP, sends invalid and too-late records to
// market.invalid, stores valid ticks in TimescaleDB (FF_MD_PG_DSN) with dedupe, marks the windows
// they touch dirty, and commits offsets only after all of that is durable. Its aggregator
// recomputes the dirty 1m/5m windows into market_aggregates and publishes them to
// market.aggregates. It runs until SIGINT/SIGTERM. Design: docs/architecture/stream-processor.md
// and docs/architecture/stream-aggregation.md.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/migrate"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/version"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// main runs the processor. The first SIGINT/SIGTERM starts the graceful shutdown (drain within
// FF_SHUTDOWN_TIMEOUT, commit, leave the group); a second one exits at once, with code 1:
// whatever was not committed is read again by the next owner.
func main() {
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-sigs
		cancel()
		<-sigs
		_, _ = fmt.Fprintln(os.Stderr, "flowforge-processor: second signal: exiting without draining")
		os.Exit(1)
	}()
	os.Exit(run(ctx, os.LookupEnv, os.Stderr, clock.Real{}))
}

// run runs the processor until ctx ends and returns the exit code: 0 stopped, 1 failed.
func run(ctx context.Context, lookup func(string) (string, bool), stderr io.Writer, clk clock.Clock) int {
	if err := process(ctx, lookup, stderr, clk); err != nil {
		_, _ = fmt.Fprintln(stderr, "flowforge-processor:", err)
		return 1
	}
	return 0
}

func process(ctx context.Context, lookup func(string) (string, bool), stderr io.Writer, clk clock.Clock) error {
	cfg, err := config.Load[config.Processor](config.Options{LookupEnv: lookup})
	if err != nil {
		return err
	}
	logger := logging.New(logging.Config{Level: cfg.LogLevel, Format: cfg.LogFormat, Service: "flowforge-processor", Version: version.Version(), Writer: stderr})
	logger.Info("starting", "config", cfg.Redacted())
	if err := migrate.RequireLatest(ctx, cfg.MDDSN.Reveal(), migrate.Marketdata); err != nil {
		return err // run flowforge-migrate --db marketdata up first
	}
	// The DB write limiter is the persist workers; the pool keeps two connections more for the
	// aggregator and /readyz.
	pool, err := pg.NewPool(ctx, cfg.MDDSN, func(c *pgxpool.Config) { c.MaxConns = max(c.MaxConns, int32(cfg.PersistWorkers)+2) }) // #nosec G115 -- validated small positive
	if err != nil {
		return err
	}
	defer pool.Close()
	reg := obs.NewRegistry()
	metrics, err := processor.NewMetrics(reg)
	if err != nil {
		return err
	}
	dlq, err := kafka.NewProducer(cfg.Kafka)
	if err != nil {
		return err
	}
	defer dlq.Close(context.WithoutCancel(ctx))
	schemas, err := events.NewRegistry()
	if err != nil {
		return err
	}
	aggMetrics, err := aggregator.NewMetrics(reg)
	if err != nil {
		return err
	}
	agg := aggregator.New(aggregator.Config{
		ProvisionalInterval: cfg.ProvisionalInterval, AllowedLateness: cfg.AllowedLateness, MaxDirty: cfg.DirtyMax,
	}, aggregator.Deps{Store: aggregator.NewPGStore(pool), Publisher: dlq, Registry: schemas, Clock: clk, Metrics: aggMetrics, Logger: logger})
	p := processor.New(processor.Config{
		Group: cfg.Group, Topic: producer.TopicTicks, InvalidTopic: producer.TopicInvalid,
		BatchSize: cfg.BatchSize, BatchMaxWait: cfg.BatchMaxWait,
		AllowedLateness: cfg.AllowedLateness, MaxLateness: cfg.MaxLateness, KeepRaw: cfg.KeepRaw == "true",
		QueueDepth: cfg.QueueDepth, DecodeWorkers: cfg.DecodeWorkers, PersistWorkers: cfg.PersistWorkers,
		CommitInterval: cfg.CommitInterval, ShutdownTimeout: cfg.ShutdownTimeout, BacklogMax: cfg.DirtyMax,
	}, processor.Deps{
		DLQ: dlq, Store: processor.NewPGStore(pool, cfg.Group, producer.TopicTicks, clk.Now),
		Sink: agg, Backlog: agg.Backlog, Registry: schemas, Clock: clk, Metrics: metrics, Logger: logger,
	})
	stopServer, err := serve(ctx, cfg.HTTPAddr, reg,
		obs.ReadinessCheck{Name: "timescale", Check: pool.Ping}, obs.ReadinessCheck{Name: "pipeline", Check: p.Ready})
	if err != nil {
		return err
	}
	defer stopServer()
	if cfg.SessionTimeout < minSessionTimeout {
		return fmt.Errorf("FF_STREAM_SESSION_TIMEOUT %s is below the broker's minimum of %s", cfg.SessionTimeout, minSessionTimeout)
	}
	cons, err := kafka.NewStreamConsumer(cfg.Kafka, cfg.Group, producer.TopicTicks, p, kafka.StreamOptions{
		SessionTimeout:   cfg.SessionTimeout,
		RebalanceTimeout: max(defaultRebalanceTimeout, cfg.ShutdownTimeout+rebalanceSlack), // a revoke drains for up to FF_SHUTDOWN_TIMEOUT
	})
	if err != nil {
		return err
	}
	logger.Info("processing", "topic", producer.TopicTicks, "group", cfg.Group, "batch", cfg.BatchSize)
	return runStages(ctx, clk, p, cons, agg, cfg.ShutdownTimeout, logger)
}

// Group timing: the broker's default floor for the session timeout, franz-go's default rebalance
// timeout, and the slack the rebalance timeout keeps above a revoke's drain (its commit included).
const (
	minSessionTimeout       = 6 * time.Second
	defaultRebalanceTimeout = 60 * time.Second
	rebalanceSlack          = 15 * time.Second
)

// runStages runs the pipeline and the aggregator until ctx ends, then shuts down against one
// deadline, FF_SHUTDOWN_TIMEOUT from the signal: the pipeline drains and commits (processor.Run,
// whose final commit may add up to 10 s), the consumer leaves the group at once so the partitions
// move, and the aggregator runs one last cycle in whatever time is left (its dirty set is durable,
// so what that cycle does not reach is done on the next start).
func runStages(ctx context.Context, clk clock.Clock, p *processor.Pipeline, cons *kafka.Consumer, agg *aggregator.Aggregator, timeout time.Duration, logger *slog.Logger) error {
	var stoppedAt atomic.Int64
	stopWatch := context.AfterFunc(ctx, func() { stoppedAt.Store(clk.Now().UnixNano()) })
	defer stopWatch()
	aggCtx, stopAgg := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { _ = agg.Run(aggCtx) }) // returns nil when aggCtx ends
	err := p.Run(ctx, cons)
	cons.Close() // leave the group: the drain committed everything durable
	stopAgg()
	wg.Wait()
	left := timeout
	if at := stoppedAt.Load(); at != 0 {
		left -= clk.Now().Sub(time.Unix(0, at))
	}
	if left > 0 {
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), left)
		defer cancel()
		if _, cerr := agg.Cycle(fctx); cerr != nil {
			logger.Warn("final aggregator cycle cut short; the dirty windows wait for the next start", "err", cerr)
		}
	}
	logger.Info("stopped", "err", err)
	return err
}

// serve starts /metrics, /healthz and /readyz on addr; the returned func shuts them down.
func serve(ctx context.Context, addr string, reg *obs.Registry, ready ...obs.ReadinessCheck) (func(), error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", addr, err)
	}
	srv := obs.NewServer("", reg, ready...)
	go func() { _ = srv.Serve(ln) }() // ends with ErrServerClosed at shutdown
	return func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx) // best effort at exit
	}, nil
}
