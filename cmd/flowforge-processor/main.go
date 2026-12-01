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
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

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

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.LookupEnv, os.Stderr, clock.Real{})
	stop()
	os.Exit(code)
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
	pool, err := pg.NewPool(ctx, cfg.MDDSN)
	if err != nil {
		return err
	}
	defer pool.Close()
	reg := obs.NewRegistry()
	metrics, err := processor.NewMetrics(reg)
	if err != nil {
		return err
	}
	stopServer, err := serve(ctx, cfg.HTTPAddr, reg, obs.ReadinessCheck{Name: "timescale", Check: pool.Ping})
	if err != nil {
		return err
	}
	defer stopServer()
	dlq, err := kafka.NewProducer(cfg.Kafka)
	if err != nil {
		return err
	}
	defer dlq.Close(context.WithoutCancel(ctx))
	cons, err := kafka.NewConsumer(cfg.Kafka, cfg.Group, producer.TopicTicks)
	if err != nil {
		return err
	}
	defer cons.Close() // leaves the group; an uncommitted batch is redelivered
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
	}, processor.Deps{
		Consumer: cons, DLQ: dlq, Store: processor.NewPGStore(pool, cfg.Group, producer.TopicTicks, clk.Now),
		Sink: agg, Registry: schemas, Clock: clk, Metrics: metrics, Logger: logger,
	})
	logger.Info("processing", "topic", producer.TopicTicks, "group", cfg.Group, "batch", cfg.BatchSize)
	aggCtx, stopAgg := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { _ = agg.Run(aggCtx) }) // returns nil when aggCtx ends; dirty windows stay in the table
	err = p.Run(ctx)
	stopAgg()
	wg.Wait()
	logger.Info("stopped")
	if errors.Is(err, context.Canceled) {
		return nil
	}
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
