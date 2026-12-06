package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// marketData wires the market-data handlers' dependencies (task 05.10): the marketdata database,
// Kafka (ticks producer, admin client, replays) and the processor's /readyz. Without FF_MD_PG_DSN
// it returns none, and those handlers fail with HANDLER_NOT_CONFIGURED. Nothing dials here: the
// worker starts while TimescaleDB or Kafka is down, and their tasks fail retryably meanwhile.
func marketData(ctx context.Context, cfg config.Worker, opts config.Options, reg *obs.Registry, logger *slog.Logger) (marketdata.Deps, func(), error) {
	if cfg.MDDSN.Reveal() == "" {
		return marketdata.Deps{}, func() {}, nil
	}
	rcfg, err := config.Load[config.Replay](opts)
	if err != nil {
		return marketdata.Deps{}, nil, err
	}
	pc, err := pgxpool.ParseConfig(cfg.MDDSN.Reveal())
	if err != nil {
		return marketdata.Deps{}, nil, fmt.Errorf("FF_MD_PG_DSN: %w", err) // pgx redacts the password
	}
	// A replay runs a pipeline here: its persist workers plus its aggregator, status poll and progress
	// saves (as the processor sizes its pool), plus one per concurrent task of this worker.
	pc.MaxConns = int32(rcfg.PersistWorkers + 3 + cfg.Capacity) // #nosec G115 -- validated small positives
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return marketdata.Deps{}, nil, fmt.Errorf("market-data pool: %w", err)
	}
	schemas, err := events.NewRegistry()
	if err != nil {
		pool.Close()
		return marketdata.Deps{}, nil, err
	}
	pm, err := producer.NewMetrics(reg)
	if err != nil {
		pool.Close()
		return marketdata.Deps{}, nil, err
	}
	prod, err := kafka.NewProducer(rcfg.Kafka)
	if err != nil {
		pool.Close()
		return marketdata.Deps{}, nil, err
	}
	adm, err := kafka.NewAdmin(rcfg.Kafka)
	if err != nil {
		prod.Close(ctx)
		pool.Close()
		return marketdata.Deps{}, nil, err
	}
	clk := clock.Real{}
	d := marketdata.Deps{
		Batches: marketdata.PGBatches{DB: pool}, Publisher: prod, Registry: schemas, Metrics: pm,
		Probe:    marketdata.HTTPProbe(&http.Client{Timeout: 2 * time.Second}, cfg.ProcessorReadyURL),
		Progress: marketdata.PipelineProgress(adm, cfg.StreamGroup, pool, clk),
		Load:     func(ctx context.Context, s quality.Spec) (quality.Inputs, error) { return quality.Load(ctx, pool, s) },
		Replays: replay.New(replay.ConfigFrom(rcfg, producer.TopicTicks),
			replay.Deps{Pool: pool, Kafka: rcfg.Kafka, Publisher: prod, Registry: schemas, Clock: clk, Logger: logger}),
		Windows: marketdata.DBWindows(pool), Clock: clk,
	}
	return d, func() { adm.Close(); prod.Close(context.WithoutCancel(ctx)); pool.Close() }, nil
}
