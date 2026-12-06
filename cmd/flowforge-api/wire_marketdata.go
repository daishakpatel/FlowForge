package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
)

// newMarketData wires the /marketdata source (task 05.09): a read-only TimescaleDB pool, a Kafka
// admin client for the lag and the processor's /stats. Nothing dials at startup, so the API
// starts while TimescaleDB or Kafka is down; those routes answer 503 meanwhile.
func newMarketData(ctx context.Context, cfg config.API, opts config.Options) (*monitor.Service, func(), error) {
	pc, err := pgxpool.ParseConfig(cfg.MDDSN.Reveal())
	if err != nil {
		return nil, nil, fmt.Errorf("FF_MD_PG_DSN: %w", err) // pgx redacts the password
	}
	pc.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on" // the API never writes market data
	pc.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, nil, fmt.Errorf("market-data pool: %w", err)
	}
	kcfg, err := config.Load[config.Kafka](opts)
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	adm, err := kafka.NewAdmin(kcfg)
	if err != nil {
		pool.Close()
		return nil, nil, err
	}
	svc := monitor.NewService(monitor.Config{Group: cfg.StreamGroup, Topic: producer.TopicTicks, StatsURL: cfg.ProcessorStatsURL},
		monitor.Deps{DB: pool, Admin: adm, HTTP: &http.Client{Timeout: 2 * time.Second}, Clock: clock.Real{}})
	return svc, func() { adm.Close(); pool.Close() }, nil
}
