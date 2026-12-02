package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	idgen "github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/persistence/migrate"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	"github.com/daishakpatel/flowforge/pkg/events"
)

const replayStartUsage = "replay start --mode offset|timestamp|time_range [--id ID] [--from-offset N] [--from RFC3339] [--to RFC3339] " +
	"[--partitions 0,1] [--symbols ACME,BRK.B] [--dry-run] [--topic market.ticks]"

var jobCols = []string{"id", "status", "events_read", "events_written", "error"}

// replayStart submits a replay job and runs it here until it ends (task 05.07): it talks to the
// marketdata database (FF_MD_PG_DSN) and the brokers (FF_KAFKA_BROKERS), not to the API, and uses
// the processor's stream settings. Ctrl-C cancels the job. Exit 1 unless it succeeded.
// docs/runbooks/market-data-replay.md.
func replayStart(ctx context.Context, e *env, args []string) error {
	fs := flag.NewFlagSet("replay start", flag.ContinueOnError)
	id := fs.String("id", "", "replay id, the idempotency key (default: a new "+replay.IDPrefix+"_ id)")
	mode := fs.String("mode", "", "offset, timestamp or time_range")
	fromOffset := fs.Int64("from-offset", -1, "offset mode: first offset of each partition")
	from := fs.String("from", "", "timestamp and time_range modes: start time (RFC 3339)")
	to := fs.String("to", "", "time_range mode: end time, exclusive (RFC 3339)")
	parts := fs.String("partitions", "", "comma-separated partitions (default all)")
	syms := fs.String("symbols", "", "comma-separated symbols (default all)")
	dry := fs.Bool("dry-run", false, "resolve and count the range; write nothing")
	topic := fs.String("topic", producer.TopicTicks, "ticks topic")
	if _, err := parse(fs, args, 0, replayStartUsage); err != nil {
		return err
	}
	spec := replay.Spec{ID: *id, Mode: replay.Mode(*mode), DryRun: *dry}
	if spec.ID == "" {
		spec.ID = idgen.New(replay.IDPrefix)
	}
	if err := fillSpec(&spec, *fromOffset, *from, *to, *parts, *syms); err != nil {
		return usagef("%v (usage: %s)", err, replayStartUsage)
	}
	svc, closeAll, err := newReplayService(ctx, e, *topic, true)
	if err != nil {
		return err
	}
	defer closeAll()
	if _, err := svc.Submit(ctx, spec); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(e.stderr, "replay %s: running (Ctrl-C cancels it; `flowforgectl replay status %s` shows progress)\n", spec.ID, spec.ID)
	j, err := svc.Run(ctx, spec.ID)
	if j.ID == "" {
		return err
	}
	if perr := printJob(e, j); perr != nil {
		return errors.Join(err, perr)
	}
	if err == nil && j.Status != replay.StatusSucceeded {
		err = fmt.Errorf("replay %s %s: %s", j.ID, j.Status, j.Error)
	}
	return err
}

// fillSpec parses the mode-specific flags into s and validates it.
func fillSpec(s *replay.Spec, fromOffset int64, from, to, parts, syms string) error {
	if fromOffset >= 0 {
		s.FromOffset = &fromOffset
	}
	var err error
	if from != "" {
		if s.FromTime, err = time.Parse(time.RFC3339, from); err != nil {
			return fmt.Errorf("--from: %w", err)
		}
	}
	if to != "" {
		if s.ToTime, err = time.Parse(time.RFC3339, to); err != nil {
			return fmt.Errorf("--to: %w", err)
		}
	}
	for p := range strings.SplitSeq(parts, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		n, err := strconv.ParseInt(p, 10, 32)
		if err != nil {
			return fmt.Errorf("--partitions: %w", err)
		}
		s.Partitions = append(s.Partitions, int32(n))
	}
	for sym := range strings.SplitSeq(syms, ",") {
		if sym = strings.TrimSpace(sym); sym != "" {
			s.Symbols = append(s.Symbols, sym)
		}
	}
	return s.Validate()
}

// replayStatus prints a replay job.
func replayStatus(ctx context.Context, e *env, args []string) error {
	pos, err := parse(flag.NewFlagSet("replay status", flag.ContinueOnError), args, 1, "replay status ID")
	if err != nil {
		return err
	}
	svc, closeAll, err := newReplayService(ctx, e, producer.TopicTicks, false)
	if err != nil {
		return err
	}
	defer closeAll()
	j, err := svc.Get(ctx, pos[0])
	if err != nil {
		return err
	}
	return printJob(e, j)
}

// replayCancel cancels a pending or running replay job and prints it; its runner stops within a
// second or so.
func replayCancel(ctx context.Context, e *env, args []string) error {
	pos, err := parse(flag.NewFlagSet("replay cancel", flag.ContinueOnError), args, 1, "replay cancel ID")
	if err != nil {
		return err
	}
	svc, closeAll, err := newReplayService(ctx, e, producer.TopicTicks, false)
	if err != nil {
		return err
	}
	defer closeAll()
	j, err := svc.Cancel(ctx, pos[0])
	if err != nil {
		return err
	}
	return printJob(e, j)
}

func printJob(e *env, j replay.Job) error {
	raw, err := json.Marshal(j)
	if err != nil {
		return err
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	return e.out.print(v, jobCols...)
}

// newReplayService wires a replay.Service from the environment (config.Replay). run also checks
// the schema and opens a market.aggregates publisher.
func newReplayService(ctx context.Context, e *env, topic string, run bool) (*replay.Service, func(), error) {
	cfg, err := config.Load[config.Replay](config.Options{LookupEnv: func(k string) (string, bool) {
		v := e.getenv(k)
		return v, v != ""
	}})
	if err != nil {
		return nil, nil, err
	}
	if run {
		if err := migrate.RequireLatest(ctx, cfg.MDDSN.Reveal(), migrate.Marketdata); err != nil {
			return nil, nil, err
		}
	}
	pool, err := pg.NewPool(ctx, cfg.MDDSN)
	if err != nil {
		return nil, nil, err
	}
	closeAll := pool.Close
	d := replay.Deps{Pool: pool, Kafka: cfg.Kafka, Clock: clock.Real{}}
	if run {
		if d.Registry, err = events.NewRegistry(); err != nil {
			pool.Close()
			return nil, nil, err
		}
		pub, err := kafka.NewProducer(cfg.Kafka)
		if err != nil {
			pool.Close()
			return nil, nil, err
		}
		d.Publisher = pub
		closeAll = func() { pub.Close(context.WithoutCancel(ctx)); pool.Close() }
	}
	return replay.New(replayConfig(cfg, topic), d), closeAll, nil
}

// replayConfig maps the processor's stream settings onto a replay, as flowforge-processor maps
// them onto the live pipeline.
func replayConfig(cfg config.Replay, topic string) replay.Config {
	return replay.Config{
		Topic: topic, InvalidTopic: producer.TopicInvalid, MaxEventsPerSec: cfg.MaxEventsPerSec,
		Pipeline: processor.Config{
			BatchSize: cfg.BatchSize, BatchMaxWait: cfg.BatchMaxWait, AllowedLateness: cfg.AllowedLateness,
			MaxLateness: cfg.MaxLateness, KeepRaw: cfg.KeepRaw == "true", QueueDepth: cfg.QueueDepth,
			DecodeWorkers: cfg.DecodeWorkers, PersistWorkers: cfg.PersistWorkers, CommitInterval: cfg.CommitInterval,
			ShutdownTimeout: cfg.ShutdownTimeout,
		},
		Aggregator: aggregator.Config{ProvisionalInterval: cfg.ProvisionalInterval, AllowedLateness: cfg.AllowedLateness, MaxDirty: cfg.DirtyMax},
	}
}
