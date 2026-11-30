package processor

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Row is one tick to store, with where it was read and how it was classified.
type Row struct {
	Tick      domain.Tick
	Partition int32
	Offset    int64
	Late      bool   // stored after its window closed (domain.LateRecompute)
	Raw       []byte // the record value when FF_STREAM_KEEP_RAW is on, else nil
}

// PartitionState is market_ingest_state's row for one partition after a batch.
type PartitionState struct {
	Partition    int32
	LastOffset   int64
	MaxEventTime time.Time // zero when the batch stored no tick of the partition
}

// Store persists batches. Persist writes rows and states atomically and returns how many rows were
// new; rows already stored (same event_id and event_time) are skipped, so replaying a batch is safe.
// A state never moves backwards: offset and event time only grow. States returns every
// partition's stored state.
type Store interface {
	Persist(ctx context.Context, rows []Row, states []PartitionState) (inserted int64, err error)
	States(ctx context.Context) (map[int32]PartitionState, error)
}

// PGStore is the TimescaleDB Store for one consumer group and topic.
type PGStore struct {
	pool         *pgxpool.Pool
	group, topic string
	now          func() time.Time
}

// NewPGStore returns a Store writing to pool's market_ticks and market_ingest_state; now stamps
// ingested_at.
func NewPGStore(pool *pgxpool.Pool, group, topic string, now func() time.Time) *PGStore {
	return &PGStore{pool: pool, group: group, topic: topic, now: now}
}

// Persist inserts rows with one INSERT … SELECT unnest(…) ON CONFLICT DO NOTHING and upserts the
// partitions' state, in one short transaction (no Kafka call inside it).
func (s *PGStore) Persist(ctx context.Context, rows []Row, states []PartitionState) (int64, error) {
	params, err := insertParams(rows, s.now())
	if err != nil {
		return 0, err
	}
	var inserted int64
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := mdsqlc.New(tx)
		if len(rows) > 0 {
			if inserted, err = q.InsertTicks(ctx, params); err != nil {
				return fmt.Errorf("insert %d ticks: %w", len(rows), err)
			}
		}
		for _, st := range states {
			if err := q.UpsertIngestState(ctx, mdsqlc.UpsertIngestStateParams{
				ConsumerGroup: s.group, Topic: s.topic, Partition: st.Partition, LastOffset: st.LastOffset,
				MaxEventTime: pgtype.Timestamptz{Time: st.MaxEventTime, Valid: !st.MaxEventTime.IsZero()},
			}); err != nil {
				return fmt.Errorf("upsert ingest state of partition %d: %w", st.Partition, err)
			}
		}
		return nil
	})
	return inserted, err
}

func insertParams(rows []Row, ingested time.Time) (mdsqlc.InsertTicksParams, error) {
	n := len(rows)
	p := mdsqlc.InsertTicksParams{
		EventTimes: make([]pgtype.Timestamptz, n), Symbols: make([]string, n), EventIds: make([]string, n),
		Prices: make([]pgtype.Numeric, n), Sizes: make([]pgtype.Numeric, n), Sources: make([]string, n),
		Sequences: make([]int64, n), IngestedAts: make([]pgtype.Timestamptz, n), Partitions: make([]int32, n),
		Offsets: make([]int64, n), Lates: make([]bool, n), Raws: make([][]byte, n),
	}
	at := pgtype.Timestamptz{Time: ingested, Valid: true}
	for i, r := range rows {
		t := r.Tick
		var err error
		if p.Prices[i], err = numeric(t.Price); err != nil {
			return p, err
		}
		if p.Sizes[i], err = numeric(t.Size); err != nil {
			return p, err
		}
		p.EventTimes[i] = pgtype.Timestamptz{Time: t.EventTime, Valid: true}
		p.Symbols[i], p.EventIds[i], p.Sources[i], p.Sequences[i] = t.Symbol, t.EventID, t.Source, t.Seq
		p.IngestedAts[i], p.Partitions[i], p.Offsets[i], p.Lates[i], p.Raws[i] = at, r.Partition, r.Offset, r.Late, r.Raw
	}
	return p, nil
}

func numeric(d decimal.Decimal) (pgtype.Numeric, error) {
	var n pgtype.Numeric
	if err := n.Scan(d.String()); err != nil {
		return n, fmt.Errorf("decimal %s to numeric: %w", d, err)
	}
	return n, nil
}

// States returns each partition's market_ingest_state row of this group and topic.
func (s *PGStore) States(ctx context.Context) (map[int32]PartitionState, error) {
	rows, err := mdsqlc.New(s.pool).ListIngestState(ctx, mdsqlc.ListIngestStateParams{ConsumerGroup: s.group, Topic: s.topic})
	if err != nil {
		return nil, fmt.Errorf("read ingest state: %w", err)
	}
	out := make(map[int32]PartitionState, len(rows))
	for _, r := range rows {
		out[r.Partition] = PartitionState{Partition: r.Partition, LastOffset: r.LastOffset, MaxEventTime: r.MaxEventTime.Time}
	}
	return out, nil
}
