package aggregator

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// TopicAggregates is the 00E §7 topic of window aggregates. It is derived data: every event can be
// rebuilt from market_aggregates, so publishing is best effort (task 05.05 §4).
const TopicAggregates = "market.aggregates"

// Publisher sends records and waits until they are acknowledged; *kafka.Producer is one.
type Publisher interface {
	Produce(ctx context.Context, recs ...*kgo.Record) error
}

// aggregatePayload is market_aggregate.v1. Prices go out as JSON numbers with their exact decimal
// text (json.Number), never through a float.
type aggregatePayload struct {
	Symbol        string       `json:"symbol"`
	WindowSize    string       `json:"window_size"`
	WindowStart   time.Time    `json:"window_start"`
	Open          json.Number  `json:"open"`
	High          json.Number  `json:"high"`
	Low           json.Number  `json:"low"`
	Close         json.Number  `json:"close"`
	Volume        json.Number  `json:"volume"`
	VWAP          json.Number  `json:"vwap"`
	EventCount    int          `json:"event_count"`
	MovingAvg     *json.Number `json:"moving_avg"`
	Volatility    *float64     `json:"volatility"`
	Anomaly       bool         `json:"anomaly"`
	InputHash     string       `json:"input_hash"`
	LastUpdatedAt time.Time    `json:"last_updated_at"`
}

// aggregateRecord is r as a market.aggregates record. The event id
// "<symbol>/<size>/<start>/v<version>" is unique per write and the same if a write is published
// twice, so consumers can dedupe; the key is the symbol (00E §7).
func aggregateRecord(reg *events.Registry, r Row) (*kgo.Record, error) {
	id := fmt.Sprintf("%s/%s/%s/v%d", r.Symbol, r.Size, r.Start.Format(time.RFC3339), r.Version)
	p := aggregatePayload{
		Symbol: r.Symbol, WindowSize: string(r.Size), WindowStart: r.Start,
		Open: json.Number(r.Open.String()), High: json.Number(r.High.String()), Low: json.Number(r.Low.String()),
		Close: json.Number(r.Close.String()), Volume: json.Number(r.Volume.String()), VWAP: json.Number(r.VWAP.String()),
		EventCount: r.Count, Volatility: r.Volatility, Anomaly: r.Anomaly, InputHash: r.InputHash,
		LastUpdatedAt: r.LastUpdatedAt.UTC(),
	}
	if r.MovingAvg != nil {
		ma := json.Number(r.MovingAvg.String())
		p.MovingAvg = &ma
	}
	value, err := events.Marshal(events.Envelope[aggregatePayload]{
		EventID: id, EventType: "market.aggregate", EventVersion: 1, OccurredAt: r.LastUpdatedAt.UTC(),
		Producer: "flowforge-processor", CorrelationID: id, AggregateID: r.Symbol, Payload: p,
	})
	if err != nil {
		return nil, err
	}
	if err := reg.Validate("envelope.v1", value); err != nil {
		return nil, fmt.Errorf("aggregate event %s does not match market_aggregate.v1: %w", id, err)
	}
	rec := &kgo.Record{Topic: TopicAggregates, Key: []byte(r.Symbol), Value: value}
	kafka.SetHeader(rec, "event_id", id)
	return rec, nil
}

// publish sends the cycle's written rows after they are committed. A failure is counted and
// logged, not retried: the rows are stored, and the topic is rebuildable from them.
func (a *Aggregator) publish(ctx context.Context, rows []Row) {
	if a.Publisher == nil || len(rows) == 0 {
		return
	}
	recs := make([]*kgo.Record, 0, len(rows))
	for _, r := range rows {
		rec, err := aggregateRecord(a.Registry, r)
		if err != nil {
			a.Logger.ErrorContext(ctx, "aggregator: cannot build the aggregate event", "err", err)
			a.Metrics.Published.WithLabelValues("error").Inc()
			continue
		}
		recs = append(recs, rec)
	}
	if err := a.Publisher.Produce(ctx, recs...); err != nil {
		a.Logger.WarnContext(ctx, "aggregator: publishing aggregates failed; they stay in market_aggregates", "err", err, "events", len(recs))
		a.Metrics.Published.WithLabelValues("error").Add(float64(len(recs)))
		return
	}
	a.Metrics.Published.WithLabelValues("ok").Add(float64(len(recs)))
}
