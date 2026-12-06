// Package monitor watches the market-data pipeline (task 05.09, FR-KAFKA-14/16): the live
// group's consumer lag (from Kafka), data freshness (from TimescaleDB) and the processor's own
// counters (its /stats). Service serves them, with OHLCV reads, to the /marketdata API, cached
// for 2 s to protect Kafka and the database; Gauges exports lag and freshness to Prometheus from
// the processor. docs/api/marketdata.md.
package monitor

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// ErrUnavailable means a source is not configured or not reachable; the API answers 503.
var ErrUnavailable = errors.New("market-data source unavailable")

// PartitionLag is one partition's backlog for the group.
type PartitionLag struct {
	Partition       int32  `json:"partition"`
	EndOffset       int64  `json:"end_offset"`
	CommittedOffset *int64 `json:"committed_offset"` // null: the group has not committed this partition
	Lag             int64  `json:"lag"`              // records written and not yet committed
}

// Lag is a consumer group's lag on a topic.
type Lag struct {
	Group      string         `json:"group"`
	Topic      string         `json:"topic"`
	Total      int64          `json:"total"`
	Partitions []PartitionLag `json:"partitions"`
	FetchedAt  time.Time      `json:"fetched_at"`
}

// ReadLag asks Kafka for group's lag on topic: per partition, the end offset minus the committed
// offset, or minus the log start where nothing is committed yet.
func ReadLag(ctx context.Context, adm *kadm.Client, group, topic string, at time.Time) (Lag, error) {
	offsets := func(l kadm.ListedOffsets, err error) (map[int32]int64, error) {
		if err == nil {
			err = l.Error()
		}
		out := map[int32]int64{}
		l.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
		return out, err
	}
	start, err := offsets(adm.ListStartOffsets(ctx, topic))
	if err != nil {
		return Lag{}, fmt.Errorf("lag: start offsets of %s: %w", topic, err)
	}
	end, err := offsets(adm.ListEndOffsets(ctx, topic))
	if err != nil {
		return Lag{}, fmt.Errorf("lag: end offsets of %s: %w", topic, err)
	}
	resp, err := adm.FetchOffsets(ctx, group)
	if err == nil {
		err = resp.Error()
	}
	if err != nil {
		return Lag{}, fmt.Errorf("lag: committed offsets of %s: %w", group, err)
	}
	committed := map[int32]int64{}
	for p, o := range resp.Offsets()[topic] {
		committed[p] = o.At
	}
	return lagOf(group, topic, start, end, committed, at), nil
}

// lagOf computes the lag from the offsets, partitions in order.
func lagOf(group, topic string, start, end, committed map[int32]int64, at time.Time) Lag {
	l := Lag{Group: group, Topic: topic, FetchedAt: at, Partitions: []PartitionLag{}}
	for _, p := range slices.Sorted(maps.Keys(end)) {
		pl := PartitionLag{Partition: p, EndOffset: end[p], Lag: end[p] - start[p]}
		if c, ok := committed[p]; ok && c >= 0 {
			pl.CommittedOffset, pl.Lag = &c, end[p]-max(c, start[p])
		}
		pl.Lag = max(pl.Lag, 0)
		l.Total += pl.Lag
		l.Partitions = append(l.Partitions, pl)
	}
	return l
}
