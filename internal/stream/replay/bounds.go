package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// ErrExpired means the requested range starts before what the topic still retains: the job fails
// at once (task 05.07 retention guard). Load such data from a file source instead.
var ErrExpired = errors.New("replay range is older than the topic's retention; load it from a file source instead (flowforge-producer --source file)")

// Range is one partition's half-open offset range [Start, End).
type Range struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

// logView is what the broker reports for the topic when a job starts.
type logView struct {
	Start, End map[int32]int64 // per partition: log start offset and end offset (high watermark)
	At         map[int32]int64 // time modes: first offset produced at or after the start time
	Retention  time.Duration   // retention.ms; <= 0 unlimited
}

// resolve turns s into each partition's range against v at time now. Partitions with nothing to
// read are left out. It fails with ErrExpired when the start is older than the retention, and
// ErrInvalidSpec for a partition the topic does not have.
func resolve(s Spec, v logView, now time.Time) (map[int32]Range, error) {
	parts := s.Partitions
	if len(parts) == 0 {
		for p := range v.End {
			parts = append(parts, p)
		}
		slices.Sort(parts)
	}
	if s.Mode != ModeOffset && v.Retention > 0 && s.FromTime.Before(now.Add(-v.Retention)) {
		return nil, fmt.Errorf("%w: from %s is more than %s ago", ErrExpired, s.FromTime.Format(time.RFC3339), v.Retention)
	}
	out := map[int32]Range{}
	for _, p := range parts {
		end, ok := v.End[p]
		if !ok {
			return nil, fmt.Errorf("%w: the topic has no partition %d", ErrInvalidSpec, p)
		}
		var start int64
		if s.Mode == ModeOffset {
			start = *s.FromOffset
			if start < v.Start[p] {
				return nil, fmt.Errorf("%w: partition %d starts at offset %d, after the requested %d", ErrExpired, p, v.Start[p], start)
			}
		} else {
			start = v.At[p]
			if start < 0 { // no record at or after the time
				start = end
			}
			if ls := v.Start[p]; ls > 0 && start <= ls && ls < end {
				// The oldest record left is the first one at or after the time: records between
				// the time and it may have been deleted (retention.bytes, DeleteRecords).
				return nil, fmt.Errorf("%w: partition %d keeps records only from offset %d, which may be after %s", ErrExpired, p, ls, s.FromTime.Format(time.RFC3339))
			}
		}
		if start < end {
			out[p] = Range{Start: start, End: end}
		}
	}
	return out, nil
}

// lookup asks the broker for topic's offsets and retention, as resolve needs them for s.
func lookup(ctx context.Context, adm *kadm.Client, topic string, s Spec) (logView, error) {
	v := logView{}
	var err error
	if v.Start, err = listed(adm.ListStartOffsets(ctx, topic)); err != nil {
		return v, fmt.Errorf("list start offsets of %s: %w", topic, err)
	}
	if v.End, err = listed(adm.ListEndOffsets(ctx, topic)); err != nil {
		return v, fmt.Errorf("list end offsets of %s: %w", topic, err)
	}
	if len(v.End) == 0 {
		return v, fmt.Errorf("topic %s does not exist", topic)
	}
	if s.Mode != ModeOffset {
		from := s.FromTime
		if s.Mode == ModeTimeRange {
			// An event time is at most MaxFutureSkew ahead of when its record was produced.
			from = from.Add(-domain.MaxFutureSkew)
		}
		if v.At, err = listed(adm.ListOffsetsAfterMilli(ctx, from.UnixMilli(), topic)); err != nil {
			return v, fmt.Errorf("list offsets of %s after %s: %w", topic, from, err)
		}
	}
	cfgs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return v, fmt.Errorf("describe %s: %w", topic, err)
	}
	for _, rc := range cfgs {
		if rc.Err != nil {
			return v, fmt.Errorf("describe %s: %w", topic, rc.Err)
		}
		for _, c := range rc.Configs {
			if c.Key == "retention.ms" && c.Value != nil {
				ms, err := strconv.ParseInt(*c.Value, 10, 64)
				if err != nil {
					return v, fmt.Errorf("%s retention.ms %q: %w", topic, *c.Value, err)
				}
				v.Retention = time.Duration(ms) * time.Millisecond
			}
		}
	}
	return v, nil
}

// listed flattens one topic's listed offsets, failing on any partition error.
func listed(l kadm.ListedOffsets, err error) (map[int32]int64, error) {
	if err != nil {
		return nil, err
	}
	if err := l.Error(); err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	l.Each(func(o kadm.ListedOffset) {
		if o.Partition >= 0 {
			out[o.Partition] = o.Offset
		}
	})
	return out, nil
}
