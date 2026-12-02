package replay

import (
	"errors"
	"maps"
	"testing"
	"time"
)

func TestResolve(t *testing.T) {
	t.Parallel()
	now := t0.Add(24 * time.Hour)
	log := logView{
		Start:     map[int32]int64{0: 2, 1: 0, 2: 0},
		End:       map[int32]int64{0: 10, 1: 5, 2: 0},
		At:        map[int32]int64{0: 4, 1: 5, 2: 0},
		Retention: 7 * 24 * time.Hour,
	}
	cases := []struct {
		name string
		spec Spec
		log  logView
		want map[int32]Range
		err  error
	}{
		{"offset, all partitions; empty ones left out", Spec{Mode: ModeOffset, FromOffset: ptr(int64(3))}, log,
			map[int32]Range{0: {3, 10}, 1: {3, 5}}, nil},
		{"offset at the end", Spec{Mode: ModeOffset, FromOffset: ptr(int64(5)), Partitions: []int32{1}}, log, map[int32]Range{}, nil},
		{"offset before the log start", Spec{Mode: ModeOffset, FromOffset: ptr(int64(1)), Partitions: []int32{0}}, log, nil, ErrExpired},
		{"unknown partition", Spec{Mode: ModeOffset, FromOffset: ptr(int64(0)), Partitions: []int32{7}}, log, nil, ErrInvalidSpec},
		{"timestamp", Spec{Mode: ModeTimestamp, FromTime: t0}, log, map[int32]Range{0: {4, 10}}, nil},
		{"time range on a subset", Spec{Mode: ModeTimeRange, FromTime: t0, ToTime: now, Partitions: []int32{0}}, log, map[int32]Range{0: {4, 10}}, nil},
		{"older than retention", Spec{Mode: ModeTimestamp, FromTime: now.Add(-8 * 24 * time.Hour)}, log, nil, ErrExpired},
		// Deleted before retention.ms said (retention.bytes, DeleteRecords): the first record at or
		// after the time is the log start, so records between the time and it may be gone.
		{"deleted early", Spec{Mode: ModeTimeRange, FromTime: t0, ToTime: now}, logView{
			Start: map[int32]int64{0: 2}, End: map[int32]int64{0: 10}, At: map[int32]int64{0: 2}, Retention: 7 * 24 * time.Hour}, nil, ErrExpired},
	}
	unlimited := log
	unlimited.Retention = 0
	cases = append(cases, struct {
		name string
		spec Spec
		log  logView
		want map[int32]Range
		err  error
	}{"unlimited retention", Spec{Mode: ModeTimestamp, FromTime: now.Add(-30 * 24 * time.Hour)}, unlimited, map[int32]Range{0: {4, 10}}, nil})
	for _, c := range cases {
		got, err := resolve(c.spec, c.log, now)
		if !errors.Is(err, c.err) || (c.err == nil && !maps.Equal(got, c.want)) {
			t.Errorf("%s: resolve = %v, %v; want %v, %v", c.name, got, err, c.want, c.err)
		}
	}
}
