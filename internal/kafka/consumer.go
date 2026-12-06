package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Consumer fetch bounds: each Poll holds at most this much data in memory.
const (
	fetchMaxBytes          = 16 << 20 // 16 MiB per fetch response
	fetchMaxPartitionBytes = 1 << 20  // 1 MiB per partition
)

// ErrClosed is returned by Poll after Close.
var ErrClosed = errors.New("kafka consumer closed")

// Consumer reads topics as a member of a consumer group. Offsets are committed only by Commit,
// after the caller has durably handled the records (commit-after-write, ADR-011): a crash before
// Commit redelivers them, so delivery is at least once and handlers dedupe on event_id. A new
// group starts at the earliest offset.
//
// A batch returned by Poll keeps its partitions until the next Poll: rebalances wait, so the batch
// is never handled by two members at once and its Commit can never land after a newer owner's,
// moving the group's offset backwards. The loop is therefore Poll, handle, Commit, Poll; handling a
// batch must take less than the group's rebalance timeout (franz-go's default, 60 s), or the broker
// removes the member. For NewConsumer, Poll and Commit must be called from one goroutine. A stream
// consumer (NewStreamConsumer) is different: its CommitOffsets, PauseFetch and ResumeFetch are safe
// to call from any goroutine, while Poll runs.
type Consumer struct {
	cl    *kgo.Client
	topic string // NewStreamConsumer's topic; "" for NewConsumer
}

// Rebalancer hears about a stream consumer's partition changes (NewStreamConsumer). franz-go
// calls it from its own goroutine, never concurrently with itself, while Poll may be running.
// Revoked must finish and commit the partitions' in-flight work before it returns: once it does,
// no later Poll returns records of those partitions. Lost partitions cannot be committed.
type Rebalancer interface {
	Assigned(ctx context.Context, partitions []int32)
	Revoked(ctx context.Context, partitions []int32)
	Lost(ctx context.Context, partitions []int32)
}

// StreamOptions tune a stream consumer. Zero values keep franz-go's defaults.
type StreamOptions struct {
	SessionTimeout time.Duration // how long a silent member keeps its partitions (broker minimum 6 s)
	// RebalanceTimeout bounds a rebalance, Rebalancer.Revoked included: a member whose callback runs
	// longer is removed. Set it above the revoke's drain.
	RebalanceTimeout time.Duration
	// ClientOpts are appended to the client's options, as NewProducer's opts are (05.10: the
	// streaming fault suite's dialer, which cuts the broker off).
	ClientOpts []kgo.Opt
}

// NewStreamConsumer returns a consumer of topic in group for pipelines that process records
// asynchronously, several batches in flight (task 05.06). Unlike NewConsumer, Poll does not hold
// partitions until the next Poll: rebalances proceed while batches are in flight, and rb.Revoked
// drains and commits them (CommitOffsets). Balancing is cooperative-sticky, so a rebalance moves
// only the partitions that change owner. Offsets are committed only by CommitOffsets.
func NewStreamConsumer(cfg Config, group, topic string, rb Rebalancer, so StreamOptions) (*Consumer, error) {
	if group == "" || topic == "" || rb == nil {
		return nil, errors.New("kafka stream consumer: a group, a topic and a rebalancer are required")
	}
	base, err := clientOpts(cfg)
	if err != nil {
		return nil, err
	}
	only := func(f func(context.Context, []int32)) func(context.Context, *kgo.Client, map[string][]int32) {
		return func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			if ps := m[topic]; len(ps) > 0 {
				f(ctx, ps)
			}
		}
	}
	base = append(base,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.OnPartitionsAssigned(only(rb.Assigned)),
		kgo.OnPartitionsRevoked(only(rb.Revoked)),
		kgo.OnPartitionsLost(only(rb.Lost)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(fetchMaxPartitionBytes),
	)
	if so.SessionTimeout > 0 {
		base = append(base, kgo.SessionTimeout(so.SessionTimeout))
	}
	if so.RebalanceTimeout > 0 {
		base = append(base, kgo.RebalanceTimeout(so.RebalanceTimeout))
	}
	base = append(base, so.ClientOpts...)
	cl, err := kgo.NewClient(base...)
	if err != nil {
		return nil, fmt.Errorf("kafka stream consumer: %w", err)
	}
	return &Consumer{cl: cl, topic: topic}, nil
}

// PauseFetch stops fetching the stream consumer's topic: Poll returns nothing new (records
// already buffered may still come) until ResumeFetch. Group membership and heartbeats go on.
func (c *Consumer) PauseFetch() { c.cl.PauseFetchTopics(c.topic) }

// ResumeFetch undoes PauseFetch.
func (c *Consumer) ResumeFetch() { c.cl.ResumeFetchTopics(c.topic) }

// CommitOffsets commits, per partition of the stream consumer's topic, the next offset to read,
// and waits for the broker's answer. A rebalance cannot cancel it (franz-go CommitOffsetsSync), so
// it is safe in Rebalancer.Revoked. Offsets must only move forward.
func (c *Consumer) CommitOffsets(ctx context.Context, next map[int32]int64) error {
	if len(next) == 0 {
		return nil
	}
	offs := make(map[int32]kgo.EpochOffset, len(next))
	for p, o := range next {
		offs[p] = kgo.EpochOffset{Epoch: -1, Offset: o}
	}
	var cerr error
	c.cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{c.topic: offs},
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				cerr = err
				return
			}
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
						cerr = errors.Join(cerr, fmt.Errorf("partition %d: %w", p.Partition, err))
					}
				}
			}
		})
	if cerr != nil {
		return fmt.Errorf("kafka commit: %w", cerr)
	}
	return nil
}

// NewPartitionReader returns a consumer that reads topic's partitions in starts from the given
// offsets, by direct assignment (task 05.07, replays): it joins no consumer group and can commit
// no offsets, so it can never move a group's position. Use Poll, PauseFetch, ResumeFetch and
// PausePartitions; CommitOffsets and Commit fail.
func NewPartitionReader(cfg Config, topic string, starts map[int32]int64) (*Consumer, error) {
	if topic == "" || len(starts) == 0 {
		return nil, errors.New("kafka partition reader: a topic and at least one partition are required")
	}
	base, err := clientOpts(cfg)
	if err != nil {
		return nil, err
	}
	offs := make(map[int32]kgo.Offset, len(starts))
	for p, o := range starts {
		offs[p] = kgo.NewOffset().At(o)
	}
	base = append(base,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offs}),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(fetchMaxPartitionBytes),
	)
	cl, err := kgo.NewClient(base...)
	if err != nil {
		return nil, fmt.Errorf("kafka partition reader: %w", err)
	}
	return &Consumer{cl: cl, topic: topic}, nil
}

// PausePartitions stops fetching the given partitions of the consumer's topic for good (until
// the client closes). It is independent of PauseFetch: ResumeFetch does not undo it.
func (c *Consumer) PausePartitions(partitions ...int32) {
	c.cl.PauseFetchPartitions(map[string][]int32{c.topic: partitions})
}

// NewConsumer returns a consumer of topics in group. It does not dial: the first Poll joins the
// group.
func NewConsumer(cfg Config, group string, topics ...string) (*Consumer, error) {
	if group == "" || len(topics) == 0 {
		return nil, errors.New("kafka consumer: a group and at least one topic are required")
	}
	base, err := clientOpts(cfg)
	if err != nil {
		return nil, err
	}
	base = append(base,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(fetchMaxPartitionBytes),
	)
	cl, err := kgo.NewClient(base...)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: %w", err)
	}
	return &Consumer{cl: cl}, nil
}

// Poll waits for records (at most maxRecords; <= 0 means all buffered) until ctx ends. Records of
// one partition come in offset order. It first releases the previous batch's partitions, so a
// pending rebalance can run; commit that batch before calling Poll again. It returns the records fetched so far together with any
// fetch error; ctx ending is not an error. Use ExtractTrace on a record to continue its trace.
func (c *Consumer) Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error) {
	c.cl.AllowRebalance()
	fs := c.cl.PollRecords(ctx, maxRecords)
	if fs.IsClientClosed() {
		return nil, ErrClosed
	}
	var errs []error
	fs.EachError(func(topic string, partition int32, err error) {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			errs = append(errs, fmt.Errorf("fetch %s/%d: %w", topic, partition, err))
		}
	})
	return fs.Records(), errors.Join(errs...)
}

// Commit commits the offsets after recs (for each partition, the highest offset in recs plus one).
// Call it only once the records' effects are durable.
func (c *Consumer) Commit(ctx context.Context, recs ...*kgo.Record) error {
	if len(recs) == 0 {
		return nil
	}
	if err := c.cl.CommitRecords(ctx, recs...); err != nil {
		return fmt.Errorf("kafka commit: %w", err)
	}
	return nil
}

// Close leaves the group (its partitions move to other members) and closes the client.
// Uncommitted records are redelivered to the next owner.
func (c *Consumer) Close() {
	c.cl.AllowRebalance() // leaving the group waits for a held batch otherwise
	c.cl.Close()
}
