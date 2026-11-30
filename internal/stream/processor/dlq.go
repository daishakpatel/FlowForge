package processor

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// Publisher sends records and waits until they are acknowledged; *kafka.Producer is one.
type Publisher interface {
	Produce(ctx context.Context, recs ...*kgo.Record) error
}

const (
	maxDetail = 1024 // market_invalid.v1 detail maxLength, in characters
	maxID     = 128  // envelope id fields' maxLength, in characters
	// maxOriginal bounds the original bytes a DLQ record carries: base64 makes them a third
	// larger, and the record must fit Kafka's 1 MiB limit with room to spare.
	maxOriginal = 256 << 10
)

// invalidPayload is market_invalid.v1 with its source fields: where the processor read the record.
type invalidPayload struct {
	Reason          domain.Reason `json:"reason"`
	Detail          string        `json:"detail,omitempty"`
	Original        string        `json:"original"` // the record value, base64: it may not be JSON
	SourceTopic     string        `json:"source_topic"`
	SourcePartition int32         `json:"source_partition"`
	SourceOffset    int64         `json:"source_offset"`
}

// dlqRecord wraps a rejected record for the DLQ (topic). Its event id is
// "<source topic>/<partition>/<offset>": unique, and the same when a retried batch re-publishes it,
// so DLQ consumers can dedupe. The key is that id (00E §7: event_id or symbol).
func dlqRecord(reg *events.Registry, topic string, src *kgo.Record, reason domain.Reason, detail string, now time.Time) (*kgo.Record, error) {
	id := clip(fmt.Sprintf("%s/%d/%d", src.Topic, src.Partition, src.Offset), maxID)
	original := src.Value
	if len(original) > maxOriginal {
		original = original[:maxOriginal]
		detail = fmt.Sprintf("original truncated to its first %d of %d bytes; %s", maxOriginal, len(src.Value), detail)
	}
	detail = clip(detail, maxDetail)
	value, err := events.Marshal(events.Envelope[invalidPayload]{
		EventID: id, EventType: "market.invalid", EventVersion: 1, OccurredAt: now, Producer: "flowforge-processor",
		CorrelationID: id, AggregateID: id,
		Payload: invalidPayload{
			Reason: reason, Detail: detail, Original: base64.StdEncoding.EncodeToString(original),
			SourceTopic: src.Topic, SourcePartition: src.Partition, SourceOffset: src.Offset,
		},
	})
	if err != nil {
		return nil, err
	}
	if err := reg.Validate("envelope.v1", value); err != nil {
		return nil, fmt.Errorf("DLQ record %s does not match market_invalid.v1: %w", id, err) // a bug, not bad input
	}
	r := &kgo.Record{Topic: topic, Key: []byte(id), Value: value}
	kafka.SetHeader(r, "event_id", id)
	kafka.SetHeader(r, "reason", string(reason))
	return r, nil
}

// clip returns s's first n characters, made valid UTF-8 (record content can be anything).
func clip(s string, n int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}
