// Package processor is the ingest half of the market-data stream processor (task 05.04,
// FR-KAFKA-06/07): it consumes market.ticks, decodes, validates and normalizes each record, sends
// what it cannot use to the market.invalid DLQ with a reason, stores the rest in TimescaleDB with
// persisted dedupe, and commits offsets only after both are durable. Pipeline, DLQ contract and
// commit rules: docs/architecture/stream-processor.md.
package processor

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// The decode reasons, besides the domain's (domain.Reason values). They are market.invalid
// reasons, so they are a contract: add, never rename.
const (
	ReasonTooLarge         domain.Reason = "too_large"          // value over MaxValueBytes
	ReasonBadJSON          domain.Reason = "bad_json"           // not one JSON document
	ReasonSchemaInvalid    domain.Reason = "schema_invalid"     // fails envelope.v1 / market_tick.v1
	ReasonUnknownEventType domain.Reason = "unknown_event_type" // not market.tick
	ReasonUnknownVersion   domain.Reason = "unknown_version"    // market.tick, but not version 1
)

// MaxValueBytes bounds a record value the processor parses (00C §10.4): the broker's default
// message size limit.
const MaxValueBytes = 1 << 20

// storableJSON returns value as jsonb can store it, or nil: re-encoded, which replaces the lone
// UTF-16 surrogates Go accepts but Postgres rejects, and nil if it holds a NUL (\u0000), which
// jsonb cannot store. Numbers keep their exact text. For FF_STREAM_KEEP_RAW, a debugging aid.
func storableJSON(value []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil
	}
	out, err := json.Marshal(v)
	if err != nil || bytes.Contains(out, []byte(`\u0000`)) {
		return nil
	}
	return out
}

// tickPayload is market_tick.v1.
type tickPayload struct {
	EventID   string      `json:"event_id"`
	Symbol    string      `json:"symbol"`
	EventTime time.Time   `json:"event_time"`
	Price     json.Number `json:"price"`
	Size      json.Number `json:"size"`
	Source    string      `json:"source"`
	Sequence  int64       `json:"sequence"`
}

// Decode turns a market.ticks record value into a normalized tick: the symbol trimmed and upper
// case, the event time in UTC, price and size exact decimals. It returns ReasonNone, or the reason
// (and a detail for schema failures) the value cannot be used. Checks run cheapest first: size,
// JSON, schema, event type and version, then the domain rules at time now.
func Decode(reg *events.Registry, value []byte, now time.Time) (domain.Tick, domain.Reason, string) {
	if len(value) > MaxValueBytes {
		return domain.Tick{}, ReasonTooLarge, fmt.Sprintf("%d bytes, limit %d", len(value), MaxValueBytes)
	}
	if !json.Valid(value) {
		return domain.Tick{}, ReasonBadJSON, ""
	}
	// Type and version first: the envelope schema rejects unknown ones too, but they deserve their
	// own reasons (a newer producer is not the same problem as a broken one).
	var head struct {
		EventType    string `json:"event_type"`
		EventVersion *int   `json:"event_version"` // nil when absent: a schema failure, not a version
	}
	if err := json.Unmarshal(value, &head); err == nil && head.EventType != "" {
		switch {
		case head.EventType != "market.tick":
			return domain.Tick{}, ReasonUnknownEventType, head.EventType
		case head.EventVersion != nil && *head.EventVersion != 1:
			return domain.Tick{}, ReasonUnknownVersion, fmt.Sprintf("market.tick version %d", *head.EventVersion)
		}
	}
	var ve *events.ValidationError
	switch err := reg.Validate("envelope.v1", value); {
	case errors.As(err, &ve):
		return domain.Tick{}, ReasonSchemaInvalid, ve.Reason
	case err != nil:
		return domain.Tick{}, ReasonSchemaInvalid, err.Error()
	}
	env, err := events.Unmarshal[tickPayload](value)
	if err != nil {
		return domain.Tick{}, ReasonSchemaInvalid, err.Error()
	}
	p := env.Payload
	if strings.ContainsRune(p.EventID+p.Symbol+p.Source, 0) { // Postgres text cannot store NUL
		return domain.Tick{}, ReasonSchemaInvalid, "a text field contains NUL (\\u0000)"
	}
	price, perr := decimal.NewFromString(p.Price.String())
	size, serr := decimal.NewFromString(p.Size.String())
	if perr != nil || serr != nil { // the schema already requires numbers; this is a guard
		return domain.Tick{}, ReasonSchemaInvalid, "price or size is not a decimal"
	}
	t := domain.Tick{
		EventID: p.EventID, Symbol: strings.ToUpper(strings.TrimSpace(p.Symbol)), Price: price, Size: size,
		EventTime: p.EventTime.UTC(), Source: p.Source, Seq: p.Sequence,
	}
	if r := domain.Validate(t, now); r != domain.ReasonNone {
		return domain.Tick{}, r, ""
	}
	return t, domain.ReasonNone, ""
}
