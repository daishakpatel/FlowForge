package main

import (
	"log/slog"
	"testing"

	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/outbox"
)

// TestNewPublisher: FF_EVENT_PUBLISHER selects the outbox publisher; kafka (05.08) builds the
// Kafka publisher from the FF_KAFKA_* settings without dialing.
func TestNewPublisher(t *testing.T) {
	t.Parallel()
	env := map[string]string{"FF_KAFKA_BROKERS": "127.0.0.1:1"}
	opts := config.Options{LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok }}
	logger := slog.New(slog.DiscardHandler)
	for kind, check := range map[string]func(outbox.Publisher) bool{
		"log":   func(p outbox.Publisher) bool { _, ok := p.(outbox.LogPublisher); return ok },
		"none":  func(p outbox.Publisher) bool { _, ok := p.(outbox.DiscardPublisher); return ok },
		"kafka": func(p outbox.Publisher) bool { _, ok := p.(*kafkapub.Publisher); return ok },
	} {
		p, closePub, err := newPublisher(t.Context(), kind, logger, opts)
		if err != nil || !check(p) {
			t.Errorf("%s: %T, %v", kind, p, err)
			continue
		}
		closePub()
	}
	if _, _, err := newPublisher(t.Context(), "smoke-signals", logger, opts); err == nil {
		t.Error("an unknown publisher was accepted")
	}
}
