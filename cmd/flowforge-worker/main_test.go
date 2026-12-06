package main

import (
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
)

// TestNewRegistry_MarketDataOnlyWhenConfigured (05.10): a worker advertises the market-data task
// types only with FF_MD_PG_DSN; otherwise it could claim those tasks and fail them for good
// (HANDLER_NOT_CONFIGURED) while a configured worker waits.
func TestNewRegistry_MarketDataOnlyWhenConfigured(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	plain, err := newRegistry(config.Worker{}, nil, logger, marketdata.Deps{})
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(plain.Types(), marketdata.TypeGenerateTicks) || slices.Contains(plain.Types(), marketdata.TypeAIInvestigation) {
		t.Errorf("a worker without FF_MD_PG_DSN advertises %v", plain.Types())
	}
	md, err := newRegistry(config.Worker{MDDSN: "postgres://md@localhost/marketdata"}, nil, logger, marketdata.Deps{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(md.Types(), marketdata.TypeGenerateTicks) || !slices.Contains(md.Types(), "noop") {
		t.Errorf("a market-data worker advertises %v; want the built-ins and the market-data types", md.Types())
	}
}
