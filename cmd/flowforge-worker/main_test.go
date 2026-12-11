package main

import (
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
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
	if slices.Contains(plain.Types(), marketdata.TypeGenerateTicks) || slices.Contains(plain.Types(), model.TaskTypeAIInvestigation) {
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

// TestNewRegistry_AIInvestigationOnlyWithAToken (06.06): a worker advertises AI_INVESTIGATION only
// with FF_AI_TOKEN, so a worker that cannot call the AI service never claims an investigation.
func TestNewRegistry_AIInvestigationOnlyWithAToken(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ai, err := newRegistry(config.Worker{AIURL: "http://ai-ops:8000", AIToken: "tok"}, nil, logger, marketdata.Deps{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ai.Types(), model.TaskTypeAIInvestigation) || slices.Contains(ai.Types(), marketdata.TypeGenerateTicks) {
		t.Errorf("a worker with FF_AI_TOKEN advertises %v; want AI_INVESTIGATION and no market-data types", ai.Types())
	}
}
