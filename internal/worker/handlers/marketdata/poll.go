package marketdata

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
)

// log is the attempt's logger, or a discarding one.
func log(tc handlers.TaskContext) *slog.Logger {
	if tc.Logger != nil {
		return tc.Logger
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// poll calls read until it reports done or wait passed (by c), pausing every between calls. It
// returns how many reads it made and the last error read returned.
func poll(ctx context.Context, c clock.Clock, wait, every time.Duration, read func(context.Context) (done bool, err error)) (int, bool, error) {
	deadline := c.Now().Add(wait)
	var last error
	for n := 1; ; n++ {
		done, err := read(ctx)
		if done {
			return n, true, nil
		}
		if err != nil {
			last = err
		}
		if !c.Now().Before(deadline) {
			return n, false, last
		}
		if err := c.Sleep(ctx, every); err != nil {
			return n, false, err
		}
	}
}

// EnsureProcessor waits until the processor is healthy. In Compose the processor is a service
// (restarted by Compose), so ensuring it means health-checking it; the task does not start
// anything. Input: {"wait_seconds": 30}.
type EnsureProcessor struct {
	Probe func(ctx context.Context) error // nil error: healthy (HTTPProbe)
	Clock clock.Clock
	Every time.Duration // the pause between probes
}

// Type implements handlers.Handler.
func (*EnsureProcessor) Type() string { return TypeEnsureProcessor }

// Execute implements handlers.Handler.
func (e *EnsureProcessor) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	if e.Probe == nil {
		return nil, notConfigured("processor health URL")
	}
	in := struct {
		WaitSeconds float64 `json:"wait_seconds"`
	}{WaitSeconds: 30}
	if err := decode(tc.Input, &in); err != nil {
		return nil, err
	}
	n, ok, err := poll(ctx, e.Clock, seconds(in.WaitSeconds), e.Every, func(ctx context.Context) (bool, error) {
		err := e.Probe(ctx)
		return err == nil, err
	})
	if !ok {
		return nil, handlers.Retryable(CodeProcessorUnhealthy, fmt.Errorf("processor not healthy after %d probes: %w", n, err))
	}
	log(tc).Info("processor healthy", "probes", n)
	return json.Marshal(map[string]any{"healthy": true, "probes": n})
}

// Progress is how far the pipeline is behind.
type Progress struct {
	Lag          int64 `json:"lag"`           // records of market.ticks the live group has not committed
	DirtyWindows int64 `json:"dirty_windows"` // windows the aggregator has yet to recompute
}

// CatchupResult is WAIT_FOR_CATCHUP's result.
type CatchupResult struct {
	Progress
	Polls int `json:"polls"`
}

// WaitForCatchup waits until the live group's lag is at most max_lag and the aggregator's dirty
// set is empty, so the stored windows are complete. It fails retryably (NOT_CAUGHT_UP) after
// timeout_seconds; the task's retries decide when the stall becomes a failure.
// Input: {"max_lag": 0, "timeout_seconds": 60}.
type WaitForCatchup struct {
	Progress func(ctx context.Context) (Progress, error) // PipelineProgress
	Clock    clock.Clock
	Every    time.Duration // the pause between reads
}

// Type implements handlers.Handler.
func (*WaitForCatchup) Type() string { return TypeWaitForCatchup }

// Execute implements handlers.Handler.
func (w *WaitForCatchup) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	if w.Progress == nil {
		return nil, notConfigured("Kafka admin client")
	}
	in := struct {
		MaxLag         int64   `json:"max_lag"`
		TimeoutSeconds float64 `json:"timeout_seconds"`
	}{TimeoutSeconds: 60}
	if err := decode(tc.Input, &in); err != nil {
		return nil, err
	}
	if in.MaxLag < 0 {
		return nil, invalid(fmt.Errorf("max_lag %d is negative", in.MaxLag))
	}
	var last Progress
	read := false // whether any read succeeded: a zero last is no evidence of being caught up
	n, ok, err := poll(ctx, w.Clock, seconds(in.TimeoutSeconds), w.Every, func(ctx context.Context) (bool, error) {
		p, err := w.Progress(ctx)
		if err != nil {
			return false, err
		}
		last, read = p, true
		return p.Lag <= in.MaxLag && p.DirtyWindows == 0, nil
	})
	if !ok {
		msg := fmt.Sprintf("lag %d, %d dirty windows after %d reads (max lag %d)", last.Lag, last.DirtyWindows, n, in.MaxLag)
		if !read {
			msg = fmt.Sprintf("no successful read of the pipeline's progress in %d attempts", n)
		}
		if err != nil {
			msg += fmt.Sprintf("; last error: %v", err)
		}
		log(tc).Warn("pipeline not caught up", "lag", last.Lag, "dirty_windows", last.DirtyWindows, "reads", n, "progress_read", read)
		return nil, handlers.Retryable(CodeNotCaughtUp, fmt.Errorf("%s", msg))
	}
	log(tc).Info("pipeline caught up", "lag", last.Lag, "reads", n)
	return json.Marshal(CatchupResult{Progress: last, Polls: n})
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
