package internalread

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/apperrors"
)

func TestRef_RoundTripsEveryKind(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 8, 14, 30, 0, 0, time.UTC)
	for _, tt := range []struct {
		ref  Ref
		want string
	}{
		{RunRef("run_01"), "run:run_01"},
		{TaskRef("task_01"), "task:task_01"},
		{AttemptRef("att_01"), "attempt:att_01"},
		{LogRef("att_01", 7, 42), "log:att_01:7-42"},
		{EventRef("run_01", 99), "event:run_01:99"},
		{WorkerRef("worker-1"), "worker:worker-1"},
		{DefinitionRef("wf_01"), "definition:wf_01"},
		{OHLCVRef("ACME", "1m", start, start.Add(59*time.Minute)), "ohlcv:ACME:1m:1796740200-1796743740"},
		{SnapshotRef("cluster"), "snapshot:cluster"},
	} {
		if got := tt.ref.String(); got != tt.want {
			t.Errorf("String() = %q, want %q", got, tt.want)
		}
		back, err := ParseRef(tt.want)
		if err != nil || back != tt.ref {
			t.Errorf("ParseRef(%q) = %+v, %v; want %+v", tt.want, back, err, tt.ref)
		}
	}
}

func TestParseRef_RejectsMalformedRefs(t *testing.T) {
	t.Parallel()
	for _, s := range []string{
		"", "run", "run:", "bogus:x", "log:att_01", "log:att_01:9-3", "log:att_01:a-b", "log:att_01:0-3",
		"event:run_01:x", "event:run_01:0", "definition:wf:1", "ohlcv:ACME:1m", "ohlcv:ACME:1m:1796740200",
		"ohlcv:ACME:1h:1-2", "ohlcv:ACME:1m:x-y", "ohlcv:acme:1m:1-2", "ohlcv:ACME:1m:9-3", "ohlcv:ACME:1m:0-86401",
		"snapshot:nope", "run:a:b", "worker:a/b", "run:" + strings.Repeat("x", 129),
	} {
		_, err := ParseRef(s)
		var ae *apperrors.Error
		if !errors.As(err, &ae) || ae.Code != apperrors.CodeNotFound {
			t.Errorf("ParseRef(%q) = %v, want NOT_FOUND", s, err)
		}
	}
}

func TestParseRef_LogRangeIsBounded(t *testing.T) {
	t.Parallel()
	if _, err := ParseRef("log:att_01:1-500"); err != nil {
		t.Errorf("500 lines: %v", err)
	}
	if _, err := ParseRef("log:att_01:1-501"); err == nil {
		t.Error("a 501-line range was accepted; ranges are at most MaxLogLines")
	}
}

// OHLCVRangeRef cites the windows starting in [from, to) and always parses back.
func TestOHLCVRangeRef(t *testing.T) {
	t.Parallel()
	at := func(s string) time.Time { v, _ := time.Parse(time.RFC3339Nano, s); return v }
	for _, tt := range []struct{ from, to, want string }{
		{"2026-12-08T10:00:00Z", "2026-12-08T11:00:00Z", "ohlcv:ACME:1m:1796724000-1796727599"},
		{"2026-12-08T10:00:00Z", "2026-12-08T10:00:00.5Z", "ohlcv:ACME:1m:1796724000-1796724000"},         // under a second
		{"2026-12-08T10:00:00.000000001Z", "2026-12-08T11:00:00Z", "ohlcv:ACME:1m:1796724001-1796727599"}, // after a cursor
	} {
		ref := OHLCVRangeRef("ACME", "1m", at(tt.from), at(tt.to))
		if ref.String() != tt.want {
			t.Errorf("OHLCVRangeRef(%s, %s) = %s, want %s", tt.from, tt.to, ref, tt.want)
		}
		if _, err := ParseRef(ref.String()); err != nil {
			t.Errorf("%s does not parse: %v", ref, err)
		}
	}
}
