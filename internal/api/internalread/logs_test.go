package internalread

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/persistence"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

// stored returns n log lines of one attempt with global ids that skip (other attempts' lines).
func stored(n int, msg func(i int) string) []persistence.TaskLogView {
	out := make([]persistence.TaskLogView, n)
	for i := range out {
		out[i] = persistence.TaskLogView{ID: int64(10 + 3*i), AttemptID: "att_1", TS: t0.Add(time.Duration(i) * time.Second), Level: "INFO", Message: msg(i)}
	}
	return out
}

func plain(i int) string { return fmt.Sprintf("line %d", i+1) }

func window(t *testing.T, lines []persistence.TaskLogView, query string) LogPage {
	t.Helper()
	v, _ := url.ParseQuery(query)
	q, err := ParseLogQuery(v)
	if err != nil {
		t.Fatalf("ParseLogQuery(%q): %v", query, err)
	}
	r, _ := NewRedactor(nil)
	return WindowLogs("att_1", lines, q, r)
}

func TestWindowLogs_RedactsMessagesAndFields(t *testing.T) {
	t.Parallel()
	lines := stored(2, plain)
	lines[0].Message = "connect password=hunter2"
	lines[1].Message = "sent Authorization: Bearer eyJhbGciOi.x.y"
	lines[1].Fields = json.RawMessage(`{"api_key":"k-123","attempt":2}`)
	p := window(t, lines, "")
	raw, _ := json.Marshal(p)
	for _, leak := range []string{"hunter2", "eyJhbGciOi", "k-123"} {
		if strings.Contains(string(raw), leak) {
			t.Errorf("log page leaks %q: %s", leak, raw)
		}
	}
	if !strings.Contains(string(raw), `"attempt":2`) {
		t.Errorf("ordinary fields lost: %s", raw)
	}
}

func TestWindowLogs_LineLimitTruncatesAndPages(t *testing.T) {
	t.Parallel()
	lines := stored(600, plain)
	p := window(t, lines, "limit=1000")
	if len(p.Lines) != MaxLogLines || !p.Truncated || p.NextCursor == nil || *p.NextCursor != "500" {
		t.Fatalf("got %d lines, truncated %v, next %v; want 500, true, 500", len(p.Lines), p.Truncated, p.NextCursor)
	}
	if p.Ref != LogRef("att_1", 1, 500) || p.Lines[0].Offset != 1 || p.Lines[0].ID != 10 {
		t.Errorf("ref %v, first line %+v", p.Ref, p.Lines[0])
	}
	next := window(t, lines, "cursor=500")
	if len(next.Lines) != 100 || next.Truncated || next.NextCursor != nil || next.Ref != LogRef("att_1", 501, 600) {
		t.Errorf("second page: %d lines, truncated %v, next %v, ref %v", len(next.Lines), next.Truncated, next.NextCursor, next.Ref)
	}
}

func TestWindowLogs_ByteLimitTruncates(t *testing.T) {
	t.Parallel()
	lines := stored(20, func(int) string { return strings.Repeat("x", 8<<10) })
	p := window(t, lines, "limit=20")
	raw, _ := json.Marshal(p.Lines)
	if !p.Truncated || len(p.Lines) == 0 || len(p.Lines) >= 20 || len(raw) > MaxLogBytes {
		t.Errorf("%d lines in %d bytes, truncated %v; want fewer than 20 within %d bytes", len(p.Lines), len(raw), p.Truncated, MaxLogBytes)
	}
}

func TestWindowLogs_TailAndSince(t *testing.T) {
	t.Parallel()
	lines := stored(10, plain)
	p := window(t, lines, "tail=3")
	if len(p.Lines) != 3 || p.Lines[0].Message != "line 8" || p.Ref != LogRef("att_1", 8, 10) || !p.Truncated || p.NextCursor != nil {
		t.Errorf("tail=3: %+v", p)
	}
	p = window(t, lines, "since="+t0.Add(8*time.Second).Format(time.RFC3339))
	if len(p.Lines) != 2 || p.Lines[0].Offset != 9 || p.Truncated {
		t.Errorf("since: %+v", p)
	}
	p = window(t, nil, "")
	if len(p.Lines) != 0 || p.Ref != AttemptRef("att_1") || p.Lines == nil {
		t.Errorf("no lines: %+v", p)
	}
}

func TestParseLogQuery_RejectsBadParameters(t *testing.T) {
	t.Parallel()
	for _, q := range []string{"tail=0", "tail=x", "limit=0", "since=yesterday", "cursor=-1", "cursor=x", "tail=3&cursor=2"} {
		v, _ := url.ParseQuery(q)
		if _, err := ParseLogQuery(v); err == nil {
			t.Errorf("%q accepted", q)
		}
	}
}

// A line bigger than MaxLogBytes on its own is still returned, alone, with a cursor past it:
// otherwise a forward read stops there for good.
func TestWindowLogs_OversizedLineStillAdvances(t *testing.T) {
	t.Parallel()
	lines := stored(3, func(i int) string {
		if i == 0 {
			return strings.Repeat("\x01", MaxLogBytes/4) // each byte escapes to \u0001
		}
		return plain(i)
	})
	p := window(t, lines, "")
	if len(p.Lines) != 1 || !p.Truncated || p.NextCursor == nil || *p.NextCursor != "1" {
		t.Fatalf("oversized first line: %d lines, truncated %v, cursor %v", len(p.Lines), p.Truncated, p.NextCursor)
	}
	if p := window(t, lines, "tail=3"); len(p.Lines) != 2 || p.Lines[0].Offset != 2 {
		t.Errorf("tail past an oversized line: %d lines", len(p.Lines))
	}
}

// Resolving a log ref is not byte-bounded: the ref already bounds its lines (at most 500).
func TestWindowLogs_NoByteLimit(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", 4<<10)
	lines := stored(40, func(int) string { return big })
	r, _ := NewRedactor(nil)
	p := WindowLogs("att_1", lines, LogQuery{Limit: 40, NoByteLimit: true}, r)
	if len(p.Lines) != 40 || p.Truncated || p.Ref != LogRef("att_1", 1, 40) {
		t.Errorf("no byte limit: %d lines, truncated %v, ref %v", len(p.Lines), p.Truncated, p.Ref)
	}
}
