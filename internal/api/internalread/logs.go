package internalread

import (
	"encoding/json"
	"net/url"
	"strconv"
	"time"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/persistence"
)

// Log read bounds: at most MaxLogLines lines (DefaultLogLines unless asked) and MaxLogBytes of
// JSON lines per call.
const (
	DefaultLogLines = 100
	MaxLogBytes     = 64 << 10
)

// LogQuery is a log read: the first Limit lines after offset After, or with Tail the last
// Tail lines; either way only lines at or after Since. NoByteLimit lifts MaxLogBytes, for
// resolving a log ref, whose line range is already bounded.
type LogQuery struct {
	Tail, Limit int
	After       int64
	Since       time.Time
	NoByteLimit bool
}

// ParseLogQuery reads ?tail=&since=&limit=&cursor= (cursor: the offset the last page ended at).
func ParseLogQuery(v url.Values) (LogQuery, error) {
	q := LogQuery{Limit: DefaultLogLines}
	var err error
	if s := v.Get("tail"); s != "" {
		n, perr := strconv.Atoi(s)
		if perr != nil || n < 1 {
			return q, apperrors.InvalidArgument("tail must be a positive integer")
		}
		q.Tail = min(n, MaxLogLines)
	}
	if s := v.Get("limit"); s != "" {
		n, perr := strconv.Atoi(s)
		if perr != nil || n < 1 {
			return q, apperrors.InvalidArgument("limit must be a positive integer")
		}
		q.Limit = min(n, MaxLogLines)
	}
	if s := v.Get("cursor"); s != "" {
		if q.Tail > 0 {
			return q, apperrors.InvalidArgument("cursor cannot be combined with tail")
		}
		n, ok := nonNegative(s)
		if !ok {
			return q, apperrors.InvalidArgument("cursor must be the next_cursor of a previous page")
		}
		q.After = n
	}
	if s := v.Get("since"); s != "" {
		if q.Since, err = time.Parse(time.RFC3339, s); err != nil {
			return q, apperrors.InvalidArgument("since must be an RFC 3339 time")
		}
	}
	return q, nil
}

// LogLine is a redacted log line with its 1-based offset in the attempt's log.
type LogLine struct {
	Offset  int64           `json:"offset"`
	ID      int64           `json:"id"`
	TS      time.Time       `json:"ts"`
	Level   string          `json:"level"`
	Message string          `json:"message"`
	Fields  json.RawMessage `json:"fields,omitempty"`
}

// LogPage is one bounded log read. Truncated reports that lines matching the query were left
// out (by the line or byte bound); NextCursor continues a forward read.
type LogPage struct {
	AttemptID  string    `json:"attempt_id"`
	Lines      []LogLine `json:"lines"`
	Truncated  bool      `json:"truncated"`
	NextCursor *string   `json:"next_cursor"`
	Ref        Ref       `json:"-"` // the lines' log ref, or the attempt's when there are none
}

// WindowLogs picks q's lines out of an attempt's whole log (all, oldest first; at most about
// 1000 lines, task 03.01) and redacts them.
func WindowLogs(attempt string, all []persistence.TaskLogView, q LogQuery, red *Redactor) LogPage {
	var match []LogLine
	for i, l := range all {
		off := int64(i + 1)
		if off <= q.After || l.TS.Before(q.Since) {
			continue
		}
		match = append(match, LogLine{Offset: off, ID: l.ID, TS: l.TS.UTC(), Level: l.Level, Message: red.String(l.Message), Fields: redactRaw(red, l.Fields)})
	}
	n := q.Limit
	if q.Tail > 0 {
		n = q.Tail
	}
	// Take up to n lines from the front (or from the back for a tail) within MaxLogBytes, but
	// always one: a single oversized line must not stop a forward read for good.
	picked, size := 0, 2 // "[]"
	for picked < min(n, len(match)) {
		i := picked
		if q.Tail > 0 {
			i = len(match) - 1 - picked
		}
		b, _ := json.Marshal(match[i])
		if picked > 0 && !q.NoByteLimit && size+len(b)+1 > MaxLogBytes {
			break
		}
		size += len(b) + 1
		picked++
	}
	p := LogPage{AttemptID: attempt, Lines: match[:picked], Truncated: picked < len(match), Ref: AttemptRef(attempt)}
	if q.Tail > 0 {
		p.Lines = match[len(match)-picked:]
	}
	if p.Lines == nil {
		p.Lines = []LogLine{}
	}
	if picked > 0 {
		p.Ref = LogRef(attempt, p.Lines[0].Offset, p.Lines[picked-1].Offset)
		if q.Tail == 0 && p.Truncated {
			next := strconv.FormatInt(p.Lines[picked-1].Offset, 10)
			p.NextCursor = &next
		}
	}
	return p
}

// redactRaw redacts a JSON value; one that does not parse is dropped rather than passed on.
func redactRaw(red *Redactor, raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	out, err := red.JSON(raw) // marshalling invalid JSON fails
	if err != nil {
		return nil
	}
	return out
}
