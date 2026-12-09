// Package internalread holds the rules of the internal read API for the AI tools (task 06.02):
// evidence references, redaction, response bounds and the read-only transaction every
// /internal/v1 handler reads in. The HTTP handlers live in internal/api/rest.
package internalread

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Evidence kinds. Every fact the internal API returns carries a ref of one of them, and
// GET /internal/v1/evidence/{ref} resolves it back to the record.
const (
	KindRun        = "run"        // run:<run id>
	KindTask       = "task"       // task:<task id>
	KindAttempt    = "attempt"    // attempt:<attempt id>
	KindLog        = "log"        // log:<attempt id>:<first>-<last>, 1-based line offsets within the attempt
	KindEvent      = "event"      // event:<run id>:<event id>
	KindWorker     = "worker"     // worker:<worker id>
	KindDefinition = "definition" // definition:<definition id>
	KindOHLCV      = "ohlcv"      // ohlcv:<symbol>:<1m|5m>:<first>-<last>, window starts in Unix seconds
	KindSnapshot   = "snapshot"   // snapshot:<name>, a point-in-time view (see Snapshots)
)

// Snapshots are the live views a snapshot ref names. They have no history: the resolver
// returns the current view, so a citation of one should keep its fetched_at.
var Snapshots = []string{"cluster", "db", "lag", "freshness", "pipeline", "symbols"}

// MaxLogLines bounds one log read and one log ref; MaxOHLCVRange bounds an ohlcv ref.
const (
	MaxLogLines   = 500
	MaxOHLCVRange = 24 * time.Hour
)

// Ref is a parsed evidence reference. It is comparable, so equal refs are ==.
type Ref struct {
	Kind string
	ID   string // the record: an id, the attempt (log), run (event), symbol (ohlcv) or snapshot name
	Sub  string // the ohlcv window size
	// From and To are the log offsets, the event id (From) or the ohlcv window starts.
	From, To int64
}

// RunRef cites a run: run:<id>.
func RunRef(id string) Ref { return Ref{Kind: KindRun, ID: id} }

// TaskRef cites a task: task:<id>.
func TaskRef(id string) Ref { return Ref{Kind: KindTask, ID: id} }

// AttemptRef cites an attempt: attempt:<id>.
func AttemptRef(id string) Ref { return Ref{Kind: KindAttempt, ID: id} }

// WorkerRef cites a worker: worker:<id>.
func WorkerRef(id string) Ref { return Ref{Kind: KindWorker, ID: id} }

// DefinitionRef cites a workflow definition version by its id: definition:<id>.
func DefinitionRef(id string) Ref { return Ref{Kind: KindDefinition, ID: id} }

// SnapshotRef cites one of the current-state views in Snapshots: snapshot:<name>.
func SnapshotRef(name string) Ref { return Ref{Kind: KindSnapshot, ID: name} }

// EventRef cites one event of a run: event:<run>:<id>.
func EventRef(run string, id int64) Ref { return Ref{Kind: KindEvent, ID: run, From: id} }

// LogRef cites lines first..last (1-based, inclusive) of an attempt's log.
func LogRef(attempt string, first, last int64) Ref {
	return Ref{Kind: KindLog, ID: attempt, From: first, To: last}
}

// OHLCVRef cites a symbol's windows of one size starting from first through last.
func OHLCVRef(symbol, size string, first, last time.Time) Ref {
	return Ref{Kind: KindOHLCV, ID: symbol, Sub: size, From: first.Unix(), To: last.Unix()}
}

// OHLCVRangeRef cites the windows starting in [from, to), for a read that found none: whole
// seconds inside the range (from rounded up, so a cursor's from does not cite the window
// before it), and never an empty span, which would not parse.
func OHLCVRangeRef(symbol, size string, from, to time.Time) Ref {
	first := from.Truncate(time.Second)
	if first.Before(from) {
		first = first.Add(time.Second)
	}
	last := to.Add(-time.Second)
	if last.Before(first) {
		last = first
	}
	return OHLCVRef(symbol, size, first, last)
}

// String is the ref's stable text form, the one clients cite.
func (r Ref) String() string {
	switch r.Kind {
	case KindLog:
		return r.Kind + ":" + r.ID + ":" + span(r.From, r.To)
	case KindEvent:
		return r.Kind + ":" + r.ID + ":" + strconv.FormatInt(r.From, 10)
	case KindOHLCV:
		return r.Kind + ":" + r.ID + ":" + r.Sub + ":" + span(r.From, r.To)
	}
	return r.Kind + ":" + r.ID
}

func span(a, b int64) string { return strconv.FormatInt(a, 10) + "-" + strconv.FormatInt(b, 10) }

// recordID is what an id in a ref may look like: FlowForge ids, worker ids and symbols.
var recordID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// ParseRef parses a ref's text form. Anything malformed, out of bounds or of an unknown kind
// is NOT_FOUND: no record has that ref.
func ParseRef(s string) (Ref, error) {
	parts := strings.Split(s, ":")
	if len(parts) < 2 || !recordID.MatchString(parts[1]) {
		return Ref{}, unknownRef()
	}
	kind, id, rest := parts[0], parts[1], parts[2:]
	r := Ref{Kind: kind, ID: id}
	var ok bool
	switch kind {
	case KindRun, KindTask, KindAttempt, KindWorker, KindDefinition:
		ok = len(rest) == 0
	case KindSnapshot:
		ok = len(rest) == 0 && slices.Contains(Snapshots, id)
	case KindEvent:
		if len(rest) == 1 {
			r.From, ok = nonNegative(rest[0])
			ok = ok && r.From > 0
		}
	case KindLog:
		if len(rest) == 1 {
			r.From, r.To, ok = parseSpan(rest[0])
			ok = ok && r.From >= 1 && r.To-r.From < MaxLogLines
		}
	case KindOHLCV:
		if len(rest) == 2 {
			r.Sub = rest[0]
			r.From, r.To, ok = parseSpan(rest[1])
			size := domain.WindowSize(r.Sub)
			ok = ok && domain.ValidSymbol(id) && (size == domain.Window1m || size == domain.Window5m) &&
				time.Duration(r.To-r.From)*time.Second <= MaxOHLCVRange
		}
	}
	if !ok {
		return Ref{}, unknownRef()
	}
	return r, nil
}

func parseSpan(s string) (from, to int64, ok bool) {
	a, b, found := strings.Cut(s, "-")
	if !found {
		return 0, 0, false
	}
	from, okA := nonNegative(a)
	to, okB := nonNegative(b)
	return from, to, okA && okB && to >= from
}

func nonNegative(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n >= 0
}

func unknownRef() error { return apperrors.NotFound("no record has this evidence ref") }
