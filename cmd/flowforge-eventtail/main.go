// Command flowforge-eventtail is a development tool (task 05.08) that prints FlowForge's workflow
// events as they reach Kafka, and the reference consumer of those topics: it validates each
// envelope, skips redelivered event_ids (delivery is at least once), and commits a batch only
// after handling it. It reads the FF_KAFKA_* settings. docs/architecture/event-publishing.md.
//
//	flowforge-eventtail [-topics a,b] [-group name] [-json]
//
// A new group starts at the oldest retained event; an existing one resumes after its last commit.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	wfevents "github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/pkg/events"
)

const (
	dedupeWindow = 100_000     // event ids remembered
	pollRetry    = time.Second // wait after a failed poll
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// run tails until ctx ends and returns the exit code: 0 stopped, 1 failed, 2 a usage error.
func run(ctx context.Context, args []string, lookup func(string) (string, bool), stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("flowforge-eventtail", flag.ContinueOnError)
	fs.SetOutput(stderr)
	topics := fs.String("topics", wfevents.TopicWorkflowEvents+","+wfevents.TopicTaskEvents, "comma-separated topics")
	group := fs.String("group", "flowforge-eventtail", "consumer group")
	raw := fs.Bool("json", false, "print each envelope as JSON, one per line")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 {
		return 2
	}
	if err := start(ctx, lookup, *group, strings.Split(*topics, ","), stdout, stderr, *raw); err != nil {
		_, _ = fmt.Fprintln(stderr, "flowforge-eventtail:", err)
		return 1
	}
	return 0
}

func start(ctx context.Context, lookup func(string) (string, bool), group string, topics []string, stdout, stderr io.Writer, raw bool) error {
	cfg, err := config.Load[config.Kafka](config.Options{LookupEnv: lookup})
	if err != nil {
		return err
	}
	reg, err := events.NewRegistry()
	if err != nil {
		return err
	}
	cons, err := kafka.NewConsumer(cfg, group, topics...)
	if err != nil {
		return err
	}
	defer cons.Close()
	return tail(ctx, cons, reg, kafkapub.NewDeduper(dedupeWindow), stdout, stderr, raw)
}

// poller is the part of *kafka.Consumer tail uses.
type poller interface {
	Poll(ctx context.Context, maxRecords int) ([]*kgo.Record, error)
	Commit(ctx context.Context, recs ...*kgo.Record) error
}

// tail prints events from p until ctx ends or p is closed: poll, handle, commit, poll.
func tail(ctx context.Context, p poller, reg *events.Registry, d *kafkapub.Deduper, out, errOut io.Writer, raw bool) error {
	for ctx.Err() == nil {
		recs, err := p.Poll(ctx, 0)
		if errors.Is(err, kafka.ErrClosed) {
			return nil
		}
		if err != nil {
			_, _ = fmt.Fprintln(errOut, "poll failed, retrying:", err)
		}
		for _, r := range recs {
			if err := handle(r, reg, d, out, errOut, raw); err != nil {
				return err
			}
		}
		if cerr := p.Commit(ctx, recs...); cerr != nil && ctx.Err() == nil { // the batch may come again
			_, _ = fmt.Fprintln(errOut, "commit failed, continuing:", cerr)
		}
		if err != nil && len(recs) == 0 && (clock.Real{}).Sleep(ctx, pollRetry) != nil {
			return nil
		}
	}
	return nil
}

// handle prints one record, unless it is a duplicate or invalid. Text from records is quoted: it
// is untrusted and may hold terminal control sequences.
func handle(r *kgo.Record, reg *events.Registry, d *kafkapub.Deduper, out, errOut io.Writer, raw bool) error {
	err := reg.Validate("envelope.v1", r.Value)
	var env events.Envelope[json.RawMessage]
	if err == nil {
		env, err = events.Unmarshal[json.RawMessage](r.Value)
	}
	if err != nil {
		_, _ = fmt.Fprintf(errOut, "invalid record at %s/%d offset %d: %q\n", r.Topic, r.Partition, r.Offset, err)
		return nil
	}
	if d.Seen(env.EventID) {
		return nil
	}
	if raw {
		_, err = fmt.Fprintf(out, "%s\n", safeJSON(r.Value))
	} else {
		_, err = fmt.Fprintf(out, "%s %q key=%q aggregate=%q event_id=%q\n", env.OccurredAt.Format(time.RFC3339Nano), env.EventType, r.Key, env.AggregateID, env.EventID)
	}
	if err != nil {
		return fmt.Errorf("write event: %w", err)
	}
	return nil
}

// safeJSON returns valid JSON doc on one line with control characters escaped.
func safeJSON(doc []byte) string {
	var b bytes.Buffer
	if err := json.Compact(&b, doc); err != nil {
		return "null" // unreachable: doc was validated
	}
	var out strings.Builder
	for _, r := range b.String() {
		if unicode.IsControl(r) { // raw ones are valid inside JSON strings from U+007F on
			_, _ = fmt.Fprintf(&out, `\u%04x`, r)
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}
