//go:build integration

package marketdata

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// TestGenerateTicks_DuplicateExecutionPublishesOnce (05.10 §8) against TimescaleDB and Kafka: two
// executions of GENERATE_TICKS for one batch_id leave exactly the batch's records on the topic,
// and the batch row says published.
func TestGenerateTicks_DuplicateExecutionPublishesOnce(t *testing.T) {
	k := kafkatest.Start(t)
	db := tc.NewTimescale(t)
	if err := tc.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer kp.Close(context.Background())
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := producer.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	topic := k.Topic(t, 3)
	g := &GenerateTicks{Batches: PGBatches{DB: pool}, Publisher: kp, Registry: reg, Metrics: m, Clock: clock.Real{},
		Options: producer.Options{TicksTopic: topic, InvalidTopic: k.Topic(t, 1)}}
	in := `{"batch_id":"dup-test","seed":42,"symbols":["ACME","BETA"],"rate":50,"count":500}`
	for attempt := 1; attempt <= 2; attempt++ {
		if _, err := g.Execute(t.Context(), task(in, attempt)); err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
	}
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	ends, err := adm.ListEndOffsets(t.Context(), topic)
	if err != nil {
		t.Fatal(err)
	}
	var records int64
	ends.Each(func(o kadm.ListedOffset) { records += o.Offset })
	var status string
	if err := pool.QueryRow(t.Context(), `SELECT status FROM market_tick_batches WHERE batch_id = 'dup-test'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if records != 500 || status != "published" {
		t.Errorf("%d records on the topic, batch %s; want 500, published", records, status)
	}
}
