package digest

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

var base = time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

func tick(id, sym, price string, at time.Duration) domain.Tick {
	return domain.Tick{EventID: id, Symbol: sym, Price: decimal.RequireFromString(price), Size: decimal.NewFromInt(2),
		EventTime: base.Add(at), Source: "synthetic"}
}

// TestFromTicks_DedupesAndAggregatesBothSizes: a duplicated event id counts once, every tick lands
// in its 1m and 5m window, and windows are placed relative to base.
func TestFromTicks_DedupesAndAggregatesBothSizes(t *testing.T) {
	t.Parallel()
	ticks := []domain.Tick{
		tick("a", "ACME", "10", 5*time.Second), tick("b", "ACME", "12", 30*time.Second),
		tick("a", "ACME", "10", 5*time.Second), // a duplicate
		tick("c", "ACME", "11", 70*time.Second), tick("d", "BETA", "7.50", 10*time.Second),
	}
	rows, err := FromTicks(ticks, base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 5 { // ACME 1m ×2, ACME 5m, BETA 1m, BETA 5m
		t.Fatalf("%d rows %+v; want 5", len(rows), rows)
	}
	var acme1m Row
	for _, r := range rows {
		if r.Symbol == "ACME" && r.Size == domain.Window1m && r.Offset == 0 {
			acme1m = r
		}
	}
	if acme1m.Count != 2 || acme1m.Open.String() != "10" || acme1m.Close.String() != "12" || acme1m.High.String() != "12" ||
		acme1m.Volume.String() != "4" || acme1m.VWAP.String() != "11" {
		t.Errorf("ACME's first 1m window %+v; want 2 ticks, open 10, close 12, volume 4, vwap 11", acme1m)
	}
}

// TestSum_IgnoresOrderAndCatchesAnyChange: the digest does not depend on row order or on how a
// decimal is written (7.50 = 7.5), and any changed value changes it.
func TestSum_IgnoresOrderAndCatchesAnyChange(t *testing.T) {
	t.Parallel()
	rows, err := FromTicks([]domain.Tick{tick("a", "ACME", "10", 0), tick("b", "BETA", "7.50", time.Minute)}, base)
	if err != nil {
		t.Fatal(err)
	}
	sum := Sum(rows)
	reversed := []Row{rows[3], rows[2], rows[1], rows[0]}
	if Sum(reversed) != sum {
		t.Error("the digest depends on row order")
	}
	again, _ := FromTicks([]domain.Tick{tick("a", "ACME", "10.000", 0), tick("b", "BETA", "7.5", time.Minute)}, base)
	if Sum(again) != sum {
		t.Error("the digest depends on how a decimal is written")
	}
	for i, change := range []func(*Row){
		func(r *Row) { r.Count++ }, func(r *Row) { r.VWAP = r.VWAP.Add(decimal.New(1, -8)) },
		func(r *Row) { r.Offset += time.Minute }, func(r *Row) { r.Symbol = "OTHER" },
	} {
		changed := append([]Row(nil), rows...)
		change(&changed[0])
		if Sum(changed) == sum {
			t.Errorf("change %d left the digest unchanged", i)
		}
	}
	if len(sum) != 64 {
		t.Errorf("digest %q; want 64 hex characters", sum)
	}
}

// TestToDecimal_ReadsStoredNumericsExactly (05.10, 10.01): a stored NUMERIC becomes the same exact
// decimal; NULL and NaN fail rather than read as zero, so a digest never hides a broken window.
func TestToDecimal_ReadsStoredNumericsExactly(t *testing.T) {
	t.Parallel()
	var n pgtype.Numeric
	if err := n.Scan("187.0425"); err != nil {
		t.Fatal(err)
	}
	if d, err := toDecimal(n); err != nil || !d.Equal(decimal.RequireFromString("187.0425")) {
		t.Errorf("toDecimal(187.0425) = %v, %v", d, err)
	}
	if _, err := toDecimal(pgtype.Numeric{}); err == nil {
		t.Error("NULL read as a number")
	}
	if _, err := toDecimal(pgtype.Numeric{NaN: true, Valid: true}); err == nil {
		t.Error("NaN read as a number")
	}
}
