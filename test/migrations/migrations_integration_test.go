//go:build integration

package migrations_test

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // database/sql driver "pgx" for goose
	"github.com/pressly/goose/v3"

	"github.com/daishakpatel/flowforge/internal/persistence/migrate"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/migrations"
)

func TestMain(m *testing.M) { testutil.LeakCheck(m) }

// fixture is the data one phase wrote, at the schema version its file name starts with.
type fixture struct {
	version int64
	path    string
}

// fixtures returns testdata/<set>'s fixtures in version order.
func fixtures(t *testing.T, set migrate.Set) []fixture {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", string(set), "*.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no fixtures for %s: %v", set, err)
	}
	out := make([]fixture, 0, len(paths))
	for _, p := range paths {
		v, err := strconv.ParseInt(strings.SplitN(filepath.Base(p), "_", 2)[0], 10, 64)
		if err != nil {
			t.Fatalf("%s: the name must start with its schema version: %v", p, err)
		}
		out = append(out, fixture{version: v, path: p})
	}
	slices.SortFunc(out, func(a, b fixture) int { return int(a.version - b.version) })
	return out
}

func newDB(t *testing.T, set migrate.Set) string {
	t.Helper()
	if set == migrate.Marketdata {
		return testutil.NewTimescale(t).DSN
	}
	return testutil.NewPostgres(t).DSN
}

// upTo applies set's migrations up to version v.
func upTo(t *testing.T, dsn string, set migrate.Set, v int64) {
	t.Helper()
	fsys, err := fs.Sub(migrations.FS, string(set))
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }() // also closes db
	if _, err := p.UpTo(t.Context(), v); err != nil {
		t.Fatalf("UpTo(%d): %v", v, err)
	}
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	c, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// schema is a fingerprint of the public schema: columns, constraints and indexes, sorted.
func schema(t *testing.T, c *pgx.Conn) []string {
	t.Helper()
	rows, err := c.Query(t.Context(), `
		SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type || ' null=' || is_nullable || ' default=' || coalesce(column_default, '')
		  FROM information_schema.columns WHERE table_schema = 'public'
		UNION ALL
		SELECT 'constraint ' || conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(c.oid)
		  FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace WHERE n.nspname = 'public'
		UNION ALL
		SELECT 'index ' || indexdef FROM pg_indexes WHERE schemaname = 'public'
		ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// columns maps each public table (but goose's) to its column list, in order.
func columns(t *testing.T, c *pgx.Conn) map[string]string {
	t.Helper()
	rows, err := c.Query(t.Context(), `
		SELECT table_name, string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
		  FROM information_schema.columns
		 WHERE table_schema = 'public' AND table_name <> 'goose_db_version'
		 GROUP BY table_name`)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	var table, cols string
	if _, err := pgx.ForEachRow(rows, []any{&table, &cols}, func() error { out[table] = cols; return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

// contents reads every table over the given columns: "rows:md5 of the sorted rows". Reading
// over the columns that existed before an upgrade shows whether it kept every value.
func contents(t *testing.T, c *pgx.Conn, cols map[string]string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(cols))
	for table, list := range cols {
		var n int64
		var sum string
		q := fmt.Sprintf(`SELECT count(*), coalesce(md5(string_agg(r::text, E'\n' ORDER BY r::text)), '')
			FROM (SELECT %s FROM %s) r`, list, pgx.Identifier{table}.Sanitize())
		if err := c.QueryRow(t.Context(), q).Scan(&n, &sum); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		out[table] = fmt.Sprintf("%d:%s", n, sum)
	}
	return out
}

// diff lists the lines only in want (-) or only in got (+).
func diff(want, got []string) string {
	var b strings.Builder
	for _, w := range want {
		if !slices.Contains(got, w) {
			b.WriteString("- " + w + "\n")
		}
	}
	for _, g := range got {
		if !slices.Contains(want, g) {
			b.WriteString("+ " + g + "\n")
		}
	}
	return b.String()
}

// TestMigrations_FromEachPhaseKeepsDataAndSchema (NFR-DEV-03): for every phase's schema, holding
// the data written at it and at every earlier phase, the upgrade to the latest migration succeeds,
// keeps every value of every column that existed, reaches exactly the schema a fresh database
// gets, and running it again changes nothing. The last fixture is the v1.0.0 release schema: the
// "previous release" of the next one.
func TestMigrations_FromEachPhaseKeepsDataAndSchema(t *testing.T) {
	for _, set := range []migrate.Set{migrate.Flowforge, migrate.Marketdata} {
		latest, err := migrate.Latest(set)
		if err != nil {
			t.Fatal(err)
		}
		fresh := newDB(t, set)
		if _, err := migrate.Up(t.Context(), fresh, set); err != nil {
			t.Fatal(err)
		}
		want := schema(t, connect(t, fresh))
		fxs := fixtures(t, set)
		if last := fxs[len(fxs)-1].version; last != latest {
			t.Fatalf("%s: the newest fixture is for schema %d, the newest migration is %d: add the release's fixture", set, last, latest)
		}
		for i, from := range fxs {
			t.Run(fmt.Sprintf("%s/from_%04d", set, from.version), func(t *testing.T) {
				dsn := newDB(t, set)
				c := connect(t, dsn)
				for _, fx := range fxs[:i+1] { // each phase's data, written at its own schema
					upTo(t, dsn, set, fx.version)
					body, err := os.ReadFile(fx.path)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := c.Exec(t.Context(), string(body)); err != nil {
						t.Fatalf("%s: %v", fx.path, err)
					}
				}
				cols := columns(t, c)
				before := contents(t, c, cols)
				if v, err := migrate.Up(t.Context(), dsn, set); err != nil || v != latest {
					t.Fatalf("Up from %d = %d, %v; want %d", from.version, v, err, latest)
				}
				after := contents(t, c, cols)
				for table, sum := range before {
					if after[table] != sum {
						t.Errorf("%s: the upgrade changed its rows: %s before, %s after", table, sum, after[table])
					}
				}
				if got := schema(t, c); !slices.Equal(got, want) {
					t.Errorf("the schema upgraded from %d differs from a fresh one:\n%s", from.version, diff(want, got))
				}
				again, err := migrate.Up(t.Context(), dsn, set)
				if err != nil || again != latest || !maps.Equal(contents(t, c, cols), after) || !slices.Equal(schema(t, c), want) {
					t.Errorf("a second Up is not a no-op: version %d, %v", again, err)
				}
			})
		}
	}
}
