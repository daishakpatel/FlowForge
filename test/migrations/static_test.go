// Package migrations_test (task 10.01, NFR-DEV-03) checks the release's migrations as a whole: no
// Up section destroys data (this file, no Docker), and every phase's schema, holding the data that
// phase wrote (testdata/<set>/NNNN_*.sql), upgrades to the latest schema without losing a row, to
// the same schema as a fresh database, and a second run changes nothing (the integration file).
package migrations_test

import (
	"io/fs"
	"regexp"
	"strings"
	"testing"

	"github.com/daishakpatel/flowforge/migrations"
)

var (
	destructiveSQL = regexp.MustCompile(`(?i)\b(DROP\s+(TABLE|COLUMN|SCHEMA|TYPE|VIEW|SEQUENCE|INDEX|EXTENSION)|TRUNCATE|DELETE\s+FROM|RENAME\s+(TO|COLUMN)|ALTER\s+COLUMN\s+\S+\s+(SET\s+DATA\s+)?TYPE)\b`)
	dropConstraint = regexp.MustCompile(`(?i)\bDROP\s+CONSTRAINT\s+(?:IF\s+EXISTS\s+)?(\w+)`)
	lineComment    = regexp.MustCompile(`--[^\n]*`)
)

// upSection is the SQL between "-- +goose Up" and "-- +goose Down", without comments.
func upSection(sql string) string {
	_, up, _ := strings.Cut(sql, "-- +goose Up")
	up, _, _ = strings.Cut(up, "-- +goose Down")
	return lineComment.ReplaceAllString(up, "")
}

// destructive returns the statements of an Up section that can lose data. Dropping a constraint
// is allowed only to re-add one of the same name in the same migration (0006 widens a CHECK).
func destructive(up string) []string {
	found := destructiveSQL.FindAllString(up, -1)
	for _, m := range dropConstraint.FindAllStringSubmatch(up, -1) {
		if !regexp.MustCompile(`(?i)\bADD\s+CONSTRAINT\s+` + regexp.QuoteMeta(m[1]) + `\b`).MatchString(up) {
			found = append(found, m[0])
		}
	}
	return found
}

func TestDestructive_Detects(t *testing.T) {
	for sql, want := range map[string]bool{
		"ALTER TABLE t ADD COLUMN c text;":        false,
		"CREATE INDEX i ON t (c);":                false,
		"ALTER TABLE t DROP COLUMN c;":            true,
		"DROP TABLE t;":                           true,
		"delete from t where true;":               true,
		"TRUNCATE t;":                             true,
		"ALTER TABLE t RENAME COLUMN a TO b;":     true,
		"ALTER TABLE t ALTER COLUMN c TYPE int;":  true,
		"ALTER TABLE t DROP CONSTRAINT c_check;":  true,
		"-- DROP TABLE t; (a comment)\nSELECT 1;": false,
		"ALTER TABLE t DROP CONSTRAINT c_check, ADD CONSTRAINT c_check CHECK (c > 0);": false,
	} {
		if got := len(destructive(upSection("-- +goose Up\n"+sql+"\n-- +goose Down\nDROP TABLE t;"))) > 0; got != want {
			t.Errorf("destructive(%q) = %v, want %v", sql, got, want)
		}
	}
}

// TestMigrations_UpSectionsAreNotDestructive: forward-only and data-preserving (00C §9: a
// destructive change is an architectural change and needs an ADR).
func TestMigrations_UpSectionsAreNotDestructive(t *testing.T) {
	files, err := fs.Glob(migrations.FS, "*/*.sql")
	if err != nil || len(files) < 15 {
		t.Fatalf("migrations: %v, %d files", err, len(files))
	}
	for _, f := range files {
		body, err := fs.ReadFile(migrations.FS, f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(body), "-- +goose Up") {
			t.Errorf("%s: no -- +goose Up section", f)
		}
		if bad := destructive(upSection(string(body))); len(bad) > 0 {
			t.Errorf("%s: destructive statements in Up: %q", f, bad)
		}
	}
}
