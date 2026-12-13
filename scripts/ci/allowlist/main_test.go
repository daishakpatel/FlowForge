package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

var today = time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)

func entry(mod func(*Entry)) Entry {
	e := Entry{ID: "PYSEC-1", Tool: "pip-audit", Package: "orjson 3.13.0", Reason: "no fixed release; reached only by unused code", Expires: "2027-01-12"}
	if mod != nil {
		mod(&e)
	}
	return e
}

// TestCheck (09.01): every exception names a known tool, a package and a reason, and expires
// within maxValidity; an expired one fails the build so it is reviewed again.
func TestCheck(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		e    Entry
		want string // a substring of the problem; "" for none
	}{
		"valid":            {entry(nil), ""},
		"expired":          {entry(func(e *Entry) { e.Expires = "2026-12-11" }), "expired on 2026-12-11"},
		"expires today ok": {entry(func(e *Entry) { e.Expires = "2026-12-12" }), ""},
		"too far ahead":    {entry(func(e *Entry) { e.Expires = "2027-06-01" }), "more than 90 days"},
		"bad date":         {entry(func(e *Entry) { e.Expires = "soon" }), "expires"},
		"unknown tool":     {entry(func(e *Entry) { e.Tool = "npm" }), "tool"},
		"no reason":        {entry(func(e *Entry) { e.Reason = " " }), "reason"},
		"no id":            {entry(func(e *Entry) { e.ID = "" }), "id"},
		"no package":       {entry(func(e *Entry) { e.Package = "" }), "package"},
	} {
		problems := check([]Entry{c.e}, today)
		got := strings.Join(problems, "; ")
		if (c.want == "") != (len(problems) == 0) || !strings.Contains(got, c.want) {
			t.Errorf("%s: problems %q, want %q", name, got, c.want)
		}
	}
}

func TestLoadAndIDs(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "allowlist.yaml")
	body := `entries:
  - {id: PYSEC-1, tool: pip-audit, package: orjson 3.13.0, reason: no fixed release yet, expires: "2027-01-12"}
  - {id: CVE-2026-1, tool: trivy, package: x 1.0, reason: no fixed release yet, expires: "2027-01-12"}
`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(entries, "pip-audit"); !slices.Equal(got, []string{"PYSEC-1"}) {
		t.Errorf("ids(pip-audit) = %v", got)
	}
	if err := os.WriteFile(path, []byte("entries:\n  - {id: X, surprise: 1}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := load(path); err == nil {
		t.Error("an unknown field loaded")
	}
}

// TestRepositoryAllowlist: the committed file is valid today (the CI step's own check).
func TestRepositoryAllowlist(t *testing.T) {
	t.Parallel()
	entries, err := load(filepath.Join("..", "..", "..", ".security", "allowlist.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range check(entries, time.Now()) { //nolint:forbidigo // the committed file against the real date
		t.Error(p)
	}
}
