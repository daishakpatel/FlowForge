// allowlist (task 09.01) checks .security/allowlist.yaml, the temporary exceptions to the CI
// dependency scans (.github/workflows/security.yml): each names its tool, package and reason and
// expires at most 90 days ahead, and the build fails once one has expired, so it is reviewed
// again. With -ids TOOL it prints that tool's IDs, one per line, for the tool's own ignore option.
//
//	go run ./scripts/ci/allowlist                    # validate
//	go run ./scripts/ci/allowlist -ids pip-audit     # PYSEC-… per line
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const maxValidity = 90 * 24 * time.Hour

// tools are the scanners whose findings can be excepted here. govulncheck and npm audit have
// none: a Go or npm fix is applied, not excepted (docs/security/hardening.md).
var tools = []string{"pip-audit", "trivy"}

// Entry is one exception.
type Entry struct {
	ID      string `yaml:"id"`      // the advisory: PYSEC-…, GHSA-…, CVE-…
	Tool    string `yaml:"tool"`    // which scanner reports it
	Package string `yaml:"package"` // name and version affected
	Reason  string `yaml:"reason"`  // why it is acceptable until it expires
	Expires string `yaml:"expires"` // YYYY-MM-DD, the review date
}

func main() {
	file := flag.String("file", ".security/allowlist.yaml", "the allowlist")
	tool := flag.String("ids", "", "print this tool's IDs instead of only validating")
	flag.Parse()
	entries, err := load(*file)
	if err != nil {
		fmt.Fprintln(os.Stderr, "allowlist:", err)
		os.Exit(1)
	}
	if problems := check(entries, time.Now()); len(problems) > 0 { //nolint:forbidigo // a CI tool: today's date
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, "allowlist:", p)
		}
		os.Exit(1)
	}
	for _, id := range ids(entries, *tool) {
		fmt.Println(id)
	}
}

func load(path string) ([]Entry, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: a repository file named on the command line
	if err != nil {
		return nil, err
	}
	var f struct {
		Entries []Entry `yaml:"entries"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) { // EOF: an empty file, no entries
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return f.Entries, nil
}

// check lists every problem with entries as of now.
func check(entries []Entry, now time.Time) []string {
	var problems []string
	today := now.UTC().Truncate(24 * time.Hour)
	for i, e := range entries {
		at := fmt.Sprintf("entry %d (%s)", i+1, e.ID)
		switch {
		case strings.TrimSpace(e.ID) == "":
			problems = append(problems, at+": no id")
		case !slices.Contains(tools, e.Tool):
			problems = append(problems, fmt.Sprintf("%s: tool %q, want one of %v", at, e.Tool, tools))
		case strings.TrimSpace(e.Package) == "":
			problems = append(problems, at+": no package")
		case strings.TrimSpace(e.Reason) == "":
			problems = append(problems, at+": no reason")
		}
		exp, err := time.Parse(time.DateOnly, e.Expires)
		switch {
		case err != nil:
			problems = append(problems, fmt.Sprintf("%s: expires %q is not YYYY-MM-DD", at, e.Expires))
		case exp.Before(today):
			problems = append(problems, fmt.Sprintf("%s: expired on %s; fix it or review and renew it", at, e.Expires))
		case exp.Sub(today) > maxValidity:
			problems = append(problems, fmt.Sprintf("%s: expires %s, more than 90 days ahead", at, e.Expires))
		}
	}
	return problems
}

// ids lists tool's IDs in file order.
func ids(entries []Entry, tool string) []string {
	var out []string
	for _, e := range entries {
		if e.Tool == tool {
			out = append(out, e.ID)
		}
	}
	return out
}
