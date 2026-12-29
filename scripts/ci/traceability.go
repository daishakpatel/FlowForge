// Command traceability (task 10.01) keeps docs/traceability.md, the map from every requirement of
// the master spec to the tasks, code and tests that implement it, and checks it (NFR-TEST-01).
//
//	go run ./scripts/ci            # check: exit 1 with the problems (make traceability-check)
//	go run ./scripts/ci -write     # regenerate the file, keeping its hand-written cells (make traceability)
//
// The ID, requirement, Org and Tasks columns are generated from implementation/00_MASTER_PROJECT_SPEC.md
// (its requirement tables) and implementation/00B_IMPLEMENTATION_INDEX.md (its requirement → task map).
// Status, Implementation and Tests are written by hand, each evidence item in backticks: a path,
// a path:Name whose file contains Name (a test function), or `make <target>`. The check fails when
// a requirement has no row, a row names no requirement, the generated columns are stale, a Done row
// lacks implementation or test evidence, or any evidence item does not resolve in the repository.
// Only a requirement the spec marks optional (Org **O**) may be "Not done (optional)".
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	specPath  = "implementation/00_MASTER_PROJECT_SPEC.md"
	indexPath = "implementation/00B_IMPLEMENTATION_INDEX.md"
	mapPath   = "docs/traceability.md"

	statusDone        = "Done"
	statusOptionalOut = "Not done (optional)"
)

var (
	specRow  = regexp.MustCompile(`^\| ((?:FR|NFR)-[A-Z]+-\d+) \| (.+?) \| (.+?) \| .* \|$`)
	indexRow = regexp.MustCompile(`^\| ((?:FR|NFR)-[A-Z]+-\d+) \| ([0-9., ]+) \|$`)
	mapRow   = regexp.MustCompile(`^\| ((?:FR|NFR)-[A-Z]+-\d+) \|`)
	ticked   = regexp.MustCompile("`([^`]+)`")
)

// requirement is one row of the master spec's requirement tables.
type requirement struct{ ID, Text, Org string }

// evidence is the hand-written part of a row of docs/traceability.md.
type evidence struct{ Status, Impl, Tests string }

// inputs is what the check and the writer read from the repository.
type inputs struct {
	reqs    []requirement
	tasks   map[string]string // requirement ID → "02.04, 03.01" (00B)
	rows    map[string]evidence
	order   []string // IDs in the order the map lists them, unknown ones included
	current string   // docs/traceability.md as committed ("" when missing)
}

func main() {
	writeFlag := flag.Bool("write", false, "regenerate docs/traceability.md, keeping the hand-written cells")
	flag.Parse()
	if *writeFlag {
		if err := write("."); err != nil {
			fmt.Fprintln(os.Stderr, "traceability:", err)
			os.Exit(1)
		}
		return
	}
	problems, err := check(".")
	if err != nil {
		fmt.Fprintln(os.Stderr, "traceability:", err)
		os.Exit(1)
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, "traceability:", p)
	}
	if len(problems) > 0 {
		os.Exit(1)
	}
	fmt.Println("traceability: every requirement has implementation and test evidence")
}

// load reads the spec, the 00B task map and the current traceability map under root.
func load(root string) (inputs, error) {
	in := inputs{tasks: map[string]string{}, rows: map[string]evidence{}}
	spec, err := os.ReadFile(filepath.Join(root, specPath)) //nolint:gosec // G304: a fixed repo-relative path
	if err != nil {
		return in, fmt.Errorf("read the spec: %w", err)
	}
	for _, l := range strings.Split(string(spec), "\n") {
		if m := specRow.FindStringSubmatch(l); m != nil {
			in.reqs = append(in.reqs, requirement{ID: m[1], Text: m[2], Org: m[3]})
		}
	}
	index, err := os.ReadFile(filepath.Join(root, indexPath)) //nolint:gosec // G304: a fixed repo-relative path
	if err != nil {
		return in, fmt.Errorf("read the index: %w", err)
	}
	for _, l := range strings.Split(string(index), "\n") {
		if m := indexRow.FindStringSubmatch(l); m != nil {
			in.tasks[m[1]] = strings.TrimSpace(m[2])
		}
	}
	current, err := os.ReadFile(filepath.Join(root, mapPath)) //nolint:gosec // G304: a fixed repo-relative path
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return in, fmt.Errorf("read the map: %w", err)
	}
	in.current = string(current)
	for _, l := range strings.Split(in.current, "\n") {
		if mapRow.MatchString(l) {
			cells := splitRow(l)
			if len(cells) != 7 {
				return in, fmt.Errorf("%s: want 7 cells, got %d: %s", mapPath, len(cells), l)
			}
			in.rows[cells[0]] = evidence{Status: cells[4], Impl: cells[5], Tests: cells[6]}
			in.order = append(in.order, cells[0])
		}
	}
	return in, nil
}

// splitRow returns the trimmed cells of a Markdown table row.
func splitRow(l string) []string {
	cells := strings.Split(strings.Trim(strings.TrimSpace(l), "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	return cells
}

// write regenerates docs/traceability.md under root, keeping each requirement's evidence.
func write(root string) error {
	in, err := load(root)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(mapPath)), 0o750); err != nil {
		return fmt.Errorf("create docs: %w", err)
	}
	//nolint:gosec // G306: a documentation file, world-readable like the rest of docs/
	if err := os.WriteFile(filepath.Join(root, mapPath), []byte(render(in.reqs, in.tasks, in.rows)), 0o644); err != nil {
		return fmt.Errorf("write the map: %w", err)
	}
	return nil
}

// check returns every problem of docs/traceability.md under root; none means the map is complete.
func check(root string) ([]string, error) {
	in, err := load(root)
	if err != nil {
		return nil, err
	}
	var problems []string
	known := map[string]bool{}
	for _, r := range in.reqs {
		known[r.ID] = true
		row, ok := in.rows[r.ID]
		if !ok {
			problems = append(problems, r.ID+": not in "+mapPath)
			continue
		}
		for _, p := range checkRow(root, r, row) {
			problems = append(problems, r.ID+": "+p)
		}
	}
	for _, id := range in.order {
		if !known[id] {
			problems = append(problems, id+": not a requirement of the master spec")
		}
	}
	if render(in.reqs, in.tasks, in.rows) != in.current {
		problems = append(problems, mapPath+": out of date: run make traceability")
	}
	return problems, nil
}

// checkRow checks one requirement's status and evidence.
func checkRow(root string, r requirement, row evidence) []string {
	switch {
	case row.Status == statusOptionalOut:
		if strings.TrimSpace(r.Org) != "**O**" {
			return []string{"only an optional (O) requirement may be Not done"}
		}
		return nil
	case !strings.HasPrefix(row.Status, statusDone):
		return []string{fmt.Sprintf("status %q is not Done, \"Done; <optional part> not done\" or %q", row.Status, statusOptionalOut)}
	}
	var problems []string
	impl, tests := ticked.FindAllStringSubmatch(row.Impl, -1), ticked.FindAllStringSubmatch(row.Tests, -1)
	if len(impl) == 0 {
		problems = append(problems, "no implementation evidence")
	}
	if len(tests) == 0 {
		problems = append(problems, "no test evidence")
	}
	for _, m := range impl {
		if p := resolve(root, m[1], false); p != "" {
			problems = append(problems, p)
		}
	}
	for _, m := range tests {
		if p := resolve(root, m[1], true); p != "" {
			problems = append(problems, p)
		}
	}
	return problems
}

// resolve checks one evidence item; "" when it exists (and, for a test, names a test).
func resolve(root, ref string, test bool) string {
	if target, ok := strings.CutPrefix(ref, "make "); ok {
		mk, err := os.ReadFile(filepath.Join(root, "Makefile")) //nolint:gosec // G304: a fixed repo-relative path
		if err != nil || !regexp.MustCompile(`(?m)^`+regexp.QuoteMeta(target)+`:`).Match(mk) {
			return ref + ": no such Makefile target"
		}
		return ""
	}
	p, name, _ := strings.Cut(ref, ":")
	clean := path.Clean(p)
	if path.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, "../") {
		return p + ": outside the repository"
	}
	full := filepath.Join(root, filepath.FromSlash(clean))
	if _, err := os.Stat(full); err != nil {
		return p + ": no such file"
	}
	if name != "" {
		body, err := os.ReadFile(full) //nolint:gosec // G304: inside the repository (checked above)
		if err != nil || !regexp.MustCompile(`\b`+regexp.QuoteMeta(name)+`\b`).Match(body) {
			return name + " not found in " + p
		}
		return ""
	}
	if test && !isTestPath(clean) {
		return p + ": not a test (name a test file, path:TestName or make <target>)"
	}
	return ""
}

// isTestPath reports whether a path is a test file or a test directory by the repository's
// conventions (Go, pytest, Vitest, Playwright, promtool and the eval suite).
func isTestPath(p string) bool {
	base := path.Base(p)
	return strings.Contains(base, "_test.") || strings.HasPrefix(base, "test_") ||
		strings.Contains(base, ".test.") || strings.Contains(base, ".spec.") ||
		strings.HasPrefix(p, "test/") || strings.Contains(p, "/tests/") || strings.HasSuffix(p, "/tests") ||
		strings.Contains(p, "/eval/")
}

// render returns docs/traceability.md for the requirements, their tasks and their evidence.
func render(reqs []requirement, tasks map[string]string, rows map[string]evidence) string {
	done, partial, optional := 0, 0, 0
	for _, r := range reqs {
		switch s := rows[r.ID].Status; {
		case s == statusDone:
			done++
		case strings.HasPrefix(s, statusDone):
			partial++
		case s == statusOptionalOut:
			optional++
		}
	}
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "**%d requirements:** %d done, %d done with an optional part not done, %d optional and not done.\n\n",
		len(reqs), done, partial, optional)
	b.WriteString("| ID | Requirement | Org | Tasks | Status | Implementation | Tests |\n|---|---|---|---|---|---|---|\n")
	for _, r := range reqs {
		e := rows[r.ID]
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s |\n", r.ID, short(r.Text), r.Org, tasks[r.ID], e.Status, e.Impl, e.Tests)
	}
	return b.String()
}

// short is the requirement's first sentence, at most 100 characters.
func short(text string) string {
	if i := strings.Index(text, ". "); i >= 0 {
		text = text[:i+1]
	}
	if r := []rune(text); len(r) > 100 {
		text = strings.TrimSpace(string(r[:99]))
		if strings.Count(text, "`")%2 == 1 { // cut inside a code span: close it
			text += "`"
		}
		return text + "…"
	}
	return text
}

const header = `# Requirements traceability

Every requirement of the [master spec](../implementation/00_MASTER_PROJECT_SPEC.md) (§5 and §5.8),
the tasks that cover it ([00B](../implementation/00B_IMPLEMENTATION_INDEX.md)), the code that
implements it and the tests that prove it. Task 10.01; the release's summary is the
[final completion report](final-completion-report.md).

` + "`make traceability-check`" + ` (also ` + "`go test ./scripts/ci/`" + `, so CI runs it) fails when a requirement has
no row, the generated columns (ID, Requirement, Org, Tasks) are stale, a Done row lacks
implementation or test evidence, or an evidence item does not exist: each is a path, a
` + "`path:Name`" + ` whose file contains that test, or a ` + "`make`" + ` target. ` + "`make traceability`" + ` regenerates the
file and keeps the hand-written columns (Status, Implementation, Tests). Org is the spec's: E
engineering, A acceptance, **O** optional (spec §15). Requirement texts are shortened; the spec has
them whole, with their acceptance criteria.

`
