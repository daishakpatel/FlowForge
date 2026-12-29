package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fixture is a small repository: a spec with three requirements (one optional), the 00B map,
// a Makefile, an implementation file, its test and a complete traceability map.
func fixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	files := map[string]string{
		specPath: "### 5.1 Engine\n\n| ID | Requirement | Org | Acceptance |\n|---|---|---|---|\n" +
			"| FR-WF-01 | Definitions are created and versioned. More text here. | E | 409 on reuse. |\n" +
			"| FR-WF-02 | DAG validation rejects cycles. | E | Unit tests. |\n" +
			"| NFR-DEP-03 | Kubernetes manifests (Kustomize). | **O** | Dry run. |\n" +
			"\nMentions of FR-WF-01 in prose are not definitions.\n",
		indexPath:                          "| Requirement | Covered by tasks |\n|---|---|\n| FR-WF-01 | 02.04 |\n| FR-WF-02 | 02.02 |\n| NFR-DEP-03 | 09.06 |\n",
		"Makefile":                         "test-e2e: ## e2e\n\tgo test ./test/e2e\n",
		"internal/dag/validate.go":         "package dag\n",
		"internal/dag/validate_test.go":    "package dag\n\nfunc TestValidate_Cycle(t *testing.T) {}\n",
		"internal/api/definitions.go":      "package api\n",
		"internal/api/definitions_test.go": "package api\n\nfunc TestDefinitions_Conflict(t *testing.T) {}\n",
	}
	for p, body := range files {
		writeFile(t, root, p, body)
	}
	rows := map[string]evidence{
		"FR-WF-01":   {Status: "Done", Impl: "`internal/api/definitions.go`", Tests: "`internal/api/definitions_test.go:TestDefinitions_Conflict`, `make test-e2e`"},
		"FR-WF-02":   {Status: "Done", Impl: "`internal/dag/validate.go`", Tests: "`internal/dag/validate_test.go:TestValidate_Cycle`"},
		"NFR-DEP-03": {Status: "Not done (optional)"},
	}
	setMap(t, root, rows)
	return root
}

func writeFile(t *testing.T, root, p, body string) {
	t.Helper()
	full := filepath.Join(root, p)
	if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(body), 0o600); err != nil { //nolint:gosec // G703: under the test's own TempDir
		t.Fatal(err)
	}
}

// setMap writes docs/traceability.md as -write would render it from rows.
func setMap(t *testing.T, root string, rows map[string]evidence) {
	t.Helper()
	in, err := load(root)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, mapPath, render(in.reqs, in.tasks, rows))
}

func problems(t *testing.T, root string) string {
	t.Helper()
	ps, err := check(root)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(ps, "\n")
}

func TestCheck_CompleteMapPasses(t *testing.T) {
	if got := problems(t, fixture(t)); got != "" {
		t.Fatalf("problems on a complete map:\n%s", got)
	}
}

func TestCheck_RemovedMappingFails(t *testing.T) {
	root := fixture(t)
	body, err := os.ReadFile(filepath.Join(root, mapPath)) //nolint:gosec // G304: under the test\'s own TempDir
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for _, l := range strings.Split(string(body), "\n") {
		if !strings.HasPrefix(l, "| FR-WF-02 |") {
			kept = append(kept, l)
		}
	}
	writeFile(t, root, mapPath, strings.Join(kept, "\n"))
	if got := problems(t, root); !strings.Contains(got, "FR-WF-02: not in docs/traceability.md") {
		t.Fatalf("a requirement without a row must fail, got:\n%s", got)
	}
}

func TestCheck_UnresolvedEvidenceFails(t *testing.T) {
	for _, tc := range []struct{ name, impl, tests, want string }{
		{"missing file", "`internal/dag/gone.go`", "`internal/dag/validate_test.go:TestValidate_Cycle`", "internal/dag/gone.go: no such file"},
		{"unknown test name", "`internal/dag/validate.go`", "`internal/dag/validate_test.go:TestValidate_Gone`", "TestValidate_Gone not found in internal/dag/validate_test.go"},
		{"unknown make target", "`internal/dag/validate.go`", "`make test-gone`", "make test-gone: no such Makefile target"},
		{"a test cell naming no test", "`internal/dag/validate.go`", "`internal/dag/validate.go`", "internal/dag/validate.go: not a test"},
		{"path outside the repository", "`../outside.go`", "`internal/dag/validate_test.go:TestValidate_Cycle`", "../outside.go: outside the repository"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fixture(t)
			setMap(t, root, map[string]evidence{
				"FR-WF-01":   {Status: "Done", Impl: "`internal/api/definitions.go`", Tests: "`internal/api/definitions_test.go:TestDefinitions_Conflict`"},
				"FR-WF-02":   {Status: "Done", Impl: tc.impl, Tests: tc.tests},
				"NFR-DEP-03": {Status: "Not done (optional)"},
			})
			if got := problems(t, root); !strings.Contains(got, "FR-WF-02: "+tc.want) {
				t.Fatalf("want %q, got:\n%s", tc.want, got)
			}
		})
	}
}

func TestCheck_RequiresImplementationAndTestEvidence(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  evidence
		want string
	}{
		{"no implementation", evidence{Status: "Done", Tests: "`internal/dag/validate_test.go:TestValidate_Cycle`"}, "no implementation evidence"},
		{"no test", evidence{Status: "Done", Impl: "`internal/dag/validate.go`"}, "no test evidence"},
		{"no status", evidence{Impl: "`internal/dag/validate.go`", Tests: "`internal/dag/validate_test.go:TestValidate_Cycle`"}, `status "" is not Done`},
		{"required marked optional", evidence{Status: "Not done (optional)"}, "only an optional (O) requirement may be Not done"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := fixture(t)
			setMap(t, root, map[string]evidence{
				"FR-WF-01":   {Status: "Done", Impl: "`internal/api/definitions.go`", Tests: "`internal/api/definitions_test.go:TestDefinitions_Conflict`"},
				"FR-WF-02":   tc.row,
				"NFR-DEP-03": {Status: "Not done (optional)"},
			})
			if got := problems(t, root); !strings.Contains(got, "FR-WF-02: "+tc.want) {
				t.Fatalf("want %q, got:\n%s", tc.want, got)
			}
		})
	}
}

func TestCheck_StaleGeneratedColumnsFail(t *testing.T) {
	root := fixture(t)
	writeFile(t, root, indexPath, "| Requirement | Covered by tasks |\n|---|---|\n| FR-WF-01 | 02.04, 03.01 |\n| FR-WF-02 | 02.02 |\n| NFR-DEP-03 | 09.06 |\n")
	if got := problems(t, root); !strings.Contains(got, "out of date: run make traceability") {
		t.Fatalf("a changed task map must make the file stale, got:\n%s", got)
	}
}

func TestCheck_RowForUnknownRequirementFails(t *testing.T) {
	root := fixture(t)
	body, err := os.ReadFile(filepath.Join(root, mapPath)) //nolint:gosec // G304: under the test\'s own TempDir
	if err != nil {
		t.Fatal(err)
	}
	extra := "| FR-WF-99 | Gone. | E | 02.02 | Done | `internal/dag/validate.go` | `internal/dag/validate_test.go:TestValidate_Cycle` |\n"
	writeFile(t, root, mapPath, strings.Replace(string(body), "| NFR-DEP-03 |", extra+"| NFR-DEP-03 |", 1))
	if got := problems(t, root); !strings.Contains(got, "FR-WF-99: not a requirement of the master spec") {
		t.Fatalf("a row the spec does not define must fail, got:\n%s", got)
	}
}

func TestWrite_KeepsEvidenceAndAddsNewRequirements(t *testing.T) {
	root := fixture(t)
	spec, err := os.ReadFile(filepath.Join(root, specPath)) //nolint:gosec // G304: under the test\'s own TempDir
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, specPath, strings.Replace(string(spec), "| NFR-DEP-03 |", "| FR-WF-03 | Runs start. | E | x |\n| NFR-DEP-03 |", 1))
	if err := write(root); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(root, mapPath)) //nolint:gosec // G304: under the test\'s own TempDir
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), "`internal/dag/validate_test.go:TestValidate_Cycle`") {
		t.Fatalf("write dropped the hand-written evidence:\n%s", body)
	}
	got := problems(t, root)
	if !strings.Contains(got, "FR-WF-03: status \"\" is not Done") || strings.Contains(got, "out of date") {
		t.Fatalf("the new requirement must get an empty row to fill in, got:\n%s", got)
	}
}

// TestRepository_TraceabilityComplete is the gate itself (NFR-TEST-01, 10.01): every requirement of
// the master spec has implementation and test evidence that exists in this repository.
func TestRepository_TraceabilityComplete(t *testing.T) {
	if got := problems(t, filepath.Join("..", "..")); got != "" {
		t.Fatalf("docs/traceability.md (make traceability-check):\n%s", got)
	}
}
