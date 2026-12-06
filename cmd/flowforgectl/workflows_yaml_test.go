package main

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/daishakpatel/flowforge/internal/dag"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// TestWorkflowsCreate_SendsYAMLAsJSON (05.10): a .yaml definition is sent to the API as the JSON
// definition it encodes, and the repository's workflows/*.yaml are valid definitions.
func TestWorkflowsCreate_SendsYAMLAsJSON(t *testing.T) {
	t.Parallel()
	f := newFakeAPI(t, map[string]http.HandlerFunc{
		"POST /api/v1/workflows": jsonReply(201, `{"id":"wf_1","name":"market-data-hourly","version":1}`),
	})
	for _, file := range []string{"market-data-hourly.yaml", "market-data-demo.yaml"} {
		code, _, stderr := f.run(t, "workflows", "create", "-f", filepath.Join("..", "..", "workflows", file))
		if code != 0 {
			t.Fatalf("%s: exit %d: %s", file, code, stderr)
		}
		f.mu.Lock()
		body := f.reqs[len(f.reqs)-1].body
		f.mu.Unlock()
		def, err := model.Decode([]byte(body))
		if err != nil {
			t.Fatalf("%s sent %s: %v", file, body, err)
		}
		def.Version = 1 // the API assigns the version on create
		if issues := dag.Validate(def); len(issues) > 0 {
			t.Errorf("%s is not a valid definition: %+v", file, issues)
		}
	}
	bad := filepath.Join(t.TempDir(), "bad.yml")
	if err := os.WriteFile(bad, []byte("name: [unclosed"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, _ := f.run(t, "workflows", "create", "-f", bad); code == 0 {
		t.Error("malformed YAML was sent")
	}
}
