package openapi

import (
	"bytes"
	"context"
	"flag"
	"os"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

var update = flag.Bool("update", false, "rewrite internal.v1.yaml from flowforge.v1.yaml")

// TestInternal_IsUpToDate: internal.v1.yaml, the AI tools' contract (task 06.02), is generated
// from flowforge.v1.yaml. Regenerate with go test ./api/openapi -update and review the diff.
func TestInternal_IsUpToDate(t *testing.T) {
	got, err := Internal()
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if err := os.WriteFile("internal.v1.yaml", got, 0o644); err != nil { //nolint:gosec // G306: a committed source file
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile("internal.v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("internal.v1.yaml is out of date with flowforge.v1.yaml: run go test ./api/openapi -update")
	}
}

// TestInternal_HasOnlyTheInternalAPI: a valid document with every /internal/v1 operation of
// the full spec, nothing else, and every component it references.
func TestInternal_HasOnlyTheInternalAPI(t *testing.T) {
	t.Parallel()
	raw, err := Internal()
	if err != nil {
		t.Fatal(err)
	}
	doc, err := openapi3.NewLoader().LoadFromData(raw)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if err := doc.Validate(context.Background()); err != nil {
		t.Fatalf("invalid: %v", err)
	}
	full, err := openapi3.NewLoader().LoadFromData(Spec)
	if err != nil {
		t.Fatal(err)
	}
	want := 0
	for p := range full.Paths.Map() {
		if strings.HasPrefix(p, "/internal/v1/") {
			want++
			if doc.Paths.Find(p) == nil {
				t.Errorf("missing %s", p)
			}
		}
	}
	if doc.Paths.Len() != want || want < 18 {
		t.Errorf("%d paths, want the %d internal ones", doc.Paths.Len(), want)
	}
	if doc.Components.Schemas["CreateAPIKeyRequest"] != nil || doc.Components.Schemas["InternalFact"] == nil {
		t.Error("components are not exactly the ones the internal paths use")
	}
}
