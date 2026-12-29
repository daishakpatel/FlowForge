package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// TestConfigReference_UpToDate is the config reference drift check: docs/operations.md's
// generated section is what the internal/config structs give.
func TestConfigReference_UpToDate(t *testing.T) {
	t.Parallel()
	if err := sectionCmd("../../docs/operations.md", "config", configTable, true); err != nil {
		t.Fatal(err)
	}
	table, err := configTable()
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"`FF_PG_DSN` | dev value (secret)", "`FF_WORKER_SHUTDOWN_POLICY` | `drain` | `oneof=drain abandon` | worker", "`FF_PPROF_ENABLED`"} {
		if !strings.Contains(table, v) {
			t.Errorf("config table has no %q", v)
		}
	}
}

// TestMetricsReference_UpToDate: the metrics table in observability.md is the catalogue's.
func TestMetricsReference_UpToDate(t *testing.T) {
	t.Parallel()
	body := metricsTable("../../metrics/catalogue.yaml")
	if err := sectionCmd("../../docs/architecture/observability.md", "metrics", body, true); err != nil {
		t.Fatal(err)
	}
	table, err := body()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(table, "| `flowforge_ai_investigations_total` | counter | `outcome` | aiops |") {
		t.Errorf("metrics table lacks the expected row:\n%s", table[:min(len(table), 400)])
	}
}

// TestReplaceSection: a generator rewrites only its own section and fails without its markers.
func TestReplaceSection(t *testing.T) {
	t.Parallel()
	doc := "a\n" + beginMarker("x") + "\nold\n" + endMarker + "\nb\n" + beginMarker("y") + "\nkeep\n" + endMarker + "\n"
	got, err := replaceSection(doc, "x", "new\n")
	if err != nil {
		t.Fatal(err)
	}
	if want := "a\n" + beginMarker("x") + "\nnew\n" + endMarker + "\nb\n" + beginMarker("y") + "\nkeep\n" + endMarker + "\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if _, err := replaceSection("no markers", "x", ""); err == nil {
		t.Error("missing markers: want an error")
	}
}

// TestADRIndex_InSync: every ADR of 00A is in the architecture overview's index, with its title.
func TestADRIndex_InSync(t *testing.T) {
	t.Parallel()
	adrs, err := os.ReadFile("../../implementation/00A_ARCHITECTURE_DECISIONS.md")
	if err != nil {
		t.Fatal(err)
	}
	overview, err := os.ReadFile("../../docs/architecture/overview.md")
	if err != nil {
		t.Fatal(err)
	}
	heads := regexp.MustCompile(`(?m)^## (ADR-\d{3}) — (.+)$`).FindAllStringSubmatch(string(adrs), -1)
	if len(heads) < 21 {
		t.Fatalf("found %d ADR headings in 00A, want at least 21", len(heads))
	}
	for _, h := range heads {
		if !strings.Contains(string(overview), "| "+h[1]+" | "+h[2]+" |") {
			t.Errorf("overview.md's ADR index lacks the row | %s | %s |", h[1], h[2])
		}
	}
}

// TestRenderGRPC pins the renderer on a small descriptor: services, streaming, comments, nested
// messages and enums.
func TestRenderGRPC(t *testing.T) {
	t.Parallel()
	s := proto.String
	file := &descriptorpb.FileDescriptorProto{
		Name: s("x/v1/x.proto"), Package: s("x.v1"),
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: s("Things"),
			Method: []*descriptorpb.MethodDescriptorProto{
				{Name: s("Get"), InputType: s(".x.v1.GetRequest"), OutputType: s(".x.v1.Thing")},
				{Name: s("Watch"), InputType: s(".x.v1.GetRequest"), OutputType: s(".x.v1.Thing"), ServerStreaming: proto.Bool(true)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: s("Thing"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: s("id"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
				{Name: s("tags"), Number: proto.Int32(2), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()},
			},
			NestedType: []*descriptorpb.DescriptorProto{{Name: s("Part")}},
			EnumType:   []*descriptorpb.EnumDescriptorProto{{Name: s("Kind"), Value: []*descriptorpb.EnumValueDescriptorProto{{Name: s("KIND_A"), Number: proto.Int32(1)}}}},
		}},
		SourceCodeInfo: &descriptorpb.SourceCodeInfo{Location: []*descriptorpb.SourceCodeInfo_Location{
			{Path: []int32{6, 0}, LeadingComments: s(" Things serves things.\n")},
			{Path: []int32{6, 0, 2, 1}, LeadingComments: s(" Watch streams\n changes.\n")},
			{Path: []int32{4, 0, 2, 0}, TrailingComments: s(" the id | key\n")},
		}},
	}
	got := renderGRPC(&descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{file}})
	for _, want := range []string{
		"## `x/v1/x.proto`",
		"### service `Things`\n\nThings serves things.\n",
		"| `Get` | `GetRequest` | `Thing` |  |",
		"| `Watch` | `GetRequest` | stream `Thing` | Watch streams changes. |",
		"| `id` | 1 | `string` | the id \\| key |",
		"| `tags` | 2 | `repeated string` |  |",
		"### message `Thing.Part`",
		"### enum `Thing.Kind`",
		"| `KIND_A` | 1 |  |",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("rendered reference lacks %q:\n%s", want, got)
		}
	}
}

// TestDocs_MakeTargetsExist: every `make <target>` a reader is told to run, in an inline code span
// or a fenced block of README.md or docs/ (implementation reports excepted: they are history),
// names a Makefile target. A target glob such as `make ai-*` is skipped.
func TestDocs_MakeTargetsExist(t *testing.T) {
	t.Parallel()
	mk, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^([a-zA-Z0-9_.-]+):`).FindAllStringSubmatch(string(mk), -1) {
		targets[m[1]] = true
	}
	files := []string{"../../README.md"}
	err = filepath.WalkDir("../../docs", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || filepath.Ext(path) != ".md" || strings.Contains(path, "implementation-reports") {
			return err
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	inline := regexp.MustCompile("`make ((?:[a-z][a-z0-9-]*\\*? ?)+)")
	fenced := regexp.MustCompile(`(?:^|[;&|$]\s*)make\s+((?:[a-z][a-z0-9-]*\*?\s*)+)`)
	for _, f := range files {
		raw, err := os.ReadFile(f) //nolint:gosec // G304: files under the repository's docs/
		if err != nil {
			t.Fatal(err)
		}
		inFence := false
		for n, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "```") {
				inFence = !inFence
				continue
			}
			var cmds [][]string
			if inFence {
				code, _, _ := strings.Cut(line, " #") // a shell comment is prose
				cmds = fenced.FindAllStringSubmatch(strings.TrimSpace(code), -1)
			} else {
				cmds = inline.FindAllStringSubmatch(line, -1)
			}
			for _, c := range cmds {
				for _, target := range strings.Fields(c[1]) {
					if !strings.HasSuffix(target, "*") && !targets[target] {
						t.Errorf("%s:%d: make %s: no such Makefile target", f, n+1, target)
					}
				}
			}
		}
	}
}
