// Package logaudit checks what FlowForge processes log (task 08.03): every line is a JSON object
// valid against schemas/logs/log-line.schema.json, no seeded secret appears anywhere (in any form
// of line), and a line's trace_id/span_id name a span that was really exported. The e2e test
// TestLogAudit (make log-audit) runs it over a whole platform; scripts/ci/check-logs over any log.
package logaudit

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/daishakpatel/flowforge/schemas"
)

const schemaID = "https://flowforge.dev/schemas/logs/log-line.schema.json"

// Auditor checks logs. Secrets are values seeded into the system that no log may contain; Spans,
// when set, says whether a (trace id, span id) pair was exported.
type Auditor struct {
	Secrets []string
	Spans   func(traceID, spanID string) bool
	schema  *jsonschema.Schema
}

// Report is one log's result: how many JSON lines it had and what is wrong, one entry per finding
// ("line N: ..."). A finding never repeats a secret.
type Report struct {
	Lines    int
	Problems []string
}

// New compiles the embedded log-line schema (format date-time asserted).
func New(secrets []string) (*Auditor, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schemas.LogLine))
	if err != nil {
		return nil, fmt.Errorf("parse log-line schema: %w", err)
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	if err := c.AddResource(schemaID, doc); err != nil {
		return nil, fmt.Errorf("add log-line schema: %w", err)
	}
	s, err := c.Compile(schemaID)
	if err != nil {
		return nil, fmt.Errorf("compile log-line schema: %w", err)
	}
	return &Auditor{Secrets: secrets, schema: s}, nil
}

// Audit reads one log. Blank lines and the e2e harness's "=== " marker lines are skipped.
func (a *Auditor) Audit(r io.Reader) Report {
	var rep Report
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "=== ") {
			continue
		}
		bad := func(format string, args ...any) {
			rep.Problems = append(rep.Problems, fmt.Sprintf("line %d: ", n)+fmt.Sprintf(format, args...))
		}
		for i, s := range a.Secrets {
			if s != "" && strings.Contains(line, s) {
				bad("seeded secret %d present", i+1)
			}
		}
		v, err := jsonschema.UnmarshalJSON(strings.NewReader(line))
		obj, ok := v.(map[string]any)
		if err != nil || !ok {
			bad("not a JSON object: %.60q", redact(line, a.Secrets))
			continue
		}
		rep.Lines++
		if err := a.schema.Validate(obj); err != nil {
			bad("%s", redact(oneLine(err), a.Secrets))
			continue
		}
		if tr, ok := obj["trace_id"].(string); ok && a.Spans != nil {
			if sp, _ := obj["span_id"].(string); !a.Spans(tr, sp) {
				bad("trace_id %s span_id %s: no exported span has them", tr, sp)
			}
		}
	}
	if err := sc.Err(); err != nil {
		rep.Problems = append(rep.Problems, "read: "+err.Error())
	}
	return rep
}

// oneLine flattens a schema error's tree ("at '/x': ...") onto one line.
func oneLine(err error) string {
	return strings.Join(strings.Fields(strings.ReplaceAll(err.Error(), "\n", " ")), " ")
}

func redact(s string, secrets []string) string {
	for _, v := range secrets {
		if v != "" {
			s = strings.ReplaceAll(s, v, "[seeded secret]")
		}
	}
	return s
}
