package logaudit

import (
	"strings"
	"testing"
)

const (
	secret = "ff_fake_FAKEFAKE0000" //nolint:gosec // G101: a fake seeded secret
	trace  = "0af7651916cd43dd8448eb211c80319c"
	span   = "b7ad6b7169203331"
)

func audit(t *testing.T, spans func(string, string) bool, lines ...string) Report {
	t.Helper()
	a, err := New([]string{secret})
	if err != nil {
		t.Fatal(err)
	}
	a.Spans = spans
	return a.Audit(strings.NewReader(strings.Join(lines, "\n") + "\n"))
}

func TestAudit_ValidLinesFromBothRuntimes(t *testing.T) {
	r := audit(t, nil,
		"=== e2e: start api at 2026-12-12T12:00:00Z", // the harness's marker line
		"",
		`{"ts":"2026-12-12T12:47:54.639-06:00","level":"INFO","msg":"http request","service":"flowforge-api","version":"dev","request_id":"req_1","method":"GET","route":"/api/v1/runs","status":200}`,
		`{"ts":"2026-12-12T12:47:54.639-06:00","level":"WARN","msg":"poll failed","service":"flowforge-worker","worker_id":"w-1","err":"unavailable"}`,
		`{"ts":"2026-12-12T18:47:54.639123+00:00","level":"info","msg":"http request","service":"aiops","logger":"aiops.api","request_id":null,"trace_id":"`+trace+`","span_id":"`+span+`","method":"GET"}`,
		`{"ts":"2026-12-12T18:47:54+00:00","level":"warning","msg":"starting","service":"aiops","request_id":null}`,
	)
	if len(r.Problems) != 0 || r.Lines != 4 {
		t.Fatalf("lines %d, problems %v", r.Lines, r.Problems)
	}
}

func TestAudit_Findings(t *testing.T) {
	known := func(tr, sp string) bool { return tr == trace && sp == span }
	cases := map[string]struct{ line, want string }{
		"not JSON":           {`INFO:     Started server process [1]`, "not a JSON object"},
		"text logger":        {`ts=2026-12-12T12:00:00Z level=INFO msg=starting service=flowforge-raft`, "not a JSON object"},
		"no msg":             {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","service":"flowforge-api"}`, "msg"},
		"no ts":              {`{"level":"INFO","msg":"x","service":"flowforge-api"}`, "ts"},
		"bad ts":             {`{"ts":"yesterday","level":"INFO","msg":"x","service":"flowforge-api"}`, "date-time"},
		"bad level":          {`{"ts":"2026-12-12T12:00:00Z","level":"LOUD","msg":"x","service":"flowforge-api"}`, "level"},
		"unknown service":    {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"x","service":"api"}`, "service"},
		"uncorrelated req":   {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"http request","service":"flowforge-api","method":"GET"}`, "trace_id"},
		"null request id":    {`{"ts":"2026-12-12T12:00:00Z","level":"info","msg":"http request","service":"aiops","request_id":null,"method":"GET"}`, "trace_id"},
		"trace without span": {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"x","service":"flowforge-api","trace_id":"` + trace + `"}`, "span_id"},
		"bad trace id":       {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"x","service":"flowforge-api","trace_id":"xyz","span_id":"` + span + `"}`, "trace_id"},
		"unknown span":       {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"x","service":"flowforge-api","trace_id":"` + trace + `","span_id":"0000000000000001"}`, "no exported span"},
		"secret in JSON":     {`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"auth failed for ` + secret + `","service":"flowforge-api"}`, "seeded secret 1"},
		"secret in text":     {`panic: bad key ` + secret, "seeded secret 1"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := audit(t, known, c.line)
			if len(r.Problems) == 0 {
				t.Fatalf("no problem for %s", c.line)
			}
			if got := strings.Join(r.Problems, "; "); !strings.Contains(got, c.want) || !strings.HasPrefix(got, "line 1: ") {
				t.Fatalf("problems %q, want one about %q", got, c.want)
			}
			for _, p := range r.Problems {
				if strings.Contains(p, secret) {
					t.Fatalf("a problem repeats the secret: %q", p)
				}
			}
		})
	}
}

func TestAudit_KnownSpanPasses(t *testing.T) {
	r := audit(t, func(tr, sp string) bool { return tr == trace && sp == span },
		`{"ts":"2026-12-12T12:00:00Z","level":"INFO","msg":"x","service":"flowforge-api","trace_id":"`+trace+`","span_id":"`+span+`"}`)
	if len(r.Problems) != 0 {
		t.Fatal(r.Problems)
	}
}
