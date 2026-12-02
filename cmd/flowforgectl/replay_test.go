package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestCLI_ReplayUsageErrors: a bad replay command line is a usage error (exit 2), found before
// any database or broker is contacted (none is reachable here).
func TestCLI_ReplayUsageErrors(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"replay", "start"},                                               // no mode
		{"replay", "start", "--mode", "offset"},                           // no --from-offset
		{"replay", "start", "--mode", "timestamp", "--from", "yesterday"}, // not RFC 3339
		{"replay", "start", "--mode", "offset", "--from-offset", "0", "--partitions", "a"},
		{"replay", "start", "--mode", "offset", "--from-offset", "0", "--symbols", "acme"},
		{"replay", "status"},             // no id
		{"replay", "cancel", "r1", "r2"}, // two ids
	} {
		var out, errb bytes.Buffer
		env := map[string]string{"FF_MD_PG_DSN": "postgres://nobody@127.0.0.1:1/none", "FF_KAFKA_BROKERS": "127.0.0.1:1"}
		code := run(t.Context(), args, func(k string) string { return env[k] }, &out, &errb)
		if code != 2 || strings.Contains(errb.String(), "unknown command") {
			t.Errorf("%s: exit %d (stderr %q); want 2", strings.Join(args, " "), code, errb.String())
		}
	}
}
