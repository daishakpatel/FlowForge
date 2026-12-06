package main

import (
	"strings"
	"testing"
)

// TestMarkdownWith_UsesTheSuitesHeader (05.10): another suite's report carries its own title,
// introduction and time-to-recover definition, and none of the Raft suite's.
func TestMarkdownWith_UsesTheSuitesHeader(t *testing.T) {
	t.Parallel()
	md := markdownWith(fold(sample(t)), header{title: "Streaming fault report", about: "By make test-fault-streaming.", ttr: "TTR is convergence."})
	if !strings.HasPrefix(md, "# Streaming fault report\n\nBy make test-fault-streaming.\n\n") || !strings.Contains(md, "TTR is convergence.") ||
		strings.Contains(md, "linearizable") || strings.Contains(md, "Raft fault report") || strings.Contains(md, "test-fault-raft") {
		t.Errorf("report:\n%s", md)
	}
}
