package dashboards

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// runbookSections are the sections every runbook has, in this order (09.05 §4).
var runbookSections = []string{"Symptoms", "Impact", "Diagnosis", "Mitigation", "Verification", "Escalation", "Related alerts"}

// TestRunbooks_Complete (09.05 §8, the runbook completeness lint): at least 9 runbooks, each
// with the sections above in order, and its "Related alerts" section names exactly the alerts
// whose runbook_url points at it (or says "None." when none does).
func TestRunbooks_Complete(t *testing.T) {
	t.Parallel()
	pointing := map[string][]string{} // runbook file → alerts linking to it
	for _, r := range loadAlerts(t) {
		if p := runbookPath(r.Annotations["runbook_url"]); p != "" {
			pointing[p] = append(pointing[p], r.Alert)
		}
	}
	files, err := filepath.Glob(filepath.Join(runbookDir, "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, f := range files {
		name := filepath.Base(f)
		if name == "README.md" {
			continue
		}
		n++
		raw, err := os.ReadFile(f) //nolint:gosec // G304: files under docs/runbooks
		if err != nil {
			t.Fatal(err)
		}
		if msg := checkRunbook(string(raw), pointing[name]); msg != "" {
			t.Errorf("%s: %s", name, msg)
		}
	}
	if n < 9 {
		t.Errorf("%d runbooks, want at least 9", n)
	}
}

// checkRunbook returns what is wrong with one runbook ("" when nothing is), given the alerts
// whose runbook_url points at it.
func checkRunbook(doc string, alerts []string) string {
	var got []string
	for _, m := range regexp.MustCompile(`(?m)^## (.+)$`).FindAllStringSubmatch(doc, -1) {
		if slices.Contains(runbookSections, m[1]) {
			got = append(got, m[1])
		}
	}
	if !slices.Equal(got, runbookSections) {
		return "sections " + strings.Join(got, ", ") + "; want " + strings.Join(runbookSections, ", ") + " in that order"
	}
	related := doc[strings.Index(doc, "\n## Related alerts\n")+len("\n## Related alerts\n"):]
	if i := strings.Index(related, "\n## "); i >= 0 {
		related = related[:i]
	}
	var names []string
	for _, m := range regexp.MustCompile(`\*\*([A-Z][A-Za-z]+)\*\*`).FindAllStringSubmatch(related, -1) {
		names = append(names, m[1])
	}
	want := slices.Clone(alerts)
	slices.Sort(names)
	slices.Sort(want)
	switch {
	case !slices.Equal(names, want):
		return "Related alerts names [" + strings.Join(names, " ") + "]; want the alerts whose runbook_url points here: [" + strings.Join(want, " ") + "]"
	case len(want) == 0 && !strings.Contains(related, "None."):
		return `no alert points here, so its Related alerts section must say "None."`
	}
	return ""
}

// TestCheckRunbook pins the lint itself on small documents.
func TestCheckRunbook(t *testing.T) {
	t.Parallel()
	body := func(related string) string {
		var b strings.Builder
		for _, s := range runbookSections[:6] {
			b.WriteString("## " + s + "\n\ntext\n\n")
		}
		return b.String() + "## Related alerts\n\n" + related + "\n"
	}
	for _, c := range []struct {
		name, doc string
		alerts    []string
		ok        bool
	}{
		{"complete", body("- **DLQRateHigh** (ticket)"), []string{"DLQRateHigh"}, true},
		{"none", body("None."), nil, true},
		{"missing alert", body("None."), []string{"DLQRateHigh"}, false},
		{"extra alert", body("- **DLQRateHigh**\n- **ServiceDown**"), []string{"DLQRateHigh"}, false},
		{"missing section", strings.Replace(body("None."), "## Impact\n", "## Effect\n", 1), nil, false},
		{"wrong order", "## Impact\n" + body("None."), nil, false},
	} {
		if got := checkRunbook(c.doc, c.alerts); (got == "") != c.ok {
			t.Errorf("%s: checkRunbook = %q, want ok=%v", c.name, got, c.ok)
		}
	}
}
