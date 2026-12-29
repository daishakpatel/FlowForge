package main

import (
	"fmt"
	"strings"

	"github.com/daishakpatel/flowforge/internal/obs/catalogue"
)

// metricsTable renders metrics/catalogue.yaml as one row per metric, in catalogue order.
func metricsTable(path string) func() (string, error) {
	return func() (string, error) {
		c, err := catalogue.Load(path)
		if err != nil {
			return "", err
		}
		var b strings.Builder
		b.WriteString("\n| Metric | Type | Labels | Services | Appears when |\n|---|---|---|---|---|\n")
		for _, m := range c.Metrics {
			labels := "none"
			if len(m.Labels) > 0 {
				labels = "`" + strings.Join(m.Labels, "`, `") + "`"
			}
			seen := "—"
			if m.SeenWhen != "" {
				seen = strings.ReplaceAll(m.SeenWhen, "|", `\|`)
			}
			fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s |\n", m.Name, m.Type, labels, strings.Join(m.Services, ", "), seen)
		}
		b.WriteString("\n")
		return b.String(), nil
	}
}
