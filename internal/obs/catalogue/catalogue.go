// Package catalogue checks exported metrics against metrics/catalogue.yaml (task 08.02), the
// single source of every flowforge_* metric's name, type, labels and owning services. Scrapes are
// checked for undeclared metrics, wrong types or labels, forbidden labels and label cardinality;
// dashboards and alert rules are checked against the same names.
package catalogue

import (
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"
)

// Prefix marks the metrics the catalogue governs; runtime metrics (go_*, process_*, python_*) are
// the client libraries' own.
const Prefix = "flowforge_"

// Catalogue is metrics/catalogue.yaml.
type Catalogue struct {
	// ForbiddenLabels may never be a label: ids, users, keys and free text (00C §10.2).
	ForbiddenLabels []string `yaml:"forbidden_labels"`
	// DefaultLabelCap bounds the distinct values a label may have in one scrape; LabelCaps
	// overrides it per label (symbol: the 50-symbol rule of 00E §11.1, plus "all").
	DefaultLabelCap int            `yaml:"default_label_cap"`
	LabelCaps       map[string]int `yaml:"label_caps"`
	// External names the metrics of exporters and other sources that dashboards may use.
	External []string `yaml:"external_metrics"`
	Metrics  []Metric `yaml:"metrics"`

	byName map[string]*Metric
}

// Metric is one catalogue entry.
type Metric struct {
	Name     string   `yaml:"name"`
	Type     string   `yaml:"type"` // counter, gauge or histogram
	Labels   []string `yaml:"labels"`
	Services []string `yaml:"services"`
	Help     string   `yaml:"help"`
	// SeenWhen, when set, says what makes the metric appear: a labelled vector is exported only
	// once a value is observed, so its absence from a scrape is not an error.
	SeenWhen string `yaml:"seen_when"`
}

var types = map[string]dto.MetricType{
	"counter": dto.MetricType_COUNTER, "gauge": dto.MetricType_GAUGE, "histogram": dto.MetricType_HISTOGRAM,
}

// Load reads and validates a catalogue.
func Load(path string) (*Catalogue, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // a repository file chosen by the caller
	if err != nil {
		return nil, err
	}
	var c Catalogue
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c.byName = make(map[string]*Metric, len(c.Metrics))
	var errs []error
	for i := range c.Metrics {
		m := &c.Metrics[i]
		_, known := types[m.Type]
		switch {
		case c.byName[m.Name] != nil:
			errs = append(errs, fmt.Errorf("%s: listed twice", m.Name))
		case !strings.HasPrefix(m.Name, Prefix):
			errs = append(errs, fmt.Errorf("%s: not a %s* name", m.Name, Prefix))
		case !known:
			errs = append(errs, fmt.Errorf("%s: unknown type %q", m.Name, m.Type))
		case (m.Type == "counter") != strings.HasSuffix(m.Name, "_total"):
			errs = append(errs, fmt.Errorf("%s: only counters end in _total", m.Name))
		case len(m.Services) == 0:
			errs = append(errs, fmt.Errorf("%s: no owning service", m.Name))
		}
		for _, l := range m.Labels {
			if slices.Contains(c.ForbiddenLabels, l) {
				errs = append(errs, fmt.Errorf("%s: forbidden label %s", m.Name, l))
			}
		}
		c.byName[m.Name] = m
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &c, nil
}

// Parse reads a Prometheus text-format scrape, sorted by name.
func Parse(r io.Reader) ([]*dto.MetricFamily, error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := parser.TextToMetricFamilies(r)
	if err != nil {
		return nil, err
	}
	out := make([]*dto.MetricFamily, 0, len(fams))
	for _, f := range fams {
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetName() < out[j].GetName() })
	return out, nil
}

// Has reports whether name is a catalogue metric or one of a histogram's series
// (_bucket, _sum, _count).
func (c *Catalogue) Has(name string) bool {
	if c.byName[name] != nil {
		return true
	}
	for _, s := range []string{"_bucket", "_sum", "_count"} {
		if m := c.byName[strings.TrimSuffix(name, s)]; m != nil && m.Type == "histogram" && strings.HasSuffix(name, s) {
			return true
		}
	}
	return false
}

// Check returns the problems of one service's scrape: flowforge_* metrics the catalogue lacks or
// lists for other services, wrong types or label sets, forbidden labels (on any metric), and
// labels with more distinct values than their cap.
func (c *Catalogue) Check(service string, fams []*dto.MetricFamily) []string {
	var problems []string
	for _, f := range fams {
		name := f.GetName()
		if !strings.HasPrefix(name, Prefix) {
			continue
		}
		got := labelNames(f)
		forbidden := false
		for _, l := range got {
			if slices.Contains(c.ForbiddenLabels, l) {
				forbidden = true
				problems = append(problems, fmt.Sprintf("%s %s: forbidden label %s", service, name, l))
			}
		}
		m := c.byName[name]
		if m == nil {
			problems = append(problems, fmt.Sprintf("%s %s: not in the catalogue", service, name))
			continue
		}
		if !slices.Contains(m.Services, service) {
			problems = append(problems, fmt.Sprintf("%s %s: not listed for %s (catalogue: %v)", service, name, service, m.Services))
		}
		if f.GetType() != types[m.Type] {
			problems = append(problems, fmt.Sprintf("%s %s: type %s, catalogue %s", service, name, strings.ToLower(f.GetType().String()), m.Type))
		}
		if want := sorted(m.Labels); len(f.GetMetric()) > 0 && !forbidden && !slices.Equal(got, want) {
			problems = append(problems, fmt.Sprintf("%s %s: labels %v, catalogue %v", service, name, got, want))
		}
		for _, l := range got {
			if n, limit := distinct(f, l), c.cap(l); n > limit {
				problems = append(problems, fmt.Sprintf("%s %s: label %s has %d values, over its cap of %d", service, name, l, n, limit))
			}
		}
	}
	return problems
}

// Missing returns "service: name" for each catalogue metric owned by a scraped service but absent
// from its scrape, except those marked seen_when.
func (c *Catalogue) Missing(scrapes map[string][]*dto.MetricFamily) []string {
	var out []string
	for _, m := range c.Metrics {
		if m.SeenWhen != "" {
			continue
		}
		for _, s := range m.Services {
			fams, scraped := scrapes[s]
			if scraped && !slices.ContainsFunc(fams, func(f *dto.MetricFamily) bool { return f.GetName() == m.Name }) {
				out = append(out, s+": "+m.Name)
			}
		}
	}
	sort.Strings(out)
	return out
}

var (
	quoted = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)
	ident  = regexp.MustCompile(`[a-zA-Z_:][a-zA-Z0-9_:]*`)
	// externalPrefixes are the metric families of exporters and client runtimes dashboards use.
	externalPrefixes = []string{"kafka_", "pg_", "process_", "go_", "python_"}
)

// CheckExpr returns the metric names in a PromQL expression that do not exist: flowforge_* names
// not in the catalogue (a typo), flowforge:* names that are not recording rules, and exporter or
// runtime names (up, kafka_*, pg_*, process_*, go_*, python_*) not in external_metrics. Label
// values (quoted strings) are skipped. shortcut: a token scan, not a PromQL parse; Prometheus
// itself checks the syntax in the live smoke check (make obs-smoke).
func (c *Catalogue) CheckExpr(expr string, rules map[string]bool) []string {
	var problems []string
	for _, tok := range ident.FindAllString(quoted.ReplaceAllString(expr, `""`), -1) {
		var known bool
		switch {
		case strings.HasPrefix(tok, Prefix):
			known = c.Has(tok)
		case strings.HasPrefix(tok, "flowforge:"):
			known = rules[tok]
		case tok == "up" || slices.ContainsFunc(externalPrefixes, func(p string) bool { return strings.HasPrefix(tok, p) }):
			known = slices.Contains(c.External, tok)
		default:
			continue // a function, keyword, label name or variable
		}
		if !known {
			problems = append(problems, fmt.Sprintf("unknown metric %s in %q", tok, expr))
		}
	}
	return problems
}

func (c *Catalogue) cap(label string) int {
	if n, ok := c.LabelCaps[label]; ok {
		return n
	}
	if c.DefaultLabelCap > 0 {
		return c.DefaultLabelCap
	}
	return 100
}

// labelNames is the sorted union of a family's label names, without a histogram's le.
func labelNames(f *dto.MetricFamily) []string {
	var names []string
	for _, m := range f.GetMetric() {
		for _, lp := range m.GetLabel() {
			if n := lp.GetName(); n != "le" && !slices.Contains(names, n) {
				names = append(names, n)
			}
		}
	}
	return sorted(names)
}

func distinct(f *dto.MetricFamily, label string) int {
	seen := map[string]bool{}
	for _, m := range f.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == label {
				seen[lp.GetValue()] = true
			}
		}
	}
	return len(seen)
}

func sorted(s []string) []string {
	out := append([]string{}, s...)
	sort.Strings(out)
	return out
}
