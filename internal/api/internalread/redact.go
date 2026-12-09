package internalread

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/daishakpatel/flowforge/internal/logging"
)

const masked = "***"

// sensitiveKey names object keys whose whole value is masked, whatever it holds.
var sensitiveKey = regexp.MustCompile(`(?i)(password|passwd|secret|token|api[_-]?key|authorization|dsn)`)

// Redactor masks secrets in internal API responses: logging.Redact's patterns, any value
// under a sensitive key, and the configured extra patterns (FF_AI_READ_REDACT_PATTERNS).
type Redactor struct {
	extra []*regexp.Regexp
}

// NewRedactor compiles the extra patterns; an invalid one is an error (a startup failure).
func NewRedactor(patterns []string) (*Redactor, error) {
	r := &Redactor{}
	for _, p := range patterns {
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("redact pattern %q: %w", p, err)
		}
		r.extra = append(r.extra, re)
	}
	return r, nil
}

// JSON marshals v with every string value redacted. It works on decoded values rather than
// on the JSON text, so masking can never break the document's structure.
func (r *Redactor) JSON(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // numbers pass through exactly as written
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	return json.Marshal(r.walk(doc))
}

// String redacts one piece of text.
func (r *Redactor) String(s string) string {
	s = logging.Redact(s)
	for _, re := range r.extra {
		s = re.ReplaceAllString(s, masked)
	}
	return s
}

func (r *Redactor) walk(v any) any {
	switch x := v.(type) {
	case string:
		return r.String(x)
	case []any:
		for i := range x {
			x[i] = r.walk(x[i])
		}
	case map[string]any:
		for k, e := range x {
			if sensitiveKey.MatchString(k) {
				x[k] = masked
			} else {
				x[k] = r.walk(e)
			}
		}
	}
	return v
}
