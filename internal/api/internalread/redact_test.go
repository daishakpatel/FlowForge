package internalread

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactor_MasksSecretsInEveryStringAndUnderSensitiveKeys(t *testing.T) {
	t.Parallel()
	r, err := NewRedactor([]string{`acct-[0-9]+`})
	if err != nil {
		t.Fatal(err)
	}
	in := map[string]any{
		"message": "login with password=hunter2 failed",
		"header":  "Authorization: Bearer abc.def-ghi",
		"dsn":     "postgres://u:pw@db:5432/x",
		"note":    `quote " and backslash \ stay valid; owner acct-12345`,
		"fields":  map[string]any{"api_key": "k123", "nested": map[string]any{"token": map[string]any{"x": 1}}},
		"lines":   []any{"token: s3cr3t", "plain"},
		"price":   json.Number("101.250000"),
	}
	out, err := r.JSON(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"hunter2", "abc.def-ghi", "pw@", "k123", `"x"`, "s3cr3t", "acct-12345"} {
		if strings.Contains(string(out), leak) {
			t.Errorf("output leaks %q: %s", leak, out)
		}
	}
	var back map[string]any
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatalf("output is not JSON: %v\n%s", err, out)
	}
	if back["lines"].([]any)[1] != "plain" || !strings.Contains(back["note"].(string), `quote " and backslash \`) {
		t.Errorf("ordinary text changed: %s", out)
	}
	if !strings.Contains(string(out), `"price":101.250000`) {
		t.Errorf("number not kept exactly: %s", out)
	}
}

func TestNewRedactor_RejectsAnInvalidPattern(t *testing.T) {
	t.Parallel()
	if _, err := NewRedactor([]string{"("}); err == nil {
		t.Error("an invalid pattern was accepted")
	}
}
