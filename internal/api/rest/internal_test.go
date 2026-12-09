package rest

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/api/internalread"
	"github.com/daishakpatel/flowforge/internal/clock"
)

// Redaction applies to the data, never to the envelope: an operator's pattern must not break
// evidence refs, cursors or timestamps (found in the 06.02 review).
func TestWriteFact_RedactsOnlyTheData(t *testing.T) {
	t.Parallel()
	red, err := internalread.NewRedactor([]string{`[0-9]{6,}`})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 8, 10, 11, 12, 123456789, time.UTC)
	h := &handlers{red: red, clock: clock.NewFake(now)}
	ref := internalread.EventRef("run_1", 1234567)
	data := map[string]string{"note": "account 12345678"}

	rec := httptest.NewRecorder()
	h.writeFact(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/", nil), ref, internalread.SourcePostgres, data)
	var fact struct {
		Data        map[string]string `json:"data"`
		EvidenceRef string            `json:"evidence_ref"`
		FetchedAt   string            `json:"fetched_at"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &fact); err != nil {
		t.Fatal(err)
	}
	if fact.EvidenceRef != ref.String() || fact.FetchedAt != "2026-12-08T10:11:12.123456789Z" || fact.Data["note"] != "account ***" {
		t.Errorf("fact = %+v", fact)
	}

	rec = httptest.NewRecorder()
	h.writeFacts(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/", nil), internalread.SourcePostgres,
		[]internalread.Item{{EvidenceRef: ref.String(), Data: data}}, "c1234567890")
	var facts struct {
		Items []struct {
			EvidenceRef string            `json:"evidence_ref"`
			Data        map[string]string `json:"data"`
		} `json:"items"`
		NextCursor string `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &facts); err != nil {
		t.Fatal(err)
	}
	if facts.NextCursor != "c1234567890" || len(facts.Items) != 1 || facts.Items[0].EvidenceRef != ref.String() || facts.Items[0].Data["note"] != "account ***" {
		t.Errorf("facts = %+v", facts)
	}
}
