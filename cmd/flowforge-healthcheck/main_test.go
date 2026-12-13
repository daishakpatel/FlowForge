package main

import (
	"bytes"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func probe(t *testing.T, args []string, env map[string]string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	code := run(t.Context(), args, func(k string) string { return env[k] }, &out)
	return code, out.String()
}

// TestRun: exit 0 only for a 2xx answer; 1 for any other answer or no answer; 2 without a URL.
// The URL comes from the argument, else FF_HEALTH_URL (the image's default).
func TestRun(t *testing.T) {
	t.Parallel()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer ok.Close()
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer down.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()

	for _, c := range []struct {
		name string
		args []string
		env  map[string]string
		want int
	}{
		{"2xx", []string{ok.URL}, nil, 0},
		{"from FF_HEALTH_URL", nil, map[string]string{"FF_HEALTH_URL": ok.URL}, 0},
		{"the argument wins", []string{ok.URL}, map[string]string{"FF_HEALTH_URL": down.URL}, 0},
		{"503", []string{down.URL}, nil, 1},
		{"nothing listening", []string{closed.URL}, nil, 1},
		{"no URL", nil, nil, 1}, // Docker reserves exit 2 for healthchecks
		{"not http", []string{"ftp://x"}, nil, 1},
	} {
		if got, out := probe(t, c.args, c.env); got != c.want {
			t.Errorf("%s: exit %d (%q), want %d", c.name, got, out, c.want)
		}
	}
}

// TestRun_HTTPSTrustsFFTLSCA: an https URL is verified against FF_TLS_CA (the secure profile's
// API), and fails without it; the probe never skips verification.
func TestRun_HTTPSTrustsFFTLSCA(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, out := probe(t, []string{srv.URL}, map[string]string{"FF_TLS_CA": ca}); got != 0 {
		t.Errorf("trusted: exit %d (%q), want 0", got, out)
	}
	if got, out := probe(t, []string{srv.URL}, nil); got != 1 || !strings.Contains(out, "certificate") {
		t.Errorf("system roots: exit %d (%q), want 1 naming the certificate", got, out)
	}
	if got, _ := probe(t, []string{srv.URL}, map[string]string{"FF_TLS_CA": filepath.Join(t.TempDir(), "missing.pem")}); got != 1 {
		t.Errorf("unreadable FF_TLS_CA: exit %d, want 1", got)
	}
}
