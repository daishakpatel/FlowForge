// Command flowforge-healthcheck is the container healthcheck of FlowForge's distroless images
// (task 09.02), which have no shell or curl: it GETs one URL and exits 0 only on a 2xx answer.
//
//	flowforge-healthcheck [URL]
//
// The URL defaults to FF_HEALTH_URL, which each image sets to its service's /readyz. An https URL
// is verified against FF_TLS_CA when set (the secure profile, 09.01), else the system roots.
// Exit codes: 0 healthy, 1 anything else (unhealthy, unreachable, or a configuration error: Docker
// reserves 2 for healthchecks).
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const timeout = 3 * time.Second // under Compose's healthcheck timeout

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv, os.Stderr))
}

func run(ctx context.Context, args []string, getenv func(string) string, out io.Writer) int {
	url := getenv("FF_HEALTH_URL")
	if len(args) > 0 {
		url = args[0]
	}
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		_, _ = fmt.Fprintln(out, "usage: flowforge-healthcheck <http(s) URL> (or FF_HEALTH_URL)")
		return 1
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if ca := getenv("FF_TLS_CA"); ca != "" && strings.HasPrefix(url, "https://") {
		pemBytes, err := os.ReadFile(ca) // #nosec G304 G703 -- the operator's FF_TLS_CA
		if err != nil {
			_, _ = fmt.Fprintln(out, "FF_TLS_CA:", err)
			return 1
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			_, _ = fmt.Fprintln(out, "FF_TLS_CA holds no PEM certificate")
			return 1
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) // #nosec G704 -- the image's FF_HEALTH_URL or the healthcheck's argument
	if err != nil {
		_, _ = fmt.Fprintln(out, err)
		return 1
	}
	resp, err := (&http.Client{Transport: tr}).Do(req) // #nosec G704 -- see above
	if err != nil {
		_, _ = fmt.Fprintln(out, err)
		return 1
	}
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		_, _ = fmt.Fprintln(out, url, "answered", resp.Status)
		return 1
	}
	return 0
}
