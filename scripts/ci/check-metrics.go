//go:build ignore

// check-metrics (task 08.02) scrapes running services and checks what they export against
// metrics/catalogue.yaml: no undeclared flowforge_* metric, no wrong type or labels, no forbidden
// or over-cap label, and every catalogue metric of a scraped service present (save seen_when ones).
//
//	go run scripts/ci/check-metrics.go api=http://127.0.0.1:8080/metrics aiops=http://127.0.0.1:8000/metrics
//
// The whole platform is audited the same way, with this package's library, by the e2e test
// TestMetricsCatalogue (make test-metrics).
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/daishakpatel/flowforge/internal/obs/catalogue"
)

func main() {
	path := flag.String("catalogue", "metrics/catalogue.yaml", "the metrics catalogue")
	flag.Parse()
	if flag.NArg() == 0 {
		log.Fatal("usage: check-metrics [-catalogue file] service=url ...")
	}
	cat, err := catalogue.Load(*path)
	if err != nil {
		log.Fatal(err)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	scrapes := map[string][]*dto.MetricFamily{}
	var problems []string
	for _, arg := range flag.Args() {
		service, url, ok := strings.Cut(arg, "=")
		if !ok {
			log.Fatalf("%q: want service=url", arg)
		}
		fams, err := scrape(client, url)
		if err != nil {
			log.Fatalf("%s: %v", service, err)
		}
		scrapes[service] = append(scrapes[service], fams...)
		problems = append(problems, cat.Check(service, fams)...)
	}
	for _, m := range cat.Missing(scrapes) {
		problems = append(problems, "missing "+m)
	}
	for _, p := range problems {
		fmt.Println(p)
	}
	if len(problems) > 0 {
		fmt.Fprintf(os.Stderr, "%d catalogue problems\n", len(problems))
		os.Exit(1)
	}
	fmt.Printf("%d services match the catalogue\n", len(scrapes))
}

func scrape(client *http.Client, url string) ([]*dto.MetricFamily, error) {
	resp, err := client.Get(url) //nolint:noctx // bounded by the client timeout; a CLI
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return catalogue.Parse(resp.Body)
}
