// gencerts (task 09.01) writes a throwaway development PKI for the secure Compose profile
// (docker-compose.secure.yml): a CA and one certificate per service, each valid for its Compose
// host name plus localhost, usable as both server and client certificate (mTLS). The CA's key is
// never written: to rotate, run it again and restart the stack. Dev only: never use these in
// production (docs/security/hardening.md).
//
//	scripts/dev/gen-certs.sh            # = go run ./scripts/dev/gencerts -out deploy/certs
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/daishakpatel/flowforge/internal/devcerts"
)

// services maps each certificate to the Compose host names it answers to.
var services = map[string][]string{
	"flowforge-api": {"flowforge-api"},
	"raft-1":        {"raft-1"},
	"raft-2":        {"raft-2"},
	"raft-3":        {"raft-3"},
	"scheduler":     {"scheduler-1", "scheduler-2", "scheduler-3"},
	"worker":        {"worker-1", "worker-2"},
	"ai-ops":        {"ai-ops"},
	"client":        nil, // the operator's (flowforgectl, flowforge-raft admin) from the host
}

func main() {
	out := flag.String("out", "deploy/certs", "directory to write into (gitignored)")
	days := flag.Int("days", 30, "validity in days")
	flag.Parse()
	if err := run(*out, time.Duration(*days)*24*time.Hour); err != nil {
		log.Fatal(err)
	}
}

func run(out string, validity time.Duration) error {
	if err := os.MkdirAll(out, 0o750); err != nil {
		return err
	}
	now := time.Now() //nolint:forbidigo // a command-line tool: the certificates start now
	notBefore, notAfter := now.Add(-time.Hour), now.Add(validity)
	ca, err := devcerts.NewCA("flowforge-dev-ca", notBefore, notAfter)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "ca.pem"), ca.CertPEM, 0o644); err != nil { //nolint:gosec // G306: a public certificate
		return err
	}
	for name, hosts := range services {
		_, key, err := ca.IssueFiles(out, name, append(hosts, "localhost", "127.0.0.1"), notBefore, notAfter)
		if err != nil {
			return err
		}
		// shortcut: the containers run as other users than the host's, so the dev keys are made
		// readable to them; real deployments mount secrets owned by the service user (hardening.md).
		if err := os.Chmod(key, 0o644); err != nil { //nolint:gosec // G302: dev-only throwaway keys, see above
			return err
		}
	}
	fmt.Printf("wrote a dev CA and %d certificates to %s (valid until %s)\n", len(services), out, notAfter.Format(time.DateOnly))
	return nil
}
