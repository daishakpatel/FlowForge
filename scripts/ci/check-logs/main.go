// check-logs (task 08.03) audits log files with internal/obs/logaudit: every line a JSON object
// valid against schemas/logs/log-line.schema.json, and none of the given secrets anywhere. "-"
// reads stdin. Exit status 1 on any finding.
//
//	docker compose logs --no-color --no-log-prefix flowforge-api | go run ./scripts/ci/check-logs -secret "$KEY" -
//
// The whole platform is audited the same way, seeded secrets and trace ids included, by the e2e
// test TestLogAudit (make log-audit).
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/daishakpatel/flowforge/internal/obs/logaudit"
)

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

func main() {
	var secrets list
	flag.Var(&secrets, "secret", "a value no log may contain (repeatable)")
	flag.Parse()
	if flag.NArg() == 0 {
		log.Fatal("usage: check-logs [-secret v]... file|- ...")
	}
	a, err := logaudit.New(secrets)
	if err != nil {
		log.Fatal(err)
	}
	failed := false
	for _, name := range flag.Args() {
		var r io.Reader = os.Stdin
		if name != "-" {
			f, err := os.Open(name) //nolint:gosec // G304: the operator names the files to audit
			if err != nil {
				log.Fatal(err)
			}
			defer func() { _ = f.Close() }()
			r = f
		}
		rep := a.Audit(r)
		for _, p := range rep.Problems {
			fmt.Printf("%s: %s\n", name, p)
		}
		failed = failed || len(rep.Problems) > 0
		fmt.Printf("%s: %d JSON lines, %d problems\n", name, rep.Lines, len(rep.Problems))
	}
	if failed {
		os.Exit(1)
	}
}
