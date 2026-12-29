# Release checklist

How a FlowForge release is cut (task 10.01). v1.0.0 is the first; later releases follow the same
list. A box is ticked only with its evidence: a command's output, a CI run, a report. Nothing is
tagged while a box is open, unless the release notes say why (a known red job, for instance).

## 1. The code

- [ ] Every task of [`00B`](../implementation/00B_IMPLEMENTATION_INDEX.md) §7 is ticked and has its
      report in [`implementation-reports/`](implementation-reports/).
- [ ] `make traceability-check`: every requirement of the master spec has implementation and test
      evidence in [`traceability.md`](traceability.md).
- [ ] No `TODO`, `FIXME` or `panic("not implemented")` in shipped code:
      `git grep -nE 'TODO|FIXME|panic\("not implemented' -- '*.go' '*.py' '*.ts' '*.tsx' ':!*_test.go'`
      prints nothing.
- [ ] Every `FF_` variable the code reads is in [`configuration.md`](configuration.md)
      (`make docs-check`).
- [ ] [`CHANGELOG.md`](../CHANGELOG.md) has the release's section, with its date, and its
      *Known limitations* match [`limitations.md`](limitations.md).

## 2. The full regression

- [ ] `make verify-all` passes on the release commit, on a machine with Docker (8 GB), uv, Node 24
      and Playwright's chromium. Attach `tmp/verify-all/summary.md` (each gate's result and
      duration) to the release.
- [ ] The coverage gate (`make cover-check`) is met: ≥ 70 % on `internal/{dag,workflow,scheduler,raftkv,stream}`.
- [ ] Migrations: `go test -tags=integration ./test/migrations/` (each phase's schema with data,
      upgraded to the release; no destructive statement in any Up section).

## 3. CI on the release commit

On `develop` at the release commit, every workflow green:

- [ ] `go` (lint, unit with `-race` and coverage, integration, e2e, fault suites, drift checks, AI service, dashboard)
- [ ] `security` (govulncheck, pip-audit, npm audit, trivy, gitleaks): a finding is fixed, or
      allowlisted with its reason and an expiry in the release notes.
- [ ] `images` (every image builds, non-root, with a health check)
- [ ] `docs` (generated references, links, Mermaid, API reference)
- [ ] `k8s` (overlays valid; server dry-run)
- [ ] The last `nightly` run green: Raft and streaming fault suites, chaos, the AI loop, `make demo`
      with `make backup-restore-check`, the fresh-clone check.

## 4. The reports are current

Each was regenerated from the release code, or its numbers are still valid (nothing it measures
changed since):

- [ ] [Performance report](testing/performance-report.md) (`make bench`; a laptop run, environment recorded).
- [ ] [Fault report](testing/fault-report.md), [chaos report](testing/chaos-report.md),
      [Raft](testing/raft-fault-report.md) and [streaming](testing/streaming-fault-report.md) fault reports
      (`make test-chaos`, `make test-fault-raft`, `make test-fault-streaming`).
- [ ] [AI evaluation report](testing/ai-eval-report.md) (`make ai-eval`; mock mode).
- [ ] [Final completion report](final-completion-report.md) and [traceability](traceability.md).

## 5. Tag and publish

1. Fast-forward `main` to the release commit on `develop`; CI runs again on `main` and must be green.
2. Tag the commit on `main`, annotated, with the changelog section as its message:
   `git tag -a v1.0.0 -m "FlowForge 1.0.0"`, then `git push origin v1.0.0`. The build takes its
   version from the tag (`VERSION` is `git describe`): every service then logs `version` v1.0.0 and
   reports it as its tracing service version.
3. Build the images from the tag (`make images-check` builds every one) and push them as `1.0.0`
   (the tag the Kubernetes `prod-example` overlay pins). Record each image's digest in the release
   notes; deployments pin digests, not tags.
4. Create the GitHub release from the tag: the changelog section, `tmp/verify-all/summary.md`, and
   links to the final completion report and the reports above.
5. Open the next version's `Unreleased` section in the changelog.

## After a release

- A fix to a release goes to `develop` first, then into a patch tag (`v1.0.1`) by the same list.
- Migrations stay forward-only: a release never edits a migration an earlier release shipped
  (NFR-DEV-03), and `test/migrations` gets a fixture with the new release's schema.
