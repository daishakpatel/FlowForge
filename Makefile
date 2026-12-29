SHELL := /bin/bash
.DEFAULT_GOAL := help

MODULE                := github.com/daishakpatel/flowforge
GOLANGCI_LINT_VERSION := 2.15.0
SQLC_VERSION          := 1.31.1
# Protobuf toolchain (task 03.01): buf and the two Go plugins, installed with `go install`.
BUF_VERSION                := 1.75.0
PROTOC_GEN_GO_VERSION      := 1.36.12
PROTOC_GEN_GO_GRPC_VERSION := 1.6.2
GOBIN_DIR                  := $(shell go env GOPATH)/bin
# Kubernetes tooling (task 09.06), installed with `go install` by make k8s-tools.
KUSTOMIZE_VERSION          := 5.8.3
KUBECONFORM_VERSION        := 0.8.0
KIND_VERSION               := 0.33.0
# sqlc from PATH, else where `go install` puts it.
SQLC                  ?= $(shell command -v sqlc 2>/dev/null || echo $(shell go env GOPATH)/bin/sqlc)
DB                    ?= flowforge
VERSION               ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT                ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS               := -X $(MODULE)/internal/version.version=$(VERSION) -X $(MODULE)/internal/version.commit=$(COMMIT)
COVER_PROFILE         := coverage.out
PROFILE               := core streaming# override on the command line (make dev-up PROFILE=streaming), not from the environment
COMPOSE               := docker compose $(addprefix --profile ,$(PROFILE))
# make dev-up starts only the dependencies of PROFILE (host-run development, the test suites); the
# whole stack is make stack-up STACK=... (09.02). Named services start regardless of their profiles.
DEV_DEPS_core         := postgres
DEV_DEPS_ai           := postgres
DEV_DEPS_streaming    := timescaledb kafka
DEV_DEPS              := $(sort $(foreach p,$(PROFILE),$(DEV_DEPS_$(p))))
STACK                 := full# the profiles stack-up starts: make stack-up STACK=core, STACK="core ui"
STACK_COMPOSE         := docker compose $(addprefix --profile ,$(STACK))
ALL_COMPOSE           := docker compose --profile '*'
KAFKA_TOPICS_FILE     ?= deploy/kafka/topics.yaml

.PHONY: help build test test-race test-integration test-crash test-e2e test-e2e-ai test-e2e-ui lint lint-selftest test-fault-raft test-fault-streaming test-chaos chaos-smoke chaos-soak fault-report fmt tidy cover cover-check proto proto-check proto-breaking sqlc sqlc-check migrate-up migrate-status openapi-check ai-lint ai-test ai-test-integration ai-openapi ai-openapi-check ai-schema ai-migrate ai-kb-ingest ai-eval ai-eval-baseline web-install web-lint web-test web-build web-dev web-api web-api-check web-e2e clean dev-up dev-down dev-reset stack-up stack-down demo demo-failure images-check compose-check psql psql-md logs topics raft-up raft-down raft-status raft-logs raft-kill raft-restart test-e2e-raft failover-up failover-down trace-up trace-demo dashboards test-metrics metrics-check obs-smoke test-alerts alert-failover-check log-audit observability-check secure-certs secure-up secure-down secure-smoke test-e2e-secure bench bench-one bench-smoke bench-report profile-engine profile-stream docs-gen docs-check docs-links docs-mermaid docs-api docs-qa backup restore backup-restore-check k8s-tools k8s-validate k8s-dry-run k8s-smoke k8s-down traceability traceability-check fault-smoke verify-all

help: ## List targets
	@grep -E '^[a-zA-Z0-9_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  %-18s %s\n", $$1, $$2}'

build: ## Compile everything; binaries under cmd/ go to bin/
	go build ./...
	@if compgen -G "cmd/*/main.go" >/dev/null; then mkdir -p bin && go build -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...; else echo "build: no binaries under cmd/ yet"; fi

test: ## Unit tests
	go test -count=1 ./...

test-race: ## Unit tests with the race detector
	go test -race -count=1 ./...

test-integration: ## Integration tests (build tag `integration`; needs Docker or FF_TEST_*_DSN)
	go test -race -count=1 -timeout=10m -tags=integration ./...

test-crash: ## Crash-consistency tests: failpoints compiled in (tags integration,failpoint; 03.04)
	go test -race -count=1 -timeout=10m -tags='integration failpoint' ./internal/recovery/ ./internal/scheduler/ ./internal/workerapi/ ./internal/outbox/ ./internal/cron/

test-e2e: ## Workflow-engine end-to-end suite: real binaries as subprocesses + Postgres in Docker (tag e2e; 03.09)
	go test -count=1 -timeout=20m -tags=e2e -v ./test/e2e/

test-e2e-secure: ## The secure profile (09.01): Raft, API, workers and the real AI service on mTLS run the AI approval loop (needs uv)
	FF_E2E_AI_SERVICE=1 go test -count=1 -timeout=20m -tags=e2e -v -run TestSecure ./test/e2e/

test-e2e-ai: ## The AI phase gate (06.07): market data stalls, the real AI service (mock mode; needs uv) reports, an approval recovers the run
	FF_E2E_AI_SERVICE=1 go test -count=1 -timeout=20m -tags=e2e -v -run TestAIFullLoop ./test/e2e/

test-e2e-ui: ## The dashboard gate (07.03): the test-e2e-ai stack driven through the UI by Playwright (needs uv; npm ci and npx playwright install chromium in web/)
	FF_E2E_AI_SERVICE=1 FF_E2E_UI=1 go test -count=1 -timeout=25m -tags=e2e -v -run TestUIIncidentLoop ./test/e2e/

test-e2e-raft: ## The same suite with FF_COORDINATION=raft: a 3-node flowforge-raft cluster per test (04.07)
	FF_E2E_COORDINATION=raft go test -count=1 -timeout=30m -tags=e2e -v ./test/e2e/

# Raft fault-injection suite (04.08). FAULT_RUNS consecutive runs; the container-level scenarios
# join with FF_FAULT_CONTAINERS=1 (Docker; nightly). The report is rendered even when a scenario
# fails, so the failure is recorded; the target still fails.
FAULT_RUNS    ?= 5
FAULT_TIMEOUT ?= 90m
FAULT_RESULTS := $(CURDIR)/bin/raft-fault-results.jsonl

test-fault-raft: ## Raft fault scenarios (tag fault) x FAULT_RUNS, then render docs/testing/raft-fault-report.md
	@mkdir -p bin && rm -f $(FAULT_RESULTS)
	@FF_FAULT_RESULTS=$(FAULT_RESULTS) go test -count=$(FAULT_RUNS) -timeout=$(FAULT_TIMEOUT) -tags=fault -run 'TestFault_' -v ./test/fault/raft/; \
		status=$$?; go run ./scripts/chaos -in $(FAULT_RESULTS) -runs $(FAULT_RUNS) -notes docs/testing/raft-fault-notes.md && exit $$status

# Streaming fault suite (05.10): the 10 scenarios of docs/testing/streaming-fault-report.md,
# STREAM_FAULT_RUNS consecutive runs (the gate is 3). Needs Docker (Kafka, TimescaleDB). The report
# is rendered even when a scenario fails, so the failure is recorded; the target still fails.
STREAM_FAULT_RUNS    ?= 3
STREAM_FAULT_RESULTS := $(CURDIR)/bin/streaming-fault-results.jsonl

test-fault-streaming: ## Streaming fault scenarios (tag fault) x STREAM_FAULT_RUNS, then render docs/testing/streaming-fault-report.md
	@mkdir -p bin && rm -f $(STREAM_FAULT_RESULTS)
	@FF_FAULT_RESULTS=$(STREAM_FAULT_RESULTS) go test -count=$(STREAM_FAULT_RUNS) -timeout=$(FAULT_TIMEOUT) -tags=fault -run 'TestFault_' -v ./test/fault/streaming/; \
		status=$$?; go run ./scripts/chaos -in $(STREAM_FAULT_RESULTS) -runs $(STREAM_FAULT_RUNS) \
			-json docs/testing/streaming-fault-results.json -md docs/testing/streaming-fault-report.md \
			-notes docs/testing/streaming-fault-notes.md -title "Streaming fault report" \
			-about "Generated by \`make test-fault-streaming\` (task 05.10) from \`docs/testing/streaming-fault-results.json\`; do not edit by hand. How the suite works: [\`fault-injection.md\`](fault-injection.md#the-streaming-suite)." \
			-ttr "Every scenario feeds the canonical batch (6000 ticks) and checks no loss, no double count, convergence to the golden digest and bounded queues and heap; time-to-recover is from the fault's end to convergence, as min / median / max over the runs." \
			&& exit $$status

# System chaos suite (09.04): the degraded-behavior matrix, the combined scenarios and the SIGTERM
# tests (tags e2e,chaos; real binaries, Postgres and Kafka in Docker), plus the Raft disk-full
# scenario (tag fault), CHAOS_RUNS consecutive runs (the gate is 3). It always runs the whole suite,
# since the reports it renders cite every scenario; chaos-smoke and chaos-soak run parts and render
# nothing. The reports are rendered even when a scenario fails; the target still fails.
# FF_CHAOS_SOAK sets the soak's length (default 5m).
CHAOS_RUNS    ?= 3
CHAOS_TIMEOUT ?= 180m
CHAOS_RESULTS := $(CURDIR)/bin/chaos-results.jsonl

test-chaos: ## System chaos matrix, combined and shutdown scenarios x CHAOS_RUNS, then render chaos-report.md and fault-report.md
	@mkdir -p bin && rm -f $(CHAOS_RESULTS)
	@FF_CHAOS_RESULTS=$(CHAOS_RESULTS) go test -count=$(CHAOS_RUNS) -p 1 -timeout=$(CHAOS_TIMEOUT) -tags=e2e,chaos -run 'TestChaos_' -v ./test/e2e/; \
		status=$$?; FF_FAULT_RESULTS=$(CHAOS_RESULTS) go test -count=$(CHAOS_RUNS) -timeout=$(FAULT_TIMEOUT) -tags=fault -run 'TestFault_X6_' -v ./test/fault/raft/ || status=1; \
		go run ./scripts/chaos -in $(CHAOS_RESULTS) -runs $(CHAOS_RUNS) \
			-json docs/testing/chaos-results.json -md docs/testing/chaos-report.md -title "System chaos report" \
			-about "Generated by \`make test-chaos\` (task 09.04) from \`docs/testing/chaos-results.json\`; do not edit by hand. How the suite works: [\`chaos-method.md\`](chaos-method.md). The consolidated matrix is [\`fault-report.md\`](fault-report.md)." \
			-ttr "Every scenario runs a workload, injects its fault, checks the degraded behavior while it holds, heals, then verifies recovery and the invariants I1–I7; time-to-recover is from the heal to that verification passing, as min / median / max over the runs." \
			&& $(MAKE) --no-print-directory fault-report && exit $$status

chaos-smoke: ## A quicker local check: one run of the matrix rows and the SIGTERM tests
	go test -count=1 -p 1 -timeout=90m -tags=e2e,chaos -run 'TestChaos_(M|S)' -v ./test/e2e/

chaos-soak: ## The random-fault soak alone for FF_CHAOS_SOAK (default 30m here; nightly)
	FF_CHAOS_SOAK=$(or $(FF_CHAOS_SOAK),30m) go test -count=1 -timeout=60m -tags=e2e,chaos -run 'TestChaos_CB5_' -v ./test/e2e/

fault-report: ## Render docs/testing/fault-report.md from docs/testing/fault-matrix.json and the suites' results files
	go run ./scripts/chaos -matrix docs/testing/fault-matrix.json -md docs/testing/fault-report.md

# The Python AI service (services/aiops, task 06.01): uv runs everything from its uv.lock.
AIOPS := cd services/aiops && uv run --frozen

ai-lint: ## AI service: ruff, ruff format --check, mypy (strict on core and api)
	$(AIOPS) ruff check .
	$(AIOPS) ruff format --check .
	$(AIOPS) mypy

ai-test: ## AI service: unit tests with no network (pytest-socket)
	$(AIOPS) pytest -q

ai-test-integration: ## AI service: integration tests (migrations, store) on a pgvector container; needs Docker
	$(AIOPS) pytest -q -m integration

ai-openapi: ## AI service: write api/openapi/aiops.v1.json from the app
	$(AIOPS) python -m aiops.api.openapi

ai-openapi-check: ## AI service: fail if api/openapi/aiops.v1.json is out of date
	$(AIOPS) python -m aiops.api.openapi --check

ai-schema: ## AI service: write schemas/investigation_result.schema.json (ai-test fails while it is stale)
	$(AIOPS) sh -c 'python -m aiops.graph.schema > schemas/investigation_result.schema.json'

ai-migrate: ## AI service: apply the aiops migrations to AI_DB_URL (alembic upgrade head)
	$(AIOPS) alembic upgrade head

ai-kb-ingest: ## AI service: sync the knowledge base (kb/) into AI_DB_URL; idempotent
	$(AIOPS) python -m aiops.kb.ingest --path ../../kb

# The offline evaluation suite (06.07, docs/testing/ai-evaluation.md). AI_EVAL_THRESHOLDS swaps the
# gate file (a tightened copy shows the gate failing).
AI_EVAL_THRESHOLDS ?= eval/thresholds.yaml

ai-eval: ## AI service: the evaluation suite in mock mode; fails when a metric regresses past eval/thresholds.yaml
	$(AIOPS) python -m aiops.eval.run --mode mock --out eval_results.json --thresholds $(AI_EVAL_THRESHOLDS)

ai-eval-baseline: ## AI service: rewrite eval/baseline.json and docs/testing/ai-eval-report.md from the mock suite
	$(AIOPS) python -m aiops.eval.run --mode mock --out eval/baseline.json
	$(AIOPS) python -m aiops.eval.report eval/baseline.json --thresholds eval/thresholds.yaml --out ../../docs/testing/ai-eval-report.md

# The dashboard (web/, task 07.01, docs/architecture/web-ui.md): npm runs everything from package-lock.json.
WEB := npm --prefix web
# The dev Compose admin key (docker-compose.yml, FF_ADMIN_BOOTSTRAP_KEY); dev-only, never a real key.
FF_WEB_E2E_KEY ?= ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc

web-install: ## Dashboard: install the pinned npm dependencies (npm ci)
	$(WEB) ci

web-lint: ## Dashboard: eslint, prettier --check and tsc (strict)
	$(WEB) run lint

web-test: ## Dashboard: Vitest unit and component tests (no network)
	$(WEB) test

web-build: ## Dashboard: production build into web/dist; prints the bundle sizes
	$(WEB) run build

web-dev: ## Dashboard: vite dev server on :5173, /api proxied to FF_WEB_API_URL (default 127.0.0.1:8080)
	$(WEB) run dev

web-api: ## Dashboard: regenerate web/src/api/schema.d.ts from api/openapi/flowforge.v1.yaml
	$(WEB) run gen:api

web-api-check: web-api ## Dashboard: fail if the generated API types differ from what is committed (CI drift check)
	git diff --exit-code -- web/src/api/schema.d.ts

web-e2e: ## Dashboard: Playwright smoke flow against a live control plane (`make failover-up` first)
	FF_WEB_E2E_KEY=$(FF_WEB_E2E_KEY) $(WEB) run e2e

lint: ## golangci-lint (formatters + linters, incl. boundary rules)
	@golangci-lint --version | grep -q " $(GOLANGCI_LINT_VERSION) " || echo "lint: warning: expected golangci-lint $(GOLANGCI_LINT_VERSION) (see docs/decisions/versions.md)"
	golangci-lint run --build-tags=integration,e2e,fault,load,chaos ./...

lint-selftest: ## Prove the depguard and forbidigo boundary rules fire
	scripts/dev/lint-selftest.sh

fmt: ## Format code (gofmt + goimports)
	golangci-lint fmt ./...

tidy: ## go mod tidy
	go mod tidy

cover: ## Coverage profile and per-function summary
	go test -count=1 -coverprofile=$(COVER_PROFILE) ./...
	go tool cover -func=$(COVER_PROFILE) | tail -n 1

cover-check: ## Fail if a gated package tree is below 70% coverage (NFR-TEST-01)
	scripts/dev/cover-check.sh

proto: ## Lint protos and generate Go into internal/gen/proto (buf $(BUF_VERSION), pinned plugins)
	@export PATH="$(GOBIN_DIR):$$PATH"; \
	buf --version 2>/dev/null | grep -qx "$(BUF_VERSION)" || { echo "proto: need buf $(BUF_VERSION): go install github.com/bufbuild/buf/cmd/buf@v$(BUF_VERSION)"; exit 1; }; \
	protoc-gen-go --version 2>/dev/null | grep -qx "protoc-gen-go v$(PROTOC_GEN_GO_VERSION)" || { echo "proto: need protoc-gen-go v$(PROTOC_GEN_GO_VERSION): go install google.golang.org/protobuf/cmd/protoc-gen-go@v$(PROTOC_GEN_GO_VERSION)"; exit 1; }; \
	protoc-gen-go-grpc --version 2>/dev/null | grep -qx "protoc-gen-go-grpc $(PROTOC_GEN_GO_GRPC_VERSION)" || { echo "proto: need protoc-gen-go-grpc v$(PROTOC_GEN_GO_GRPC_VERSION): go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v$(PROTOC_GEN_GO_GRPC_VERSION)"; exit 1; }; \
	buf lint && buf generate

proto-check: proto ## Fail if generated protobuf code differs from what is committed (CI drift check)
	@git diff --exit-code -- internal/gen && test -z "$$(git status --porcelain -- internal/gen)" \
		|| { echo "proto-check: internal/gen is stale; run make proto and commit"; exit 1; }

proto-breaking: ## buf breaking against origin/main (skipped while main has no protos)
	@if git cat-file -e origin/main:proto 2>/dev/null; then PATH="$(GOBIN_DIR):$$PATH" buf breaking --against '.git#ref=origin/main,subdir=proto'; \
	else echo "proto-breaking: origin/main has no proto/ yet, nothing to compare"; fi

sqlc: ## Generate internal/persistence/sqlcgen and mdsqlc from migrations + queries (sqlc $(SQLC_VERSION))
	@$(SQLC) version 2>/dev/null | grep -q "v$(SQLC_VERSION)" || { echo "sqlc: need v$(SQLC_VERSION): go install github.com/sqlc-dev/sqlc/cmd/sqlc@v$(SQLC_VERSION)"; exit 1; }
	$(SQLC) generate

sqlc-check: sqlc ## Fail if generated sqlc code differs from what is committed (CI drift check)
	@git diff --exit-code -- internal/persistence/sqlcgen internal/persistence/mdsqlc && test -z "$$(git status --porcelain -- internal/persistence/sqlcgen internal/persistence/mdsqlc)" \
		|| { echo "sqlc-check: internal/persistence/sqlcgen or mdsqlc is stale; run make sqlc and commit"; exit 1; }

migrate-up: ## Apply migrations to the dev database (DB=flowforge|marketdata; DSN from FF_PG_DSN/FF_MD_PG_DSN)
	go run ./cmd/flowforge-migrate --db $(DB) up

migrate-status: ## Show migration status of the dev database (DB=flowforge|marketdata)
	go run ./cmd/flowforge-migrate --db $(DB) status

openapi-check: ## Validate the OpenAPI spec, check route parity, run contract tests (Docker or FF_TEST_PG_DSN)
	go test -count=1 ./api/openapi/
	go test -count=1 -run 'TestOpenAPI_|TestContract_' ./internal/api/rest/
	go test -count=1 -tags=integration -run 'TestContract_' ./internal/api/rest/

clean: ## Remove build and coverage output
	rm -rf bin $(COVER_PROFILE)

dev-up: ## Start postgres, timescaledb and kafka for host-run services and tests (PROFILE=streaming: timescaledb + kafka) and wait until healthy
	@test -n "$(DEV_DEPS)" || { echo 'dev-up starts only databases and Kafka: PROFILE takes core, ai or streaming (whole stacks: make stack-up STACK=...)' >&2; exit 2; }
	docker compose up -d --wait $(DEV_DEPS)

dev-down: ## Stop every Compose container of the project, whatever started it (data is kept)
	$(ALL_COMPOSE) down

dev-reset: ## Delete every Compose volume (databases, Kafka, Raft) and start the dev databases fresh (re-runs init SQL)
	$(ALL_COMPOSE) down -v
	docker compose up -d --wait $(DEV_DEPS)

# The containerized stack (09.02): profiles in docker-compose.yml, map in docs/development.md.
stack-up: ## Build and start Compose profiles and wait until healthy: make stack-up STACK=core (default full; ha, streaming, ai, ui, observability)
	FF_VERSION=$(VERSION) FF_COMMIT=$(COMMIT) $(STACK_COMPOSE) up -d --build --wait --wait-timeout 600

stack-down: ## Stop and remove the containers of STACK's profiles (volumes are kept)
	$(STACK_COMPOSE) down

demo: ## The whole platform in one command: full stack, seed, market-data-hourly, a Raft failover, the AI failure loop (scripts/demo/demo.sh)
	FF_VERSION=$(VERSION) FF_COMMIT=$(COMMIT) scripts/demo/demo.sh

demo-failure: ## Only the failure scenario on the running full stack: stalled processor, AI report, approval in the dashboard
	scripts/demo/seed.sh
	scripts/demo/demo-failure.sh

images-check: ## Build every image; check each is non-root with a HEALTHCHECK and print their sizes (scripts/ci/check-images.sh)
	FF_VERSION=$(VERSION) FF_COMMIT=$(COMMIT) scripts/ci/check-images.sh

compose-check: ## docker compose config for every profile, and the secure override (scripts/ci/check-images.sh --config)
	scripts/ci/check-images.sh --config

psql: ## psql into flowforge as the app role
	$(COMPOSE) exec postgres psql -U flowforge -d flowforge

psql-md: ## psql into marketdata
	$(COMPOSE) exec timescaledb psql -U md -d marketdata

logs: ## Follow the dev stack's logs
	$(COMPOSE) logs -f

# Kafka topics from deploy/kafka/topics.yaml (05.01): creates missing ones, only warns about
# differences, never changes or shrinks a topic. Default broker: Compose's host listener.
topics: ## Create the Kafka topics in deploy/kafka/topics.yaml that do not exist (idempotent; needs `make dev-up`)
	FF_KAFKA_BROKERS=$${FF_KAFKA_BROKERS:-localhost:$${FF_DEV_KAFKA_PORT:-19092}} go run ./cmd/flowforgectl topics ensure -f $(KAFKA_TOPICS_FILE)

# 3-node Raft KV in Compose (profile raft, task 04.06). Nodes: raft-1..3, clients on 127.0.0.1:7001-7003.
RAFT_COMPOSE := docker compose --profile raft
RAFT_NODES   := raft-1 raft-2 raft-3

raft-up: ## Build and start the 3-node Raft cluster; waits until every node is healthy
	$(RAFT_COMPOSE) up -d --build --wait $(RAFT_NODES)

raft-down: ## Stop and remove the Raft nodes (data volumes are kept)
	$(RAFT_COMPOSE) rm --stop --force $(RAFT_NODES)

raft-status: ## Print Cluster.Status of every Raft node
	@for n in 1 2 3; do echo "== raft-$$n"; $(RAFT_COMPOSE) exec -T raft-$$n /usr/local/bin/flowforge-raft status --addr 127.0.0.1:7000 || true; done

raft-logs: ## Follow the Raft nodes' logs
	$(RAFT_COMPOSE) logs -f $(RAFT_NODES)

raft-kill: ## Kill one Raft node (SIGKILL): make raft-kill N=2
	@test -n "$(N)" || { echo "usage: make raft-kill N=<1|2|3>"; exit 2; }
	$(RAFT_COMPOSE) kill raft-$(N)

raft-restart: ## Start a stopped or killed Raft node again and wait until healthy: make raft-restart N=2
	@test -n "$(N)" || { echo "usage: make raft-restart N=<1|2|3>"; exit 2; }
	$(RAFT_COMPOSE) up -d --wait raft-$(N)

# The control plane on Raft (04.07; profile ha since 09.02): Postgres, raft-1..3, the API on 127.0.0.1:8080, scheduler-1..3, worker-1..2.
FAILOVER_COMPOSE := docker compose --profile ha

failover-up: ## Build and start the Raft-coordinated control plane (3 schedulers, API, 2 workers) for the failover demo
	$(FAILOVER_COMPOSE) up -d --build

failover-down: ## Stop and remove the failover demo's containers (volumes are kept)
	$(FAILOVER_COMPOSE) down

# The secure profile (09.01): the failover stack plus the AI service with every FlowForge link on mTLS.
SECURE_COMPOSE := docker compose -f docker-compose.yml -f docker-compose.secure.yml --profile ha --profile ai

secure-certs: ## Write a throwaway dev CA and per-service certificates to deploy/certs (gitignored)
	scripts/dev/gen-certs.sh

secure-up: ## Build and start the secure profile (mTLS; certificates from secure-certs, made if missing); API at https://127.0.0.1:8080
	@test -f deploy/certs/ca.pem || scripts/dev/gen-certs.sh
	$(SECURE_COMPOSE) up -d --build

secure-smoke: ## Check the running secure profile: a failing run is investigated by the AI service over mTLS; plaintext and certificate-less calls are refused
	scripts/dev/secure-smoke.sh

secure-down: ## Stop and remove the secure profile's containers (volumes are kept)
	$(SECURE_COMPOSE) down

trace-up: ## The full Compose stack with Jaeger, Prometheus and Grafana (08.01, 08.02): 127.0.0.1:16686, :9090 and :3000
	FF_DEV_AI_OTLP_ENDPOINT=http://jaeger:4318 docker compose --profile full up -d --build

trace-demo: ## One run, one trace: runs a failing workflow and its AI investigation, prints the Jaeger URL (needs make trace-up)
	scripts/dev/trace-demo.sh

dashboards: ## Regenerate deploy/grafana/dashboards from internal/obs/dashboards (task 08.02); make test checks they are current
	go run ./scripts/ci/check-dashboards.go -write

test-metrics: ## The metrics audit (08.02): the whole platform runs a workload, every service is scraped and checked against metrics/catalogue.yaml (needs uv)
	FF_E2E_AI_SERVICE=1 go test -count=1 -timeout=20m -tags=e2e -v -run TestMetricsCatalogue ./test/e2e/

metrics-check: ## Check running services against the catalogue: make metrics-check TARGETS="api=http://127.0.0.1:8080/metrics aiops=http://127.0.0.1:8000/metrics"
	go run ./scripts/ci/check-metrics.go $(TARGETS)

obs-smoke: ## Prometheus and Grafana scenario check (08.02): a workload, then the 9 dashboards, every query and the key series (needs make trace-up)
	scripts/dev/obs-smoke.sh

# Alert rules (task 08.03, docs/architecture/alerting.md): checked and unit-tested with the pinned
# Prometheus and Alertmanager images, the versions Compose runs.
PROM_TOOLS_IMAGE := prom/prometheus:v3.17.0
AM_TOOLS_IMAGE := prom/alertmanager:v0.35.1
ALERT_TESTS := $(patsubst deploy/prometheus/%,%,$(wildcard deploy/prometheus/tests/*.yml))

test-alerts: ## Alert rules (08.03): promtool check config and the firing and quiet unit tests in deploy/prometheus/tests, amtool check of Alertmanager's routing
	docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/prometheus:/etc/prometheus:ro" $(PROM_TOOLS_IMAGE) check config /etc/prometheus/prometheus.yml
	docker run --rm --entrypoint promtool -v "$(CURDIR)/deploy/prometheus:/etc/prometheus:ro" -w /etc/prometheus $(PROM_TOOLS_IMAGE) test rules $(ALERT_TESTS)
	docker run --rm --entrypoint amtool -v "$(CURDIR)/deploy/alertmanager:/etc/alertmanager:ro" $(AM_TOOLS_IMAGE) check-config /etc/alertmanager/alertmanager.yml

alert-failover-check: ## The leadership alert's chaos check (08.03): stop the scheduler leader (no alert), then every scheduler (SchedulerNoLeader pages alert-sink) (needs make trace-up)
	scripts/dev/alert-failover-check.sh

log-audit: ## The log audit (08.03): the whole platform logs JSON; every line valid against schemas/logs/log-line.schema.json, no seeded secret, real trace ids (needs uv)
	FF_E2E_AI_SERVICE=1 go test -count=1 -timeout=20m -tags=e2e -v -run TestLogAudit ./test/e2e/

observability-check: test-alerts test-metrics log-audit ## Every observability gate (08.x): catalogue, dashboard and alert-rule checks, promtool tests, the metrics audit and the log audit (needs uv)
	go test -count=1 ./internal/obs/... ./internal/logging/...

# Documentation (task 09.05): the generated references, the docs QA checks, the rendered API
# reference and the backup/restore procedure of docs/operations.md. Redoc, lychee and mermaid-cli
# run in Docker, pinned in docs/decisions/versions.md.
REDOC_IMAGE ?= redocly/cli:2.99.0@sha256:6f343e8c70bb5a1419abe420ab89f83d644acfbadd9a87ac90fb0699f5ec121b
docs-gen: ## Regenerate the config reference (docs/operations.md), the metrics table (observability.md) and the gRPC reference (docs/api/grpc.md)
	go run ./scripts/docs config
	go run ./scripts/docs metrics
	@mkdir -p tmp && PATH="$(GOBIN_DIR):$$PATH" buf build -o tmp/protos.binpb && go run ./scripts/docs grpc -in tmp/protos.binpb
docs-check: ## Docs checks without Docker: generated references up to date, runbook completeness, alert links, ADR index
	go run ./scripts/docs config -check
	go run ./scripts/docs metrics -check
	@mkdir -p tmp && PATH="$(GOBIN_DIR):$$PATH" buf build -o tmp/protos.binpb && go run ./scripts/docs grpc -in tmp/protos.binpb -check
	go test -count=1 -run 'TestRunbooks_Complete|TestCheckRunbook|TestAlertRules' ./internal/obs/dashboards/
	go test -count=1 ./scripts/docs/
docs-links: ## Every repository link and #fragment in README.md and docs/ resolves (lychee, offline)
	scripts/docs/check-links.sh
docs-mermaid: ## Every mermaid block in README.md and docs/ renders (mermaid-cli)
	scripts/docs/check-mermaid.sh
docs-api: ## Render the REST, internal read API and AI service OpenAPI specs to static HTML with Redoc, into tmp/docs/api
	@mkdir -p tmp/docs/api
	@for s in flowforge.v1.yaml internal.v1.yaml aiops.v1.json; do \
		docker run --rm -v "$(CURDIR):/spec" $(REDOC_IMAGE) build-docs "/spec/api/openapi/$$s" -o "/spec/tmp/docs/api/$${s%%.*}.html" || exit 1; \
	done; ls -l tmp/docs/api
docs-qa: docs-check docs-links docs-mermaid docs-api ## Every docs check of task 09.05
backup: ## Back up the running Compose stack (Postgres, TimescaleDB, Raft) into DIR (default tmp/backup)
	scripts/ops/backup.sh $(or $(DIR),tmp/backup)
restore: ## Restore DIR (default tmp/backup) into the running Compose stack; what was written since the backup is lost
	scripts/ops/restore.sh $(or $(DIR),tmp/backup)
backup-restore-check: ## After make demo: back up, destroy the stack and its volumes, restore, compare every table's rows, run a workflow
	scripts/ops/backup-restore-check.sh

# Load tests and benchmarks (task 09.03, docs/testing/benchmark-methodology.md). Each scenario runs
# the shipped binaries (no race detector) on its own containers; FF_BENCH_* in test/load sets the
# warm-up, window, reps and trials. Results: docs/testing/results/<scenario>.json.
SCENARIO ?= L1b
PROFILE_DIR ?= tmp/profiles

bench: ## Every load scenario with the methodology's settings (60 s warm-up, 5 min window, 3 reps; hours), then the performance report
	scripts/bench/run-all.sh

bench-one: ## One load scenario, then the report: make bench-one SCENARIO=L6a (L1a L1b L2 L3 L4 WL L5a L5b L6a L6b L7 L8)
	scripts/bench/run-all.sh $(SCENARIO)

bench-smoke: ## Every load scenario, briefly (2 s warm-up, 10 s window, 1 rep, 2 trials, 20k events), into tmp/bench-smoke: proves they run, measures nothing
	FF_BENCH_WARMUP=2s FF_BENCH_DURATION=10s FF_BENCH_REPS=1 FF_BENCH_TRIALS=2 FF_BENCH_EVENTS=20000 \
		FF_BENCH_OUT=tmp/bench-smoke FF_BENCH_REPORT=tmp/bench-smoke/report.md scripts/bench/run-all.sh

bench-report: ## Re-render docs/testing/performance-report.md from docs/testing/results (keeps the hand-written analysis)
	go run ./scripts/bench -results docs/testing/results -report docs/testing/performance-report.md

profile-engine: ## CPU and heap profiles of the API, scheduler and a worker under L1b's load, into PROFILE_DIR (go tool pprof -top PROFILE_DIR/L1b-scheduler.cpu.pprof)
	FF_BENCH_PROFILE=$(PROFILE_DIR) FF_BENCH_REPS=1 FF_BENCH_DURATION=60s FF_BENCH_OUT=$(PROFILE_DIR) \
		go test -count=1 -timeout=30m -tags=e2e,load -run '^TestLoad_L1b_Throughput$$' -v ./test/e2e/

profile-stream: ## CPU and heap profiles of the market-data processor under L5a's 5,000 events/s, into PROFILE_DIR
	FF_BENCH_PROFILE=$(PROFILE_DIR) FF_BENCH_REPS=1 FF_BENCH_DURATION=60s FF_BENCH_OUT=$(PROFILE_DIR) \
		go test -count=1 -timeout=30m -tags=e2e,load -run '^TestLoad_L5a_StreamSustained$$' -v ./test/e2e/

# Kubernetes (task 09.06): Kustomize base and overlays under deploy/k8s; docs/guides/kubernetes.md.
k8s-tools: ## Install the pinned kustomize, kubeconform and kind with go install
	go install sigs.k8s.io/kustomize/kustomize/v5@v$(KUSTOMIZE_VERSION)
	go install github.com/yannh/kubeconform/cmd/kubeconform@v$(KUBECONFORM_VERSION)
	go install sigs.k8s.io/kind@v$(KIND_VERSION)

k8s-validate: ## Build every Kustomize overlay and check it against the Kubernetes schemas (kubeconform, strict)
	deploy/k8s/validate.sh

k8s-dry-run: ## kubectl apply --dry-run=server of every overlay on a local kind cluster (created if missing)
	deploy/k8s/kind.sh dry-run

k8s-smoke: ## Deploy overlays/dev on kind, run market-data-demo, kill the Raft leader and run it again (FF_K8S_KEEP=1 keeps the cluster)
	deploy/k8s/kind.sh smoke

k8s-down: ## Delete the local kind cluster
	deploy/k8s/kind.sh down

# Final validation (task 10.01, docs/release-checklist.md). verify-all runs every gate of the release
# one after the other, each into tmp/verify-all/<target>.log, and writes tmp/verify-all/summary.md
# with each one's result and duration; it does not stop at the first failure. It needs Docker, uv,
# Node 24 and Playwright's chromium (see test-e2e-ui), and takes about two hours. The fault and chaos
# suites run once each (fault-smoke, chaos-smoke): the multi-run targets rewrite the committed reports.
# VERIFY_STEPS can be narrowed: make verify-all VERIFY_STEPS="lint test-race".
VERIFY_STEPS ?= web-install lint lint-selftest ai-lint web-lint proto-check sqlc-check openapi-check ai-openapi-check web-api-check \
	docs-qa traceability-check k8s-validate compose-check \
	test-race cover-check ai-test web-test ai-eval \
	test-integration test-crash ai-test-integration \
	test-e2e test-e2e-raft test-e2e-ai test-e2e-secure test-e2e-ui observability-check \
	fault-smoke chaos-smoke images-check demo backup-restore-check

traceability: ## Regenerate docs/traceability.md from the spec and 00B, keeping its hand-written evidence
	go run ./scripts/ci -write

traceability-check: ## Fail if a requirement of the master spec lacks implementation or test evidence in docs/traceability.md
	go run ./scripts/ci

fault-smoke: ## One run of the Raft and streaming fault scenarios; renders no report (verify-all's fault subset)
	go test -count=1 -p 1 -timeout=$(FAULT_TIMEOUT) -tags=fault -run 'TestFault_' -v ./test/fault/raft/ ./test/fault/streaming/

verify-all: ## The release's full regression: VERIFY_STEPS in order, each one's result and duration in tmp/verify-all/summary.md
	scripts/ci/verify-all.sh $(VERIFY_STEPS)
