# Hardening

How to run FlowForge with TLS, keep secrets out of images, rotate API keys and keep the dependency scans green (task 09.01). The risks these controls answer, and what they leave, are in the [threat model](threat-model.md). Every variable named here is in [configuration](../configuration.md).

## Production mode refuses insecure defaults

With `FF_ENV=prod` a service will not start while any of these holds. Each refusal is a startup error naming the variable:

| Rule | Services |
|---|---|
| `FF_ADMIN_BOOTSTRAP_KEY` unset, or one of the dev keys published in `docker-compose.yml` | api |
| `FF_AI_BOOTSTRAP_KEY` set (dev/test only) or `FF_AUTH_DISABLED=true` | api |
| A Postgres DSN that is the built-in dev default (a public password) | api, scheduler, worker |
| A Postgres DSN without `sslmode=require`, `verify-ca` or `verify-full` ¹ | api, scheduler, worker |
| No `FF_TLS_CERT`/`FF_TLS_KEY`/`FF_TLS_CA`, or `FF_TLS_CLIENT_AUTH` other than `require`, on a service that serves internal gRPC ¹ | api, raft |
| No `FF_TLS_CA`, `FF_TLS_CERT` and `FF_TLS_KEY` on a service that dials internal gRPC ¹ | scheduler, worker |
| `FF_WORKER_TOKEN` unset | worker |
| `FF_AI_TOKEN` set with an `http://` `FF_AI_URL` ¹ | api, worker |

¹ `FF_ALLOW_PLAINTEXT=true` lifts these transport rules only, for a deployment whose network already encrypts (a service mesh). The dev keys and dev DSNs stay refused.

The startup log prints the effective configuration with every secret as `***` (`Redacted()`).

## Secrets from files

Any secret variable `X` can instead be given as `X_FILE`, the path of a file holding it: a Docker or Kubernetes secret mounted read-only. A trailing newline is trimmed. Setting both `X` and `X_FILE` is an error, and an unreadable file is an error naming `X_FILE`, never the content. Examples: `FF_PG_DSN_FILE`, `FF_ADMIN_BOOTSTRAP_KEY_FILE`, `FF_WORKER_TOKEN_FILE`, `FF_RAFT_ADMIN_TOKEN_FILE`. The AI service reads `AI_DB_URL_FILE`, `AI_FLOWFORGE_TOKEN_FILE`, `AI_OPENAI_API_KEY_FILE` and `FF_AI_SERVICE_KEY_FILE` the same way. Images never contain secrets: they come from the environment or these files at run time.

## Enabling TLS

TLS is off unless a service is given a certificate. The same variables turn it on everywhere:

| Variable | Meaning |
|---|---|
| `FF_TLS_CERT`, `FF_TLS_KEY` | This service's PEM certificate and key. Served on its listeners and presented as its client certificate when it calls another service. |
| `FF_TLS_CA` | The CA that verifies peers: client certificates on internal listeners, and the servers this service calls. |
| `FF_TLS_CLIENT_AUTH=require` | The Raft ports (peer transport and KV API) and the API's worker gRPC refuse any client without a certificate from `FF_TLS_CA`. |

What each link uses once configured:

| Link | Protection |
|---|---|
| Client → REST API (`:8080`) | Server TLS. Clients authenticate with API keys; the REST API never asks for a client certificate, so browsers and `curl` keep working. A plain-HTTP request to the TLS port gets 400. |
| Worker → API worker gRPC (`:9090`) | mTLS plus the worker API key. |
| Raft peer ↔ peer, API/scheduler → Raft KV (`:7000`) | mTLS. The `Admin` service also needs `FF_RAFT_ADMIN_TOKEN`. |
| Worker → AI service | HTTPS (`FF_AI_URL=https://…`), verified with the worker's `FF_TLS_CA`; the worker presents its certificate. The AI service runs under uvicorn with `UVICORN_SSL_CERTFILE`, `UVICORN_SSL_KEYFILE`, `UVICORN_SSL_CA_CERTS` and `UVICORN_SSL_CERT_REQS=2` (require a client certificate). |
| AI service → internal read API | HTTPS (`AI_FLOWFORGE_URL=https://…`), verified with `AI_FLOWFORGE_CA`, plus the `ai-readonly` key. |
| Services → Postgres | `sslmode` in the DSN (`require`, `verify-ca`, `verify-full`). |
| Services → Kafka | `FF_KAFKA_SECURITY_PROTOCOL=SSL` or `SASL_SSL` with `FF_KAFKA_TLS_CA`; `SASL_*` with `FF_KAFKA_SASL_MECHANISM`, `_USERNAME`, `_PASSWORD`. Configuration only: the Compose broker stays plaintext and no test runs against a TLS broker. |
| `/metrics`, `/healthz`, `/readyz` | Plain HTTP on the scheduler, worker, Raft, producer and processor HTTP ports. The API serves them on its REST port, so with TLS they are HTTPS there and Prometheus needs the CA to scrape it. Keep all of them on a private network. |

`flowforgectl` talks to an HTTPS API signed by a private CA when `FF_TLS_CA` names that CA.

### The secure Compose profile

```bash
make secure-certs     # a throwaway dev CA and one certificate per service in deploy/certs (gitignored)
make secure-up        # the dev stack plus docker-compose.secure.yml: core, raft and ai profiles over TLS/mTLS
make secure-smoke     # a failing workflow is investigated by the AI service over mTLS; plain HTTP and a client without a certificate are refused
make secure-down
make test-e2e-secure  # the same loop in-process: Raft, API, scheduler, worker and the AI service, all over mTLS
```

`scripts/dev/gen-certs.sh [dir]` writes `ca.pem` and, for `flowforge-api`, `raft-1`…`raft-3`, `scheduler`, `worker`, `ai-ops` and `client`, a `<name>.pem` and `<name>-key.pem` valid for its Compose host names, `localhost` and `127.0.0.1`, for 30 days (`go run ./scripts/dev/gencerts -days N` for another validity). The CA's key is never written, so to rotate the dev PKI run it again and restart the stack. The keys are mode 0644 so the non-root containers can read them; dev only.

The profile keeps `FF_ENV=dev`, the published dev keys and plaintext Postgres, Kafka and metrics: it proves the TLS wiring, not a production deployment. Prometheus cannot scrape `flowforge-api:8080` or `ai-ops:8000` under it (they serve HTTPS).

### Production certificates

Issue certificates from your own CA (or a service mesh), with each service's DNS names as SANs; the dev generator is not for production. Certificates are read at startup, so to rotate one, replace the files and restart the service. To rotate the CA, put both the old and the new CA in the `FF_TLS_CA` file, roll every service onto certificates from the new CA, then remove the old CA from the file and roll again.

## Rotating and revoking API keys

| Action | How | Effect |
|---|---|---|
| Create | `flowforgectl api-keys create --name n --role r [--expires-at RFC3339]` | The secret is printed once and stored only as a hash. |
| Rotate | `flowforgectl api-keys rotate <key_id> [--overlap 1h]` (`POST /api/v1/api-keys/{id}/rotate`) | A new key with the same name, role and expiry. The old key keeps working until the overlap ends (default 1h, `0` ends it now, at most 168h), then is refused as expired. Deploy the new secret within the overlap. |
| Revoke | `flowforgectl api-keys revoke <key_id>` | Refused at once on the API instance that revoked it, and within 30 s on the others (the key cache TTL, `auth.CacheTTL`). |
| Audit use | `flowforgectl api-keys list` | `last_used_at`, written at most once a minute per key and only when a lookup misses the cache: accurate to about a minute. |

Every key change and every refused request is a row in `audit_log`.

**Lockout.** After 10 requests with a wrong secret for one key id from one address within 15 minutes, further wrong secrets for that key id from that address get 429 with `Retry-After` until the window ends. The right secret always gets through: key ids are not secret (they appear in lists, audit rows and logs), so a lockout that refused the right secret would let anyone who knows a key id lock its owner out, all clients behind one load balancer included. Each refused attempt, locked-out ones included, is audited as `denied`. Only well-formed keys are counted; requests without a key or with a malformed one are not. The counter is per API instance and in memory (at most 10 000 address and key-id pairs; when full, every pair not locked out is dropped, never a locked-out one), so with N instances an attacker gets up to 10 × N guesses per window; the 256-bit secrets make guessing hopeless either way, so the lockout mainly limits noise and log volume.

## Dependency, secret and filesystem scans

`.github/workflows/security.yml` runs on every push and pull request to `main` and `develop`, and weekly:

| Job | Checks | Fails on |
|---|---|---|
| govulncheck + allowlist | `go run ./scripts/ci/allowlist` (exceptions valid, none expired), then `govulncheck ./...` | an expired or malformed exception; any reachable Go vulnerability |
| pip-audit | the AI service's locked dependencies (`uv export`) | any known vulnerability not in the allowlist |
| npm audit | the dashboard (`web/`) | high or critical |
| gitleaks | the full git history, with `.gitleaks.toml` | any secret |
| trivy fs + SBOM | the repository (vulnerabilities and secrets); then an SPDX JSON SBOM from syft, uploaded as the `sbom` artifact | high or critical |
| scanner self-test | pip-audit and trivy against `test/fixtures/security/vulnerable` (PyYAML 5.3.1, CVE-2020-14343) | either scanner *not* flagging it |

Scanner versions are pinned in the workflow and in [versions](../decisions/versions.md).

**Exceptions.** A Go or npm finding is fixed, never excepted. A pip-audit or trivy finding with no fixed release may go in `.security/allowlist.yaml` with its id, tool, package, reason and an `expires` date at most 90 days ahead. When an entry expires CI fails, and the entry is fixed, or reviewed and renewed. `.gitleaks.toml` allowlists only reviewed non-secrets: the published dev keys (refused in production), made-up keys in test code, and one line of spec prose. A real secret that reaches git is rotated, never allowlisted.

## Container images

Every service image (task 09.02; the list is in the [quickstart](../guides/quickstart.md#images)):

- **Build:** multi-stage, with base images pinned by tag and digest ([versions](../decisions/versions.md)).
- **Go binaries:** static, built with `-trimpath`, stripped, and stamped with their version and commit.
- **Runtime:** a non-root UID (65532 for distroless, 10001 for the AI service, 101 for nginx), no shell in the Go images, and a `HEALTHCHECK`.
- **Compose:** runs them with a read-only root filesystem, a tmpfs `/tmp`, `no-new-privileges`, every capability dropped and a memory limit.
- **Secrets:** none are baked into an image. They come from the environment or `_FILE` paths at run time; the Compose keys are the published dev-only ones.

`.github/workflows/images.yml` runs on every push and pull request to `main` and `develop`, and weekly:

| Job | Checks | Fails on |
|---|---|---|
| hadolint + compose config | every `deploy/docker/Dockerfile.*`; `docker compose config` for each profile and the secure override | any hadolint finding; an invalid profile |
| build, non-root, scan, boot core | every image builds; its `USER` is not root and it has a `HEALTHCHECK` (sizes go to the job summary); `trivy image --ignore-unfixed` on each; profile `core` boots with every container healthy and every process non-root, and no Kafka or Raft; profile `ui` boots healthy | a root image or a missing healthcheck; a high or critical finding that has a fixed package and is not in `.security/allowlist.yaml`; an unhealthy, crash-looping or root container |

**Base-image findings.** The AI service and dashboard images upgrade their OS packages at build time, so every published fix is in the image; the Go images are distroless and static. A finding with no fixed package yet (Debian marks it `affected`, `will_not_fix` or `fix_deferred`) cannot be removed by a rebuild, so the scan skips it (`--ignore-unfixed`) and the weekly run fails as soon as a fix is published. A finding that has a fix but cannot take it yet goes in the allowlist with a reason and an expiry, as above. On 2026-12-13 the AI service image carried 47 high and 0 critical unfixed findings in Debian 13 packages, and the other nine images none.
