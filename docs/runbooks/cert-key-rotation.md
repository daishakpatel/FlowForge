# Runbook: rotating certificates and keys

Planned rotation of the TLS certificates, the CA, API keys and the other secrets, and emergency
rotation after a leak. The mechanisms are described in [`hardening.md`](../security/hardening.md);
this runbook is the procedure.

## Symptoms

Rotation is planned work, or one of these makes it urgent:

- A certificate is close to its expiry: `openssl x509 -in <cert.pem> -noout -enddate`.
- After expiry: TLS handshakes fail (`x509: certificate has expired`) between the services, and
  workers, Raft peers or the AI service drop out.
- A secret leaked: it reached git (gitleaks fails in `security.yml`), a log, or someone who should
  not have it.
- An API key's owner left, or `flowforgectl api-keys list` shows a key used from where it should
  not be.

## Impact

- **Certificates are read at startup:** a rotated certificate takes effect when its service
  restarts. Restarting one instance at a time keeps the system available (the API drains,
  workers hand back or finish their tasks, schedulers fail over).
- **An expired certificate** cuts the links it protects: workers can't reach the API, Raft peers
  can't replicate (quorum loss), the AI service can't read FlowForge.
- **A rotated API key** keeps working for its overlap (default 1 h), so clients have time to
  switch; a revoked one is refused at once on the API instance that revoked it and within 30 s on
  the others.

## Diagnosis

```bash
# certificates: the files a deployment mounts (deploy/certs after make secure-certs; dev ones last 30 days)
for f in deploy/certs/*.pem; do printf '%s ' "$f"; openssl x509 -in "$f" -noout -enddate 2>/dev/null || echo "(key)"; done
# the certificate a TLS-enabled API actually serves (the plain dev stack serves HTTP: nothing to read)
openssl s_client -connect 127.0.0.1:8080 -servername flowforge-api </dev/null 2>/dev/null | openssl x509 -noout -subject -enddate
# API keys: name, role, expires_at, last_used_at (an admin key in FF_API_KEY; FF_API_URL if not local)
FF_API_KEY=ff_… flowforgectl api-keys list
```

Decide what to rotate: one service's certificate, the CA, an API key, or another secret.

## Mitigation

**A service certificate.** Issue a new certificate from the same CA with the service's DNS names
as SANs, replace the files `FF_TLS_CERT` and `FF_TLS_KEY` point at, and restart the service, one
instance at a time. In the dev Compose PKI: `make secure-certs`, then `make secure-down secure-up`
(the dev CA's key is never kept, so the dev PKI is always regenerated whole).

**The CA.** Two rolls:

1. Put the old and the new CA in the `FF_TLS_CA` file of every service, and restart each.
2. Issue every service a certificate from the new CA, and restart each.
3. Remove the old CA from the `FF_TLS_CA` files, and restart each again.

At every step each pair of services shares a CA it trusts, so no link drops.

**An API key.**

```bash
flowforgectl api-keys rotate <key_id> --overlap 1h   # prints the new secret once
# deploy the new secret to its user (FF_WORKER_TOKEN, AI_FLOWFORGE_TOKEN, ...) within the overlap
flowforgectl api-keys revoke <key_id>                # at once, for a leaked key: no overlap
```

**Other secrets** (database passwords in `FF_PG_DSN`, `FF_RAFT_ADMIN_TOKEN`, `FF_AI_SERVICE_KEY`,
the model provider key): change the secret at its source, update the `_FILE` the services read,
and restart them. A leaked secret is rotated, never allowlisted.

## Verification

- `openssl s_client` (above) shows the new expiry; `make secure-smoke` passes on the dev profile.
- `GET /api/v1/cluster/status` shows every worker `ACTIVE`, a scheduler leader and Raft available.
- The old API key is refused (401) after its overlap or revocation; `audit_log` has the rotation
  and the refusals.

## Escalation

Escalate to the security owner for any leaked secret, before rotating, so the exposure is
assessed. Escalate to the platform owner when a restart with the new certificate fails its
handshakes: keep both certificates and the error.

## Related alerts

None. No alert watches certificate expiry yet: check expiry dates when a certificate is issued
and schedule the rotation (see [`limitations.md`](../limitations.md)). An expired certificate
shows up as `ServiceDown`, `RaftQuorumLost` or `WorkerLeaseExpirySpike`.
