# Kubernetes

FlowForge on Kubernetes with Kustomize (task 09.06, an optional enhancement: `NFR-DEP-03`). The manifests in `deploy/k8s` map the Compose `full` topology onto Deployments, a StatefulSet and Jobs. They come with two overlays:

- **`dev`** runs on a local [kind](https://kind.sigs.k8s.io/) cluster, with dev-only Postgres and Kafka.
- **`prod-example`** is a starting point for a real cluster: TLS, external Postgres and Kafka, an ingress, and spread replicas.

There is no Helm chart.

What is validated, and how, is in [Validation](#validation). The limitations are at the [end](#limitations).

## Layout

| Path | What it holds |
|---|---|
| `deploy/k8s/base/` | The production-style base: one file per component, plus `common.yaml` (namespace, service account, the shared `flowforge-config` ConfigMap), `jobs.yaml`, `network-policies.yaml`. `FF_ENV=prod`. |
| `deploy/k8s/base/secrets.template.yaml` | The Secrets the base reads, one per service, with `REPLACE_ME` values. Not part of the build. |
| `deploy/k8s/overlays/dev/` | kind: single replicas except Raft, no autoscaling, `FF_ENV=dev`, plain HTTP, `dependencies.yaml` (Postgres, TimescaleDB, Kafka) and the dev Secrets. |
| `deploy/k8s/overlays/prod-example/` | An example to copy: registry images, external Kafka, `tls.yaml` (a certificate per service), `placement.yaml` (anti-affinity, spread, a 10 Gi Raft volume), `ingress.yaml`, larger autoscaling bounds. |
| `deploy/k8s/validate.sh`, `deploy/k8s/kind.sh` | The checks behind the `make k8s-*` targets. |

## From Compose to Kubernetes

| Compose service | Kubernetes | Notes |
|---|---|---|
| `raft-1..3` | StatefulSet `raft` (3), headless Service `raft`, a 1 Gi PVC each, PDB `maxUnavailable: 1` | [Raft on Kubernetes](#raft-on-kubernetes) |
| `flowforge-api` | Deployment and Service `flowforge-api` (HTTP 8080, gRPC 9090), HPA (2–6 at 70 % CPU), PDB | `FF_API_SHUTDOWN_DELAY=5s`, so a stopping pod leaves the endpoints first |
| `scheduler-1..3` | Deployment `scheduler` (3), PDB | Leadership through Raft (ADR-003): no Kubernetes leader election. `FF_SCHED_NODE_ID` is the pod name. |
| `worker-1..2` | Deployment `worker`, HPA (2–10) | `FF_WORKER_ID` is the pod name. The API key is in Secret `worker-token`. |
| `processor` | Deployment and Service `processor` (1) | — |
| `ai-ops`, `ai-init` | Deployment and Service `ai-ops` (mock mode); Job `ai-migrate` | The knowledge base is not synced: see the [limitations](#limitations). |
| `web` | Deployment and Service `web` (2) | nginx's upstream and resolver are fully qualified names. |
| `flowforge-migrate`, `flowforge-migrate-md`, `kafka-topics` | Jobs of the same names | Idempotent. Deleted 10 minutes after they finish, so the next `kubectl apply` runs them again. |
| `postgres`, `timescaledb`, `kafka` | `overlays/dev/dependencies.yaml` only | In production these are external. |
| `worker-bootstrap` | `make k8s-smoke`, or the commands [below](#first-install) | — |
| Prometheus, Grafana, Jaeger, Alertmanager | Not included | Use your cluster's monitoring stack: see [Observability](#observability). |

Every FlowForge pod:
- runs as its image's non-root user, with a read-only root filesystem, no privilege escalation, no capabilities and the runtime's seccomp profile;
- has no service-account token;
- has resource requests and limits, and startup, liveness and readiness probes on its service's `/healthz` and `/readyz`.

The namespace enforces Pod Security `restricted` (`baseline` in `dev`, for the database and Kafka images).

Ingress is denied by default. NetworkPolicies allow only these paths:

| To | From | Port |
|---|---|---|
| Raft | Raft peers | 7000, 7100 |
| Raft | API and schedulers | 7000 |
| API | Workers | 9090 |
| API | Dashboard proxy, `ai-ops` | 8080 |
| Processor | API, workers | 8085 |
| `ai-ops` | API, workers | 8000 |
| Dashboard | Anyone | 8080 |
| Every ops port | Namespaces labelled `flowforge.io/metrics-scraper=true` | the ops ports |

Egress is not restricted.

## Raft on Kubernetes

- **Node ids:**
  - Pod `raft-N` is Raft node N+1, because etcd Raft has no node 0.
  - The image has no shell, so an init container (the `curlimages/curl` image Compose already pins) writes `FF_RAFT_NODE_ID` into `/config/node.yaml`, and the node reads it through `FF_CONFIG_FILE`.
  - Env variables override a config file, so never set `FF_RAFT_NODE_ID` on the StatefulSet.
- **Peers:**
  - `FF_RAFT_PEERS` lists the stable names `raft-0.raft` … `raft-2.raft`.
  - The headless Service sets `publishNotReadyAddresses: true`. A node is ready only once it knows a leader, which needs the peers to resolve each other first.
- **`podManagementPolicy: Parallel`:** with an ordered start, `raft-1` would wait for `raft-0` to be ready, which needs a quorum.
- **Disruptions:** the PDB allows one voluntary disruption at a time, so two of three nodes keep the quorum. A rolling update replaces one pod at a time and waits for it to be ready.
- **Membership is static** (`FR-RAFT-11` is not implemented). Never scale the StatefulSet: a fourth pod is not a voter, and scaling down loses a voter.
- **A lost or deleted PVC** is a wiped node: follow [raft-quorum-loss.md](../runbooks/raft-quorum-loss.md) before you start it again.
- **Admin commands** run inside a pod:

  ```bash
  kubectl -n flowforge exec raft-0 -c raft -- /usr/local/bin/flowforge-raft status --addr 127.0.0.1:7000
  ```

  `transfer-leader`, `snapshot-now` and `compact` read `FF_RAFT_ADMIN_TOKEN` from the pod's environment.

## On kind (dev)

Requirements:

- Docker with about 6 GB free for the cluster;
- `kubectl`;
- Go, for `make k8s-tools`, which installs the pinned `kustomize`, `kubeconform` and `kind` into `$(go env GOPATH)/bin`.

```bash
make k8s-tools
make k8s-validate                 # no cluster: kustomize build + kubeconform for every overlay
make k8s-dry-run                  # creates the kind cluster "flowforge" if missing; server dry-run of every overlay
FF_K8S_KEEP=1 make k8s-smoke      # build, load, deploy overlays/dev, run the scenario below; keep the cluster
make k8s-down                     # delete the cluster
```

`make k8s-smoke` does the following:
1. Builds the images (`docker compose --profile full build …`, or skip it with `FF_K8S_SKIP_BUILD=1`) and loads them into kind.
2. Applies `overlays/dev` and waits for the Jobs, the Raft StatefulSet and the API.
3. Issues the workers' API key into Secret `worker-token`.
4. Runs the `market-data-demo` workflow to `SUCCEEDED`. This covers the scheduler, worker, processor, Kafka and TimescaleDB.
5. Force-deletes the Raft leader's pod, starts a second run at once, and requires it to succeed while Raft elects a new leader and the pod comes back.

With the cluster kept, use the stack through port-forwards:

```bash
kubectl --context kind-flowforge -n flowforge get pods
kubectl --context kind-flowforge -n flowforge port-forward svc/flowforge-api 18080:8080 &
kubectl --context kind-flowforge -n flowforge port-forward svc/web 18088:8080 &   # the dashboard
curl -fsS http://127.0.0.1:18080/readyz
FF_API_URL=http://127.0.0.1:18080 \
FF_API_KEY=ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc \
  go run ./cmd/flowforgectl api-keys list   # the dev admin key: dev only
```

The `dev` overlay keeps the databases in `emptyDir` volumes, so they are lost when their pod restarts. Raft's PVCs survive a restart.

## On a real cluster (prod-example)

Copy `overlays/prod-example`, then replace the following:
- the registry, versions and digests;
- the `example.com` and `example.internal` names;
- the issuer and the ingress class.

### Prerequisites

- **Kubernetes:**
  - a CNI that enforces NetworkPolicy;
  - a default StorageClass for the Raft PVCs;
  - metrics-server, for the HPAs;
  - at least three nodes, because Raft has a required anti-affinity.
- **Postgres 16** with `pgvector`, holding the `flowforge` and `aiops` databases. The roles and extension are those of `deploy/docker/postgres-init`.
- **TimescaleDB 2.31 on Postgres 16** for `marketdata` (ADR-013).
- **Kafka**, for example Strimzi or a managed service.
- Postgres and Kafka can be managed services or run by an operator (CloudNativePG, Strimzi). These manifests do not run them.
- **An ingress controller** (the example uses ingress-nginx) and **cert-manager**, or another source of TLS Secrets.

`FF_ENV=prod` refuses to start on any of the conditions in [hardening.md](../security/hardening.md#production-mode-refuses-insecure-defaults), so the overlay must provide:

- **Secrets:** every Secret of `base/secrets.template.yaml`. Create them with your secret manager (External Secrets, Sealed Secrets) or `kubectl create secret generic`, never from a committed file.
  - The DSNs need `sslmode=require`, `verify-ca` or `verify-full`.
  - `api-secrets` must not contain `FF_AI_BOOTSTRAP_KEY` (dev only).
  - Generate `FF_ADMIN_BOOTSTRAP_KEY` as `ff_` + a 12-character id + `_` + 32 random bytes in base64url:

    ```bash
    printf 'ff_%s_%s\n' "$(LC_ALL=C tr -dc 'a-z2-7' </dev/urandom | head -c 12)" \
      "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')"
    ```

- **Certificates:** one per service, in Secrets with the keys `tls.crt`, `tls.key` and `ca.crt`, all from one CA. `tls.yaml` mounts them at `/etc/flowforge/tls`. Usage: `server` serves TLS; `client` presents the certificate to another service.

  | Secret | DNS names | Usages |
  |---|---|---|
  | `raft-tls` | `raft-0.raft`, `raft-1.raft`, `raft-2.raft` (and `….flowforge.svc`) | server, client |
  | `api-tls` | `flowforge-api`, `flowforge-api.flowforge.svc` | server |
  | `scheduler-tls` | (none: a client certificate) | client |
  | `worker-tls` | (none: a client certificate) | client |
  | `ai-ops-tls` | `ai-ops`, `ai-ops.flowforge.svc` | server, client (its probes present it) |

  - On these links the internal gRPC runs over mTLS: Raft peers, the KV API and the workers' gRPC.
  - The REST API serves HTTPS without asking for a client certificate, so the kubelet's HTTPS probes work. The ingress re-encrypts to it.
  - `ai-ops` requires a client certificate, so its probes run Python with the pod's own.
  - The processor and the dashboard serve plain HTTP inside the cluster.
- **Kafka:** `FF_KAFKA_BROKERS` in the ConfigMap patch, plus `FF_KAFKA_SECURITY_PROTOCOL` and its companions ([configuration.md](../configuration.md)) for a TLS or SASL broker.

### First install

1. **Create the Secrets**, all except `worker-token`, and the certificates. Then apply:

   ```bash
   kubectl apply -k deploy/k8s/overlays/<yours>
   ```

   The Jobs migrate the databases and create the topics. Until then the services fail `/readyz` or restart.

2. **Issue the keys** that only the running API can issue, with the bootstrap admin key:

   ```bash
   kubectl -n flowforge port-forward svc/flowforge-api 18080:8080 &
   curl -fsS --cacert ca.crt -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' \
     -d '{"name":"k8s-workers","role":"worker"}' https://127.0.0.1:18080/api/v1/api-keys
   curl -fsS --cacert ca.crt -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' \
     -d '{"name":"ai-ops","role":"ai-readonly"}' https://127.0.0.1:18080/api/v1/api-keys
   ```

   With `api-tls` issued as in the table, the certificate's names don't include `127.0.0.1`. Add it to the certificate, or use `--resolve` or `--connect-to` with `https://flowforge-api:18080`.

3. **Store the keys:**
   - Put the first key, as `FF_WORKER_TOKEN`, in Secret `worker-token`. The worker pods wait in `CreateContainerConfigError` until it exists.
   - Put the second in `ai-ops-secrets` as `AI_FLOWFORGE_TOKEN`, then run `kubectl -n flowforge rollout restart deployment/ai-ops`.

4. **Check that it's up:**

   ```bash
   kubectl -n flowforge get pods
   kubectl -n flowforge exec raft-0 -c raft -- /usr/local/bin/flowforge-raft status --addr 127.0.0.1:7000
   ```

   The [operations guide](../operations.md) and the [runbooks](../runbooks/README.md) take it from there. Their commands use Compose names: on Kubernetes, use `kubectl -n flowforge exec` and `logs` on the same services.

### Upgrades

Follow the order in [operations.md](../operations.md#upgrades-and-migrations): back up, migrate, then roll the services. On Kubernetes:

1. Change the image tags in your overlay.
2. Delete the finished Jobs: `kubectl -n flowforge delete job -l app.kubernetes.io/component=migration`. A Job's pod template can't be changed in place.
3. Apply.

The migration Jobs run with the new image. Each Deployment rolls one pod at a time (`maxUnavailable: 0`), and the Raft StatefulSet updates one node at a time.

### Observability

The manifests include no Prometheus, Grafana, Jaeger or Alertmanager:
- **Metrics:** let your Prometheus scrape the ops ports listed in [observability.md](../architecture/observability.md), and label its namespace `flowforge.io/metrics-scraper=true` so the NetworkPolicy lets it in. The API serves `/metrics` on its REST port, which is HTTPS with TLS on.
- **Traces:** set `OTEL_EXPORTER_OTLP_ENDPOINT` in `flowforge-config` to your collector. Without it, spans are counted as dropped.
- **Alerts:** load the alert rules from `deploy/prometheus`.

## Validation

| Check | Command | Covers |
|---|---|---|
| Build and schema | `make k8s-validate` | `kustomize build` of each overlay. `kubeconform -strict` against the Kubernetes 1.37 schemas of every object, including the Secret template. The copies of `deploy/kafka/topics.yaml` and `deploy/docker/postgres-init` match their sources. CI runs it (workflow `k8s`). |
| Server dry-run | `make k8s-dry-run` | `kubectl apply --dry-run=server` of both overlays on kind. Fails on any error or warning, including a Pod Security warning. CI runs it. |
| Smoke | `make k8s-smoke` | `overlays/dev` deployed on kind, a workflow end to end, and a run that survives the Raft leader's pod being killed. Manual: it builds every image. |

`prod-example` is validated by schema and server dry-run only. It has never been deployed: that would need the external Postgres and Kafka, certificates and an ingress.

## Limitations

- **Knowledge base:** the `ai-ops` image does not contain it (`kb/`, `docs/`, `implementation/`), so AI investigations retrieve nothing until one is synced. To sync, run `python -m aiops.kb.ingest --path <dir>` in a Job that mounts the corpus, for example from a volume or an image built for it.
- **Raft membership is static:** three voters, never scaled (`FR-RAFT-11` is not implemented).
- **Processor:** one replica, as in Compose. More replicas would share the consumer group's partitions, but no test runs them.
- **Fixed names:** the dashboard's upstream and resolver name the `flowforge` namespace and the `cluster.local` domain. A different namespace or domain must patch `FF_WEB_API_UPSTREAM` and `FF_WEB_RESOLVER`.
- **No egress policy:** Postgres, Kafka and DNS addresses depend on the cluster.
- **Worker key:** the workers' API key is issued after the API's first start, by `make k8s-smoke` or by hand. There is no in-cluster bootstrap Job, which would need write access to Secrets.
- **HPAs:** they scale on CPU and need metrics-server. Queue depth (`flowforge_scheduler_queue_depth`) would be a better signal for workers, but needs a custom-metrics adapter.
- **Tested scope:** only a single-node kind cluster was tested. It can't show anti-affinity, zone spread or a node failure, only a pod failure.
