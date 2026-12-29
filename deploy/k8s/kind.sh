#!/usr/bin/env bash
# kind.sh (task 09.06): FlowForge on a local kind cluster (docs/guides/kubernetes.md).
#   kind.sh dry-run  create the cluster if it is missing, then `kubectl apply --dry-run=server` every
#                    overlay; fails on an error or a PodSecurity warning (make k8s-dry-run)
#   kind.sh smoke    dry-run, then deploy overlays/dev, run the market-data-demo workflow, kill the Raft
#                    leader's pod and run it again (make k8s-smoke); deletes the cluster at the end
#   kind.sh down     delete the cluster (make k8s-down)
# Environment:
#   FF_K8S_CLUSTER     the cluster's name (default flowforge; the kubectl context is kind-NAME)
#   FF_K8S_NODE_IMAGE  the node image (default: the pinned kind's own, below)
#   FF_K8S_KEEP=1      smoke keeps the cluster (make k8s-down removes it)
#   FF_K8S_SKIP_BUILD=1  smoke loads the flowforge-*:dev images already built instead of building them
#   FF_K8S_PORT        the local port of smoke's port-forward to the API (default 18080)
# Tools: kind, kustomize (make k8s-tools), kubectl, docker.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
PATH="$(go env GOPATH)/bin:$PATH"

cluster="${FF_K8S_CLUSTER:-flowforge}"
ctx="kind-$cluster"
# kind v0.33.0's default node image (sigs.k8s.io/kind pkg/apis/config/defaults); docs/decisions/versions.md.
node_image="${FF_K8S_NODE_IMAGE:-kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}"
port="${FF_K8S_PORT:-18080}"
images=(flowforge-api:dev flowforge-scheduler:dev flowforge-worker:dev flowforge-processor:dev flowforge-raft:dev
  flowforge-migrate:dev flowforgectl:dev flowforge-aiops:dev flowforge-web:dev)

k() { kubectl --context "$ctx" -n flowforge "$@"; }
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
die() { echo "FAIL: $*" >&2; exit 1; }

cluster_up() {
  if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
    echo "kind cluster $cluster: exists"
  else
    kind create cluster --name "$cluster" --image "$node_image" --wait 180s
  fi
}

dry_run() {
  cluster_up
  local overlay log
  for overlay in deploy/k8s/overlays/*/; do
    say "kubectl apply --dry-run=server: $overlay"
    # The overlay's Namespace for real (kustomize puts it first): namespaced objects are dry-run only
    # into a namespace that exists, and Pod Security judges them by the namespace's live labels.
    kustomize build "$overlay" | awk '/^---$/ { exit } { print }' | kubectl --context "$ctx" apply -f - >/dev/null
    log="$(kustomize build "$overlay" | kubectl --context "$ctx" apply --dry-run=server -f - 2>&1)" || { echo "$log"; die "$overlay: dry-run failed"; }
    echo "$log" | tail -3
    echo "$(echo "$log" | grep -c '(server dry run)') objects accepted"
    if echo "$log" | grep -i 'warning'; then die "$overlay: the server warned (above)"; fi
  done
}

# wait_raft_ready: the three Raft pods ready again.
wait_raft_ready() { k rollout status statefulset/raft --timeout=300s; }

smoke() {
  dry_run
  if [ "${FF_K8S_SKIP_BUILD:-0}" != 1 ]; then
    say "building the images"
    docker compose --profile full build flowforge-api scheduler-1 worker-1 processor raft-1 flowforge-migrate kafka-topics ai-ops web
  fi
  say "loading the images into kind"
  kind load docker-image --name "$cluster" "${images[@]}"

  say "deploying overlays/dev"
  kustomize build deploy/k8s/overlays/dev | kubectl --context "$ctx" apply -f -
  k wait --for=condition=complete --timeout=600s job/flowforge-migrate job/flowforge-migrate-md job/kafka-topics job/ai-migrate
  wait_raft_ready
  k rollout status deployment/flowforge-api --timeout=300s

  # The API serves only through the port-forward; it ends with this script.
  k port-forward svc/flowforge-api "$port:8080" >/dev/null 2>&1 &
  pf=$!
  trap 'kill "$pf" 2>/dev/null || true' EXIT
  export FF_API_URL="http://127.0.0.1:$port"
  # shellcheck source=scripts/demo/lib.sh
  source scripts/demo/lib.sh # the Compose dev admin key, which overlays/dev seeds (dev only)
  wait_for 60 "the API through the port-forward" curl -fsS "$FF_API_URL/readyz"

  if ! k get secret worker-token >/dev/null 2>&1; then
    say "issuing the workers' API key"
    key="$(api POST /api/v1/api-keys '{"name":"k8s-workers","role":"worker"}' | json 'd["key"]')"
    [ -n "$key" ] || die "no worker key"
    k create secret generic worker-token --from-literal=FF_WORKER_TOKEN="$key" >/dev/null
  fi
  for d in scheduler worker processor ai-ops web; do k rollout status "deployment/$d" --timeout=300s; done

  say "workflow: market-data-demo"
  scripts/demo/seed.sh
  run="$(start_run market-data-demo)"
  status="$(wait_run "$run" 300)"
  tasks "$run"
  [ "$status" = SUCCEEDED ] || die "run $run ended $status"
  echo "run $run: $status"

  say "killing the Raft leader's pod"
  leader="$(k exec raft-0 -c raft -- /usr/local/bin/flowforge-raft status --addr 127.0.0.1:7000 | json 'd["leaderId"]')"
  [ -n "$leader" ] && [ "$leader" != 0 ] || die "no Raft leader"
  k delete pod "raft-$((leader - 1))" --grace-period=0 --force
  run="$(start_run market-data-demo)"
  status="$(wait_run "$run" 300)"
  tasks "$run"
  [ "$status" = SUCCEEDED ] || die "run $run, started as the Raft leader was killed, ended $status"
  echo "run $run, started as the Raft leader (node $leader) was killed: $status"
  wait_raft_ready

  say "PASS"
  if [ "${FF_K8S_KEEP:-0}" = 1 ]; then
    echo "cluster $cluster kept (kubectl --context $ctx -n flowforge get pods; make k8s-down removes it)"
  else
    kind delete cluster --name "$cluster"
  fi
}

case "${1:-}" in
  dry-run) dry_run ;;
  smoke) smoke ;;
  down) kind delete cluster --name "$cluster" ;;
  *) echo "usage: $0 dry-run|smoke|down" >&2; exit 2 ;;
esac
