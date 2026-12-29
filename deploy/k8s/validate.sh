#!/usr/bin/env bash
# validate.sh (task 09.06; make k8s-validate): builds every overlay under deploy/k8s/overlays with
# kustomize and checks the result, and base/secrets.template.yaml, against the Kubernetes API schemas
# with kubeconform in strict mode (an unknown or misspelt field fails). Also fails when a file the
# manifests copy (kustomize reads nothing above a kustomization's directory) differs from its source.
# No cluster needed; kubeconform downloads the schemas once (cache: tmp/k8s/schemas).
#   FF_K8S_VERSION  the Kubernetes version to validate against (default 1.37.0, kind's node image)
# Tools: kustomize and kubeconform on PATH or in `go env GOPATH`/bin (make k8s-tools).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
PATH="$(go env GOPATH)/bin:$PATH"
version="${FF_K8S_VERSION:-1.37.0}"
out=tmp/k8s/build
mkdir -p "$out" tmp/k8s/schemas
rm -f "$out"/*.yaml

for tool in kustomize kubeconform; do
  command -v "$tool" >/dev/null || { echo "k8s-validate: $tool not found: run make k8s-tools" >&2; exit 1; }
done

fail=0
# same SOURCE COPY: the copy must match its source byte for byte.
same() {
  cmp -s "$1" "$2" || { echo "k8s-validate: $2 differs from $1 (cp $1 $2)" >&2; fail=1; }
}
same deploy/kafka/topics.yaml deploy/k8s/base/config/topics.yaml
src=deploy/docker/postgres-init dst=deploy/k8s/overlays/dev/postgres-init
[ "$(ls "$src")" = "$(ls "$dst")" ] || { echo "k8s-validate: $dst does not hold the files of $src" >&2; fail=1; }
for f in "$src"/*; do same "$f" "$dst/$(basename "$f")"; done

for overlay in deploy/k8s/overlays/*/; do
  name="$(basename "$overlay")"
  kustomize build "$overlay" >"$out/$name.yaml"
  echo "kustomize build $overlay: $(grep -c '^kind:' "$out/$name.yaml") objects"
  # Every object but the Namespace in namespace flowforge: an overlay without `namespace:` leaves its
  # own resources to kubectl's current namespace (default), where the pods cannot see them.
  stray="$(awk 'BEGIN { RS = "\n---\n" } !/(^|\n)kind: Namespace\n/ && !/\n  namespace: flowforge(\n|$)/ {
    match($0, /\nkind: [A-Za-z]+/); k = substr($0, RSTART + 7, RLENGTH - 7)
    match($0, /\n  name: [^\n]+/); print k "/" substr($0, RSTART + 9, RLENGTH - 9) }' "$out/$name.yaml")"
  [ -z "$stray" ] || { echo "k8s-validate: $overlay: not in namespace flowforge: $(printf "%s" "$stray" | tr "\n" " ")" >&2; fail=1; }
done

kubeconform -strict -summary -kubernetes-version "$version" -cache tmp/k8s/schemas \
  "$out"/*.yaml deploy/k8s/base/secrets.template.yaml || fail=1

exit "$fail"
