#!/usr/bin/env bash
# backup.sh DIR (task 09.05; docs/operations.md#backup-and-restore): backs up the running Compose
# stack's state into DIR: the flowforge and aiops databases (Postgres), marketdata (TimescaleDB)
# and the three Raft nodes' data directories.
#
# Order matters: Postgres first, then Raft. The scheduler epoch comes from a Raft counter and
# Postgres only records epochs Raft already issued, so a Raft copy taken after the Postgres dump
# holds a counter at least as high as the dumped cluster_state.epoch, and a restored scheduler is
# never fenced out by its own database. Raft nodes are copied one at a time (stop, copy, start,
# healthy), so the cluster keeps its quorum throughout; with no Raft nodes running (local
# coordination) that step is skipped.
set -euo pipefail

dir="${1:?usage: scripts/ops/backup.sh DIR}"
mkdir -p "$dir"
dir="$(cd "$dir" && pwd)"
compose=(docker compose --profile full)

container() { "${compose[@]}" ps -a -q "$1"; }
wait_healthy() {
  local id="$1" s=""
  for _ in $(seq 1 60); do
    s="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id")"
    [ "$s" = healthy ] && return 0
    sleep 2
  done
  echo "backup: $id is $s after 2 minutes" >&2
  return 1
}

pg="$(container postgres)"
md="$(container timescaledb)"
[ -n "$pg" ] && [ -n "$md" ] || { echo "backup: postgres and timescaledb must be running" >&2; exit 1; }
# A helper image with tar: the Postgres image, already present wherever the stack runs.
tool_image="$(docker inspect -f '{{.Config.Image}}' "$pg")"

for db in flowforge aiops; do
  "${compose[@]}" exec -T postgres pg_dump -U postgres -Fc "$db" >"$dir/$db.dump"
  echo "backup: $db → $dir/$db.dump"
done
"${compose[@]}" exec -T timescaledb pg_dump -U md -Fc marketdata >"$dir/marketdata.dump"
docker inspect -f '{{.Config.Image}}' "$md" >"$dir/timescaledb.image" # restore needs the same TimescaleDB version
echo "backup: marketdata → $dir/marketdata.dump"

for n in 1 2 3; do
  id="$(container "raft-$n")"
  if [ -z "$id" ] || [ "$(docker inspect -f '{{.State.Running}}' "$id")" != true ]; then
    echo "backup: raft-$n is not running; Raft skipped"
    continue
  fi
  "${compose[@]}" stop "raft-$n" >/dev/null
  docker run --rm --volumes-from "$id" -v "$dir:/backup" --entrypoint tar "$tool_image" \
    --numeric-owner -C /data -czf "/backup/raft-$n.tgz" .
  "${compose[@]}" start "raft-$n" >/dev/null
  wait_healthy "$id"
  echo "backup: raft-$n → $dir/raft-$n.tgz"
done

date -u +%Y-%m-%dT%H:%M:%SZ >"$dir/taken-at"
echo "backup: done ($(du -sh "$dir" | cut -f1))"
