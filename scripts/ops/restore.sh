#!/usr/bin/env bash
# restore.sh DIR (task 09.05; docs/operations.md#backup-and-restore): restores a backup.sh backup
# into the running Compose stack. Every FlowForge service that writes is stopped first and started
# again at the end; the databases are dropped and recreated from the dumps (TimescaleDB with its
# pre/post-restore calls), and the Raft nodes' data directories are replaced while all three are
# stopped. Everything written since the backup is lost: this is a disaster-recovery step.
# FF_RESTORE_RESTART=0 leaves the stopped services stopped (backup-restore-check counts rows first).
set -euo pipefail

dir="${1:?usage: scripts/ops/restore.sh DIR}"
dir="$(cd "$dir" && pwd)"
compose=(docker compose --profile full)
for f in flowforge.dump aiops.dump marketdata.dump timescaledb.image; do
  [ -f "$dir/$f" ] || { echo "restore: $dir/$f is missing" >&2; exit 1; }
done

container() { "${compose[@]}" ps -a -q "$1"; }
pg="$(container postgres)"
md="$(container timescaledb)"
[ -n "$pg" ] && [ -n "$md" ] || { echo "restore: postgres and timescaledb must be running" >&2; exit 1; }
want="$(cat "$dir/timescaledb.image")"
have="$(docker inspect -f '{{.Config.Image}}' "$md")"
[ "$want" = "$have" ] || { echo "restore: the backup is from $want, the stack runs $have; restore needs the same TimescaleDB" >&2; exit 1; }
tool_image="$(docker inspect -f '{{.Config.Image}}' "$pg")"

# Stop every running service except the databases, Kafka and Raft (handled below). Plain loops
# and guarded arrays: macOS ships bash 3.2.
stopped=()
while read -r s; do
  case "$s" in postgres | timescaledb | kafka | raft-* | "") ;; *) stopped+=("$s") ;; esac
done < <("${compose[@]}" ps --services --status running)
if [ ${#stopped[@]} -gt 0 ]; then
  "${compose[@]}" stop "${stopped[@]}" >/dev/null
  echo "restore: stopped ${stopped[*]}"
fi

psql_pg() { "${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -q "$@"; }
for db in flowforge aiops; do
  psql_pg -d postgres -c "DROP DATABASE IF EXISTS $db WITH (FORCE);"
  # --create recreates the database with its dumped owner and extensions.
  "${compose[@]}" exec -T postgres pg_restore -U postgres --create --exit-on-error -d postgres <"$dir/$db.dump"
  echo "restore: $db"
done

psql_md() { "${compose[@]}" exec -T timescaledb psql -v ON_ERROR_STOP=1 -U md -q "$@"; }
psql_md -d postgres -c "DROP DATABASE IF EXISTS marketdata WITH (FORCE);" -c "CREATE DATABASE marketdata;"
psql_md -d marketdata -c "CREATE EXTENSION IF NOT EXISTS timescaledb;" -c "SELECT timescaledb_pre_restore();" >/dev/null
"${compose[@]}" exec -T timescaledb pg_restore -U md -d marketdata <"$dir/marketdata.dump" ||
  echo "restore: pg_restore reported errors on marketdata (expected only for the timescaledb extension itself)"
psql_md -d marketdata -c "SELECT timescaledb_post_restore();" >/dev/null
echo "restore: marketdata"

raft=()
for n in 1 2 3; do
  [ -f "$dir/raft-$n.tgz" ] && [ -n "$(container "raft-$n")" ] && raft+=("raft-$n")
done
if [ ${#raft[@]} -gt 0 ]; then
  "${compose[@]}" stop "${raft[@]}" >/dev/null
  for s in "${raft[@]}"; do
    docker run --rm --volumes-from "$(container "$s")" -v "$dir:/backup:ro" --entrypoint sh "$tool_image" \
      -c "find /data -mindepth 1 -delete && tar --numeric-owner -C /data -xzf /backup/$s.tgz"
    echo "restore: $s"
  done
  "${compose[@]}" start "${raft[@]}" >/dev/null
fi

if [ ${#stopped[@]} -gt 0 ] && [ "${FF_RESTORE_RESTART:-1}" = 0 ]; then
  echo "restore: left stopped (FF_RESTORE_RESTART=0): ${stopped[*]}"
elif [ ${#stopped[@]} -gt 0 ]; then
  "${compose[@]}" up -d --wait --wait-timeout 300 "${stopped[@]}" >/dev/null
  echo "restore: restarted ${stopped[*]}"
fi
echo "restore: done"
