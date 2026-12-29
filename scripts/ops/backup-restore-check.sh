#!/usr/bin/env bash
# backup-restore-check.sh (task 09.05; make backup-restore-check; nightly after the demo): proves the
# backup and restore procedure of docs/operations.md on a stack that holds data (run make demo
# first). It stops FlowForge's own services (so nothing writes between the count and the dump),
# counts every table's rows, backs up, destroys the stack with its volumes, starts it fresh,
# restores without restarting the services, and checks that every count is back; then it starts
# everything and checks that a scheduler leads with Raft available (the epoch fence accepted the
# restored state) and that a new workflow run succeeds. Pausing the writers makes the comparison
# exact; the backup itself does not need it (docs/operations.md).
# shellcheck source=scripts/demo/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/../demo/lib.sh"

work="${FF_BACKUP_CHECK_DIR:-tmp/backup-check}"
rm -rf "$work" && mkdir -p "$work"

# counts: one "db.table count" line per table, exact counts, sorted.
counts() {
  local q="SELECT format('SELECT %L || '' '' || count(*) FROM %I.%I;', table_schema || '.' || table_name, table_schema, table_name)
           FROM information_schema.tables
           WHERE table_type = 'BASE TABLE'
             AND table_schema NOT IN ('pg_catalog', 'information_schema')
             AND table_schema NOT LIKE '\\_timescaledb%' AND table_schema NOT LIKE 'timescaledb\\_%'
             AND table_schema <> 'toolkit_experimental'"
  for db in flowforge aiops; do
    "${compose[@]}" exec -T postgres psql -U postgres -d "$db" -Atc "$q" |
      "${compose[@]}" exec -T postgres psql -U postgres -d "$db" -At | sed "s/^/$db./"
  done
  "${compose[@]}" exec -T timescaledb psql -U md -d marketdata -Atc "$q" |
    "${compose[@]}" exec -T timescaledb psql -U md -d marketdata -At | sed 's/^/marketdata./'
}

step "1. Stop the writers, then count every table's rows"
writers=()
while read -r s; do
  case "$s" in postgres | timescaledb | kafka | raft-* | "") ;; *) writers+=("$s") ;; esac
done < <("${compose[@]}" ps --services --status running)
[ ${#writers[@]} -eq 0 ] || "${compose[@]}" stop "${writers[@]}"
counts | sort >"$work/before.txt"
rows="$(awk '{s += $2} END {print s}' "$work/before.txt")"
echo "$(wc -l <"$work/before.txt" | tr -d " ") tables, $rows rows"
[ "$rows" -gt 0 ] || fail "the stack holds no data; run make demo first"
grep -q '^flowforge.public.workflow_runs [1-9]' "$work/before.txt" || fail "no workflow runs to back up; run make demo first"

step "2. Back up"
scripts/ops/backup.sh "$work/backup"

step "3. Lose everything: containers and volumes"
"${compose[@]}" down -v
make --no-print-directory stack-up STACK=full

step "4. Restore"
FF_RESTORE_RESTART=0 scripts/ops/restore.sh "$work/backup"

step "5. Every table's rows are back (before any service starts and writes)"
counts | sort >"$work/after.txt"
if ! diff "$work/before.txt" "$work/after.txt"; then
  fail "row counts differ after the restore (before < >, after)"
fi
echo "all $(wc -l <"$work/after.txt" | tr -d " ") tables match"

step "6. The restored cluster works"
make --no-print-directory stack-up STACK=full
wait_for 120 "the API" api GET /api/v1/cluster/status
leader_and_raft() {
  api GET /api/v1/cluster/status | json 'd["scheduler"]["leader_id"] and d["raft"]["available"]' | grep -qx True
}
wait_for 120 "a scheduler leader with Raft available" leader_and_raft
run="$(start_run market-data-demo)"
status="$(wait_run "$run" 300)"
[ "$status" = SUCCEEDED ] || fail "run $run of market-data-demo ended $status after the restore"
echo "run $run: $status"
echo
echo "backup-restore-check: PASS ($rows rows in $(wc -l <"$work/before.txt" | tr -d " ") tables restored; backup in $work/backup)"
