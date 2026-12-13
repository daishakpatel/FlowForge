#!/usr/bin/env bash
# check-images.sh (task 09.02): the image and profile checks of make images-check / compose-check and
# CI (.github/workflows/images.yml).
#   check-images.sh                  build every FlowForge image (Compose profiles full + producer);
#                                    check each runs as a non-root user and has a HEALTHCHECK; print sizes
#   check-images.sh --config         `docker compose config` for every profile and the secure override
#   check-images.sh --boot PROFILE…  start the profiles, wait until healthy, then check every container is
#                                    healthy (or a job that exited 0) and its processes run as non-root;
#                                    profile core must also run no Kafka and no Raft. Leaves the stack up.
# Exits non-zero on the first failed check.
set -euo pipefail
cd "$(dirname "$0")/../.."

images=(flowforge-api flowforge-scheduler flowforge-worker flowforge-processor flowforge-producer
  flowforge-migrate flowforgectl flowforge-raft flowforge-aiops flowforge-web)
profiles=(core ha streaming producer ai ui observability full raft)
fail() { echo "FAIL: $*" >&2; exit 1; }

case "${1:-}" in
--config)
  for p in "${profiles[@]}"; do
    docker compose --profile "$p" config --quiet || fail "profile $p: invalid Compose config"
    echo "profile $p: ok ($(docker compose --profile "$p" config --services | wc -l | tr -d ' ') services)"
  done
  docker compose -f docker-compose.yml -f docker-compose.secure.yml --profile ha --profile ai config --quiet ||
    fail "the secure override: invalid Compose config"
  echo "secure override: ok"
  ;;

--boot)
  shift
  [ $# -gt 0 ] || fail "usage: check-images.sh --boot PROFILE..."
  args=()
  for p in "$@"; do args+=(--profile "$p"); done
  docker compose "${args[@]}" up -d --build --wait --wait-timeout 600
  bad=0
  while read -r name; do
    read -r status code health < <(docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}}' "$name")
    if [ "$status" = exited ]; then
      if [ "$code" = 0 ]; then echo "$name: job done"; else echo "$name: exited $code" >&2; bad=1; fi
      continue
    fi
    [ "$status" = running ] || { echo "$name: $status (a crash loop restarts it)" >&2; bad=1; continue; }
    [ "$health" = healthy ] || [ "$health" = - ] || { echo "$name: $status, health $health" >&2; bad=1; }
    # Every process of a FlowForge container runs as non-root (third-party images are not ours to change).
    if [[ "$(docker inspect -f '{{.Config.Image}}' "$name")" == flowforge* ]]; then
      uids="$(docker top "$name" -eo pid,uid | awk 'NR > 1 {print $2}' | sort -u | tr '\n' ' ')"
      [[ " $uids" != *" 0 "* ]] || { echo "$name: a process runs as root (uids: $uids)" >&2; bad=1; }
      echo "$name: $health, uid $uids"
    else
      echo "$name: $health"
    fi
  done < <(docker compose "${args[@]}" ps -a --format '{{.Name}}')
  if [ "$*" = core ]; then
    running="$(docker compose "${args[@]}" ps --format '{{.Service}}')"
    if grep -Eq '^(kafka|raft-[0-9])$' <<<"$running"; then
      fail "profile core runs Kafka or Raft: $(tr '\n' ' ' <<<"$running")"
    fi
  fi
  [ "$bad" = 0 ] || fail "some containers are not healthy or run as root"
  echo "OK: every container of $* is healthy (or done) and non-root"
  ;;

"")
  docker compose --profile full --profile producer build
  printf '\n%-22s %-8s %-12s %s\n' IMAGE USER HEALTHCHECK SIZE
  for img in "${images[@]}"; do
    ref="$img:dev"
    user="$(docker image inspect -f '{{.Config.User}}' "$ref")"
    uid="${user%%:*}"
    { [ -n "$uid" ] && [ "$uid" != 0 ] && [ "$uid" != root ]; } || fail "$ref runs as root (USER '$user')"
    hc="$(docker image inspect -f '{{if .Config.Healthcheck}}yes{{else}}no{{end}}' "$ref")"
    [ "$hc" = yes ] || fail "$ref has no HEALTHCHECK"
    size="$(docker image inspect -f '{{.Size}}' "$ref" | awk '{printf "%.1f MB", $1 / 1000000}')"
    printf '%-22s %-8s %-12s %s\n' "$img" "$uid" "$hc" "$size"
  done
  ;;

*) fail "usage: check-images.sh [--config | --boot PROFILE...]" ;;
esac
