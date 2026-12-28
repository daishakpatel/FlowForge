#!/usr/bin/env bash
# capture-env.sh writes the benchmark environment (task 09.03) to <dir>/env.json: the machine,
# the toolchain, the pinned images the scenarios run and a hash of the settings that shape the
# numbers. Every results directory carries one, so a number is never read without its machine.
#
#   scripts/bench/capture-env.sh docs/testing/results
set -euo pipefail

out="${1:-docs/testing/results}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
mkdir -p "$out"

if [[ "$(uname -s)" == Darwin ]]; then
  cpu="$(sysctl -n machdep.cpu.brand_string)"
  cores="$(sysctl -n hw.ncpu)"
  mem_gb="$(( $(sysctl -n hw.memsize) / 1024 / 1024 / 1024 ))"
  os="macOS $(sw_vers -productVersion)"
  load="$(sysctl -n vm.loadavg | tr -d '{}' | xargs)"
else
  cpu="$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)"
  cores="$(nproc)"
  mem_gb="$(( $(grep MemTotal /proc/meminfo | awk '{print $2}') / 1024 / 1024 ))"
  os="$(. /etc/os-release && echo "$PRETTY_NAME") $(uname -r)"
  load="$(cut -d' ' -f1-3 /proc/loadavg)"
fi
disk="$(df -h "$root" | awk 'NR==2 {print $2 " total, " $4 " free"}')"
docker_v="$(docker version --format '{{.Server.Version}}' 2>/dev/null || echo unavailable)"
docker_mem="$(docker info --format '{{.MemTotal}}' 2>/dev/null | awk '{printf "%.1f", $1/1024/1024/1024}' || true)"
pin() { grep -ho "$1 *= *\"[^\"]*\"" "$root/$2" | head -1 | sed 's/.*"\(.*\)"/\1/'; }
# The settings that shape the numbers: the shipped defaults, and the scenarios that override them.
config_hash="$(cat "$root/internal/config/scheduler.go" "$root/internal/config/worker.go" "$root"/test/e2e/load_*_test.go | shasum -a 256 | cut -c1-12)"

json() { printf '  "%s": "%s"' "$1" "$(printf '%s' "$2" | sed 's/\\/\\\\/g; s/"/\\"/g')"; }
{
  echo "{"
  json cpu "$cpu"; echo ","
  json cores "$cores"; echo ","
  json memory_gb "$mem_gb"; echo ","
  json os "$os"; echo ","
  json disk "$disk"; echo ","
  json load_avg_at_start "$load"; echo ","
  json docker "$docker_v (VM memory ${docker_mem:-?} GiB)"; echo ","
  json go "$(go env GOVERSION)"; echo ","
  json postgres_image "$(pin PGImage internal/testutil/pg.go)"; echo ","
  json timescale_image "$(pin tsImage internal/testutil/timescale.go)"; echo ","
  json kafka_image "$(pin Image internal/kafka/kafkatest/start.go)"; echo ","
  json commit "$(git -C "$root" rev-parse --short HEAD)$(git -C "$root" diff --quiet || echo '-dirty')"; echo ","
  json config_hash "$config_hash"; echo ","
  json captured_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)"; echo
  echo "}"
} > "$out/env.json"
echo "wrote $out/env.json"
