#!/usr/bin/env bash
# Task 09.01: a throwaway development CA and per-service certificates for the secure Compose
# profile (make secure-up). Dev only. Usage: scripts/dev/gen-certs.sh [out-dir, default deploy/certs]
set -euo pipefail
cd "$(dirname "$0")/../.."
exec go run ./scripts/dev/gencerts -out "${1:-deploy/certs}"
