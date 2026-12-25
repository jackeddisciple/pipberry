#!/usr/bin/env bash
# usage: soak.sh <duration> <result.json> [flag of bench soak]...
# A soak on the MinIO of make minio-up, whose agents and collector hold no more
# than their role's rights. A Mac is kept awake, as long as it is plugged in
# and its lid open.
set -euo pipefail
duration=$1 out=$2
shift 2
cd "$(dirname "$0")/.."
run=$(date -u +%Y%m%d%H%M%S)
secret=$(openssl rand -hex 20)
export PIPBERRY_STORAGE_ENDPOINT=http://127.0.0.1:${PIPBERRY_MINIO_PORT:-19000}
export PIPBERRY_STORAGE_BUCKET=pipberry-soak PIPBERRY_STORAGE_PREFIX=soak/$run
for role in agent collector; do
  scripts/minio-role.sh "$role" "$role-$run" "$secret" "$PIPBERRY_STORAGE_BUCKET" "$PIPBERRY_STORAGE_PREFIX"
done
export PIPBERRY_S3_ACCESS_KEY=agent-$run PIPBERRY_S3_SECRET_KEY=$secret
export PIPBERRY_GC_ACCESS_KEY=collector-$run PIPBERRY_GC_SECRET_KEY=$secret
awake=()
if command -v caffeinate >/dev/null; then awake=(caffeinate -is); fi
# From copies, as agents are started again all the time and must stay the same.
logs=${out%.json}-logs
mkdir -p "$logs/bin"
cp bin/pipberry bin/pipberry-verify bin/toxiproxy-server "$logs/bin/"
exec "${awake[@]+"${awake[@]}"}" "$logs/bin/pipberry" bench soak --duration "$duration" --out "$out" --logs "$logs" "$@"
