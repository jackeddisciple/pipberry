#!/usr/bin/env bash
# usage: minio-role.sh <agent|collector|verifier|lab> <access key> <secret key> <bucket> <prefix>
# Makes a user on the MinIO of make minio-up that holds one role's policy, and
# the bucket if there is none.
# mc is the one in the container, or $MC for a MinIO that runs without Docker.
set -euo pipefail
role=$1 access=$2 secret=$3 bucket=$4 prefix=$5
here=$(cd "$(dirname "$0")/.." && pwd)
login=pipberry:pipberry-local-only
if [[ -n "${MC:-}" ]]; then
  export MC_HOST_local="http://$login@127.0.0.1:${PIPBERRY_MINIO_PORT:-19000}"
  mc() { "$MC" --quiet "$@" >/dev/null; }
else
  mc() { docker exec -i -e "MC_HOST_local=http://$login@127.0.0.1:9000" pipberry-minio-1 mc --quiet "$@" >/dev/null; }
fi
mc mb --ignore-existing "local/$bucket"
sed -e "s|BUCKET|$bucket|g" -e "s|PREFIX|$prefix|g" "$here/deploy/policies/minio/$role.json" |
  mc admin policy create local "$access" /dev/stdin
mc admin user add local "$access" "$secret"
mc admin policy attach local "$access" --user "$access"
