#!/usr/bin/env bash
# usage: minio-role.sh <agent|collector> <access key> <secret key> <bucket> <prefix>
# Makes a user on the MinIO of make minio-up that holds one role's policy.
set -euo pipefail
role=$1 access=$2 secret=$3 bucket=$4 prefix=$5
here=$(cd "$(dirname "$0")/.." && pwd)
mc() { docker exec -i pipberry-minio-1 mc --quiet "$@" >/dev/null; }
mc alias set local http://127.0.0.1:9000 pipberry pipberry-local-only
sed -e "s|BUCKET|$bucket|g" -e "s|PREFIX|$prefix|g" "$here/deploy/policies/$role.json" |
  docker exec -i pipberry-minio-1 sh -c "cat > /tmp/$access.json"
mc admin policy create local "$access" "/tmp/$access.json"
mc admin user add local "$access" "$secret"
mc admin policy attach local "$access" --user "$access"
