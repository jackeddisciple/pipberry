#!/usr/bin/env bash
# Usage: scripts/campaigns.sh <run> <version>
# Fetches what the campaigns of a sim-nightly run reported, as those of a version.
set -euo pipefail
run=${1:?which run of sim-nightly} version=${2:?for which version}
cd "$(dirname "$0")/.."
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
gh run download "$run" --repo jackeddisciple/pipberry --pattern 'sim-*' --dir "$dir"
to=docs/evidence/campaigns/$version
mkdir -p "$to"
for report in "$dir"/*/nightly.json; do
  name=$(basename "$(dirname "$report")")
  cp "$report" "$to/${name#sim-}.json"
done
ls "$to"
