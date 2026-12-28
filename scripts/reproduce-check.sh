#!/usr/bin/env bash
# Usage: scripts/reproduce-check.sh
# Pastes "Check it yourself" of the README into a shell in an empty directory.
# GitHub is this checkout there, so that a commit is tried before it is pushed.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$(mktemp -d)"
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.file://$repo.insteadOf" GIT_CONFIG_VALUE_0=https://github.com/jackeddisciple/pipberry
bash "$repo/scripts/block.sh" "$repo/README.md" 'Check it yourself' >commands
bash -e commands 2>&1 | tee printed
for want in '^trace .* matches the bundle$' '^result +ok$' '1,000 appends a second'; do
  grep -qE "$want" printed || { echo "nothing like $want in there" >&2; exit 1; }
done
echo "$PWD: ok"
