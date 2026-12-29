#!/usr/bin/env bash
# Usage: scripts/release-check.sh <version> | --any
# Fails unless both programs, the TypeScript client and the newest entry of the
# changelog say the version and it has notes, or with --any unless they agree.
set -euo pipefail
cd "$(dirname "$0")/.."

said() { sed -n 's/^var version = "\(.*\)"$/\1/p' "$1"; }
want=${1:?usage: release-check.sh <version> | --any}
want=${want#v}
engine=$(said cmd/pipberry/main.go)
[ "$want" = --any ] && want=$engine

bad=0
check() {
  [ "$2" = "$want" ] && return
  echo "$1 says ${2:-nothing}, not $want" >&2
  bad=1
}
check cmd/pipberry/main.go "$engine"
check verifier/cmd/pipberry-verify/main.go "$(said verifier/cmd/pipberry-verify/main.go)"
check sdk/ts/package.json "$(sed -n 's/^  "version": "\(.*\)",$/\1/p' sdk/ts/package.json)"
check CHANGELOG.md "$(sed -n 's/^## \[\([0-9][^]]*\)\].*/\1/p' CHANGELOG.md | head -1)"
[ -f "docs/releases/v$want.md" ] || { echo "docs/releases has no notes for $want" >&2; bad=1; }
exit $bad
