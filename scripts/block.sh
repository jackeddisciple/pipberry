#!/usr/bin/env bash
# Usage: scripts/block.sh <file.md> <heading>
# Prints the shell commands below a heading, so that what is tested is what
# people read.
set -euo pipefail
commands=$(awk -v heading="$2" '
  /^```/ && code { code = 0; next }
  code { print; next }
  /^#+ / { here = $0; sub(/^#+ /, "", here) }
  here == heading && /^```sh$/ { code = 1 }' "$1")
[ -n "$commands" ] || { echo "$1 has no commands below $2" >&2; exit 1; }
printf '%s\n' "$commands"
