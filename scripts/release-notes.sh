#!/usr/bin/env bash
# Usage: scripts/release-notes.sh <version>
# Prints the notes of a release as GitHub gets them, under a title they do not
# have on the site, where the page has one.
set -euo pipefail
notes=$(dirname "$0")/../docs/releases/v${1:?usage: release-notes.sh <version>}.md
[ -f "$notes" ] || { echo "there is no $notes" >&2; exit 1; }
printf "# What's New\n\n"
awk 'NR > 2 { if (/^```/) code = !code; if (!code && /^##/) $0 = "#" $0; print }' "$notes"
