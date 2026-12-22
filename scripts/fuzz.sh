#!/usr/bin/env bash
# Runs every fuzz target of both modules for a fixed time each. Usage: scripts/fuzz.sh [duration]
set -euo pipefail

fuzztime="${1:-1m}"
cd "$(dirname "$0")/.."

found=0
for module in . verifier; do
	pushd "$module" >/dev/null
	while read -r pkg; do
		while read -r target; do
			[[ "$target" == Fuzz* ]] || continue
			found=$((found + 1))
			echo "==> $pkg $target ($fuzztime)"
			# The default 60s spent minimizing one new input can eat a whole short run.
			go test "$pkg" -run '^$' -fuzz "^${target}\$" -fuzztime "$fuzztime" -fuzzminimizetime 5s
		done < <(go test "$pkg" -list '^Fuzz' 2>/dev/null)
	done < <(go list ./...)
	popd >/dev/null
done

if [[ $found -eq 0 ]]; then
	echo "no fuzz targets found"
else
	echo "fuzzed $found targets for $fuzztime each: clean"
fi
