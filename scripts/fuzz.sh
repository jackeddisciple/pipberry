#!/usr/bin/env bash
# Runs the fuzz targets of both modules for a fixed time each, all of them or
# every n-th. What breaks one is written to its testdata/fuzz, and the others
# still get their turn. Usage: scripts/fuzz.sh [duration] [i/n]
set -euo pipefail

fuzztime="${1:-1m}"
shard="${2:-1/1}"
cd "$(dirname "$0")/.."

seen=0 found=0 broken=()
for module in . verifier; do
	pushd "$module" >/dev/null
	while read -r pkg; do
		while read -r target; do
			[[ "$target" == Fuzz* ]] || continue
			seen=$((seen + 1))
			((seen % ${shard#*/} == ${shard%/*} % ${shard#*/})) || continue
			found=$((found + 1))
			echo "==> $pkg $target ($fuzztime)"
			# The default 60s spent minimizing one new input can eat a whole short run.
			go test "$pkg" -run '^$' -fuzz "^${target}\$" -fuzztime "$fuzztime" -fuzzminimizetime 5s </dev/null || broken+=("$pkg $target")
		done < <(go test "$pkg" -list '^Fuzz' 2>/dev/null)
	done < <(go list ./...)
	popd >/dev/null
done

if [[ $found -eq 0 ]]; then
	echo "no fuzz targets found"
	exit 1
elif [[ ${#broken[@]} -gt 0 ]]; then
	printf 'broken: %s\n' "${broken[@]}"
	exit 1
fi
echo "fuzzed $found of $seen targets for $fuzztime each: clean"
