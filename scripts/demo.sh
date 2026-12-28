#!/usr/bin/env bash
# Usage: scripts/demo.sh [--fast]
# What the demo on the site is a recording of: the garbage collector loses a
# check, and the bug is found, replayed, cut down, read, seen in the bucket and
# fixed. Commands and output are real, in a clone of this checkout. Only the
# typing is not, and --fast does without it.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
slow=yes
[ "${1:-}" != --fast ] || slow=
work=$(mktemp -d)
git clone -q "$repo" "$work/pipberry"
cd "$work/pipberry"
export PATH=$PWD/bin:$PATH GIT_PAGER=cat

pause() { [ -z "$slow" ] || sleep "$1"; }
type_out() {
  local i
  for ((i = 0; i < ${#1}; i++)); do
    printf '%s' "${1:i:1}"
    pause 0.022
  done
  printf '\033[0m\n'
}
say() {
  printf '\n\033[36m'
  type_out "# $1"
  pause 0.7
}
# run <seconds to read> <command>, which has to work, and fails the same for one that must not.
run() {
  local status=0
  printf '\033[1m$ '
  type_out "$2"
  eval "$2" || status=$?
  pause "$1"
  return $status
}
fails() {
  if run "$@"; then
    echo "demo: that should have failed" >&2
    exit 1
  fi
}

perl -0pi -e 's/\tcase !SlotsFilled\(.*?DryRun: r\.req\.DryRun\}\)\n//s' internal/core/gc/collector.go
[ -z "$slow" ] || clear

say 'Somebody tidies up the garbage collector. The segment is old, no commit names it: why ask its slots?'
run 6 'git diff --color -U1 | tail -n +5'
run 0 'make build'

say 'It compiles, and it is wrong. Eight simulated clusters, one seed each, with a store that misbehaves:'
fails 6 'pipberry sim campaign --scenario SC-11 --seeds 8 --max-bundles 1 | grep FAIL'
bundle=$(ls -d sim-out/bundles/*)

say 'A seed is the whole run: the same events in the same order, on any machine.'
run 3 "pipberry sim replay --bundle $bundle | tail -2"

say 'Tens of thousands of events are too many to read. Take away whatever the bug does not need.'
run 5 "pipberry sim minimize $bundle | head -5"
small=$(find sim-out/bundles -mindepth 1 -maxdepth 1 ! -path "$bundle")

say 'What is left can be read. A commit was still on its way when the collector took its segment.'
run 14 "pipberry sim inspect $small | tail -n +8"

say 'Did that hurt? Ask the verifier. It shares no code with the engine and only sees the bucket.'
fails 0 'pipberry sim run --scenario SC-11 --seed 0 --bundles "" --dump broken | tail -1'
fails 8 'pipberry verify broken --deep | tail -11'

say 'Records that were acknowledged are gone. Put the check back.'
run 0 'git checkout -q internal/core/gc && make build'

say 'The same faults again. The collector now leaves the segment alone, as its slot is still open:'
run 11 "pipberry sim diff $small | tail -n +4"

say 'Five hundred more seeds, and every tenth bucket goes to the verifier.'
run 6 'pipberry sim campaign --scenario SC-11 --seeds 500 --verify 10'

say 'And the run that lost records:'
run 0 'pipberry sim run --scenario SC-11 --seed 0 --dump fixed | tail -1'
run 3 'pipberry verify fixed --deep | tail -1'
