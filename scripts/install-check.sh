#!/usr/bin/env bash
# Usage: scripts/install-check.sh [--image <image>]
# Pastes the quickstart and the bug hunt of the README into a shell, all of it
# at once, in an empty directory with the pipberry on PATH or one in an image.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
readme=$here/../README.md
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
mkdir "$dir/work" "$dir/bin" && cd "$dir/work" || exit 1

if [ "${1:-}" = --image ]; then
  cat >"$dir/bin/pipberry" <<WRAPPER
#!/bin/sh
exec docker run --rm -i --network host --user $(id -u):$(id -g) -v "$dir/work:/work" -w /work \\
  -e PIPBERRY_SERVER -e PIPBERRY_SERVER_LISTEN ${2:?which image} "\$@"
WRAPPER
  chmod +x "$dir/bin/pipberry"
  PATH=$dir/bin:$PATH
fi

failed=0
# paste <heading> <what the output has to have>...
paste() {
  local heading=$1 want
  shift
  bash "$here/block.sh" "$readme" "$heading" >"$dir/commands" || exit 1
  # The last line stops the agent, if one was started.
  { cat "$dir/commands" && echo '[ -z "$!" ] || kill $!'; } >"$dir/pasted"
  bash "$dir/pasted" >"$dir/out" 2>&1
  for want in "$@"; do
    grep -qE "$want" "$dir/out" && continue
    echo "$heading: nothing like $want in"
    sed 's/^/  /' "$dir/out"
    failed=1
    return
  done
  echo "$heading: ok"
}

pipberry version || exit 1
paste Quickstart '^created topic orders with 4 partitions' '^produced 12 records' '^0.*order-2' '^2.*order-11' \
  '^next offset: +3' 'genesis' '^takeovers' '^segments .* read' '^result +ok'
paste 'Find a bug' 'INV-10' '^events +5988 +59$'
for page in bug.html both.html; do
  grep -q INV-10 $page || { echo "there is no $page"; failed=1; }
done
exit $failed
