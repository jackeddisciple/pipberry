#!/usr/bin/env bash
# Usage: scripts/playground-check.sh [address]
# Does what a stranger does with a playground: takes a token from its page and
# pastes what that shows. Without an address it starts one in containers of its
# own, and also sees what is left after a restart.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH=$PWD/bin:$PATH PLAYGROUND=${1:-}
own=
if [ -z "$PLAYGROUND" ]; then
  export PIPBERRY_PLAYGROUND_PORT=${PIPBERRY_PLAYGROUND_PORT:-19290}
  PLAYGROUND=http://127.0.0.1:$PIPBERRY_PLAYGROUND_PORT
  own=1
fi
compose() { docker compose -p pipberry-playground-check -f deploy/playground/docker-compose.yml "$@"; }
ready() {
  for _ in $(seq 1 60); do
    curl -fs "$PLAYGROUND/status" && echo && return
    sleep 1
  done
  echo "nobody answers at $PLAYGROUND" >&2
  [ -z "$own" ] || compose logs --tail 50 >&2
  return 1
}
if [ -n "$own" ]; then
  trap 'compose down -v --timeout 5' EXIT
  compose up -d --build
fi
ready
corepack pnpm --filter @pipberry/site run playground

got=$(curl -fsS -X POST "$PLAYGROUND/token")
field() { sed "s/.*\"$1\":\"\([^\"]*\).*/\1/" <<<"$got"; }
topic=$(field topic)
export PIPBERRY_SERVER=$PLAYGROUND PIPBERRY_TOKEN
PIPBERRY_TOKEN=$(field token)
seq 100 | sed 's/.*/{"key": "&", "value": "&"}/' | pipberry produce "$topic"
if [ -n "$own" ]; then
  compose restart --timeout 5
  ready
fi
read=$(for p in 0 1 2; do pipberry consume "$topic" --partition $p; done | sort -nu -k3 | wc -l)
[ "$read" -eq 100 ] || { echo "wrote 100 records and read $read" >&2; exit 1; }
echo "$PLAYGROUND: ok"
