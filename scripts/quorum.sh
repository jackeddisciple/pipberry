#!/usr/bin/env bash
# Takes two of the four MinIO nodes away (on) and brings them back (off), as
# pipberry provider test --degrade wants it.
set -euo pipefail
cd "$(dirname "$0")/.."
compose() { docker compose -f deploy/docker-compose.yml --profile quorum "$@"; }
url="http://127.0.0.1:${PIPBERRY_QUORUM_PORT:-19100}/minio/health/cluster"
writable() { [ "$(curl -s -m 5 -o /dev/null -w '%{http_code}' "$url")" = 200 ]; }

case "${1:-}" in
on)
	compose kill quorum3 quorum4 >/dev/null 2>&1
	want=lost
	;;
off)
	compose start quorum3 quorum4 >/dev/null 2>&1
	want=back
	;;
*)
	echo "usage: $0 on|off" >&2
	exit 2
	;;
esac
for _ in $(seq 1 120); do
	if writable; then now=back; else now=lost; fi
	[ "$now" = "$want" ] && exit 0
	sleep 0.5
done
echo "quorum.sh: the write quorum is not $want after a minute" >&2
exit 1
