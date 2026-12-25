#!/usr/bin/env bash
# Suspend only the child launched by the demo entrypoint.
set -euo pipefail
: "${MACHINE:?set MACHINE to the disposable demo guest ID}"
vx machine exec "$MACHINE" -- sh -eu -c '
pid=$(cat /run/aegis-demo.pid)
case "$pid" in ""|*[!0-9]*) exit 1;; esac
[ "$pid" -gt 1 ]
[ "$(readlink "/proc/$pid/exe")" = /usr/local/bin/demo-app ]
kill -STOP "$pid"
sleep 1
grep -q "^State:.*T" "/proc/$pid/status"
'
