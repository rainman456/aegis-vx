#!/bin/sh
set -eu

if ! printf '4\n' > /proc/sys/kernel/core_pipe_limit; then
    echo "aegis: could not set kernel.core_pipe_limit" >&2
    exit 1
fi
if ! printf '|/usr/local/bin/aegis catch %%P %%s %%e\n' > /proc/sys/kernel/core_pattern; then
    echo "aegis: could not set kernel.core_pattern" >&2
    exit 1
fi

/usr/local/bin/aegis-agent &
agent_pid=$!
trap 'kill "$agent_pid" 2>/dev/null || true; exit 0' TERM INT

while true; do
    /usr/local/bin/demo-app &
    demo_pid=$!
    echo "$demo_pid" > /run/aegis-demo.pid
    wait "$demo_pid" || true
    sleep 1
done
