# Guest application flight recorder

The counter sends small loopback UDP datagrams to the agent. The agent keeps the latest 5,000 selected events. The crash catcher fetches the ring from the local HTTP endpoint and sends it with the report. This source observes the instrumented application. Kernel-level process, OOM and TCP tracing are separate future work.

## Build the optional bpftime backend

Use a Linux x86-64 machine with Rust stable, Cargo, Git, a C compiler, ar and Python 3. Run these commands from the Aegis checkout. The pinned [bpftime VM](https://github.com/eunomia-bpf/bpftime/tree/485c1df67fe96619f8709a52860344258280ce40/vm/vm-core) supplies the uBPF interpreter and its C interface. Only its uBPF submodule is needed for this build.

```bash
set -eu
src=$(mktemp -d)
git -C "$src" init -q
git -C "$src" remote add origin https://github.com/eunomia-bpf/bpftime.git
git -C "$src" fetch --depth=1 origin 485c1df67fe96619f8709a52860344258280ce40
git -C "$src" checkout --detach FETCH_HEAD
git -C "$src" submodule update --init --depth 1 third_party/ubpf
(cd "$src" && cargo build --locked --release -p bpftime_vm --features std)
export BPFTIME_LIB_DIR="$src/target/release"
cargo test --locked --workspace --features aegis-agent/bpftime
cargo build --locked --release --workspace --features aegis-agent/bpftime
EXPECT_POLICY=bpftime python3 tests/recorder.py target/release
```

The feature links the native archive at build time. Use the same toolchain for both builds. The default build uses a Rust policy with identical selection rules. To check it, run `cargo build --locked --workspace` followed by `python3 tests/recorder.py`. Both tests need free TCP ports 8080 and 9100 and UDP 9101 on loopback.

## Data path and failure limits

Set `AEGIS_DEMO_RECORD=true` for the counter. Each packet is a JSON array of three unsigned integers representing event kind, counter value and lock wait in microseconds. The receiver rejects messages over 128 bytes, unknown kinds and malformed arrays. It passes only these scalar values to the fixed [ten-instruction policy](../../crates/aegis-agent/src/policy.rs). The VM accepts no external programs or helper calls.

| Kind | Retention |
| --- | --- |
| 0, application start | Always |
| 1, increment | Every sixteenth increment and all waits of at least one millisecond |
| 2, intentional abort | Always when received |

The collector timestamps events on receipt. `GET /events` returns the ring in receive order. `GET /stats` exposes the selected backend, eviction count, rejected datagrams and samples discarded by policy. UDP is best effort. Packets can be lost or reordered, including a last event immediately before a crash. Evictions exclude network loss. Any process in the same network namespace can send events. Use an isolated guest, keep the reader bound to loopback and treat this as diagnostic evidence only.
