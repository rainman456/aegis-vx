# Aegis-VX

A Rust controller for testing checkpoint recovery on [Virtax](https://virtax.dev). The project asks whether a stateful application can resume on another worker from a ready Virtax point and serve the same public port after the original worker fails.

**Experimental.** Use a disposable workload on dedicated test workers. The controller can stop an entire EC2 worker and remove machines and disks. Cross-worker recovery and forensic replay have not been validated on a live cluster.

## What works in the source tree

| Component | Implemented | Still to verify or build |
| --- | --- | --- |
| [aegis-core](crates/aegis-core/src) | Rust recovery engine, fake cluster, `vx` adapter, point retention and EC2 fencing | Live guest tunnel behavior, partial disk copy cleanup |
| [guardiand](crates/guardiand/src) | Single-workload discovery, durable phase journal, crash reports and verified cutover | Real controller interruption, worker isolation and rejoin |
| [trigger](crates/trigger/src) | Worker-side `WhoIs` lookup over gRPC and report forwarding | Service installation and identity checks on both workers |
| [aegis-agent](crates/aegis-agent/src) | Core-pipe catcher, identity polling and 5,000-event ring with optional bpftime filter | Restored core validation and kernel tracepoints |
| [demo-app](crates/demo-app/src) | HTTP counter held entirely in memory | Live comparison of acknowledged writes against restored state |

## Run the counter locally

With stable Rust and Cargo, run this from the repository root. This smoke test needs neither AWS nor Virtax.

```bash
AEGIS_DEMO_BIND=127.0.0.1:8080 cargo run -p demo-app
```

In another terminal, check health and change the counter.

```bash
curl -fsS http://127.0.0.1:8080/health
curl -fsS -X POST http://127.0.0.1:8080/increment
curl -fsS http://127.0.0.1:8080/state
```

A fresh process starts at zero. The first increment and subsequent read should both return `{"counter":1}`. Repeated reads leave the value unchanged. The deliberate crash endpoint is disabled by default. Enable it only in a private disposable guest with `AEGIS_DEMO_CRASH=true`.

## Build and test

The [CI workflow](.github/workflows/ci.yml) builds the workspace on Linux. For a local check with rustfmt and Clippy installed, run the following.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace --release
```

Follow the [bpftime build and local recorder test](bpf/flight-recorder/README.md) to run the optional userspace eBPF filter. The default build uses an equivalent Rust filter. To package the agent and counter, build Linux binaries compatible with the Debian Bookworm runtime, then run the image build from the same checkout.

```bash
docker build -f deploy/Dockerfile.demo-vm -t aegis-demo:dev .
```

Use the image inside a disposable Virtax guest. Its entrypoint changes kernel core-dump settings. Avoid running it as a privileged container on a shared host.

## Test on Virtax

Follow the [lab guide](deploy/LAB.md) for the process restart simulation, worker image, secret-backed host service and optional `ha.counter=true` restore check. The counter check blocks a cold boot and rejects healthy-looking restores outside the measured bounds.

Start with the [AWS preflight](PLAN.md#5-aws-test-cluster) and [manual restore test](PLAN.md#6-validation-gates). Keep the controller off during the manual test. Use one workload, one route and two workers with access to the same pool.

1. Make a private copy of [cluster.example.toml](deploy/cluster.example.toml). Set real addresses, storage and release information. Keep the release default for worker detection during baseline tests.
2. Configure `vx` on the control host. Check `vx node list`, `vx machine list --json` and `vx port list --json`. Record the public port resource ID separately from the TCP number.
3. In a private copy of [aegis.example.toml](deploy/aegis.example.toml), set both worker names, the guest network, the routed health URL and one route. Use the port resource ID in `routes.port`. For fencing, configure the actual region and worker instance IDs. See the [IAM requirements](PLAN.md#51-identity-and-networking) for the correct permission scopes.
4. For a controller startup check, use a lab with **no machines labelled** `ha=true`. Set a nonempty `AEGIS_TRIGGER_TOKEN` privately and leave `AEGIS_ADMIN_TOKEN` unset to disable manual fencing.

```bash
: "${AEGIS_TRIGGER_TOKEN:?set a private shared token}"
export AEGIS_TRIGGER_TOKEN
./target/release/guardiand --state-dir "$HOME/.aegis-lab" --config "$HOME/aegis.toml" --bind 127.0.0.1:9090
```

From another terminal, `curl -fsS http://127.0.0.1:9090/health` checks that the daemon answers. The endpoint does not verify cluster access. Inspect discovery logs separately. For worker integration, bind to the control host's private address and allow only the workers to reach the webhook. The trigger needs its worker socket, `AEGIS_GUARD_URL` and the matching token.

## Recovery protocol

```text
monitor → capture evidence when possible → isolate source → restore
        → probe guest tunnel → move route → verify ingress → retire old VM
```

The controller checks one labelled machine and one port. It uses `vx machine tunnel` for direct readiness and checks both route ownership and HTTP status after cutover. It acknowledges a crash after saving the report and waiting for the forensic point. Recovery then continues on a controller tick.

Use one persistent, private directory per cluster and workload. Inspect `state.json` for current ownership, checkpoint history, pending phase, cleanup IDs and the last 128 transitions. A second local writer is refused. On restart use the same directory and configuration. Keep fenced workers stopped until the original machine is confirmed retired. Never delete state to bypass an error.

A lost create response is reconciled by the candidate's operation label. If no unique matching machine exists the workflow stops advancing. Inspect the machine list, copied disks and the saved request before manual intervention. A lost route response is reconciled against the actual target. See [design sources and limitations](DESIGN.md).

## Recovery limits

- `ha=true` opts a machine into active management. `ha.interval` defaults to 10 seconds between iterations and `ha.keep` defaults to three healthy points. Capture time increases the actual interval.
- Restoring memory and disks can lose acknowledged writes after the selected checkpoint. External side effects can repeat. Open connections break and the guest may receive a new address.
- A disk-only boot loses the in-memory counter. Report it separately from memory restoration.
- The journal survives process restarts on local storage. The control and ingress host remains a single point of failure. There is no distributed lock or observe-only mode.
- No measured recovery time or data-loss guarantee is available yet. See the [test protocol](PLAN.md#9-measurement-and-evidence).

## License

[MIT](LICENSE)
