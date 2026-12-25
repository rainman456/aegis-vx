# Isolated Virtax lab

## Before connecting a cluster

Run the default build with a stable Rust toolchain. Use Python 3.10 or newer for the loopback tests. The restart test launches the real controller with an isolated configuration and a simulated CLI. It needs no EC2 credentials and never calls the installed vx.

```bash
cargo build --release --locked --workspace
python3 tests/recorder.py target/release
python3 tests/restart.py target/release/guardiand
```

An intentional route error appears before the second controller starts. Success requires one disk copy, one creation, one route change and verification before removal. Inspect the counter audit log for 37. The test fixtures implement only the CLI calls needed here. Verify the actual Virtax release independently using [the manual gates](../PLAN.md#6-validation-gates).

## Build both Linux images

On Linux x86-64, install the Rust musl target and a musl C compiler such as Ubuntu's musl-tools. Use a private registry accessible to the workers. The [bpftime build](../bpf/flight-recorder/README.md) may replace the default release build above before packaging the guest. The trigger needs no bpftime dependency.

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --locked -p trigger --target x86_64-unknown-linux-musl
docker build -t aegis-trigger:lab -f deploy/Dockerfile.trigger .
docker build -t aegis-demo:lab -f deploy/Dockerfile.demo-vm .
docker run --rm --network=none aegis-trigger:lab --version
docker run --rm --network=none --entrypoint /usr/local/bin/aegis-agent aegis-demo:lab --version
```

The guest entrypoint sets kernel parameters. The version check bypasses that entrypoint. Run the entrypoint only inside the dedicated VM. Keep the registry images private and pin their digests in the lab.

## Link the trigger to the controller

Prepare an opaque, nonempty shared token in a Virtax secret store. Give the matching token to guardiand through its private environment. Use different credentials for any optional operator endpoint. Keep the network restricted to the lab. These HTTP listeners provide no TLS.

This is a template for the private cluster file following the [Virtax host service contract](https://docs.virtax.dev/setup/services.md). Replace the image digest, store ID, private control address and guest-visible service IP as appropriate. Ensure changes match the guest's AEGIS_TRIGGER_URL. Adding a service changes every worker, so review the installer dry run and preserve existing state.

```toml
[[cluster.host_services]]
name = "aegis-trigger"
at = "10.64.255.200"
image = "registry.example.org/lab/aegis-trigger@sha256:REPLACE"
variables = { AEGIS_GUARD_URL = "http://10.0.1.10:9090", AEGIS_TRIGGER_TOKEN = { store = "sto_REPLACE", name = "aegis-token" } }
```

The worker passes the socket, configuration path and listen address. The trigger consumes the environment variables above. Confirm the resulting identity through the guest's /whois endpoint on the trigger before testing crashes. Configure the controller using [the README](../README.md#test-on-virtax), replacing its loopback bind with the private ctl address for this stage.

## Validate recovered memory

For the automated test only, label a single fresh demo machine with `ha=true`, `ha.keep=3`, `ha.interval=10` and `ha.counter=true` before initial discovery. Prepare the port and private config before launching guardiand. Use a fresh private state directory only for a new workload. The existing journal owns its saved label configuration.

The optional counter check makes two direct /state reads spanning checkpoint capture and readiness. For a monotonic in-memory counter the recovered value must lie between them. A reset below the lower bound rejects a candidate even when /health returns 200. A restored value inside the interval is evidence consistent with the capture, not proof of exact state. Use a nonzero counter and pause the writer during capture for an exact comparison. Cold boot is disabled in this mode. Other apps should omit the label.

```bash
: "${APP_URL:?set the private lab counter URL}"
python3 chaos/write_counter.py "$APP_URL" --count 37 --interval 0.1 > writes.jsonl
curl -fsS "$APP_URL/state"
```

The writer reports uncertain requests separately and never retries them. Protect the logs. To test the deliberate abort, opt in with AEGIS_DEMO_CRASH=true only on an isolated lab VM. For hang tests use the demo entrypoint with a recorded child PID. For a worker test, first verify worker names, distinct EC2 IDs and the no-rejoin procedure. A manual fence request demonstrates an operator action, not independent fault detection.

## What to collect

Keep a private copy of the exact release, test timings, control log, state.json, relevant incident report, point IDs, route before and after, and the counter observations. Check the active worker, ensure the old application cannot write and confirm cleanup before a controlled rejoin. Never publish credentials, core files or raw machine snapshots.
