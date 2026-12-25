# Recovery decisions

## What the upstream interfaces provide

We reviewed Virtax at [defc4b8](https://github.com/boxd-sh/virtax/tree/defc4b89c7bf02fb8206424f1e828d8444fabe9f). Its [worker failure runbook](https://docs.virtax.dev/setup/worker-failure.md) describes machines remaining assigned to a failed worker. Its [traffic guide](https://docs.virtax.dev/build/switch-traffic.md) provides route changes. Aegis joins those primitives into a policy for a single workload. We found no equivalent turnkey policy in those guides. Check the installed release before assuming a feature gap.

## Why a durable state machine

[Temporal's workflow execution model](https://docs.temporal.io/workflow-execution) and [activity idempotency guidance](https://docs.temporal.io/activity-definition) motivate recording intent before a remote mutation and checking the outcome before trying again. The local journal stores a versioned snapshot and a bounded diagnostic trail. It has no Temporal server, distributed scheduling or deterministic history replay.

| Interruption | Restart behavior |
| --- | --- |
| Ready checkpoints exist | Load selection history before discovery can adopt another machine |
| Captured forensic point is waiting | Wait for the same point before isolation |
| Stop or fence interrupted | Check current observations and repeat isolation if still required |
| Create may have succeeded | Require a unique running machine matching operation label, name and placement |
| Route reply lost | Read the target, skip a completed change and reject unrelated ownership |
| Public probe fails | Keep the candidate and retry verification |
| Retirement fails | Keep the old ID for cleanup on healthy ticks |

The journal uses a local file lock, private files, fsync and atomic rename on Linux. It assumes one controller and exclusive operational control of the workload. State corruption and configuration mismatch must be investigated. The state directory is sensitive and must be protected like cluster credentials.

## Ideas from other platforms

- Fly.io's [Making Machines Move](https://fly.io/blog/machine-migrations/) describes migration as a state machine and discusses preserving network identity. Aegis preserves only the ingress endpoint. The guest address and existing connections can change. This is recovery from a previous point, with possible data loss.
- Fly.io's [Volume Expansion and Snapshot Restores](https://fly.io/blog/volumes-expand-restore/) motivates a separate restore drill. The manual counter test in [PLAN.md](PLAN.md#manual-restore-procedure) distinguishes resuming memory from a fresh boot using known writes.
- AWS's [SnapStart article](https://aws.amazon.com/blogs/compute/reducing-java-cold-starts-on-aws-lambda-functions-with-snapstart/) describes application hooks around restoration. A useful next check is whether the restored app can reconnect to a dependency before taking traffic. The demo implements a bounded application state check across capture and restore. Generic HTTP readiness alone only proves the handler answers.

## Operational boundaries

The real cluster needs testing. Hold fenced workers offline through retirement. A stale host can resume work after a manual restart. There is no transaction spanning EC2, Virtax and local storage. Partial disk copies, an interrupted capture before its ID is recorded and externally changed routes can require operator intervention. An unknown start result deliberately blocks blind recreation. A successful HTTP status cannot establish application consistency. Disk fallback loses RAM. The controller does not implement general purpose migration or multi-writer coordination.
