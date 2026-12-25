# Aegis-VX engineering plan

## 1. Objective

Recover one stateful HTTP counter on a second Virtax worker using a ready point from the first. Keep the public endpoint stable and measure exactly which writes survive. Separately, test whether an isolated copy of a crash point yields a readable core.

**Next step** — finish worker-1 after checking the existing worker against [section 5](#5-aws-test-cluster). Reuse the VPC, bucket, roles and instances that pass the checks. No live AWS resources have been inspected for this document.

## 2. Scope and limits

Use two dedicated x86-64 workers, one control and ingress host, one S3 pool, one protected workload and one public port. The same subnet keeps this a single-zone worker recovery experiment. Control-host, ingress, regional and storage outages are outside the availability claim.

A point captures machine state at an instant. Two successful probes establish observed application health, without proving database consistency. Writes after capture can disappear, external effects can repeat, connections drop and a restored guest can change address. A cold boot is a separate degraded outcome.

## 3. Architecture and implementation status

```text
client ──► Virtax ingress ──► active guest ──► in-memory counter
                                 │
                             crash catcher
                                 │
                                 ▼
                      worker trigger ──► WhoIs on worker socket
                                 │
                                 ▼
                          guardiand on ctl ──► EC2 fencing API
                                 │
                                 ▼
                             vx / Virtax ──► workers sharing S3
```

The [README](README.md) describes the current binaries and smoke tests. These gates are acceptance criteria. See [DESIGN.md](DESIGN.md) for the implemented subset and remaining failure windows. Keep Rust, the existing Cluster abstraction and the CLI adapter. Record real CLI JSON fixtures from the pinned release, with private values removed. Compare them with the adapter tests before changing transports.

## 4. Recovery regression matrix

| Priority | Failure mode to guard against | Required regression test |
| --- | --- | --- |
| P0 | [HttpProber](crates/aegis-core/src/probe.rs) ignores machine identity | Dead public route and healthy candidate pass direct readiness. Healthy old route and broken candidate fail it |
| P0 | [Engine](crates/aegis-core/src/engine.rs) can classify reachability loss as a hang | Delay the worker health transition beyond three failed probes. No replacement runs until isolation is proven |
| P0 | Guard state disappears on restart | Restart after three points and recover before another capture |
| P0 | Crash capture failure can be followed by retirement | Fail capture and point wait independently. Preserve evidence or record explicit degraded recovery |
| P1 | Route errors invalidate points and partial attempts leak resources | Fail copy, create and route separately. Preserve healthy points and reconcile owned resources |
| P1 | Crash webhook and periodic loop track stability separately | Crash, capture three healthy points, crash again and select the newest eligible point |
| P1 | Discovery shares global routes and can rediscover retired machines | Reject multiple active workloads and exclude candidates, retired machines and forensic copies |
| P1 | CLI waits can block the guard | Stall capture or create. Bound the wait and reconcile the real outcome before retry |

## 5. AWS test cluster

| Role | Starting choice | Acceptance criterion |
| --- | --- | --- |
| ctl | Existing t3.small, two private IPv4 addresses | Both services bind after reboot. Watch RAM, CPU credits and latency during recovery |
| worker-0 and worker-1 | Matching m7i-flex.large, Ubuntu 24.04 amd64 | Nested virtualization enabled, KVM available, compatible running kernel and headers, real guest boots on each |
| Storage | Existing private general-purpose S3 bucket in the workers' region | Both workers use the same pool prefix and a point restores on the other worker |

AWS lists M7i-flex for nested virtualization. The [Virtax AWS guide](https://docs.virtax.dev/setup/install/aws.md) uses metal workers. Treat this nested configuration as an experiment until cross-worker restore passes. Keep the existing sizes unless measurements show pressure. If KVM or the Virtax module fails, check the running kernel and EC2 CPU settings before considering a different instance.

### 5.1 Identity and networking

- Use the existing VPC and subnet. Check On-Demand Standard quota for six vCPUs total plus unrelated usage. Use distinct private IPs and the same architecture on both workers. Use a recent AWS CLI and the correct regional profile.
- On worker-1 select the same trusted security group, instance profile, Ubuntu image and CPU options as the verified worker-0. Explicitly enable nested virtualization in EC2 CPU options. A matching instance type alone does not enable it.
- In a dedicated lab group allow member-to-member TCP and UDP as required by Virtax. Restrict SSH to the installer source. Prefer a private path to API port 7400. Allow only the test client's source IP to reach the allocated demo port. Keep 9090, 7000 and 9100 off the internet. Verify outbound access to package repositories, S3 and the EC2 API as applicable.
- Assign the secondary private IP to ctl's network interface in EC2 and persist it in the guest network configuration. Verify both addresses with `ip -br addr` after reboot. Control and ingress listen on separate addresses. The ingress public port range uses the primary private address reached by the public IPv4 mapping.
- Workers use the same IMDSv2-backed instance profile. Grant `s3:ListBucket` on the bucket with appropriate prefix scope and `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on the dedicated pool objects, for example `arn:aws:s3:::BUCKET/aegis/data/*`. Keep block public access enabled. Never expire active pool objects with a lifecycle rule.
- Once worker-1 has an ID, check the ctl role. Grant `ec2:DescribeInstances` on `*` and scope `ec2:StopInstances` to the two actual worker ARNs only. Check the [controller configuration](deploy/aegis.example.toml). Map names to the correct IDs and region. Never include ctl. No automatic restart permission is needed.
- Keep the installer state, private keys, tokens, crash cores and real configuration outside Git. Check current regional charges, credits and budget alerts. Stopped instances can still incur storage and address charges. Recheck public IPs after stop/start.

### 5.2 Read-only preflight

Use a configured operator shell. First run the type check and inspect worker-0. Add worker-1's ID to the second command after launch. A missing field or unsupported CLI is an unresolved check.

```bash
: "${AWS_REGION:?select the lab region}" "${W0_ID:?set worker-0 ID}"
aws ec2 describe-instance-types --region "$AWS_REGION" --instance-types m7i-flex.large \
  --query 'InstanceTypes[].ProcessorInfo.SupportedFeatures'
aws ec2 describe-instances --region "$AWS_REGION" --instance-ids "$W0_ID" \
  --query 'Reservations[].Instances[].{ID:InstanceId,Type:InstanceType,Arch:Architecture,Nested:CpuOptions.NestedVirtualization,Subnet:SubnetId,IP:PrivateIpAddress,Profile:IamInstanceProfile.Arn,Groups:SecurityGroups[].GroupId}'
```

Expect `nested-virtualization` support and an instance setting of `enabled`. On **each worker** inspect the running system.

```bash
uname -m
uname -r
grep -m1 -wo vmx /proc/cpuinfo
ls -l /dev/kvm
ls -ld "/lib/modules/$(uname -r)/build/"
ip route show default
sysctl net.ipv4.conf.all.rp_filter
```

Virtax currently requires Linux 6.17 or newer and matching headers for its DKMS module. If using an older Ubuntu 24.04 kernel, follow the [HWE upgrade guidance](https://docs.virtax.dev/setup/install/servers.md), reboot and recheck the running version. Verify loose reverse-path filtering where required for [host services](https://docs.virtax.dev/setup/services.md). Check noninteractive SSH and sudo access from the installer to each host.

### 5.3 Cluster configuration

Use [cluster.example.toml](deploy/cluster.example.toml) as the template. Keep the existing private file and matching .virtax-state directory together if installation has already started. Never initialize a second state directory for the same cluster.

1. Replace example IPs, SSH targets, network interface names, S3 endpoint, region, bucket and prefix. Check both worker blocks against EC2. Pin the release using the installer's supported release configuration.
2. For a new baseline keep the release default for `dead_after`. Record the effective timeout. If already deployed, measure the existing setting before changing it. A shorter detector can increase false failures.
3. Run `./virtax-install up cluster.toml --dry-run` from the private installer directory. Review planned changes before applying `./virtax-install up cluster.toml`. Check `vx node list` and the worker module on each host.
4. Use the [controller setup](README.md#test-on-virtax) separately. A ready cluster does not establish that recovery is safe.

## 6. Validation gates

Keep automatic management disabled and the lab free of unrelated workloads during manual validation. Record pass, fail or blocked with a timestamp, release and supporting log for each gate. All gates below start unverified.

1. **Host readiness.** Boot a disposable VM on each worker independently. Verify guest networking, private health access, ingress and a ready point. Node membership alone is insufficient.
2. **Manual memory restore.** Use the procedure below before testing automation.
3. **Retirement.** Check how the pinned release handles a machine whose worker is stopped. Keep the old host isolated until stale execution is prevented. Verify controlled rejoin without a second writer or duplicate guard.
4. **Guest crash handling.** In a disposable guest, verify core-pipe settings, caller identity through the trigger and availability of matching debug symbols. Restore a forensic copy on an isolated network with access only to required identity services. Confirm a readable core and useful backtrace. Try an EFI guest if the OCI kernel lacks required features.
5. **Recorder feasibility.** Run the [bpftime application test](bpf/flight-recorder/README.md). For the separate kernel backend verify guest BTF, tracepoint names and minimal Aya program loading. Confirm a real event reaches an incident report before expanding coverage.
6. **Controller restart.** Restart after three ready healthy captures. Recover without taking another checkpoint. Repeat while a cutover is pending and verify one active machine.
7. **Automated recovery.** Require the P0 tests, then repeat the manual experiment with the controller responsible for selection, fencing and cutover. Archive timings and failures separately.

### Manual restore procedure

1. Run one unlabelled counter on worker-0 and record its machine ID, network, device names, public port ID and current route. Use a client outside the failed worker. Confirm a fresh counter is zero.
2. Increment to a known nonzero value such as 37. Pause writes, save the response and record capture time. Run `vx machine capture "$M" --json`, record the point ID as `P`, then run `vx point wait "$P"`. Inspect `vx point get "$P" --json` and retain the disk mapping.
3. Increment to 42 and pause again. For a first rehearsal, isolate the original VM and verify the copy path. For a worker-loss trial, stop only the dedicated source instance and confirm EC2 reports stopped before restoring. Keep it stopped throughout cutover.
4. Copy every point disk with `vx disk copy` and wait for each copy with `vx disk wait`. For the single boot-disk demo, use the command below with the copied disk ID, a unique name and the original network ID. Additional disks require corresponding block device mappings.

```bash
vx machine create "$COPY" --point "$P" --name "$NEW_NAME" \
  --on worker-1 --net "eth0=$NET" --wait --json
```

5. Record the returned machine ID as `M2`. Use a verified machine-specific channel such as a supported Virtax guest tunnel. Confirm worker-1 placement, health and counter **37** before routing. Zero indicates a cold boot. A value of 42 suggests the wrong target or point.
6. Run `vx port route "$PORT_ID" --to "${M2}:eth0:8080"`. Read back the target. Verify 37 through the original endpoint and confirm the next increment returns 38. Save the timestamps and check for stale machines and orphan disks before cleanup.

## 7. Recovery design

### Checkpoint lifecycle

Serialize operations by stable workload ID. Probe the active machine directly, capture, wait for readiness, then probe it again. Persist ID, source generation, capture and readiness times, disk mapping and health evidence. Select only verified points captured before the first observed trouble. Protect in-use points from pruning. Retain three healthy points by default and manage forensic evidence separately.

### Recovery sequence

1. Record incident ID, original machine, placement, first failure time and route. Recheck worker state. A probe failure alone cannot distinguish a hang from a partition.
2. For a dead and unreachable worker, fence the mapped EC2 instance and independently confirm stopped. For unknown or contradictory observations, hold promotion and alert. For an application failure on a live host, capture evidence first and verify the original can no longer write before starting the replacement.
3. Start from the newest eligible point on a confirmed healthy worker. Track all copied disks and candidate IDs. Retry direct readiness within a bounded startup window. Never use the original public route as proof of candidate readiness.
4. Move the single port, read back the target and check the public application. On ambiguous results inspect the real route before retry or deletion. Keep any machine still targeted by a route.
5. Commit ownership, queue old-resource cleanup and verify isolation after worker return. Clear the incident after three consecutive healthy checkpoints, including recoveries initiated by the webhook.

Journal each intended mutation and its observed outcome in a durable local store on ctl. On restart reconcile machines, points, routes and pending operations before discovery resumes. Apply deadlines to every subprocess. A timeout can leave an operation completed remotely. Distinguish infrastructure errors from corrupt points. Only retry older points when evidence implicates the restored state. Limit memory attempts to three per incident. Allow disk-only fallback only from validated disks with an explicit degraded outcome.

### Crash evidence and recorder

The demo entrypoint configures a Linux core pipe. On a core-producing SIGABRT or SIGSEGV, the catcher reports through the worker trigger. Resolve identity with WhoIs, persist the incident and wait for forensic readiness before acknowledging capture. Separate this acknowledgement from production replacement. If capture fails, record the failure and retain the original in isolation until the evidence policy permits cleanup.

Verify the trigger receives its worker socket, private controller URL and shared token. Its current config reader does not supply the URL and token from JSON. Align nested request deadlines and exercise lost acknowledgements. Restored copies must stay outside production discovery and have no production side effects.

Start the recorder with process and signal events. Add OOM victim reporting separately because SIGKILL does not produce a core. Track dropped events, bound report size and retain actual events with the incident. Restrict access to cores and snapshots, which may contain secrets. Define an expiry date for each test run.

## 8. Implementation order

1. Verify both workers and manual restore. Preserve raw evidence before making controller changes.
2. Run the recovery tests and check probe targeting, source isolation, durable state and crash acknowledgement against the live CLI.
3. Validate one automated worker recovery and controlled rejoin. Then test repeated crashes, cleanup failures and the isolated forensic copy.
4. Verify the application recorder inside a restored guest after the local tests pass. Defer multiple routes, host routing, additional tracepoints and an SDK rewrite until the single-route tests pass.

## 9. Measurement and evidence

Run a continuous external writer that records timestamped successful increments and a separate reader sampling state. The [polling script](chaos/poll_state.sh) only reads. For hang tests, identify and verify the suspended demo process. The hang script checks the recorded child PID, executable and stopped state. The [worker script](chaos/kill_worker.sh) asks the controller to fence a worker directly. Record that as an operator-initiated test. Test failure detection independently.

For each scenario target ten trials. Include unsuccessful and blocked runs. Use one external clock for fault injection and public recovery. Record first failed request, detection, fence confirmation, point selection, copy, boot, direct readiness, route change and three consecutive successful public checks. Report elapsed time from fault to the first of those three successes and the sampling interval.

| Scenario | Successful / attempted | Median / worst recovery | Lost acknowledged writes | Orphans |
| --- | --- | --- | --- | --- |
| Worker loss | Pending | — | — | — |
| Application abort | Pending | — | — | — |
| Confirmed hang | Pending | — | — | — |
| Controller restart | Pending | — | — | — |

Compute checkpoint age from capture time to fault time. For the single sequential writer, compare the last acknowledged value before failure with the first restored value before new writes. Record uncertain in-flight requests separately. Report capture pause and readiness latency independently. A 10-second sleep between iterations does not guarantee a 10-second recovery point.

## 10. References

- [AWS nested virtualization support and instance checks](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/amazon-ec2-nested-virtualization.html)
- [EC2 IAM resource scopes](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonec2.html)
- [Virtax AWS installation](https://docs.virtax.dev/setup/install/aws.md) and [worker prerequisites](https://docs.virtax.dev/setup/install/servers.md)
- [Bucket pool credentials](https://docs.virtax.dev/setup/bucket-pool.md) and [worker failure](https://docs.virtax.dev/setup/worker-failure.md)
- [Host services](https://docs.virtax.dev/setup/services.md) and [vx reference](https://docs.virtax.dev/reference/vx)
