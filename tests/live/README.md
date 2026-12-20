# Manual sandbox test cards

Follow the [qualification protocol](../../docs/implementation/qualification.md) before touching a sandbox. These cards define operator duties and evidence for the manual CLI. This directory contains no live test discovered by Vitest. Every command runs with the specific signed plan, private fixtures, protected OIDC audit job and independent expiry watcher. Keep the sandbox isolated from production. Report any unsupported or unapproved test as unverified.

## Before and after every scenario

- Complete [V18](../../docs/testing/scenarios.md#v18-sandbox-isolation-and-cleanup). Compare a clean baseline, reviewed CDK diff and deployment tag with the signed plan. Confirm the stop target, hard quotas, duration cap, cost notification, retained-data funding, fault controller and disposal owner before granting deployment privileges.
- Use only the approved fault type and exact scoped target. A receipt records the canonical digest of each applied fault object from the plan. Check tag, current owner, account, Region and approved target immediately before any change. Use the test operator's separate credentials. The audit runner must never receive mutation authority.
- Stop traffic and restore isolated faults on any signal, loss of observation, deadline or budget overrun. Watcher expiry does not authorize disposal. Preserve unresolved evidence, inspect pending work and use the [retention procedure](../../docs/runbooks/operations.md) before teardown.
- Sign each chronological receipt and include the original evidence behind every [required check](../../tools/sandbox-stages.ts). Use the matching stage command in the [guide](../../docs/implementation/qualification.md#stage-sequence). Keep one record for every failed attempt. A second attempt requires a fresh approved run.

## V19 Network and access control

Run the [complete V19 checklist](../../docs/testing/scenarios.md#v19-live-network-and-access-controls). During first deployment, test each explicitly approved bootstrap failure and resume from the same intent. Capture zero-capacity state, registration, activation, pointer reconciliation and desired capacity after redeployment.

The ready probe sends 27 markers through the approved private addresses. For each marker calculate the first 32 hex characters of `fingerprint({run, zone, format, signal})` using the signed run ID, zero-based index in the sorted private address list, `grpc`, `protobuf` or `json`, and `traces`, `metrics` or `logs`. Record the sender results and independently verify eligible sink IDs. Check the zone-to-IP mapping from the load balancer inventory.

Use disposable negative fixtures for untrusted TLS, a wrong hostname, denied source, exposed management ports, metadata access, foreign writers, unrelated keys, mixed transactions and arbitrary or retired SSM documents. Inspect audit events for actual denials, not connection failures. Verify scoped mutation, region and quota permissions under the actual identities. Prove notifications reached an approved recipient. Test only the authorized zone and retain evidence from each application subnet.

## V20 EBS

Run the [V20 procedure](../../docs/testing/scenarios.md#v20-live-ebs-recovery) with the [approved fixture bounds](../../docs/sizing/capacity.md#v20-synthetic-growth-fixture). The ready check `disposable-wal-authorization` references an approver-signed document containing the plan digest, actual `volumeId`, verified `uuid`, `disposable: true`, `originalGiB: 343`, `prefillPercent: 69`, `growthGiB: 515`, `maxGiB: 700` and `mount: /var/lib/otelcol/wal`. Verify the identity and independent signed permission before allocating any test blocks. Verify mount and attachment again before isolation. Do not prefill the root, a parked source, a shared disk or a replay clone.

Capture stable baseline samples, incremental queue rate, warning, threshold, the forecast, exactly one modification, XFS identity, greater usable space, new metric dimensions and cap alert. Enforce the earliest of the signed stop, unacceptable runway, 82% disk, 60% logical queue, a foreign writer, missing evidence, budget stop and 14 hours from isolation. Preserve failed modification history and do not manufacture a successful resize by removing the allocation. The CLI verifies the selected volume and completed modification. Independently verify interrupted replay, locked snapshot, source, every clone, recovery permits and disabled-route exclusions. Record the source and key dependencies through final authorized disposal.

## V21 MSK

Run [V21](../../docs/testing/scenarios.md#v21-live-msk-recovery) on the approved cluster. Match the exact configured three topics to IAM, TLS, replication, minimum ISR, partition count and retained headroom. Verify initial offsets on every idle and active partition before admitting group members. Test denied record reads under the wrong identity. Compare the independent observer with committed positions and delivered IDs before, during and after reassignment.

Stop a single approved destination with retryable failures. Change only the allowed egress worker. Test a single eligible broker only under explicit separate authorization. If only client connectivity was interrupted, report that exact change. Capture replication, acknowledgement and continuing healthy delivery. Never translate missing lag into zero. Verify independent catch-up, duplicate counts and eligibility on both release paths.

## V22 Capacity

Run [V22](../../docs/testing/scenarios.md#v22-outage-endurance-and-catch-up) per approved backend and load mix. Use the [bounded driver](../../docs/implementation/qualification.md#endurance-driver-and-report) outside the credentialed audit job. Keep the fault controller and safety observer separate. The sender cannot change sinks, infrastructure or approval state. Sign the current occupancy before sending. Preserve time-aligned sender and receiver ledgers, independent per-host WAL branch admissions or per-topic Kafka append counts, preloads, sample intervals, storage headroom, impact on other sinks, catch-up curve and actual costs. Follow the [independent sample checks](../../docs/implementation/qualification.md#reconcile-independent-samples) for every interval. Treat a shortened window as partial evidence regardless of apparent success.
