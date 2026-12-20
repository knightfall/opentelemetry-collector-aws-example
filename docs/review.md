# Review register

## Implementation review for v3.3

Two independent Astra reviews examined the implementation against the approved blueprint. The follow-up checks covered MSK scaling and group inventory, rollback while a group is rejoining, start-time credential revocation, host network identity, sender continuity, fleet-wide journal demand and duplicate response fields. The implementation and the [regression evidence](implementation/status.md) carry those changes. Key review cases include [provisioned group bindings](../tests/automation/inventory.test.ts), [the largest observer reply](../tests/automation/execution.test.ts), [rollback](../tests/durable/offsets.test.ts) and [host access at startup](../tests/unit/host-credentials.test.ts).

The final WAL review covered an extension delegated past its owner's deadline, a changed attachment at the final write and a premature alert during EC2 propagation. The [growth](../tests/durable/growth.test.ts), [drain](../tests/durable/drain.test.ts) and [pressure](../tests/monitoring/wal.test.ts) regressions cover the corrections in [PR #58](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/58). The reviewer rechecked all three fixes.

This review covers source and local fixtures. [Production qualification](release/well-architected.md) remains on hold. In particular, the example pin cannot demonstrate the required persistent dispatch or Kafka delivery protections. Review results for the approved specification follow.

## Blueprint v3.2

Two independent reviews of [v3.1](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/720359f3be0c2b32d857013baad4a75ccba70bb8) covered all 81 files. Antigravity Gemini Neon XHigh and GPT-6.3 Astra at xhigh both recommended changes before implementation. The table preserves the Neon finding numbers. The last rows cover additional Astra findings. Each row describes the disposition in the specification and the evidence still required from implementation.

## Disposition

| Finding | Decision and affected contract | Acceptance |
| --- | --- | --- |
| F01 · refresh surge | Retain 100/100. [AWS explicitly documents](https://docs.aws.amazon.com/autoscaling/ec2/userguide/instance-refresh-overview.html) this special case for replacing one instance at a time. Verify actual surge headroom and launch order in [rollouts](deployment/rollouts.md). | V13, V20 |
| F02 · transient Kafka stall | [Keep retrying](specifications/durability.md#commit-and-resume) while assigned. A finite attempt budget alone did not establish loss. Prove recovery after 90 seconds without restarting. | V10 |
| F03 · invalid routing metadata | [Validate before filtering](specifications/rendered-configs.md#msk-egress). Only a valid zero is an intentional exclusion. Verify a malformed record blocks its partition and alerts. | V07, V10 |
| F04 · private offsets | [Private observer](architecture/cdk-contract.md#recovery-and-observation-resources) plus persisted partition positions. Test withdrawal, stale offsets and reassignment independently of CloudWatch lag. | V02, V10, V21 |
| F05 · idle drain | [Probe results](testing/example-checks.md#runtime-metric-probe) confirm lazy series. Require independent evidence of inactivity on never-used paths. A disappeared series remains unknown. | V04, V12 |
| F06 · WAL enrollment | [Verify attachment and UUID](deployment/ubuntu.md#verify-the-nitro-disk-before-mounting) before permission to serve. Separate controller and host authority. | V11, V16, V19 |
| F07 · dynamic alarms | [Reconcile attachment identities](specifications/monitoring.md) and actual emitted dimensions after scale-out and reboot. | V09, V17, V20 |
| F08 · local privilege | [Enforce process isolation](security/controls.md#enforce-each-boundary) for metadata, files, sockets and broker sessions. | V06, V19 |
| F09 · topic encoding | Keep Base64 property lines per the [AWS readback example](https://docs.aws.amazon.com/msk/latest/developerguide/describe-topic-cli.html). Verify provisioned properties before traffic. | V02, V21 |
| F10 · small requests | [Measure](sizing/capacity.md) gp3 I/O, synchronous insert pressure and batching after durable enqueue. Reject unsafe profiles. | V08, V22 |
| F11 · interrupted drain | [Monitor retained hosts and hook progress](automation/protocol.md#lifecycle-events-and-draining) independently. Enforce Standby and surge capacity before starting. | V12–V14, V17 |
| F12 · durable actions | [Inspect ambiguous effects](automation/protocol.md#ledger-and-fencing), bound steps, retain versions and prevent conflicting expansion and maintenance. | V09, V15–V16 |
| F13 · recovery host | [Launch an isolated host](architecture/cdk-contract.md#recovery-and-observation-resources) and replay an authorized clone with stable identities and explicit unmount. | V08, V20 |
| F14 · hidden prerequisites | [Reorder dependencies](tasks/README.md#dependency-order). T11 owns the host runtime and readiness. T42 owns document contracts. T32 and T33 own component and VM evidence. | V01, V11, V23 |
| F15 · composition | [Resolve both fleets and deployment phases](architecture/cdk-contract.md#resolve-each-fleet-independently), trusted routes, templates and costs. Check NAT-free access and post-SSM deployment. | V02, V19 |
| F16 · resource budgets | Separate shared queue caps from expected backlog. Bound assignment memory and [decompressed inputs](specifications/collector.md). | V04, V22 |
| F17 · mixed rollout | [Pin credential versions and manifest variants](specifications/release-example.md#release-and-manifest). Test partial responses, expiry, opposite route changes, restart and rollback. | V05–V07, V14, V17 |
| F18 · operational races | [Inspect service ordering](deployment/ubuntu.md#service-ordering), hung writers, agent versions, sockets and [promotion ownership](automation/protocol.md#promotion-and-rollback). | V11–V16 |
| Astra · native TLS and startup fidelity | [Enable secure native transport](specifications/collector.md#clickhouse). Verify TLS first bytes and field preservation after failed schema detection. | V05, V06 |
| Astra · repeated WAL crash | [ADR-11](decisions/README.md#adr-11) protects replay input even on a second crash. Reject unreadable metadata. | V08, V20 |
| Astra · runtime offset and timeout limits | Test reassignment after expiry, uncertain producer acknowledgements, bounded outstanding work and [fenced starts](automation/protocol.md#start-permits-and-route-changes). | V07, V10, V12 |
| Astra · authority separation | [Isolate publication and document identities](security/controls.md#enforce-each-boundary). Deny direct state changes and obsolete commands. | V02, V19 |
| Astra · resize fixture | [V20](testing/scenarios.md#v20-live-ebs-recovery) uses a separate pressure setup. A single destination's three logical caps alone cannot trigger growth on the example disk. | V09, V20 |

## Follow-up review

A second pass added [enrollment after parking](automation/protocol.md#replace-a-live-disk-in-standby), explicit [initial commits for idle partitions](specifications/durability.md#commit-and-resume) and [first-dispatch accounting](specifications/monitoring.md) for automatic workers that can send before a scrape. The policy also distinguishes declared nonsecret DNS from secret URL contents and defines the host-readable control partition. A further pass separated the private initializer from the observer and added the topic-read permission required to commit initial offsets. V06, V08, V10, V19 and V20 cover those paths.

## Full-tree review of PR #1

The [82-file review baseline](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/6bc6afc65c8f9cad8f63cb69d87a13b72b1e55bc) includes the register itself. The pull request records independent review rounds and commit IDs. These corrections define test obligations for future implementation.

| Failure | Revised contract | Verification |
| --- | --- | --- |
| Live WAL dispatch can delete an unread item | [Block unqualified EBS traffic](specifications/durability.md#live-dispatch-gate) and separate live loss from recovery on a clone | V08, V20 |
| HTTP 408 can complete a queue item without delivery | [Translate the retryable timeout](specifications/collector.md#forwarding-boundary) and retain its actual classification. See the [local reproduction](testing/example-checks.md#http-exporter-retry-probe). | V05, V06 |
| Header collisions and redelivery of terminal Kafka errors | [Validate raw records and guard every dispatch](specifications/durability.md#pre-dispatch-protection). Require a durable hold across reassignment. | V07, V10, V21 |
| Stalled route during multiworker closure | [Verify individual departures before final group emptiness](automation/protocol.md#msk-withdrawal-proof) | V07, V21 |
| First release before registration exists | [Stage, install, register, then activate](architecture/cdk-contract.md#first-deployment-without-a-circular-dependency) | V19 |
| Standby can replace unrelated instances | [Guard zonal placement and target only the owned spare](automation/protocol.md#zonal-capacity-guard) | V14 |
| Retained host cannot produce live samples | [Prove offline disposition under the next hook](automation/protocol.md#disposal-after-retention). Reconcile replacements racing suspension. | V13, V20 |
| Stale acquire can reclaim a released lock | [Bind acquisitions to attempts and prior generations](automation/protocol.md#acquire-renew-and-release) | V16 |
| Unrelated services could read instance credentials | [Deny metadata access by default](security/controls.md#enforce-each-boundary) | V06, V19 |
| Initial backlog shortens the outage window | [Size each queue with its own starting occupancy](sizing/capacity.md#ebs-envelope) | V04, V22 |
| Numeric or log fields change in storage | [Declare supported ClickHouse projections](specifications/collector.md#clickhouse) and reject incompatible profiles | V05 |

Additional findings from the full review cover the operational steps and ownership below.

| Failure | Revised contract | Verification |
| --- | --- | --- |
| Initial publication before fleet verification | [Reserve the bootstrap strategy for empty groups](automation/protocol.md#bootstrap-only), then create the pointer after convergence | V19 |
| Automatic rollback can restore a forbidden route | [Prepare surge before fencing and order rollback](automation/protocol.md#promotion-and-rollback) | V13, V14 |
| No independent verifier or evidence before a scrape | [Read synthetic marker views](specifications/collector.md#empty-ebs-marker-verification) and [account for sender calls](specifications/monitoring.md#sender-accounting) locally | V05, V08, V10 |
| A private bundle could overwrite system roots | [Assume ClickHouse Cloud](specifications/collector.md#clickhouse) with publicly trusted native TLS. Never replace the OS trust store or require a separate CA file. | V06 |
| One consumer may receive all partitions | [Budget the full assignment](sizing/capacity.md#worker-memory-and-synchronous-inserts) including retained retry work | V04, V10 |
| Hook credentials and worker identity need owners | [Seal lifecycle tokens and bind lock claims](automation/protocol.md#ledger-and-fencing) | V16, V19 |
| Offline reader and extended replay lack actionable steps | [Separate inspection and replay](automation/protocol.md#wal-open-and-replay), preserve gp3 performance and hand off long executions | V08, V15, V20 |
| Concurrent unit starts can bypass forwarder readiness | [Issue distinct grants and reconcile active slots](automation/protocol.md#start-permits-and-route-changes) | V07, V11 |

## Ownership and evidence checks

- Require [authenticated worker identity](architecture/cdk-contract.md#msk-record-dispositions) and [transactional assignment boundaries](automation/protocol.md#guarded-partition-ownership). Test swapped identities and same-member reassignment in V10 and V19.
- [Keep local forwarding ports reserved](deployment/ubuntu.md#forwarder-socket-ownership) after service failure. V06 checks that an unrelated process cannot acknowledge delivery.
- [Retain live EBS evidence independently](specifications/durability.md#independent-ebs-recovery-evidence). In V08 and V20 the controller must recover after losing the root disk without using the test harness as a production data source.
- Require [T19 before T33 and T28 before T34](tasks/README.md) so the VM and delivery tests have the actual replay helpers and observer.

## Operational follow-up

| Decision | Verification |
| --- | --- |
| Use [main-only probes](specifications/collector.md#empty-ebs-marker-verification) and privileged admission. Keep ordinary client routes unchanged. | V05, V06, V11 |
| Trigger assignment checks at changes and [budget synchronous dispositions](sizing/capacity.md#synchronous-disposition-budget). Verify the [broker credential path](deployment/ubuntu.md#prepare-the-instance) with deployment-supplied seeds. | V10, V19, V22 |
| Reserve all required zonal spares before fencing. Use per-unit activation and [bounded deployment attempts](automation/protocol.md#deadlines-and-retries). Verify alarms through the entire controller bake. | V13–V15 |
| [Stage historical recovery artifacts](automation/protocol.md#recovery-artifacts) and verify CloudWatch Agent configuration translation after disk changes. | V08, V11, V20 |
| [Require T14 before T42 and T28 before T19](tasks/README.md). Keep the active parameter out of CloudFormation and scaling schedules out of bootstrap. | V02, V19 |

## Full-review refinements

| Failure | Resolution | Verification |
| --- | --- | --- |
| Replay validation precedes a verified mount | [Mount in a separate volume-bound phase](automation/protocol.md#mount-the-replay-clone), then stage and authorize. T34 requires T19. | V08, V20 |
| A failed deployment can still issue a grant or hide the current revision | [Check the grant gate transactionally](automation/protocol.md#authorize-one-host). Read-only inspection reports actual state even after a lost response. Bound synchronous control calls independently of durable children. | V13–V16 |
| Host and recovery authorities overlap | Use [role-specific unit dependencies](deployment/ubuntu.md#service-ordering) and [delegate disk replacement](automation/workflows.md#standby-replacement). Only growth may dispatch filesystem extension. | V11, V14, V20 |
| Missing deployment bindings | Supply route roles, scoped keys, verified broker seeds and the [external journal contract](architecture/cdk-contract.md#external-ebs-evidence). Include [evidence costs](sizing/capacity.md#ebs-evidence-journal). | V02, V04, V19 |
| MSK callback or recovery blocks all progress | [Reconcile assignment events outside callbacks](automation/workflows.md#assignment-reconciliation) and budget transactional writes including ownership checks. | V10, V21, V22 |

## Final review corrections

| Failure | Resolution | Verification |
| --- | --- | --- |
| A blocked rollout prevents WAL recovery or forces reuse of revoked credentials | Use [isolated replay permits](automation/protocol.md#isolated-replay-permits) and an approved credential version for the same destination. Keep rollout authority suspended. | V20 |
| An MSK producer stops awaiting a record after cancellation | Track the final producer callback during drain. Keep unresolved sends visible. | V10, V12 |
| Per-record reads overload the fleet control record | Authenticate the local session and bind claims and settlements to partition ownership. Exercise the [disposition budget](sizing/capacity.md#synchronous-disposition-budget). | V10, V21 |
| Deployment inputs leave endpoint ownership or identity ambiguous | Separate dispatcher and worker inputs, resolve and verify [external evidence endpoints](architecture/cdk-contract.md#external-ebs-evidence) before activation and separate native TLS writers from the HTTPS verifier. | V02, V19 |
| Configuration-only refresh and long SSM identifiers lack deterministic bindings | Record the template generation separately from the pending release. Persist the bounded command comment alongside full identifiers. | V13, V16 |

T24 owns the retention watchdog and T47 wires its triggers. T22 requires T44 and T37 requires T23. The [scenarios](testing/scenarios.md) describe acceptance criteria for future implementation.

## Approval boundary

Read the [checks performed](testing/example-checks.md) separately from the [qualification scenarios](testing/scenarios.md). [PR #1](https://github.com/knightfall/opentelemetry-collector-aws-example/pull/1) was approved for implementation and squash-merged at [e04a6f9](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). The [48 implementation issues](tasks/README.md#issue-index) use this baseline. Live AWS work requires separate approval. A workflow cannot convert a missing observation or an unavailable capability into a successful result.
