# Acceptance scenarios

Use the [test strategy](strategy.md) for environment selection, evidence and the delivery ledger. These V identifiers are stable acceptance criteria for the [task list](../tasks/README.md) and [traceability matrix](../requirements/traceability.md). A test named after a scenario must identify which cases and environments it covered.

## End-to-end matrix

| Dimension | Cases |
| --- | --- |
| Durability | EBS WAL and MSK |
| Signals | Traces, metrics and logs |
| Ingress | TLS OTLP/gRPC on 4317, TLS OTLP/HTTP protobuf and JSON on 4318 |
| Eligible destinations | ClickHouse only, ClickHouse + A, ClickHouse + B, ClickHouse + A + B |
| Change path | `instance-refresh` and `ssm` |
| Test periods | Before change, mixed revisions, after promotion and after rollback |

A is `exporters.otlpUrl.enabled`. B is `exporters.otlpHeaders.enabled`. Both default to false. The steady-state delivery matrix has 72 cells across the first four dimensions. Run all cells locally. Run each switch in each direction through both change paths in both durability modes, with the other switch both enabled and disabled. Treat each change as a separate run with a known starting revision. Also change both switches together and repeat a no-op release.

For the live suite, use the same matrix and join the protocol and signal checks into a single traffic stream per deployment. Report any subset actually authorised and run. A local simulation of an AWS lifecycle action qualifies the controller logic only. V18 applies before and after **every** live scenario, regardless of numerical order.

## Build and configuration

### V01 Quality and offline synthesis

1. Start from the committed lockfile. Run `npm ci`, `npm run typecheck`, `npm run lint`, Prettier in check mode, ShellCheck and unit tests. In CI, synthesize EBS and MSK with both the default owned VPC and a supplied VPC. Repeat offline synthesis with identical inputs and compare the resulting templates.
2. Validate relative document links, unique requirement, task and scenario IDs, references between them and the status of superseded decisions. Verify task-to-issue links when issues exist. Include a broken-link fixture and a missing-ID fixture to prove the check fails.
3. Require clean checks, deterministic templates and no account lookups, secret values, generated state or unreviewed documentation drift. Record any intentional change to rendered examples alongside its decision and tests.

### V02 Stack boundaries and least privilege

1. In the four synthesis results, verify one owned VPC by default, zero new VPCs for imported networks, private subnets in three distinct Availability Zones and a dedicated internal NLB in every case. Inspect dependencies of networking, storage, permissions, collector, automation and monitoring. Reject cycles, inbound SSH, public listeners, public instance addresses and unrestricted ingress.
2. Check NLB listeners and target health settings, encrypted storage and retention, IMDSv2, host and workflow roles, pinned artifacts and Lambda durable configuration. Check separation of MSK producer and consumer permissions. Verify the EBS profile omits MSK resources and the MSK profile cannot grow arbitrary EBS volumes.
3. Run CDK Nag and policy assertions. Deliberately widen a test policy and delete a storage protection in negative fixtures. Require both regressions to fail. Review each suppression for precise scope, rationale and compensating control. Verify live allow and deny decisions in V19.

### V03 Emulator contracts

1. Start an empty pinned emulator, check its identity and reject an external endpoint before sending requests. Create versioned configuration, parameter and secret fixtures using the same SDK clients as the application. Read an exact previous version after publishing a new one.
2. Exercise missing and corrupt artifacts, a conflicting conditional lock update, synthetic CloudWatch datapoints and volume modification requests. Verify both the response and the resulting stored state. Replay a duplicate event and confirm one logical change.
3. Record the emulator release and every covered operation. Document unsupported APIs and how their caller and service will be tested separately. Confirm no action succeeded by reaching AWS. Retain no fixture state between runs.

### V04 Collector configuration matrix

1. Render all eight durability and switch combinations, including every MSK role. Run the pinned `otelcol-contrib validate` command against each rendered fixture, then start each role and scrape its telemetry. Confirm ClickHouse receives all three signals in the default case.
2. Inspect the generated component graph. Verify only selected destinations are reachable, queue identities are stable, the correct storage path or Kafka topics are used, and optional secrets are unnecessary when their exporters are disabled.
3. Compare omitted, true and false overrides via the CDK context and publisher. Supply conflicting values, invalid flags, missing enabled secret references, malformed URLs, incompatible binary or storage changes on `ssm`, invalid sizing and a corrupt artifact digest. Fail at the earliest applicable validation step and keep the serving revision unchanged.

## Traffic and durability

### V05 Ingress and delivery

1. Run the 72 cells above with valid TLS, uncompressed and gzip payloads and both short and persistent connections. Generate identifiable logs, spans and metric points. Inspect all three ClickHouse signal families, including gauge, sum, histogram, exponential histogram and summary values, attributes, temporality and timestamps.
2. Compare sender and sink ledgers. Require every eligible ID, no delivery to an unselected sink, no unexpected signal conversion and no unexplained losses. Confirm that observed receiver counts and exported counts reconcile with batches and retry duplicates.
3. Send malformed data, unsupported content types and oversized requests. Then inject a transient timeout, a rate limit, a permanent rejection and an OTLP partial success at the appropriate sink. Verify retry behaviour, backpressure, errors and rejected counts against the [delivery contract](../specifications/durability.md). Check that a partial success does not cause the entire request to be resent.
4. Repeat with an unavailable ClickHouse server at boot, a missing table, an incompatible schema and an outage after startup. Verify the runtime identity cannot perform DDL. Check synchronous inserts and healthy recovery after the intended schema and service return.

### V06 Credentials and redaction

1. Put distinctive synthetic credentials into A's SSM SecureString URL and B's Secrets Manager header values. Send each signal through the actual forwarder's separate restricted loopback listeners. Have recording sinks check the intended URL, path and headers in memory without storing credentials. Ensure A never receives B's headers and B never receives A's URL credential.
2. Exercise A with escaped paths, query credentials, a trailing slash and username/password userinfo. Verify one signal suffix before the unchanged query and conversion of userinfo to HTTP Basic. Exercise B with vendor and authorization headers. Reject empty values, case-insensitive duplicates, line breaks and attempts to override the host, routing or framing.
3. Rotate A and B independently and induce an invalid certificate, malformed secret, access denial, authentication failure and an attempted redirect to a different host. Refuse a rotation that silently changes the destination identity. Verify that secrets never reach the wrong sink, follow an unsafe redirect or appear in diagnostic output. Confirm the forwarder rejects arbitrary proxy targets and cannot be reached from another host.
4. Search rendered artifacts, user data, process arguments, logs, metrics, SSM output, workflow events, dashboards and CI evidence for raw, encoded and escaped test tokens. Require zero matches outside authorised secret material and protected runtime inputs. Destroy the fixtures.

### V07 Destination switches and backlog

1. Block one optional destination and confirm a backlog. Record the accepted IDs, queue or group identity and its current position. Disable it through the selected [rollout path](../deployment/rollouts.md). Check that ClickHouse and any other enabled destination continue receiving data.
2. Send more records under the disabled revision. Restore connectivity while the exporter is off. Confirm no new calls after the affected delivery path has stopped. Verify the old EBS queue remains recoverable or the same MSK group position is preserved within retention.
3. Enable the destination again. Recover eligible pre-disable IDs and deliver new eligible IDs. Require zero disabled-period IDs, including after rollback and scale-out. Separate mixed-revision traffic by the revision that accepted it.
4. In MSK mode inspect raw broker records. Require exactly one `otelcol.route.a` and one `otelcol.route.b` header with the ingress revision's `1` or `0` regardless of spoofed client metadata. Check that missing, invalid and disabled flags cannot authorise export. Inject duplicate and conflicting headers on a disposable test topic and record how the pinned receiver resolves them. Verify sole-writer permissions in V19 since metadata access may collapse duplicates. Consumer recovery must never reset offsets to skip eligible work.
5. Launch and restart a consumer during a pending disable, including a scale-out that reads the previous active pointer. Verify the fenced group stays closed, even across a delayed launch event. Repeat with a detached WAL recovery request. Release the fence only during an authorized re-enable or verified rollback.

### V08 EBS queue crash recovery

1. Block one destination while others are healthy. Record queue usage and filesystem free space separately. Kill the isolated test Collector immediately after it acknowledges a known cohort. Restart with the same mounted storage and compatible component IDs.
2. Repeat with an in-flight send, a lost sink acknowledgement and a version upgrade followed by rollback. Capture duplicates separately. Keep a copy of the original test fixture before testing an incompatible queue format.
3. Restore the sink. Require replay of all accepted eligible IDs, no replay to another destination and no queue reinitialisation. Inject an unwritable path, a full logical queue and a corrupt copy in separate runs. Verify explicit refusal or isolation and recovery evidence. A queue file that stays large after draining is not evidence of remaining records.
4. Force a partial fan-out by saturating just one queue. Confirm the sender receives a refusal even when another branch accepted its copy. Restore capacity and retry using the same IDs. Count duplicates on already accepted branches and verify all eligible IDs reach the recovered branch.

### V09 WAL resize and limits

1. Use the [capacity model](../sizing/capacity.md) to construct a healthy baseline, sustained 60%, 70% and 85% filesystem usage, a brief spike, declining usage and projected exhaustion just below, at and above 12 hours. Vary logical queue utilisation independently. Submit stale, incomplete and out-of-order samples.
2. Check warning at 60%, growth at or above 70% for three consecutive 60-second samples or a positive 15-minute slope predicting less than 12 hours of runway, and a critical alarm at 85%. Test both the 50% minimum step rounded up to GiB and a larger 24-hour forecast. If the cap clips the forecast, report the gap. If the minimum step exceeds the cap, require a critical alert without partial growth. Reject shrinkage, duplicate modification, wrong-volume action and decisions based on stale samples.
3. Replay concurrent alarms, a modification already underway, the [EBS modification limit](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html), a lost API response, an exhausted cap, an SSM timeout and a filesystem still at its previous size. Assert bounded retries, state reconciliation and an actionable alarm for blocked growth.
4. Repeat on the VM with a larger virtual disk and in V20 with EBS. Require greater usable capacity on the intended mount, unchanged filesystem identity and verified record recovery. Confirm that logical queue exhaustion is still detected even after disk expansion.

### V10 Kafka durability and isolation

1. Pre-create the three signal topics on three brokers with replication factor three and minimum in-sync replicas two. Run the deployed producer and independent destination consumers with local broker authentication. Confirm actual producer acknowledgement settings and committed offsets.
2. Stop one broker and send a cohort. Reduce the in-sync replica count below two for another cohort while retaining a controller quorum. Use separate controllers or isolate replication traffic for this case. Require continued writes under quorum and no success for unreplicated writes without quorum. Restore quorum and retry with the same IDs.
3. Check the [Kafka receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/kafkareceiver) configuration. Require `partition_processing.independent = true`, `partition_processing.max_in_flight.records = 1`, `autocommit.enable = true`, `message_marking.after = true` and both error marking options disabled. Hold a sink response across multiple commit intervals. Require that offset progress stops before the unconfirmed record while another partition and healthy destinations progress.
4. Release the sink response and verify that eligible records can be marked only after successful synchronous delivery. Crash the consumer first before export and then in a separate run after marking but before the periodic commit. Force reassignment. Prove replay from the last committed position, including duplicate delivery in the second case. Check that an intentionally excluded record advances without reaching the sink.
5. Inject an unprocessable record into a dedicated test partition. Verify no periodic commit crosses the failed offset, alerting works and healthy partitions progress. Exercise the documented recovery procedure. Use short-retention fixtures to test data expiry and missing group offsets separately. Require a stop and explicit accounting of gaps before resuming. Exclude these destructive fixtures from the successful delivery set.

## Hosts and configuration changes

### V11 Ubuntu bootstrap and volume identity

1. Boot an Ubuntu 24.04 LTS VM with a disposable data disk. Verify the expected device, filesystem identity, mount at `/var/lib/otelcol/wal`, service ownership, startup order, local readiness and restricted permissions. Restart and reboot. Require unchanged data and identity.
2. Present an absent, wrong, read-only or ambiguous disk and a directory on the root filesystem at the expected path. Require startup to stop before the Collector accepts traffic. Check that no existing device was formatted and no queue was created on root storage.
3. Attach the original data disk to a clean recovery VM with ingress disabled. Verify exclusive ownership, compatible queue identity and complete replay. Repeat with an invalid owner and require isolation. Verify the MSK role can boot without a WAL disk.

### V12 Graceful drain and timeout

1. Generate sustained HTTP and long-lived gRPC traffic. Start a change on one host. Observe both target groups, remaining sockets, connection retirement and client retries during the 180-second deregistration window. Keep the old process running through deregistration.
2. On ingress, record three fresh local samples at least 10 seconds apart, covering the flush interval on the same process and revision. Require unchanged accepted counts, zero active queued and in-flight requests, and no new enqueue failures, send failures or drops. For MSK, verify synchronous sends have settled and local consumer work is handed off safely. A busy healthy peer may retain lag. Test the egress shutdown separately while traffic continues. Require graceful member withdrawal, committed-offset reconciliation and healthy partition reassignment without requiring an idle topic.
3. Inject a missing series, stale scrape, counter reset, remaining socket, outstanding retry and downstream outage separately. Invalidate incomplete evidence. Only explicitly disabled queues with a recorded recovery owner can be parked.
4. Sustain a failed gate for 15 minutes. Require a pause, alert and preserved data. For native refresh verify the first lifecycle heartbeat is immediate, subsequent gaps are at most 60 seconds against the 300-second timeout and failed retirement retains the host and volume. For SSM verify that Standby needs no hook heartbeat and only a healthy old revision rejoins. Restore the sink and reconcile the ledger before resuming.

### V13 Native refresh and rollback

1. Trigger `instance-refresh` with a numbered template and known predecessor. Check launch-before-termination, canary readiness, local launch hook completion before target registration, both target health checks and the V12 gate. Verify the candidate override matches only the intended fleet and template.
2. Inject an unhealthy canary, alarm during bake, failed drain, lost lifecycle event and concurrent scale-out separately. Check pause or rollback as specified, absence of concurrent replacements and preserved WAL ownership. Test a retained host even when Auto Scaling reports success.
3. Complete a good rollout. Compare every serving revision, active pointer, template number and newly launched host. Verify that the next CDK change will not revert the template. After a failed rollout require the known predecessor or a clearly alarmed recovery state.

### V14 SSM rollout and rollback

1. Set `deployment.strategy = ssm`. Stage and validate a canary by explicit instance ID. Verify spare capacity and Standby entry, both target removals, the V12 gate, atomic change, systemd restart, health checks, exit from Standby and restored capacity before advancing.
2. Simulate a command matching no targets, aggregate success with one failed invocation, an unreachable agent, bad artifact, failed restart, interrupted response and scale-out. Compare per-host command outcomes with the actual loaded revision and readiness. [Run Command status](https://docs.aws.amazon.com/systems-manager/latest/userguide/monitor-commands.html) alone is insufficient.
3. Fail a later host. Stop progression, restore changed hosts in reverse order through the same gate and retain any unsafe host outside traffic. Repeat a successful update. Require unchanged existing instance IDs, a converged active pointer and correct configuration on a subsequent scale-out.

## Durable automation and operations

### V15 Durable replay and retries

1. Wrap each production TypeScript handler in `LocalDurableTestRunner` using the [test environment](strategy.md). Run success, retryable error, terminal error and timeout fixtures. Supply a response sequence that requires multiple durable waits. Inspect `getOperations()`, the result status and the external call ledger. Exercise worst-case loops and large results against the operation and payload budgets.
2. Force replay across waits. Confirm completed steps retain their results and do not repeat mutations. Separately make the service apply a change and then lose its response **before** the corresponding checkpoint. Include refresh start, SSM command dispatch, volume growth, hook completion and revision promotion. Require reconciliation of actual state before a retry. Count logical effects even when SDK requests repeat.
3. Exhaust the retry budget and simulate a failed rollback. Require the documented terminal or paused state, any necessary recovery alarm and retained recovery information. Inspect operations and error messages for secret material. Confirm a new handler version cannot alter a running execution's replay history.
4. For an approved sandbox run, start a qualified durable function, observe suspension and resumption across invocations and compare real execution history and side effects with the local assertions. Keep local and deployed results separate.

### V16 Concurrency and stale work

1. Deliver duplicates and out-of-order events. Race two changes to the same fleet, two growth attempts for the same volume and two replay claims against a single WAL. Include independent volumes as a control. Verify only one owner can advance each conflicting operation.
2. Freeze the owner and expire its lease without deleting the record. Require the next owner to block until outstanding operations are reconciled and the old writer is fenced. Then acquire a new generation. Resume the stale invocation and its delayed host command. Verify stale operations cannot overwrite newer state, apply an older revision, unmount a reassigned volume or release another owner's lock. [DynamoDB TTL deletion is asynchronous](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).
3. Lose a lifecycle event, duplicate a growth alarm, race a scale-out with pointer promotion and interrupt a deployment before releasing its lock. Verify the [reconciliation workflow](../automation/workflows.md) discovers incomplete work, checks identity and current service state and safely resumes or alerts. Recovery must preserve active heartbeat and disk protection obligations.
4. Deliver a termination hook fixture during simulated maintenance and request growth while a rollout is blocked. Verify termination takes priority over returning the host to service. Independent growth on a verified volume must still proceed. Never allow a conflicting resize and detachment to race.

### V17 Monitoring and notification

1. Record baseline dimensions, units, periods and alarm states by deployment, role, host, volume, signal and destination where applicable. Inject falling healthy target count, receiver refusal, exporter failure, queue pressure, missing telemetry, stale revision, blocked drain, retained host and failed workflow. Include EBS growth failure or Kafka lag and replica loss according to the storage profile.
2. Drive each [alarm](../specifications/monitoring.md) above and below its threshold for the prescribed number of periods. Include certificate expiry, three missing telemetry samples, two missed sweeps, budget pressure and delayed notifications. Check routing, deduplication, recovery notification and dashboard visibility. Use isolated test destinations only. Confirm that expected disabled paths produce no false outage and that dormant-buffer risks remain visible.
3. Break event delivery and separately fail an asynchronous durable execution. Inspect the corresponding failure queues, notification and safe replay independently. Ensure the workflow observes sustained pressure even when an alarm stays in the same state. A failed exporter must not trigger indiscriminate instance replacement.
4. Use fixtures to test routing locally. In AWS observe a real CloudWatch transition, delivery to the designated test receiver and the resulting action. Report these as distinct results.

## Approved AWS and capacity qualification

### V18 Sandbox isolation and cleanup

1. Obtain authorisation for the specific AWS account, Region, resource set, fault types, cost limit, expiry and teardown. Check the caller identity, approved role, Region and deployment tag before changes. Abort on any mismatch, connection to a production destination, unsupported service or missing cleanup owner.
2. Review the CDK diff, expected running costs, quotas, maximum WAL and broker storage, stop conditions and retention obligations. Record the starting inventory. Configure an independent expiry check and cost notifications. Budget notifications alone cannot enforce a hard spend limit.
3. Deploy in dependency order with synthetic credentials, private test receivers and a unique deployment ID. Restrict network and fault targets to this run. Stop new tests on an expired window, unacceptable impact or a projected cost overrun.
4. On success, failure or interruption, stop fault injection and traffic, reconcile durable work and drain buffers. Remove only authorised disposable resources. Verify the ending inventory against the starting inventory, including load balancers, NAT gateways, endpoints, brokers, volumes, snapshots, retained instances, alarms, logs, artifact versions and encryption dependencies.
5. Require a recorded owner, reason, estimated ongoing cost and disposal date for every authorised remainder. Escalate unaccounted resources and leave cleanup open. Never erase an unverified queue or destroy a shared VPC.

### V19 Live network and access controls

1. Verify the [network and role boundaries](../security/controls.md) in the approved environment. From an allowed private producer, resolve the private endpoint and exercise all three wire formats through the dedicated NLB across the three zones. Verify the server identity, TLS trust chain and target health on both ports.
2. Test denied sources, plaintext, the wrong certificate name and an untrusted CA. Verify no ingestion in each case. Confirm readiness, management, metrics and forwarding ports are inaccessible to unauthorised clients. Verify egress and recovery hosts are absent from ingress targets.
3. Exercise the actual instance profiles and controller roles. Require only the intended artifact, KMS, parameter, secret, topic, group, volume and command access. Attempt out-of-scope operations only on dedicated negative fixtures. Confirm denied access and inspect the relevant audit events.
4. Remove one zone's test capacity within the approved boundary. Confirm traffic can retry through surviving targets, alarms fire and the fleet recovers. Test local refusal when durability is unavailable even if the NLB sends traffic to an unhealthy target.

### V20 Live EBS recovery

1. On a real EC2 test host, record the instance, AZ, encrypted EBS volume ID, XFS UUID, mount and logical queue baseline. Verify the root volume cannot be selected. Block one retryable sink, ingest an identifiable cohort and reach an approved resize threshold using the workload.
2. Observe CloudWatch, the durable growth operation, the single EBS modification, device capacity, [filesystem extension](https://docs.aws.amazon.com/ebs/latest/userguide/recognize-expanded-volume-linux.html) and increased space on the same mount. Keep producing throughout. Confirm the expected cap, operation history and absence of root-device changes.
3. Exercise a blocked retirement and a separate abrupt host loss. Reconcile a retained host or detached volume. Prove the old writer is fenced before attaching in the same AZ to an isolated recovery host. Attempt a second claim and require rejection.
4. Restore the sink and reconcile eligible IDs from old and current volumes. Verify a disabled destination stays parked until explicitly resumed. Check evidence of replay completion before authorising disposal and verify capacity recovery across the fleet.

### V21 Live MSK recovery

1. Connect the real ingress and egress roles over TLS with IAM. Verify topic replication, minimum in-sync replicas, retention, group identity and denial of cross-role writes or reads. Run a signal cohort and inspect actual commits, delivery and lag.
2. Stop one destination, continue ingestion, replace an egress instance and observe partition reassignment. Confirm healthy destinations progress and blocked work remains replayable. Verify an absent lag metric during rebalance cannot masquerade as zero lag. See [MSK lag reporting conditions](https://docs.aws.amazon.com/msk/latest/developerguide/consumer-lag.html).
3. When explicitly approved, interrupt a single eligible test broker or its connectivity. Record changes in replication, acknowledgement latency and retries. State exactly which failure was exercised. A client network interruption does not demonstrate broker failure.
4. Restore availability and check group catch-up, intended duplicates, missing IDs, producer errors and retained headroom. Re-run V07 through both release paths. Verify real MSK access and recovery without involving the WAL growth workflow.

### V22 Outage endurance and catch-up

1. Before testing, record measured per-signal rates and sizes, destination mix, burst profile, host distribution, normal latency, required recovery deadline, storage and cost limits and early stop criteria. Measure baseline queue bytes per record and broker storage growth. Compare them with the [capacity calculation](../sizing/capacity.md).
2. With continued traffic at the declared rate, make the selected sink unavailable through retryable failure for 24 elapsed hours. Measure the busiest host, logical queue limits, free space, growth frequency, broker retention headroom, oldest outstanding data, pressure on other sinks and admission failures. Exercise concurrent sink outages if claiming capacity for that case.
3. Restore the sink while maintaining normal ingestion. Require backlog reduction, delivery within the predeclared recovery deadline, zero missing eligible accepted IDs and no unplanned refusal within the target workload. Report duplicate count, peak storage, observed drain rate, healthy-sink impact and actual cost.
4. Repeat for each durability mode and workload claimed. Record a stopped or compressed test as partial evidence. Publish the measurement limits and revise sizing or the claim when observations differ from predictions.

### V23 Operator drills and release evidence

1. Give a second operator only the [runbooks](../runbooks/operations.md), approved access and a synthetic incident alert. Exercise a failed deployment, parked queue, growth blocked at cap, inaccessible host, stalled Kafka partition and interrupted durable execution. Identify the correct procedure and escalation point before any destructive action.
2. Record detection, diagnosis, mitigation and recovery times. Verify the final serving revision, target health, ownership, retained data, eligibility, alerts and sender-to-sink reconciliation. Document any manual intervention or missing instruction.
3. Rehearse a change of durability mode using parallel deployments and separate cohorts. Reverse a partial migration. Confirm the previous buffer stays readable and each side retains ownership of work accepted before reversal.
4. Tie every result to the tested commit, requirement, task, scenario, environment and observed evidence. Check the [architecture decisions](../decisions/README.md), specifications, runbooks and linked issues for drift. Record residual risks, missing AWS or endurance evidence and assigned follow-up work. A reviewer must be able to reconstruct both a successful rollout and a failed recovery from the sanitised record.
