# Drain-first rollout rehearsal

The [T35](../tasks/T35.md) checks combine real pinned Collector processes with synthetic control-plane inputs. They exercise [V12](../testing/scenarios.md#v12-graceful-drain-and-timeout), [V13](../testing/scenarios.md#v13-native-refresh-and-rollback) and [V14](../testing/scenarios.md#v14-ssm-rollout-and-rollback). **These checks cannot qualify a production rollout.** The [runtime gate](../../collector/render/guards.ts) still blocks the stock binary.

## Reproduce

Use the [verified Collector and local components](delivery.md) with Node.js 24 and the locked dependencies. Keep the loopback forwarder and metrics ports 14318, 14319 and 8889 free. Run the suites serially. Allow at least seven minutes for the two real 180-second retirements and the drain samples. The traffic checks are in the resilience suite.

```bash
npm run test:resilience -- rollouts
npm run test:durable -- deployment drain
npm run test:unit -- drainCollector refreshCollectors updateCollectors
npm run test:automation -- launch ssm
npm run test:monitoring -- watchdog
```

A separate network-isolated run using `bash docker/check.sh ebs` passed all 16 tests, including 14 rollout cases and two queue cases. The long-lived refresh and SSM tests took 202.538 and 204.471 seconds respectively. Those times include fixture startup, the 180-second withdrawal and verification. The 900-second failure cases use a simulated clock.

Each successful traffic run writes a timeline under `.local/integration` or the selected `OTEL_TEST_DIR`. Inspect `rollout-instance-refresh.json` and `rollout-ssm.json`. Times on events, sockets and durations use milliseconds. Drain sample timestamps use Unix seconds. Compare the timelines with the current test results. A failed run can leave an earlier file in place.

## What the listener and recorder see

The [TCP fixture](../../tests/fixtures/rollout/listener.ts) forwards opaque TLS to a Collector using a temporary trusted CA. It switches new connections to a newly launched process and leaves established sessions pinned. The clients reuse a gRPC channel and an HTTP keep-alive connection. On each transport the proxy interrupts a separate fresh TLS handshake before forwarding the request. The client retries the same probe ID. The gRPC server uses the rendered 120-second connection age and 20-second grace. A separate probe holds an actual TCP half-close before TLS negotiation. The recorded socket states feed the production connection predicate using the logical listener ports.

The [Collector fixture](../../tests/fixtures/rollout/collector.ts) keeps the three signal pipelines, persistent OTLP queues and loopback forwarder. It omits the ClickHouse exporter and startup probe. A and B act as separate recorders for old and peer traffic. Only the synthetic evidence adapter maps the observed route to the required main path. Queue capacities are 8 MiB and 16 MiB for the two fixture revisions. Each process gets a disposable directory. These are ordinary test files. No EBS volume, actual disk reuse, systemd start permit or shutdown journal is established.

The [traffic test](../../tests/resilience/rollouts.test.ts) samples real Collector and forwarder metrics. It holds an old export, closes both old listener routes at the cutoff and checks the outstanding request still prevents shutdown. Peer traffic continues during three idle samples. The [production gate](../../automation/drain.ts) checks the same process identity and revision, unchanged admission totals, queue and failure evidence and zero active sockets. Missing queue telemetry invalidates the continuous observation window. A process stop and closed ports prove disappearance locally. The harness cannot attest a clean systemd exit or complete dispatch history.

## Local observations

One run with Contrib 0.167.0 produced these results. Connection age, retry delay, queue totals and request counts vary with scheduling. Retry times measure the interval from the first attempt until the client starts the retry.

| Strategy | Original gRPC lifetime | HTTP cutoff after withdrawal | HTTP / gRPC retry | Old accepted count across the three samples | Recorder receipts |
| --- | ---: | ---: | ---: | --- | ---: |
| Native refresh | 119.314 s | 180.157 s | 108 / 116 ms | 400, 400, 400 | 528 requests + 6 warmups |
| SSM | 122.918 s | 180.139 s | 106 / 111 ms | 405, 405, 405 | 531 requests + 6 warmups |

Both runs produced one receipt per tracked request ID. Both sets of drain samples were ten seconds apart. HTTP stayed connected until the proxy closed the old sockets. The gRPC client opened a replacement connection to the peer before cutoff. The deliberate failures happened before request forwarding, so these counts establish no exactly-once guarantee after an ambiguous downstream write.

For native refresh, the test checks a numbered version 2 launch request and initial 33% checkpoint for a simulated three-member group. A real peer starts on fixture revision `r0042` while the old process still serves traffic. The test checks both simulated target observations before routing new sessions. After the drain gate and process exit it validates a `CONTINUE` decision and the changed membership.

For SSM, the test rejects a staged digest mismatch and an insufficient spare-capacity plan. The synthetic inventory goes from three to six members, then to five in service while one is in Standby. The new spare starts on `r0041`. After the old process exits, a synthetic clean handoff binds its identity and gate digest to the recorder evidence. The test starts `r0042` under the same fixture instance ID. Restored capacity and both healthy target observations precede re-entry. Fresh probes on both transports must reach the restarted process.

## Deadline and command evidence

The [fault fixture](../../tests/fixtures/rollout/deadline.ts) runs the real drain controller with the local AWS Durable Execution test runner and an in-memory control store. A synthetic parent supplies the SSM child's inherited leases. The clock advances in virtual time for these cases. A queue remains unresolved throughout a 900-second budget. There are 89 observations from second 10 through second 890. Another full interval would reach the deadline. Both controllers block on `DRAIN_TIMEOUT`, fence pending grants, leave the old writer running with its WAL open and issue no stop or unmount request.

- Native retirement records the first heartbeat immediately and subsequent gaps of at most 60 seconds. The failed drain produces `ABANDON` with `PRESERVE`. The watchdog counts one retained host and requests suspension.
- SSM leaves the host isolated in Standby without a lifecycle heartbeat or termination decision. No evidence authorizes re-entry.

The command tests reject missing or offline agents, a corrupt document, aggregate success without an instance receipt, a wrong target, a failed invocation and an incorrect staged revision. A simulated lost reply after dispatch recovers through an exact per-instance receipt without repeating the command. In a separate loopback probe, a deliberately invalid rollback token gets HTTP 401. Only an explicit correction of the synthetic binding and a fresh probe restore acceptance. No real credential is read or rotated.

## MSK reversal before ingress changes

The [deployment test](../../tests/durable/deployment.test.ts) returns `REVERSAL_REQUIRED` from a simulated native egress refresh after it removes A. The controller checks the reversal receipt and restores the predecessor's egress role. Ingress keeps main and A throughout. No ingress refresh runs and the active release pointer remains unchanged. The [offset tests](../../tests/durable/offsets.test.ts) cover the [bounded wait for a previously sealed reader](offsets.md#rollback-before-the-ingress-change), including a reversal before the freeze record is written. These cases use synthetic service observations and run separately from the TLS traffic rehearsal.

## Remaining evidence

The [deployment tests](../../tests/durable/deployment.test.ts) exercise controller convergence, failed canaries, compensation and rollback with synthetic service responses. The [drain tests](../../tests/durable/drain.test.ts) cover shutdown, journal continuity and unmount checks. See [Kafka rehearsals](kafka.md) for consumer handoff and unresolved broker outcomes. Follow the [shared drain gate](../deployment/rollouts.md#shared-drain-gate) and [reconciliation procedure](../runbooks/operations.md#reconcile-automation) before authorizing any retry.

V12–V14 remain open for [sandbox qualification](qualification.md). Local target states and synthetic inventories cannot establish NLB behavior, service-side launch and lifecycle order, actual alarm delivery, regional API responses, SSM execution, IAM enforcement, EBS retention, ClickHouse delivery or recovery after a host failure. The traffic runs drive the production decision predicates with controlled observations. They do not execute an entire AWS rollout or a real rollback under load. The deadline cases use simulated time and service responses. Runtime qualification still requires independent admission and dispatch evidence, a verified clean stop, a reconciled ledger and healthy targets before resuming.
