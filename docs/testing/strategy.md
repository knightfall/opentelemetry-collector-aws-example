# Test strategy

This is the acceptance contract for the implementation. The [scenario catalogue](scenarios.md) specifies the checks to build and the evidence each must produce. A scenario starts as **unverified**. This document makes no claim that a test runner, deployment or passing result already exists.

The main question is whether every accepted record that was eligible for a destination can still reach it after a fault. A healthy process, successful deployment or shrinking queue alone cannot answer that question. Record what entered the system, what each destination received and what remains recoverable.

## Choose the smallest credible test environment

| Layer | Run here | What still needs separate evidence |
| --- | --- | --- |
| Static and unit | Strict TypeScript, ESLint, Prettier checks, ShellCheck, CDK assertions, CDK Nag, schema and capacity tests, documentation checks | Runtime behaviour, actual access decisions and delivery |
| Durable workflows | AWS `LocalDurableTestRunner` around the production TypeScript handlers with controlled AWS SDK adapters | Deployed versions, service checkpoints, actual IAM and event delivery |
| AWS API contracts | AWS Emulator for verified SDK contracts, MiniStack for verified gaps such as EC2 volume operations | Agent execution, storage, service quotas, alarm timing, network traffic and policy enforcement |
| Data plane | Docker Compose with the pinned Collector Contrib binary, real Apache Kafka in KRaft mode, ClickHouse, two recording OTLP destinations and a fault proxy | EC2 lifecycle, EBS persistence across host loss and managed MSK behaviour |
| Host | Disposable Ubuntu 24.04 LTS VM with systemd, a separate virtual disk and the deployment scripts | Nitro device mapping, EC2 user data, SSM Agent delivery and actual EBS modification |
| Approved AWS sandbox | The six stacks and real managed services in an isolated account using synthetic data | Production capacity and incidents outside the measured test envelope |

### Offline infrastructure and control plane

Use the project lockfile and local CDK CLI. In CI, synthesize all four combinations of storage mode and network ownership, covering the default owned VPC and an imported VPC fixture. Supply deterministic lookup context. Clear credentials and disable instance metadata. Fail on missing lookup values. Inspect resources and their relationships using [CDK assertions](https://docs.aws.amazon.com/cdk/v2/guide/testing.html). A template snapshot can help review a diff but cannot prove an invariant such as a private listener or a scoped role.

Exercise Lambda durable functions with [the AWS testing SDK](https://docs.aws.amazon.com/durable-execution/testing/authoring/). Initialize `LocalDurableTestRunner.setupTestEnvironment({ skipTime: true })` for the suite, create a fresh runner for each case and tear down the environment afterwards. Inject deterministic service responses, clocks and failures. Inspect the execution result, operation history and independently recorded calls. Test waits and retries with time skipping. Run real-time checks separately for heartbeat spacing, draining and throughput. Where packaging is in doubt, [SAM local invocation](https://docs.aws.amazon.com/durable-execution/testing/sam-cli/) can smoke-test the built handler in its runtime image. Only a deployed execution can prove the AWS integration.

Choose one emulator for each API contract. Maintain a version-controlled capability matrix with operation, fixture, emulator version or digest, positive and negative probe results, differences from AWS, fallback and evidence link. Re-run the probes for every release change. The choices below are candidates until the probes pass.

| API contract | First candidate | Evidence needed before relying on it |
| --- | --- | --- |
| S3, SSM Parameter Store and Secrets Manager | [AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/check-project.html) | Match the exact SDK operation to its release's fidelity tests and reproduce version selection, missing values and invalid requests |
| DynamoDB lock and inventory | AWS Emulator | Race conditional writes, verify the loser cannot mutate the record and read back the winning generation |
| EC2 `ModifyVolume` and modification status | [MiniStack](https://github.com/ministackorg/ministack) | Observe target size, identity and response state. Simulate slow, blocked and failed changes separately |
| CloudWatch and multi-service requests | AWS Emulator or MiniStack where probes show better coverage | Publish and retrieve the expected dimensions, units and timestamps, then replay captured event shapes through the handler |

Use a fresh endpoint per run, synthetic credentials, an explicit region and account, loopback or a dedicated container network, and no AWS profiles, host Docker socket or AWS network access inside the emulator. Reject any client whose resolved endpoint leaves the test network. Never fall back to AWS.

- [MiniStack's CloudFormation support](https://github.com/ministackorg/ministack#cloudformation) covers part of the resource catalogue. Test compatible subsets only. Always synthesize the full unmodified templates. Never remove production resources from a template to claim a deployment passed.
- EC2 and Auto Scaling can report state without running a host. An SSM response alone cannot establish that any command ran. Use the VM for host effects and AWS for fleet behaviour. MiniStack's MSK control plane needs a separate Kafka broker for actual messages.
- If a required operation differs, reproduce it with a minimal contract. Adopt a second tool only for a verified gap. For example, use [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html) when conditional writes need greater fidelity. If no local tool exercises the behaviour, record the gap, test the caller with explicit fault fixtures and reserve the service claim for AWS.

### Real components and fault injection

Pin release versions plus checksums for binary downloads and immutable digests for container images. Resolve the [latest stable Collector Contrib release](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/latest) when preparing a dependency change. Use the same verified binary, renderer and role graph in validation, Compose, VM and AWS tests. Record and review environment-specific endpoints, trust roots and Kafka authentication. Use a matching approved architecture for each build. Recheck actual metrics, queue compatibility and Kafka offset behaviour on every change. Store the previous lock and a queue fixture for rollback testing.

Run [Kafka](https://kafka.apache.org/quickstart/) with three brokers for quorum tests. Give each broker independent storage and client-reachable advertised listeners. Use a real [ClickHouse server](https://clickhouse.com/docs/install/docker) and query the exported data. Mount a dedicated persistent directory for the EBS profile at `/var/lib/otelcol/wal`. Use the deployed forwarder with separate restricted loopback listeners for A and B, test certificates, synthetic secrets and two OTLP servers that decode payloads, validate credentials and record only sanitised IDs and outcomes. Route each destination through its own [Toxiproxy](https://github.com/Shopify/toxiproxy) endpoint for disconnects, latency and timeouts. Use the recording servers for HTTP responses and OTLP partial success. Keep test controls off the ingestion network.

Use a checksum-verified [Ubuntu Noble cloud image](https://cloud-images.ubuntu.com/noble/current/) for the VM. Boot it with the same service units, mount checks, permissions and update scripts as EC2. Use a disposable secondary disk only. Verify its identity and reject the boot device before every disk operation. An ordinary container bind mount cannot demonstrate filesystem growth or systemd ordering.

Use the following fault controls for cases where a transport proxy or ordinary restart cannot identify the failure point. A missing observation leaves that check unverified.

| Boundary | Control and independent evidence |
| --- | --- |
| Native ClickHouse | Require TLS on the native listener. Record the first protocol message class and negotiated peer identity without retaining credentials. Fail discovery after preflight, restore connectivity before the first insert and compare actual statement shapes and stored fields. Confirm the guard blocks incomplete statements before mutation. |
| Forwarding | Make the recording OTLP endpoint echo synthetic secrets inside errors, redirects and valid Protobuf partial-success responses. Compare decoded reject counts, redaction and private per-route metrics independently. |
| Kafka | Give the observer its own read-only principal and connection independent of producer and consumer faults. Use broker-side fault controls or a protocol-aware test proxy for selective dropped replies, offset responses and reassignment. Capture broker state directly before, during and after faults. A broken connection alone cannot prove which append or commit completed. |
| WAL crash | Identify exact enqueue, post-enqueue batching, dispatch, deletion and requeue boundaries with deterministic barriers or tracing. If source instrumentation is required, pin its upstream revision, publish the minimal test-only change and distinguish that evidence from an unmodified binary run. Keep all hooks out of shipped artifacts. |
| WAL replay | Fence the writer, seal the offline disk image and store the digest outside the VM. Verify each new clone against that source before opening it. Exercise nested failures on disposable clones only. Require separate AWS evidence for [EBS Snapshot Lock](https://docs.aws.amazon.com/ebs/latest/userguide/snapshot-lock-concepts.html), encryption grants, retention, same-AZ clone creation and exclusive ownership. |

For each of these controls first demonstrate that a known-bad fixture fails the assertion. A test-only guard, patched receiver or instrumented executable cannot qualify an unmodified deployment. Record any external schema guard, broker protection or admission enforcement that the deployed profile requires.

## Measure delivery

1. Give every test run, signal and record a deterministic identity. Use trace and span IDs, log attributes and numbered metric points with unique timestamps and bounded test attributes. Include gauge, sum and histogram data. Keep IDs out of CloudWatch dimensions.
2. Persist a sender ledger outside the Collector. Record request membership, wire format, the ingress revision or isolated revision cohort, response, retries and eligibility for ClickHouse, A and B. Reuse identities across retries and record the serving revision of each attempt. Use separate cohorts for before, during and after a deployment. A new attempt on a later revision can have different eligibility. Keep those cases separate from records sent solely while off.
3. Mark full acceptance only on an unambiguous successful OTLP response. Keep refusals, timeouts, unknown outcomes and partial rejections separate. Use single-record requests for ambiguous boundary tests and explicit reject counts for partial success. [OTLP acknowledgements are per hop](https://opentelemetry.io/docs/specs/otlp/). A partial success must not provoke a whole-batch retry.
4. Independently read the committed ClickHouse rows and the decoded destination ledgers. For each signal and sink, compare the set of fully accepted eligible IDs with the set of observed IDs. Count missing, unexpected and duplicate IDs separately. Classify entries associated with lost acknowledgements from the sender ledger. Fail if a disabled-period ID arrives or if a record is attributed to the wrong sink.
5. For recoverable faults within capacity, require zero missing eligible IDs by the declared recovery deadline. Report duplicates, including those caused by retries or crashes after a commit. For a deliberately paused queue, prove the retained data is readable through a subsequent replay. For permanent rejects, saturation and expired retention, require visible failure and quantified impact. Never count these tests as successful delivery.

Capture time-aligned [Collector metrics](https://opentelemetry.io/docs/collector/internal-telemetry/), host filesystem usage, disk identity, Kafka offsets, destination observations, rollout revision, workflow status and notifications. Check counter deltas within a single process lifetime. Discover the pinned build's actual names, units, suffixes and labels at idle startup, first use and first failure before evaluating thresholds. Apply the [missing series rules](../specifications/monitoring.md#collect-evidence-outside-the-export-path). Keep the raw test timeline private and redact it before upload.

## Run order and evidence

Use the [task index](../tasks/README.md) to choose a focused test. For example, `npm run test:durable -- growth` selects the growth workflow in `tests/durable`. Each Vitest command must select at least one test. Run local fixture suites serially to avoid collisions on the forwarder ports.

### Developer commands

Use Linux amd64, [Node](../../.nvmrc), the [locked npm dependencies](../../package-lock.json), OpenSSL and ShellCheck. The [implementation record](../implementation/status.md) links each suite to the affected tasks. Commands in this table do not require AWS credentials.

| Command | Result and prerequisites |
| --- | --- |
| `npm ci --ignore-scripts --no-audit --no-fund` | Reproduce the checked-in graph before disconnecting networking. |
| `npm run build` and `npm run bundle` | Compile the library and example app, then bundle the TypeScript handlers under `dist/lambda` before synthesis. |
| `npm run format:check`, `npm run lint`, `npm run typecheck` | Prettier, type-aware ESLint with zero warnings, ShellCheck and strict TypeScript. |
| `npm run test:offline` | Aggregate `test:unit`, `test:quality`, `test:automation`, `test:durable`, `test:cdk`, `test:monitoring`, `test:operator`, `test:sandbox` and `test:capacity`. The CDK tests live under `tests/infrastructure`. The other suffixes match their directories under `tests`. |
| `npm run cdk:nag` and `npm run synth:matrix` | Exercise the AWS Solutions pack and synthesize the four variants with strict checks and lookups disabled. `npm run synth` alone selects the default example. |
| `bash docker/offline.sh` | Bundle handlers, run the offline tests except the separately executed host toolchain checks, summarize Nag results and synthesize in a network-isolated container. Requires the pinned Node image and a compatible Docker CLI. |
| `npm run test:collector` | Validate 16 configurations after [preparing the verified binary](../implementation/host.md#build-and-verify). |
| `npm run test:emulator` | Run the [AWS Emulator and MiniStack](../implementation/emulators.md) probes on loopback with isolated temporary state. |
| `npm run test:integration` or `bash docker/check.sh delivery` | Run [real component tests](../implementation/delivery.md#delivery-checks) using prepared fixtures. Compose confines the processes to an isolated network and disposable volumes. Native execution retains local reports. |
| `npm run test:resilience` | Run queue, Kafka, rollout and packaged failure cases. Prepare the local binaries, offline Go dependencies and Lambda bundle first. These tests intentionally create outages in disposable fixtures. |
| `npm run test:timing` | Measure heartbeat spacing with a real clock. Keep the simulated replay tests separate. |
| `npm run test:host` | Boot the [Ubuntu VM](../implementation/host.md) on a capable machine. Never pass a host disk to the fixture. |
| `npm run docs:validate` | Check links, identifiers, dependency order, all 48 task and evidence links, targeted test commands and the documented durable SDK against the lockfile. |

The [pull request job](../../.github/workflows/ci.yml) executes the fast checks with read-only repository access. Run resource-intensive rehearsals separately and attach sanitized evidence. [Live qualification](../implementation/qualification.md) requires a separately authorized account, budget and cleanup authority. The instructions under [tests/live](../../tests/live/README.md) describe that boundary.

### Gate sequence

| Gate | Required work | Evidence |
| --- | --- | --- |
| Every pull request | V01–V04, V15–V16 and the fast local cases of V05–V10, V12–V14 and V17 | Offline checks, fixture versions, matrix rows, workflow history and delivery diffs |
| Integration and release candidate | Complete Compose fault suite, V11–V12 on the VM, version upgrade and rollback, V23 | Queue, disk and broker recovery observations, runbook drill and outstanding gaps |
| Approved sandbox only | V18 before and after the run, V19–V21 and live portions of V05–V07 and V12–V17 | Account and region check, deployment diff, real state transitions, CloudWatch observations and teardown inventory |
| Capacity qualification | V22 separately for each claimed workload and durability mode | Measured 24-hour outage, catch-up curve, observed peak consumption and [capacity assumptions](../sizing/capacity.md) |

Keep ordinary CI credential-free with respect to AWS. A manual, separately authorised job must verify the approved account, region, duration, spend limits, resources, fault targets and cleanup plan before it obtains deployment privileges. Use short-lived credentials and never expose them to untrusted code. Where useful, [CloudDurableTestRunner](https://docs.aws.amazon.com/durable-execution/testing/cloud-runner/) can exercise the same assertions against a qualified, deployed sandbox function. Do not replay destructive cases against a shared fleet.

The [V20 synthetic profile](../sizing/capacity.md#v20-synthetic-growth-fixture) needs explicit approval for its disposable volume, prefill, modification, snapshot protection period, fresh replay clones and associated costs. Track the original, every failed or successful clone and each snapshot through authorised disposal. A lock extending beyond the test window needs an approved owner, budget, key retention and follow-up date. Keep this evidence separate from V22 throughput and outage qualification.

For each scenario, record ID, commit, build and image identities, input profile, environment, start and end time, injected fault, expected and actual outcomes, evidence location and status. Use **passed**, **failed**, **blocked** or **unverified**. Track each matrix row separately. Keep failed evidence on retries. An unapproved AWS run remains unverified. A short accelerated run demonstrates behaviour only. It cannot qualify a 24-hour outage. Any difference between specification, implementation and observations must have an owner and a linked task before a release claim is made.
