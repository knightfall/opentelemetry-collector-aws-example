# Operator commands and local incident drill

Use this companion to the [operator runbooks](../runbooks/operations.md) for T40, [R16](../requirements/traceability.md#r16) and [R21](../requirements/traceability.md#r21). It follows the [approved design](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6). The examples use fictitious identifiers.

**Keep deployment and replay closed while [host qualification](host.md) is incomplete.** A valid request, a local simulation or an accepted durable execution cannot establish safe delivery. Live access and changes require separate approval. No example below submits a change.

## Rehearse without AWS

Run from the checkout after installing the locked dependencies on Node 24.

```bash
npm run operator
npm run test:operator
npm run operator -- drill --incident tests/operator/fixtures/growth.json
npm run operator -- drill --incident tests/operator/fixtures/partition.json
npm run operator -- drill --incident tests/operator/fixtures/ambiguous.json
npm run operator -- plan --account 111122223333 --region ap-southeast-2 \
  --deployment example --request tests/operator/requests/deploy.json
```

`drill` reads a [sanitized incident file](../../tests/operator/fixtures/). It prints the affected resource, fleet, revision, shortest known window, escalation owner, next read, stop condition and recovery evidence. Read the named runbook section. Avoid running the proposed cloud command against the example account.

The [diagnostic](../../tools/operator/drill.ts) compares physical and logical space after reserves, divided by positive net growth. It also compares broker headroom and retained time minus the age of the oldest eligible record. The result deducts elapsed sample age at the alert's `asOf` time. A zero or unknown growth rate, future timestamp, or sample older than 120 seconds leaves that window unknown. No remaining space yields zero seconds. Replication loss requires immediate escalation. Coverage applies only to supplied windows. Match them against a fresh inventory of every affected host, queue, broker and partition, including dormant backlog, before relying on the minimum. Use [the sizing model](../sizing/capacity.md) for sustained load and catch-up. The offline tool does not poll CloudWatch.

## Inspect an approved incident

Assign an incident owner and freeze unrelated changes. Verify the account, Region, deployment, alert time and fleet against trusted stack outputs. Obtain a short-lived session for `otel-<deploymentId>-inspector`. The [CLI](../../tools/operator.ts) resolves a temporary session through the SDK once per approved cloud command. It uses the same session for STS verification and all subsequent requests in that command. Expired sessions require a new verified command. It accepts no credentials, role override, endpoint, target ARN or inline request body as arguments. An approved incident session may use these read-only commands with the actual values supplied through its environment.

```bash
npm run operator -- status --account "$ACCOUNT" --region "$REGION" --deployment "$DEPLOYMENT"
npm run operator -- workflow --account "$ACCOUNT" --region "$REGION" \
  --deployment "$DEPLOYMENT" --operation "$OPERATION_ID"
```

- `status` checks the installed inventory scope, matches the active SSM pointer to its immutable release, and shows pending grants, route policy and any deployment block. It joins live slots to the recorded start permits. It checks both target groups against the ingress ASG before querying health and flags template drift, missing coverage on either port, unhealthy members, unexpected targets and WAL attachment conflicts. Compare the displayed dashboard URL with the operational stack output. A permit is historical authority. Verify actual processes, queue ownership, telemetry freshness and both TLS listeners independently with the [approved inspection procedures](../runbooks/operations.md#inspect-the-current-state).
- `workflow` joins the original operation to its bounded work and action history. It validates the qualified execution ARN and deterministic name before asking Lambda for metadata with execution data disabled. It shows uncertain effects and available SSM command IDs. Ordinary drain work requires matching drain and exit receipts. For a retained instance, the disposal workflow instead requires the independently verified new hook and matching disposal receipt. The failed drain remains blocked. A standby drain matches the original work ID so an earlier drain of the same instance cannot supply proof for rollback. Correlate with service-side evidence under an approved role. Keep raw command output, credentials, lifecycle tokens and telemetry payloads out of incident records.
- Exit code `1` means the request failed or evidence was unavailable. Exit code `2` means a diagnostic returned gaps. A zero exit code indicates a completed read or local calculation. Always inspect reported states, including alarms, holds, mixed revisions, operator blocks and pending effects. The reads are separate observations, so repeat them if ownership changed. Queries stop at bounded limits instead of returning a silently truncated history.

An absent or conflicting receipt, exhausted window, missing required alarm or stale observation blocks an all-clear. Preserve the operation ID and ask the named owner to [reconcile automation](../runbooks/operations.md#reconcile-automation). Do not clear the block, create a replacement operation, resend a command or force-detach storage to make the report look healthy.

## Review an authorized change

The [change parser](../../tools/operator/changes.ts) supports deployment, recovery and retained-instance disposal. The local plan prints only the validated request, exact qualified alias, handler and a digest covering the alias and normalized request. The digest checks for change between review and submission. Approval comes from the independently authorized workflow and policy.

| Local example | Required session suffix | Controller entry point | Checks before action |
| --- | --- | --- | --- |
| [Deploy a registered revision](../../tests/operator/requests/deploy.json) | `deployer` | `dispatchDeployment:live` | Match the immutable release, current predecessor and strategy. A first deployment alone may use `bootstrap` with a null predecessor. Review [promotion and rollback](../deployment/rollouts.md#rollback-and-completion). |
| [Review a recovery](../../tests/operator/requests/review.json) | `reviewer` | `approveRelease:live` | Independently verify the [recovery document](../../automation/recovery-approval.ts), volume ownership, writer fence, snapshot and route eligibility. Reference the exact version of `approvals/recovery/<approvalId>.json` in the artifact bucket with its SHA-256. |
| [Dispatch an approved recovery](../../tests/operator/requests/recover.json) | `recoveryOperator` | `reconciler:live` | EBS only. Match the approved operation ID, source volume and approval ID before expiry. Keep the original intact. Require separate inspection and replay clones and compatibility proof. |
| [Review retained-instance disposal](../../tests/operator/requests/review-disposal.json) | `reviewer` | `approveRelease:live` | Verify the pinned [disposal document](../../tests/operator/requests/disposal-document.json), prior failure, capacity and exact recovery or broker evidence. |
| [Dispatch retained-instance disposal](../../tests/operator/requests/dispose.json) | `recoveryOperator` | `reconciler:live` | Verify the [disposal prerequisites](../automation/protocol.md#disposal-after-retention) in EBS or MSK mode. A separate drain worker must bind the fresh hook. |

For each, use the exact `otel-<deploymentId>-<suffix>` session defined in the [permissions stack](../../lib/stacks/permissions.ts). The release publisher and reviewer use the separately scoped release staging, approval and registration tools. An approval for one revision does not authorize recovery, a second revision or a previous secret version.

Only after change authorization, independent review of the plan, and all qualification gates, an operator may select `submit` with the same target flags and request file and `--sha256` set to the reviewed digest. The SDK makes a single invocation of the derived live control alias. The operator cannot write the ledger, send host commands, reset offsets, override leases or call Auto Scaling directly. Preserve the receipt. Recheck execution status separately. After a lost response, an expired approval receipt or a response that cannot be verified, keep the operation frozen while the owner verifies the original workflow or approval record. Never infer failure from a timeout.

### Verify a lost recovery approval response

Keep recovery or disposal paused. For either kind of approval, the approval owner uses the original review file and a fresh `otel-<deploymentId>-reviewer` session for a separately authorized read. Confirm the exact target and the original document reference before asking for the receipt.

```bash
npm run operator -- approval --account "$ACCOUNT" --region "$REGION" \
  --deployment "$DEPLOYMENT" --request "$ORIGINAL_REVIEW_FILE"
```

The [reviewer permissions](../../lib/stacks/permissions.ts) permit invoking only `approveRelease:live` for this operation. The CLI uses `inspectRecoveryApproval` on that alias. The [handler](../../automation/recovery-approval.ts) fetches the object version, checks bucket ownership, the SHA-256, scope and expiry, then strongly reads `APPROVAL#<deploymentId>` with sort key `RECOVERY#<approvalId>`. It requires the complete approval row to equal the document and its reference. The reviewer and inspector have no direct approval-table access. This read path cannot create, change or extend approval.

Compare the returned operation ID, approval ID and expiry with the independent review. The CLI checks a digest binding the receipt to the exact lookup. Stop if the alias version lacks this read path, the receipt is missing, the review has expired, any identity differs or the read fails. Preserve the request and escalate to the approval owner. Do not repeat the approval or start recovery while evidence is uncertain. A matching receipt confirms only that review. Recovery still requires a separate authorized operator and current safety checks.

## Synthetic drill log

The initial rehearsal on 2026-12-20 used [ten synthetic alerts](../../tests/operator/fixtures/), revision `r0042` and the mocked AWS responses in [the operator suite](../../tests/operator/). The supplied EBS queue had 300 seconds left, less than the physical volume window. For the paused MSK group the retention window was 600 seconds versus 2,048 seconds of supplied broker capacity. A separate eleventh alert tested independent diagnosis. The subsequent `npm run test:operator` run passed 23 tests across five files. No deployment, notification, recovery, deletion or account access took place.

| Alert file | First decision and owner | Evidence required before closure |
| --- | --- | --- |
| `rollout.json` | Deployment owner pauses `deploy-r0043-01` and checks both target groups, grants and pending revision | Confirm the chosen predecessor or approved rollback, numbered templates, launch overrides, actual serving revision and fresh receipts |
| `retained.json` | Recovery owner preserves the parked WAL and requires a proven writer fence | Reconcile eligible journal items against the read-only copy. Retain excluded destinations and use a distinct clone for approved replay |
| `growth.json`, `quota.json` | Storage owner checks the exact volume, cap, existing modification and next permissible request before retry | Verify EC2 capacity, the same UUID and larger XFS geometry, renewed free-space samples and a new forecast |
| `host.json` | Fleet owner restores healthy intake elsewhere and treats the unreachable writer as unresolved | Verify zone coverage, private TLS, both protocols, buffered intake and independent receipts |
| `partition.json` | Streaming owner holds A logs partition 7, preserving the exact decimal next offset | Compare broker boundaries with the committed next offset, epoch and assignment. Reconcile rejected or uncertain records and verify progress without an offset reset |
| `interrupted.json` | Automation owner locates `stage-001` under the original operation | Match receipt, action journal and observed state, then verify the terminal execution |
| `migration.json` | Migration owner pauses cohort `synthetic-beta` and checks both deployments | Reverse only moved producers. Preserve both buffers and reconcile accepted work on each side of the cutover |
| `credentials.json`, `partial.json` | Security and destination owners isolate the affected route. Preserve backlog and never restore a revoked version | Verify new credentials, rejected-item counts, eligibility intervals, unaffected routes and end-to-end receipts |

The rehearsal exposed two unsafe assumptions. A lost response cannot authorize another effect. A logical queue can exhaust long before a filesystem alarm. The [tests](../../tests/operator/drill.test.ts) require a specific stop condition, a read-only next step, and recovery evidence for every example.

### Independent diagnostic exercise

At 02:12:55 UTC on 2026-12-20 a second agent received a [separate synthetic alert](../../tests/operator/fixtures/ambiguous.json) and the runbooks, with no cloud access. It reported its diagnosis at 02:13:35 UTC, 40 seconds later. Route B metrics partition 3 had an ambiguous export and a committed position one offset above the retained start and 160,000 offsets behind the end. Accounting for 25 seconds of sample age left an estimated 415 seconds of retention versus 1,255 seconds of broker capacity at detection. Neither measurement guaranteed a safe fleet-wide window.

The agent selected immediate escalation to the streaming, service and destination owners, a read-only status check and a hold across owners of that partition. It preserved healthy partitions, required independent receipts and assignment evidence before an approved resume, and rejected an offset reset. If history expires, quantify the loss interval and seek authorized source replay. The diagnostic now displays exact decimal offset differences and every supplied window so operators can verify the limiting measurement. No mitigation or recovery occurred. This exercise leaves the human V23 drill open.

## Close and record

For [V17](../testing/scenarios.md#v17-monitoring-and-notification), verify real dashboard access, notification routing, alarm transitions, missing-series detection, failure queue separation and recovery notices. For [V23](../testing/scenarios.md#v23-operator-drills-and-release-evidence), a second operator must diagnose each case from only a sanitized alert and the runbook. Both qualifications remain open. Record UTC timestamps from the drill itself.

| Evidence field | Required entry |
| --- | --- |
| Scope | Reviewed commit, environment, task, requirement, scenario, deployment, role, revision, resource and incident owner |
| Timing | Alert detection, diagnosis, mitigation and verified recovery times. Record unknowns and the shortest defensible window |
| Decision | Exact sanitized command, escalation owner, approvals, stopped or uncertain work and corrected instruction |
| Recovery | Target and process identity, sender and sink reconciliation, eligibility, duplicate or loss interval and alarm recovery |
| Follow-up | Each hold, responsible owner, deadline, remaining costs, explicit cleanup authorization and post-cleanup inventory |

Keep unverified WALs, parked queues, original snapshots, uncertain replay copies, Kafka history, KMS access, manifests and audit evidence under named ownership. Account for retained hosts, EBS snapshots and clones, broker storage, logs, alarms and retained artifacts. Obtain explicit disposal authorization after reconciliation and the retention period. Follow [V18](../testing/scenarios.md#v18-sandbox-isolation-and-cleanup) for sandbox resources. Independently inventory residual assets and charges before closing the incident.
