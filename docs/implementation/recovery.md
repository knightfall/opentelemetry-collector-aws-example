# Recover a retained EBS queue

**Replay remains blocked on the pinned Collector.** Its dispatch and requeue behavior can lose accepted items. The [qualification gate](../../automation/qualification.ts) requires evidence for the actual ingress and replay binaries, the independent journal, sender accounting and first-insert protection. The [reader](../../scripts/ubuntu/wal-reader/) can inspect a copy without qualifying the Collector for a start. Keep [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work) and [V20](../testing/scenarios.md#v20-live-ebs-recovery) open pending the required fault and live evidence.

This [T19](../tasks/T19.md) implementation follows the [approved baseline](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6), [WAL protocol](../automation/protocol.md#wal-open-and-replay) and [recovery ownership rules](../specifications/durability.md#recovery-ownership). All identifiers and hashes below are fictitious. Live activity requires separate authorization.

## Choose the path

| Trigger | Authority and result |
| --- | --- |
| Verified termination with a detached parked disk | The reconciler dispatches `preserve` using the exact acknowledged termination and drain receipts. It records the original and a completed, encrypted snapshot under compliance lock without cooling off. It never launches a worker. |
| Isolated managed host in Standby | The rollout delegates `replace-standby` under its host and rollout leases. The child verifies both stopped units, closed slots, the absent mount and removal from both targets before ordinary detach. It protects the predecessor, creates an empty encrypted gp3 volume, checks the size, IOPS and throughput against the grown disk and approved plan, then enrolls and reboots the host once. A new boot, new UUID, mount receipt, staged revision and post-mount metrics are required for `NEW_EMPTY`. Only the parent can request activation. |
| Explicit review of a retained or orphaned source | A reviewer and recovery operator follow the procedure below. The controller uses the source AZ and a restricted replay host outside the serving fleet. A blocked rollout stays blocked. Parking a route or re-enabling it alone cannot authorize delivery. |

## Prepare a recovery review

1. Freeze unrelated changes. Assign the incident owner, storage custodian and disposal approver. Use the [read-only inspection procedure](operations.md#inspect-an-approved-incident) to match the account, Region, deployment, source `WAL#<volumeId>`, historical `START#<instanceId>#<startId>`, queue generation, original release and prior operations. Resolve competing claims, unknown commands, unaccounted attempts and unexplained gaps first.
2. For `ORDERLY`, require the prior stopped invocation, matching drain and exit gate, verified unmount, detached source and locked snapshot. For `COMPUTE_STOPPED`, first arrange separately authorized isolation and stopping of the failed owner. Verify the original disk survives termination. The controller independently checks stopped or terminated EC2 state, absence from the ingress ASG and both targets, boot, writer slots and volume mapping before ordinary detach. An unobservable or still running owner blocks this path. Record the image as crash-consistent. Never force-detach, restart the old writer, repair or format a retained copy.
3. Obtain the [independent journal](../specifications/durability.md#independent-ebs-recovery-evidence) interval for the fenced original writer. Match `evidenceDigest` to its immutable `digest`. Match `manifestDigest` to the original registered candidate SHA-256 and `readerDigest` to its exact versioned `offlineReader.sha256`. Inspect prior terminal receipts and unresolved duplicates. The journal must cover every original destination and signal, including zero rows.
4. Verify the live `ROUTES` record is `OPEN`. Choose only currently permitted original destinations. Review the immutable release authorizing each credential version and bind its candidate SHA-256 as `authorizationDigest`. A rotated version may serve the original destination only if endpoint, identity and tenant still match. Check selector access, expiry and revocation. Never place a secret value, telemetry payload or unversioned selector in the approval.
5. Approve the resource budget for the retained source, snapshot, two recovery copies, restricted worker, encrypted root disk, key access, versions and any replacement. Verify same-AZ capacity, quota and headroom. Check the replay launch template ID, numeric version and generation pinned by [inventory registration](../../automation/configureInventory.ts). Its ID must match the configured recovery template and its generation must match the ingress plan. A missing or changed registration blocks launch and continued authorization. Check lock expiry and plan an authorized extension before unresolved evidence can expire.

The [strict approval document](../../automation/recovery-approval.ts) goes in the versioned artifact bucket at `approvals/recovery/<approvalId>.json`. Times are integer Unix seconds and the maximum lifetime is 72 hours. The following example shows the complete document for just destination A. Replace every value with reviewed evidence.

```json
{
  "schemaVersion": 1,
  "deploymentId": "example",
  "operationId": "recover-1",
  "approvalId": "review-1",
  "account": "111122223333",
  "region": "ap-southeast-2",
  "volumeId": "vol-0123456789abcdef0",
  "startId": "writer-1",
  "revision": "r0041",
  "manifestDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "readerDigest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "evidenceDigest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
  "authorizationRevision": "r0043",
  "authorizationDigest": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
  "routeGeneration": 8,
  "routes": ["a"],
  "writerFence": "ORDERLY",
  "issuedAt": 1700000000,
  "expiresAt": 1700086400
}
```

## Review and dispatch

Follow the [operator change procedure](operations.md#review-an-authorized-change). These plans use local fixtures only.

```bash
npm run operator -- plan --account 111122223333 --region ap-southeast-2 \
  --deployment example --request tests/operator/requests/review.json
npm run operator -- plan --account 111122223333 --region ap-southeast-2 \
  --deployment example --request tests/operator/requests/recover.json
```

1. The reviewer verifies the exact stored document bytes, version ID and SHA-256, then binds that reference in the [review request](../../tests/operator/requests/review.json) through `approveRelease:live`. The request has `kind: recover` and no operation ID outside the document. Confirm the immutable record at `APPROVAL#<deploymentId> / RECOVERY#<approvalId>`. An existing approval ID cannot be repurposed.
2. The recovery operator independently checks the reviewed plan and [dispatch request](../../tests/operator/requests/recover.json). Use `reconciler:live` with the same deployment, approval, operation and volume IDs. Preserve the acceptance or join receipt. Never directly invoke the private worker, write the ledger, supply a clone, choose an executable or select a mount phase.
3. Watch the [original operation and effects](reconciliation.md#inspect-work-and-recovery). Check status and business outcome separately. A lost response requires reconciliation of the original name, token, tags, service effects and journal. Never issue a second command to test whether the first one worked.

## Match journal and reader identities

On a reused disk the active writer has its own interval. The [start transaction](../../automation/registry.ts) clears the prior gate, journal digest and disposition timestamp. The [closed interval](../../automation/shutdown.ts) for a clean in-place stop leaves a pointer per optional destination. For each inactive pointer the [recovery check](../../automation/recovery-history.ts) reads the stopped writer and the immutable interval, checks the volume, filesystem UUID, queue generation and digest, then requires zero pending items. The reader must report exactly the active and proven inactive queue files. Re-enabling a destination removes its inactive pointer.

A newly created default bucket with no entries has no `qmv0` record. The [reader](../../scripts/ubuntu/wal-reader/main.go) marks it `uninitialized: true` and `decodable: false`. The controller accepts it only with an independent [never-written attestation](../specifications/durability.md#idle-signals-and-retired-exporters). Existing journal services can omit this optional field. In that case an uninitialized file holds the recovery. The reader cannot certify the absence of earlier writes.

The qualified writer must record each stable identity at admission, preserve it across splitting, retries and replay, and associate it with the original queue and writer. A request can contain many records, data points or spans. Use the following byte-level agreement for each queue.

1. Form the item ID as `<ordinal>.<wrapperHash>.<index>`. The ordinal is the original persisted decimal queue key. The wrapper hash is lowercase SHA-256 hex of the exact persisted request wrapper bytes. The index is the zero-based decimal position within that request in OTLP traversal order. Use the original values even if replay batches or serializes the records differently.
2. Initialize SHA-256 with the UTF-8 queue ID followed by one NUL byte. Iterate pending **and** dispatched request keys in byte order of their decimal strings. For example, `1`, `10`, `11`, `2` sort in that order. For every item in a request, append the UTF-8 item ID followed by one NUL. The lowercase hex result is `itemDigest`. An empty queue hashes just its queue ID and the terminator.
3. The independent journal returns this digest for the pending identities at the original fence. The disposable reader computes it directly from the preserved bytes. The controller compares every queue including parked and empty queues **before** it allocates the replay copy. An equal count with different identities is a hold. The physical database digest and inventory digest serve separate purposes.
4. At replay exit, compute the digest for the confirmed delivered identities in that same original order. Sink receipt order and user-supplied telemetry attributes cannot define the identity. Require equality with the approved cohort and zero pending deliveries. The independent journal retains item-level evidence. The controller stores only the digests and counts.

### When the sink confirmed delivery before a crash

A successful write can precede deletion of the dispatched bbolt entry. A matching count alone cannot identify that entry. If ordinary shutdown reports `DELIVERY_REQUIRES_INSPECTION`, the writer can already be stopped with its slot retired while the disk remains `OPEN`. Keep the gate closed, preserve the incident and disk, and escalate for separately authorized resolution. Do not restart the original, change its status by hand or submit an orderly replay for that state.

The following procedure applies only to a source that has independently passed the [isolated recovery gates](../automation/protocol.md#mount-the-replay-clone), including the applicable writer fence and locked snapshot. The stock binary remains unqualified. This procedure still depends on an independent journal and a qualified sender.

1. At the original fence the journal may supply `deliveredBatches` for a queue. Each entry contains the numeric dispatched `ordinal`, the lowercase SHA-256 of the raw request in `wrapperSha256` and the positive item count in `items`. Require independent terminal receipts for **every** item in that wrapper. Keep ordinals strictly increasing and use at most 64 entries across all queues. A missing receipt, partial success, permanent rejection or unresolved call cannot authorize an exclusion. The closed replay interval never carries these candidates.
2. The recovery reviewer binds the original `evidenceDigest` and a separate `deliveryProofDigest`. Use the [canonical projection](../../automation/recovery-overlap.ts) of nonempty `{id, batches}` objects in queue-ID order. Omit the second digest when there are no candidates. Recompute it from the independently fetched baseline before launching a worker and on each handoff. The journal supplies identities and counts only. Never include payloads or endpoint credentials.
3. The read-only reader checks the separate inspection volume. Only dispatched entries found on disk may match. A candidate already absent needs no edit. For matches, hash the queue ID and each `<ordinal>.<wrapperSha256>.<items>` in bbolt byte order with a NUL after each field. Compare this digest, the excluded count and the remaining item digest with the approved evidence. Reject any unexplained difference. Keep both the original physical inventory and the pending subset in the audit.
4. A queue with no outstanding work stays closed. Keep disabled queues parked. For a selected queue containing both delivered and pending requests, launch [the clone helper](../../scripts/ubuntu/wal-reader/reconcile.go) only after the inspection volume is detached. It checks the fresh replay clone, validates matched requests and metadata under an exclusive transaction, removes only confirmed dispatched requests, updates the dispatch list and proves the remaining identities. It never modifies the original or inspection copy. Each database commits separately. On partial completion, interruption, failed verification or uncertain exit, isolate the entire clone and require a new approved attempt from the locked snapshot. Never retry the edit in place.
5. Before staging or granting any start, require the matching `EXITED` receipt and `reconciledDigest`. The [bound input](../../scripts/ubuntu/wal-reconciliation.ts) identifies the operation, worker, snapshot, all three distinct volumes, original mount generation, immutable release and reader, inspection and exact edit plan. A successor renews the mutation leases and observes that same job and mount. It cannot run the edit twice. The final delivery ledger must close the remaining cohort, including its exact item identities.

## Verify the result

Read `OP#<deploymentId>#<operationId>` and the related deployment records.

- `BASELINE` identifies the retained writer, release, reader, filesystem, storage layout and journal interval. `WORKER` binds the isolated host and launch token. The controller retains the original detached throughout.
- `INSPECTION` records the dedicated inspection copy, reader digest of the inventory, physical queue ranges, dispatched requests, decoded item counts, IDs and per-queue selection. The controller requires reader exit, unmount and confirmed detach before creating a fresh replay clone. An empty selection finishes without a replay start.
- `RECOVERY#<instanceId>` binds the new mount, selected queues, immutable credential references and versions, route generation and versioned nonsecret graph at `recovery/<deploymentId>/<operationId>/<cloneId>/collector.yaml`. Its `REPLAY_READY` phase and the clone's `REPLAY_ATTACHED` disposition with `mountPhase=READY` permit the one-use start transaction. The Collector slot, projection and clone enter `OPEN` together before execution.
- During a scan or replay the controller settles commands, releases short leases, waits five minutes and reacquires the host before the ordered volume leases. The durable limit is 24 hours per execution. Before the time or history margin it checkpoints `HANDOFF#root#<attempt>`. Only a verified terminal handoff allows one linked successor to observe the same scan or running invocation. The original deadline remains the earlier of approval expiry and 72 hours from admission. Shorter lock, credential and qualification expiry still apply.
- `RECEIPTS` binds the sealed sender and closed replay journal. Sender events count dispatches. A persisted request may contain several items. For each original queue `itemDigest` identifies the pending item identities at the fence. The corresponding replay interval must commit to exactly those delivered identities, with identical digest, admitted and delivered counts equal to the decoded item count, and zero pending. Missing intervals, unknown outcomes, permanent losses or a regressing sender prevent success. Record possible duplicates and reconcile sink receipts independently.
- `DISPOSITION` lists every queue, the remaining parked work, duplicate risk and the receipt digest when a writer ran. A later reviewed operation excludes a previously cleared cohort only when the matching successful operation and exact receipt survive. `PARKED` keeps unapproved work closed. `CLEARED` still retains the original and copies. Confirm the worker has stopped both units, removed runtime files, unmounted and detached the data disk, closed both slots and entered `HELD` with authorization revoked.
- On `BLOCKED` or `QUARANTINE`, preserve the source, locked image, copies, restriction on new starts and all receipts. Treat attachment, service state and delivery as uncertain until independently verified. A failed clone never reopens. There is no automatic resubmission or operator write around a missing disposition. Escalate to the incident owner under the [reconciliation runbook](../runbooks/operations.md#reconcile-automation).

**Held resources remain billable.** Check `HeldRecoveryHosts`, `UnresolvedRecoveryHosts`, storage inventory and lock-expiry alarms, including operations that failed before a worker ID was recorded. Track resource IDs, AZ, owner, retention, key availability, incurred and projected cost, and next review. Verify actual EC2 state, service and command settlement, and every queue's authorized disposition before requesting separate cleanup. The controller neither terminates the worker nor deletes disks, snapshots or evidence.

## Local verification

Run the [isolated Ubuntu checks](host.md#reproduce-local-checks) with a fresh package. Confirm that the installer restricts the write-capable helper to the recovery role and that only the selected synthetic queue changes on the second XFS copy. The guest's test plan crosses boots for this exercise. Production still requires current operation, boot, mount, proof and lease checks.

```bash
npm run test:unit -- recoverWalVolume
npm run test:automation -- recovery-permits
npm run test:durable -- recovery
```

The tests exercise the official local durable runner with synthetic service responses. The positive path substitutes a different simulated binary digest only in the fixture. The actual stock pin remains blocked. These checks do not establish live IAM, EBS lock enforcement, physical device behavior, runtime admission safety or end-to-end delivery.
