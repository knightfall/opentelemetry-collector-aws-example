# Recover a retained EBS queue

**Replay remains blocked on the pinned Collector.** Its dispatch and requeue behavior can lose accepted items. The [qualification gate](../../automation/qualification.ts) requires evidence for the actual ingress and replay binaries, the independent journal, sender accounting and first-insert protection. The [reader](../../scripts/ubuntu/wal-reader/) can inspect a copy without qualifying the Collector for a start. Keep [V08](../testing/scenarios.md#v08-ebs-queue-crash-recovery), [V16](../testing/scenarios.md#v16-concurrency-and-stale-work) and [V20](../testing/scenarios.md#v20-live-ebs-recovery) open pending the required fault and live evidence.

This [T19](../tasks/T19.md) implementation follows the [approved baseline](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6), [WAL protocol](../automation/protocol.md#wal-open-and-replay) and [recovery ownership rules](../specifications/durability.md#recovery-ownership). All identifiers and hashes below are fictitious. Live activity requires separate authorization.

## Keep old WAL releases recoverable

Before changing the Collector, reader toolchain or queue format, inventory every open, parked and retained source, its outstanding snapshots and any recovery still in progress. Match the `WAL` digests to the writer's `START.walRuntime` and the immutable `RELEASE.walRuntime`. Retain the original manifest, versioned archive, reader, graph, forwarder, schema, trust bundles and decryption access. Keep the exact Collector and supported reader toolchain and layout in the [reviewed catalog](../../lib/releases/wal-lock.ts). The original registration format without `walRuntime` resolves only to the first example lock, with its reader fixed by the versioned manifest.

1. Add the outgoing pair to the catalog before moving the active pin. Keep the exact archive hash even if two releases have identical executable bytes. Use instance refresh for a pin change. The packager authenticates the predecessor with its original compatibility fingerprint. The controller can inspect the outgoing fleet with that pin. Such an observation cannot start a process. SSM requires the same runtime. On a disposable copy, test the retained release against the new controller and replay host. Check the original reader, archive and extracted executable hashes. Prove a substituted reader, unknown layout and wrong generation all stop before delivery.
2. Rehearse the approved historical path. Bind fresh role-specific qualification to the original binary, verify the independent journal and compare the recovery receipts. Current release registration and serving continue to use the active pin. Listing a binary never qualifies it. The original stock build stays blocked.
3. Keep the old bytes and keys until the last dependent source and snapshot are retired. An earlier migration requires separate review, proof on a copy and complete per-queue reconciliation. Leave the originals protected if that proof is missing.

During an instance refresh across binary pins, a failed rollout cannot automatically restart the outgoing Collector with permission to serve. Stop the rollout, keep its original volumes and releases protected, and restore the previous serving pin and its qualification before retrying a rollback. If that qualification cannot be established, leave the sources held for reviewed recovery.

Before claiming a parked source, compare all three digests across its release, original start and volume. Missing or changed digests on a registered runtime must leave the operation without a source lease. Check the reason and source stamp in `PREFLIGHT_REJECTED`. An unavailable object store is an observation failure. Retry the observation under the normal operation controls.

Verify the same identities again after every handoff and before starting a replay unit. Compare `RECOVERY.sourceWriter` with the source owner, start ID, binary and reader. A legacy record may omit the reader only if both the original registration and start predate these fields. In-flight workers without the new projection cannot proceed. Keep their volumes protected and arrange reviewed recovery.

## Choose the path

| Trigger | Authority and result |
| --- | --- |
| Verified termination with a detached parked disk | The reconciler dispatches `preserve` using the exact acknowledged termination and drain receipts. It records the original and a completed, encrypted snapshot under compliance lock without cooling off. It never launches a worker. |
| Interrupted stop, unmount or preservation | Use a new reviewed recovery document with `"preserveOnly": true`. This narrower operation ends at a verified locked snapshot. It cannot start a worker, authorize delivery or take over an existing preservation attempt. |
| Isolated managed host in Standby | The rollout delegates `replace-standby` under its host and rollout leases. The child verifies both stopped units, closed slots, the absent mount and removal from both targets before ordinary detach. It protects the predecessor, creates an empty encrypted gp3 volume, checks the size, IOPS and throughput against the grown disk and approved plan, then enrolls and reboots the host once. A new boot, new UUID, mount receipt, staged revision and post-mount metrics are required for `NEW_EMPTY`. Only the parent can request activation. |
| Explicit review of a retained or orphaned source | A reviewer and recovery operator follow the procedure below. The controller uses the source AZ and a restricted replay host outside the serving fleet. A blocked rollout stays blocked. Parking a route or re-enabling it alone cannot authorize delivery. |

### When a predecessor exceeds the current ceiling

After a [ceiling reduction](../sizing/capacity.md#automatic-growth-decision), a 515 GiB predecessor can exceed a new 400 GiB fleet limit. Use verified termination preservation or a reviewed `preserveOnly` operation. Check the exact source size, IOPS and throughput, the detached original and the completed snapshot under compliance lock. Both paths end at `PRESERVED` and keep the queues parked.

The larger size grants no allocation authority. A known oversized source fails replay preflight with `WAL_CAP` before taking its lease. Require a sufficient approved ceiling and a fresh review before replay. The controller checks the current inventory again before creating each inspection or replay copy. A [Standby replacement](../automation/protocol.md#replace-a-live-disk-in-standby) must also fit the approved host template. Keep the host isolated if replacement is blocked. Never shrink the disk to fit a lower ceiling.

## Preserve an interrupted source

Use the review and dispatch procedure below with a fresh operation and approval ID. Resolve competing claims and isolate the former owner from its group and both targets. For a detached, parked and unmounted disk with no snapshot, use `ORDERLY` and match the original gate and journal. For an interrupted stop, unmount or detach, use `COMPUTE_STOPPED` and treat the image as crash-consistent. An attached disk requires positive EC2 evidence of a stopped or terminated instance and the exact non-root mapping before ordinary detach. If unmount completed, verify that it followed final settlement, the mount record is absent and the journal still matches.

For a retired writer, match the separate `STOP` authorization and `EXIT` receipt to the stopped writer, invocation, boot, revision, gate, volume and queue generation. Both service slots must be closed before detach. If the host stopped between service exits, require positive compute evidence and the exact registered pair of start IDs. The claim can retire that one forwarder atomically, preserving the Collector exit receipt.

For a lost owner whose slot is still present, the watchdog can retain a positive `TERMINATED#<instance>` observation after EC2 forgets the instance. Match deployment, account, Region, role, instance and observation time. An absent instance alone proves nothing. A conflicting slot, failed isolation or missing evidence blocks the claim.

A preservation-only approval must omit `deliveryProofDigest`. After `PRESERVED`, keep the original and locked image. Replay requires a separate review, a new operation ID and a fresh approval without `preserveOnly`. Match the original evidence digest again. An ambiguous prior snapshot request requires incident reconciliation before any further mutation.

### Lost host during a resize

If XFS was measured while EC2 was still optimizing, require the attachment baseline to equal the recorded extension time. Verify the original mapping generation, the latest recorded modification start and a later filesystem measurement. A remaining maintenance reservation contradicts a measured extension. An optimization poll waits for an active drain lease to release. An expired lease remains fenced. After a matching preservation claim, the poll records `PRESERVATION_OWNS_GROWTH` without changing the captured measurement or recreating the released reservation.

Keep the outstanding growth intent, including its original phase. Verify the mapping, volume, prior and target sizes, start time and EC2 status against that intent. The device must be at the exact target and the modification must be optimizing or completed. Check this again before snapshot creation. A live or conflicting maintenance owner blocks the claim. Retire a matching failed reservation only when the locked snapshot is recorded. Preserve the observed modification time with that image so later recovery does not depend on EC2 history retention.

Neither preservation nor replay repeats the resize. On each disposable copy, compare the reported device size and XFS block count with the known old and target capacities. A previously confirmed extension must match its measured geometry. Block an unexplained intermediate size, a changed mount or missing geometry. Never grow or repair the original to make the check pass.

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
5. Before staging or granting any start, require the matching `EXITED` receipt and `reconciledDigest`. The [bound input](../../scripts/ubuntu/wal-reconciliation.ts) identifies the operation, worker, original writer instance and start ID, snapshot, all three distinct volumes, original mount generation, original binary, immutable release and reader, inspection and exact edit plan. A successor renews the mutation leases and observes that same job and mount. It cannot run the edit twice. The final delivery ledger must close the remaining cohort, including its exact item identities.

## Verify the result

Read `OP#<deploymentId>#<operationId>` and the related deployment records.

- `BASELINE` identifies the retained writer, release, reader, filesystem, storage layout and journal interval. `WORKER` binds the isolated host and launch token. The controller retains the original detached throughout.
- Compare the [complete approval, baseline and inspection records](../automation/protocol.md#recovery-artifacts) with the worker's `evidenceBinding` and `inspectionBinding`. Include the disabled destinations. A matching inventory digest alone cannot prove that every parked queue remains accounted for. If any of those records changed during a handoff, hold the copies and investigate before authorizing another attempt.
- The [worker controller](../../automation/recovery-worker.ts) writes `RECOVERY_LAUNCH#<operationId>` in the deployment partition in the same transaction that marks the action `ISSUING`. It records a unique account and token match before checking placement. The record reaches `OBSERVED` with the verified action, then `REGISTERED` with the worker projection and receipt. An earlier phase can contain a billable instance ID. Only the separately verified projection can authorize worker activity.
- `INSPECTION` records the dedicated inspection copy, reader digest of the inventory, physical queue ranges, dispatched requests, decoded item counts, IDs and per-queue selection. The controller requires reader exit, unmount and confirmed detach before creating a fresh replay clone. An empty selection finishes without a replay start.
- `RECOVERY#<instanceId>` binds the new mount, selected queues, immutable credential references and versions, route generation and versioned nonsecret graph at `recovery/<deploymentId>/<operationId>/<cloneId>/collector.yaml`. Its `REPLAY_READY` phase and the clone's `REPLAY_ATTACHED` disposition with `mountPhase=READY` permit the one-use start transaction. The Collector slot, projection and clone enter `OPEN` together before execution.
- During a scan or replay the controller settles commands, releases short leases, waits five minutes and reacquires the host before the ordered volume leases. The durable limit is 24 hours per execution. Before the time or history margin it checkpoints `HANDOFF#root#<attempt>`. Only a verified terminal handoff allows one linked successor to observe the same scan or running invocation. The original deadline remains the earlier of approval expiry and 72 hours from admission. Shorter lock, credential and qualification expiry still apply.
- `RECEIPTS` binds the sealed sender and closed replay journal. Sender events count dispatches. A persisted request may contain several items. For each original queue `itemDigest` identifies the pending item identities at the fence. The corresponding replay interval must commit to exactly those delivered identities, with identical digest, admitted and delivered counts equal to the decoded item count, and zero pending. Missing intervals, unknown outcomes, permanent losses or a regressing sender prevent success. Record possible duplicates and reconcile sink receipts independently.
- `DISPOSITION` lists every queue, the remaining parked work, duplicate risk and the receipt digest when a writer ran. A later reviewed operation excludes a previously cleared cohort only when the matching successful operation and exact receipt survive. `PARKED` keeps unapproved work closed. `CLEARED` still retains the original and copies. Confirm the worker has stopped both units, removed runtime files, unmounted and detached the data disk, closed both slots and entered `HELD` with authorization revoked.
- For an already preserved, detached source, check the replay template, instance type, root disk, registration and isolation group before taking its leases and again at launch. This covers orderly stops, approved crash images and later parked retries. The replay host policy must match inventory exactly. Its runtime proof must cover the historical release binary and remain valid for more than 60 seconds. Require the approved historical release, binary and reader digests. Fresh crash preservation still runs first when there is no protected image. A preservation-only review cannot launch a worker.
- Before acquiring the WAL lease, the controller also verifies the current authorizing revision and manifest digest. Its release approval must remain valid for more than 60 seconds. The route policy must be open at the approved generation and every requested route must be allowed by that policy and eligible in the release. The controller repeats these checks during replay and guards the launch transaction with both records. Revocation detected before the claim leaves the source parked. Revocation or a conflicting authorization update after the claim keeps the source quarantined for reconciliation, even if launch has not started.
- On a proven prelaunch rejection, verify the operation's `PREFLIGHT_REJECTED` receipt, unchanged parked source and unowned WAL lease. Check that any reserved launch action ended in `FAILED` with `unissued: true`. Correct the registration or qualification evidence and obtain a fresh review, approval ID and operation ID. The original operation remains blocked. After launch reaches `ISSUING`, a runtime rejection keeps the source quarantined even if the launch response was lost.
- On any other `BLOCKED` outcome or `QUARANTINE`, preserve the source, locked image, copies, restriction on new starts and all receipts. Treat attachment, service state and delivery as uncertain until independently verified. A failed clone never reopens. There is no automatic resubmission or operator write around a missing disposition. Escalate to the incident owner under the [reconciliation runbook](../runbooks/operations.md#reconcile-automation).

**Held resources remain billable.** Check `HeldRecoveryHosts`, `UnresolvedRecoveryHosts`, storage inventory and lock-expiry alarms, including operations that failed before a worker ID was recorded. Track resource IDs, AZ, owner, retention, key availability, incurred and projected cost, and next review. Verify actual EC2 state, service and command settlement, and every queue's authorized disposition before requesting separate cleanup. The controller neither terminates the worker nor deletes disks, snapshots or evidence.

## Local verification

Run the [isolated Ubuntu checks](host.md#reproduce-local-checks) with a fresh package. Confirm that the installer restricts the write-capable helper to the recovery role and that only the selected synthetic queue changes on the second XFS copy. The guest's test plan crosses boots for this exercise. Production still requires current operation, boot, mount, proof and lease checks.

```bash
npm run test:unit -- recoverWalVolume
npm run test:automation -- recovery-permits
npm run test:durable -- recovery
OTELCOL_BINARY="$PWD/.local/bin/otelcol-contrib" \
  go -C scripts/ubuntu/wal-reader test -mod=readonly -count=2 \
    -tags integration,reconcile -run '^TestRealCollectorDeliveredOverlap$' -v .
```

The [local overlap test](../../scripts/ubuntu/wal-reader/overlap_test.go) holds the first synthetic sink response, queues a second record and kills only the test Collector. A fresh, unmodified control copy sends both records after restart. The test supplies an explicit selection for the first dispatch on a different copy. That copy must send exactly the pending record and drain. The source and inspection files must still match the original bytes. The fixture supplies the selection to test the file operation. A lost reply by itself never authorizes exclusion.

The tests exercise the official local durable runner with synthetic service responses. The positive path substitutes a different simulated binary digest only in the fixture. The actual stock pin remains blocked. These checks do not establish live IAM, EBS lock enforcement, physical device behavior, runtime admission safety or end-to-end delivery.
