import { isDeepStrictEqual } from 'node:util';
import type { ObjectRef } from '../lib/releases/manifest.js';
import type { MountReceipt, ReaderEvidence } from '../scripts/ubuntu/contract.js';
import { reconciliationDigest } from '../scripts/ubuntu/wal-reconciliation.js';
import { reconciliationFor } from './recovery-overlap.js';
import {
  canonical,
  hash,
  operation,
  operationKey,
  requireEvidence,
  type OperationRow,
} from './contracts.js';
import { historicalBaseline, publishReplayGraph } from './recovery-artifacts.js';
import {
  attachFresh,
  copyId,
  mountOnce,
  releaseCopy,
  stageHistorical,
  verifyDisk,
  workerGuards,
} from './recovery-copies.js';
import {
  sealedHost,
  verifyInventory,
  verifyRecoveryMount,
  verifyReplayExit,
  type Selection,
} from './recovery-evidence.js';
import { observeCopy, type Observation } from './recovery-observation.js';
import { closedSlots } from './recovery-source.js';
import { protection, protectedRecord, type Source } from './recovery-storage.js';
import {
  authority,
  launchWorker,
  project,
  workerKey,
  workerReceipt,
  type Session,
  type Worker,
} from './recovery-worker.js';
import type { Run } from './runtime.js';
import { finalJournal, stopUnits, walKey } from './shutdown.js';
import { inspect } from './ssm.js';
import { startPlan, startUnits } from './start.js';
import { check, put, required, type Change } from './store.js';

type Baseline = Awaited<ReturnType<typeof historicalBaseline>>;
type Inspection = {
  snapshotId: string;
  sourceVolumeId: string;
  inspectionVolumeId: string;
  selection: Selection;
};
type Entries = ReturnType<typeof verifyReplayExit>;
type Disposition = {
  snapshotId: string;
  sourceVolumeId: string;
  entries: Entries;
  receiptDigest?: string;
  baselineDigest: string;
};

// Re-reading the immutable snapshot on another approved operation still shows
// earlier deliveries. Exclude them only with a successful matching terminal audit.
async function select(
  session: Session,
  r: Worker,
  h: Baseline,
  reader?: ReaderEvidence,
): Promise<Selection> {
  const { w, a, s } = session;
  const selection = verifyInventory(r, reader, h.roles, h.baseline.queues, a.routes, h.drained);
  const cleared = s.recoveredQueues ?? {};
  const remaining = new Set(Object.keys(cleared));
  for (const entry of selection.entries) {
    const receipt = cleared[entry.id];
    if (!receipt) continue;
    requireEvidence(
      s.lastRecovery &&
        receipt.operationId !== w.ref.operationId &&
        entry.items > 0 &&
        entry.items === receipt.items &&
        entry.itemDigest === receipt.itemDigest,
      'RECEIPT_CONFLICT',
    );
    const ref = { deploymentId: w.s.id, operationId: receipt.operationId };
    const [op, record] = await Promise.all([
      required<OperationRow>(w.db, operationKey(ref)),
      required<Disposition>(w.db, operation(ref, 'DISPOSITION')),
    ]);
    const d = record.value,
      prior = d.entries.find((q) => q.id === entry.id);
    requireEvidence(
      op.value.phase === 'SUCCEEDED' &&
        op.value.outcome?.status === 'SUCCEEDED' &&
        op.value.request.kind === 'recover' &&
        op.value.request.volumeId === s.volumeId &&
        d.sourceVolumeId === s.volumeId &&
        d.snapshotId === s.snapshotId &&
        d.baselineDigest === h.baseline.digest &&
        d.receiptDigest === receipt.receiptDigest &&
        prior?.disposition === 'CLEARED' &&
        'replayed' in prior &&
        prior.replayed === String(entry.items) &&
        prior.digest === entry.digest &&
        prior.itemDigest === entry.itemDigest,
      'RECEIPT_CONFLICT',
    );
    remaining.delete(entry.id);
    entry.disposition = 'CLEARED';
  }
  const pending = selection.entries.filter((q) => q.disposition !== 'CLEARED');
  const parked = [...new Set(pending.map((q) => q.route))].sort();
  requireEvidence(
    !remaining.size &&
      ((s.writerFence === 'COMPUTE_STOPPED' && !s.lastRecovery) ||
        isDeepStrictEqual(parked, [...s.parked].sort())),
    'INVENTORY_DIVERGED',
  );
  const eligible = pending.filter((q) => q.disposition === 'PENDING');
  return {
    ...selection,
    queues: eligible.map((q) => q.id),
    roles: [...new Set(eligible.map((q) => q.route))],
  };
}

async function certifyInspection(
  session: Session,
  r: Worker,
  h: Baseline,
  mount: MountReceipt,
  reader?: ReaderEvidence,
) {
  const { w, s } = session;
  const id = copyId(r, 'INSPECT');
  const selection = await w.read('reconcile-inventory', () => select(session, r, h, reader));
  const receipt: Inspection = {
    sourceVolumeId: s.volumeId,
    snapshotId: s.snapshotId,
    inspectionVolumeId: id,
    selection,
  };
  await w.change('record-inspection', async (now) => {
    const row = await w.db.get<Inspection>(operation(w.ref, 'INSPECTION'));
    const disk = await verifyDisk(session, r, 'INSPECT', true);
    requireEvidence(
      isDeepStrictEqual(disk.value.mount, mount) &&
        disk.value.disposition === 'INSPECT_ATTACHED' &&
        (!row.value || isDeepStrictEqual(row.value, receipt)),
      'INSPECTION_DIVERGED',
    );
    return [
      ...(await protection(w, s, now)),
      ...(await workerGuards(session, r, now, id)),
      check(disk),
      put(row, receipt),
    ];
  });
  const reconcile = reconciliationFor(selection);
  const worker = await releaseCopy(session, r, 'INSPECT', {
    phase: 'INSPECTED',
    inspectionDigest: selection.inspectionDigest,
    inspectionBinding: hash(canonical(receipt)),
    ...(r.deliveryProofDigest && selection.queues.length ? { queues: selection.queues } : {}),
    ...(reconcile ? { reconcile } : {}),
  });
  return { worker, selection };
}

async function openWriter(
  session: Session,
  mounted: Observation,
  selection: Selection,
  graph: ObjectRef,
): Promise<Observation> {
  const { w, s, a } = session;
  const { worker: r, mount } = mounted;
  requireEvidence(
    r.phase === 'REPLAY_MOUNTED' &&
      !r.startId &&
      isDeepStrictEqual(reconciliationFor(selection), r.reconcile) &&
      (r.reconcile
        ? r.reconciledDigest === reconciliationDigest(r)
        : r.reconciledDigest === undefined),
    'RECONCILIATION_REQUIRED',
  );
  const id = copyId(r, 'REPLAY');
  const disk = async () => {
    const row = await verifyDisk(session, r, 'REPLAY', true);
    requireEvidence(
      row.value.disposition === 'REPLAY_ATTACHED' &&
        isDeepStrictEqual(row.value.mount, mount) &&
        row.value.mountPhase === 'MOUNTED' &&
        !row.value.startId,
      'REPLAY_UNPREPARED',
    );
    return row;
  };
  const details = await publishReplayGraph(w, s, a, id, selection, graph, async (now) => [
    ...(await workerGuards(session, r, now, id)),
    ...(await protection(w, s, now)),
    check(await disk()),
  ]);
  const bound = await project(session, r, details, 'bind-graph', id, async () => [
    ...(await closedSlots(w, r.instanceId)),
    check(await disk()),
  ]);
  await stageHistorical(session, bound, 'stage-replay');
  const plan = await startPlan(w, 'replay', s.revision, undefined, bound);
  const x = await inspect(w, r.instanceId, 'replay', 'verify-staging', r.expiresAt);
  sealedHost(x, r.bootId!, w.at);
  verifyRecoveryMount(r, 'REPLAY', mount, x.mount, mount.volumeGeneration, mount.actionId!);
  requireEvidence(
    isDeepStrictEqual([...plan.routes].sort(), [...selection.roles].sort()) &&
      plan.graphDigest === details.replayConfig.sha256,
    'GRAPH_CHANGED',
  );
  const ready = await project(
    session,
    bound,
    { phase: 'REPLAY_READY', ...(plan.forwarder ? { forwarderDigest: plan.forwarder } : {}) },
    'validate-staging',
    id,
    async (now) => {
      const row = await disk();
      const held = await verifyDisk(session, r, 'INSPECT', false);
      requireEvidence(
        held.value.disposition === 'HELD' &&
          !held.value.mount &&
          held.value.journalDigest === r.inspectionDigest &&
          r.expiresAt > now + 120,
        'REPLAY_UNPREPARED',
      );
      return [
        ...(await closedSlots(w, r.instanceId)),
        check(held),
        put(row, { ...row.value, mountPhase: 'READY' }),
      ];
    },
  );
  const p = await startUnits(w, r.instanceId, 'replay', plan, x, 'replay', 'replay', ready);
  const worker: Worker = { ...ready, phase: 'OPEN', startId: p.startId };
  const sample = await inspect(w, r.instanceId, 'replay', 'observe-replay', r.expiresAt);
  return { worker, mount, sample };
}

async function finish(
  session: Session,
  r: Worker,
  selection: Selection,
  h: Baseline,
  entries: Entries,
  receiptDigest?: string,
) {
  const { w, s } = session;
  const parked = [
    ...new Set(entries.filter((q) => q.disposition === 'PARKED').map((q) => q.route)),
  ].sort();
  const result = parked.length ? 'PARKED' : 'CLEARED';
  const recoveredQueues = { ...s.recoveredQueues };
  for (const q of entries) {
    requireEvidence(q.disposition !== 'PENDING', 'UNSETTLED_REPLAY');
    if ('replayed' in q) {
      requireEvidence(receiptDigest && !recoveredQueues[q.id], 'REPLAY_CONFLICT');
      recoveredQueues[q.id] = {
        operationId: w.ref.operationId,
        itemDigest: q.itemDigest,
        items: q.items,
        receiptDigest,
      };
    }
  }
  const disposition: Disposition = {
    snapshotId: s.snapshotId,
    sourceVolumeId: s.volumeId,
    entries,
    baselineDigest: h.baseline.digest,
    ...(receiptDigest ? { receiptDigest } : {}),
  };
  await w.change('hold-recovery-resources', async (now) => {
    const audit = await w.db.get<Disposition>(operation(w.ref, 'DISPOSITION'));
    if (audit.value) {
      requireEvidence(
        isDeepStrictEqual(audit.value.entries, entries) &&
          audit.value.sourceVolumeId === s.volumeId &&
          audit.value.receiptDigest === receiptDigest,
        'DISPOSITION_CONFLICT',
      );
      return [];
    }
    const [{ row, guards }, source] = await Promise.all([
      authority(session, r, now),
      protectedRecord(w, s, now),
    ]);
    requireEvidence(
      r.inspectionBinding ===
        hash(
          canonical({
            sourceVolumeId: s.volumeId,
            snapshotId: s.snapshotId,
            inspectionVolumeId: r.inspectionVolumeId,
            selection,
          }),
        ) &&
        r.inspectionDigest === selection.inspectionDigest &&
        (receiptDigest
          ? r.phase === 'STOPPED' && r.replayVolumeId
          : r.phase === 'INSPECTED' && !r.replayVolumeId),
      'INCOMPLETE_DISPOSITION',
    );
    for (const purpose of ['INSPECT', 'REPLAY'] as const) {
      if (purpose === 'REPLAY' && !r.replayVolumeId) continue;
      const disk = await verifyDisk(session, r, purpose, false);
      requireEvidence(
        disk.value.disposition === 'HELD' &&
          disk.value.unmountedAt &&
          !disk.value.mount &&
          disk.value.journalDigest === (purpose === 'INSPECT' ? r.inspectionDigest : receiptDigest),
        'COPY_STILL_OPEN',
      );
      guards.push(check(disk));
    }
    return [
      ...guards,
      ...(await closedSlots(w, r.instanceId)),
      put(audit, {
        ...disposition,
        instanceId: r.instanceId,
        inspectionVolumeId: r.inspectionVolumeId,
        ...(r.replayVolumeId ? { replayVolumeId: r.replayVolumeId, startId: r.startId } : {}),
        result,
        parked,
        completedAt: now,
        cleanupRequired: true,
        duplicateRisk: entries.some((q) => q.dispatched > 0 || 'replayed' in q)
          ? 'POSSIBLE'
          : 'NO_REPLAY',
        unknown: 0,
        permanent: 0,
        outstanding: entries
          .filter((q) => q.disposition === 'PARKED')
          .map((q) => ({ queue: q.id, items: q.items })),
      }),
      put(row, {
        ...r,
        phase: 'HELD',
        authorized: false,
        result,
        heldAt: now,
        billable: true,
        cleanupRequired: true,
      }),
      put(source, {
        ...source.value,
        recoveredQueues,
        parked,
        disposition: result,
        recoveryStatus: result,
        lastRecovery: w.ref.operationId,
        journalDigest: h.baseline.digest,
        recoveryCompletedAt: now,
      }),
    ];
  });
  return w.success(result, s.revision);
}

async function settle(
  session: Session,
  observed: NonNullable<Awaited<ReturnType<typeof observeCopy>>>,
  selection: Selection,
  h: Baseline,
) {
  const { w, s } = session,
    { worker: r, permit: p, sample: x } = observed;
  requireEvidence(p && r.phase === 'OPEN' && x.drain && p.startId === r.startId, 'WRITER_UNKNOWN');
  const id = copyId(r, 'REPLAY');
  const mounted = r.reconcile ? r.replayMountGeneration! : p.volumeGeneration!;
  const gateDigest = hash(
    canonical({ startId: p.startId, inspection: r.inspectionDigest, observation: x.drain }),
  );
  await stopUnits(w, 'replay', p, x, { gateDigest, times: [x.sampledAt], parked: [] }, r.expiresAt);
  const stopped = await inspect(w, r.instanceId, 'replay', 'closed-writer', r.expiresAt);
  sealedHost(stopped, r.bootId!, w.at);
  verifyRecoveryMount(
    r,
    'REPLAY',
    x.mount ?? undefined,
    stopped.mount,
    mounted,
    x.mount?.actionId ?? '',
  );
  const interval = await finalJournal(w, p, s.volumeId);
  const entries = verifyReplayExit(
    selection,
    interval.queues,
    p,
    stopped.drain?.sender,
    x.drain.sender,
  );
  const shut = await project(
    session,
    r,
    { phase: 'STOPPED' },
    'confirm-replay-exit',
    id,
    async (now) => {
      const copy = await verifyDisk(session, r, 'REPLAY', true);
      const receipt = await w.db.get(operation(w.ref, 'RECEIPTS'));
      // Available bytes can change as the queue drains. Compare the mount identity and geometry.
      verifyRecoveryMount(
        r,
        'REPLAY',
        copy.value.mount,
        stopped.mount,
        mounted,
        x.mount?.actionId ?? '',
      );
      requireEvidence(
        copy.value.disposition === 'OPEN' && copy.value.startId === p.startId && !receipt.value,
        'CLOSURE_UNKNOWN',
      );
      return [
        ...(await closedSlots(w, r.instanceId)),
        put(receipt, { interval, gateDigest, sender: stopped.drain?.sender }),
        put(copy, {
          ...copy.value,
          disposition: 'REPLAY_STOPPED',
          journalDigest: interval.digest,
          gateDigest,
          lastDispositionAt: now,
        }),
      ];
    },
  );
  const detached = await releaseCopy(session, shut, 'REPLAY', { mountPhase: 'DETACHED' });
  return finish(session, detached, selection, h, entries, interval.digest);
}

export async function replay(session: Session, continuation?: Observation) {
  const { w, s, a } = session;
  const h = await historicalBaseline(w, s, a);
  let observation =
    continuation ??
    (await mountOnce(
      session,
      await attachFresh(session, await launchWorker(session, h.proof), 'INSPECT'),
      'INSPECT',
    ));
  requireEvidence(
    observation.worker.evidenceBinding === h.proof.evidenceBinding &&
      observation.worker.deliveryProofDigest === h.proof.deliveryProofDigest &&
      isDeepStrictEqual(observation.worker.terminalOrdinals, h.proof.terminalOrdinals),
    'BASELINE_CHANGED',
  );
  let selection: Selection;
  if (observation.worker.phase === 'INSPECTING') {
    const scan = await observeCopy(session, observation);
    if (!scan) return w.success('HANDOFF_REQUESTED');
    const inspected = await certifyInspection(
      session,
      scan.worker,
      h,
      observation.mount,
      scan.sample.reader,
    );
    selection = inspected.selection;
    if (!selection.queues.length)
      return finish(session, inspected.worker, selection, h, selection.entries);
    observation = await mountOnce(
      session,
      await attachFresh(session, inspected.worker, 'REPLAY'),
      'REPLAY',
    );
  } else {
    const r = observation.worker;
    selection = await w.read('adopt-inspection', async () => {
      const { value: i } = await required<Inspection>(w.db, operation(w.ref, 'INSPECTION'));
      requireEvidence(
        (r.phase === 'OPEN' ||
          (r.phase === 'REPLAY_MOUNTED' && r.reconcile && !r.reconciledDigest && !r.startId)) &&
          hash(canonical(i)) === r.inspectionBinding &&
          isDeepStrictEqual(reconciliationFor(i.selection), r.reconcile) &&
          i.snapshotId === s.snapshotId &&
          i.sourceVolumeId === s.volumeId &&
          i.inspectionVolumeId === r.inspectionVolumeId &&
          i.selection.inspectionDigest === r.inspectionDigest &&
          isDeepStrictEqual(r.queues, i.selection.queues) &&
          i.selection.roles.every((role) => a.routes.includes(role)),
        'INSPECTION_DIVERGED',
      );
      return i.selection;
    });
  }
  if (observation.worker.phase === 'REPLAY_MOUNTED') {
    if (observation.worker.reconcile) {
      const proof = await observeCopy(session, observation);
      if (!proof) return w.success('HANDOFF_REQUESTED');
      const { worker: r, sample } = proof;
      const reconciledDigest = reconciliationDigest(r);
      requireEvidence(
        !proof.permit &&
          sample.reader?.status === 'EXITED' &&
          sample.reader.reconciliationDigest === reconciledDigest,
        'RECONCILIATION_REQUIRED',
      );
      const worker = await project(
        session,
        r,
        { reconciledDigest },
        'certify-reconciled-clone',
        copyId(r, 'REPLAY'),
        async () => {
          const disk = await verifyDisk(session, r, 'REPLAY', true);
          requireEvidence(
            disk.value.disposition === 'REPLAY_ATTACHED' &&
              !disk.value.startId &&
              isDeepStrictEqual(disk.value.mount, observation.mount),
            'REPLAY_UNPREPARED',
          );
          return [...(await closedSlots(w, r.instanceId)), check(disk)];
        },
      );
      observation = { worker, sample, mount: observation.mount };
    }
    observation = await openWriter(session, observation, selection, h.graph);
  }
  const drained = await observeCopy(session, observation);
  if (!drained) return w.success('HANDOFF_REQUESTED');
  return settle(session, drained, selection, h);
}

// A failed execution never releases its business claim or retires a possibly
// running process. Revocation prevents new grants. Preserve physical uncertainty.
export async function quarantine(w: Run, volumeId: string, reasonCode: string) {
  await w.change('quarantine-recovery', async (now) => {
    const source = await w.db.get<Source>(walKey(w.s.id, volumeId));
    if (
      source.value?.protectedBy !== w.ref.operationId ||
      source.value.disposition !== 'RETAINED' ||
      source.value.recoveryStatus !== 'RECOVERING'
    )
      return [];
    const [receipt, audit] = await Promise.all([
      w.db.get<{ instanceId: string; sourceVolumeId: string }>(workerReceipt(w)),
      w.db.get(operation(w.ref, 'QUARANTINE')),
    ]);
    if (audit.value) return [];
    const changes: Change[] = [
      check(receipt),
      put(source, { ...source.value, recoveryStatus: 'QUARANTINED', reasonCode }),
    ];
    const instanceId = receipt.value?.instanceId;
    if (instanceId && receipt.value?.sourceVolumeId === volumeId) {
      const row = await w.db.get<Worker>(workerKey(w, instanceId));
      const r = row.value;
      if (
        r &&
        r.operationId === w.ref.operationId &&
        r.sourceVolumeId === volumeId &&
        r.attempt <= w.ref.attempt
      ) {
        changes.push(
          put(row, {
            ...r,
            authorized: false,
            phase: 'HELD',
            result: 'QUARANTINED',
            billable: true,
            heldAt: now,
            cleanupRequired: true,
            reasonCode,
          }),
        );
      }
    }
    return [
      ...changes,
      put(audit, {
        volumeId,
        ...(instanceId ? { instanceId } : {}),
        reasonCode,
        at: now,
        duplicateRisk: 'UNRESOLVED',
        cleanupRequired: true,
        attempt: w.ref.attempt,
      }),
    ];
  });
}
