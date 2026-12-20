import { isDeepStrictEqual } from 'node:util';
import { RebootInstancesCommand } from '@aws-sdk/client-ec2';
import type { Routes } from '../scripts/ubuntu/contract.js';
import { bounded } from './aws.js';
import { describeVolume } from './compute.js';
import { requireEvidence } from './contracts.js';
import {
  ec2Resource,
  enrollKey,
  enrollVolume,
  preparedHost,
  publishEnrollment,
  validateBlank,
  type Enrollment,
} from './enrollment.js';
import type { WalRecord } from './growth.js';
import { reason } from './history.js';
import { begin, issue, settle, type Effect } from './intents.js';
import { sealedHost } from './recovery-evidence.js';
import { inStandby, type StandbyInput } from './recovery-source.js';
import {
  allocate,
  copyPlan,
  moveCopy,
  protection,
  scopedMutation,
  type Protected,
} from './recovery-storage.js';
import { routeKey } from './registry.js';
import type { Run } from './runtime.js';
import { walKey } from './shutdown.js';
import { inspect } from './ssm.js';
import { startPlan } from './start.js';
import { check, required } from './store.js';

// The reboot intent remains outstanding while separate fenced SSM observations
// reconcile the new boot. A missing EC2 response is never a reason to reboot twice.
export async function replaceStandby(w: Run, i: StandbyInput, s: Protected) {
  const id = i.instanceId;
  const plan = await startPlan(w, 'ingress', i.revision);
  const guard = async () => {
    const { node, guards } = await inStandby(w, i, s.az);
    requireEvidence(
      node.maxWalGiB &&
        Number.isSafeInteger(node.maxWalGiB) &&
        s.performance.size <= node.maxWalGiB &&
        node.maxWalGiB <= 65536,
      'WAL_CAP',
    );
    return guards;
  };
  const spec = copyPlan(w, s, 'REPLACEMENT');
  const disk = await allocate(w, s, spec, guard);
  await w.unlock(); // The predecessor is permanently claimed, keep only the delegated leases.
  await w.lock('WAL#' + disk.volumeId, 'empty-replacement');
  await moveCopy(w, s, spec, id, disk.volumeId, true, async () => {
    const next = await w.db.get(walKey(w.s.id, disk.volumeId));
    requireEvidence(!next.value, 'KNOWN_VOLUME');
    return [...(await guard()), check(next)];
  });
  const current = await w.read('attached-in-standby', async (now) => {
    await protection(w, s, now);
    const [{ node }, routes] = await Promise.all([
      inStandby(w, i, s.az, disk.volumeId),
      required<Routes>(w.db, routeKey(w.s.id)),
    ]);
    return { node, generation: routes.value.routeGeneration };
  });
  const times = await enrollVolume(w, current.node, s.performance, disk.createdAt);
  const enrollment = await publishEnrollment(
    w,
    current.node,
    'ingress',
    plan,
    current.generation,
    times,
    i.bootId,
  );
  const x = await inspect(w, id, 'ingress', 'pre-reboot', enrollment.expiresAt);
  sealedHost(x, i.bootId, w.at);
  requireEvidence(x.mount === null, 'OLD_MOUNT_PRESENT');
  const effect: Effect = {
    actionId: w.id('reboot-' + disk.volumeId),
    verb: 'reboot-standby',
    leases: [...w.leases],
    parameters: {
      instanceId: id,
      volumeId: disk.volumeId,
      previousBootId: i.bootId,
      token: disk.token,
      revision: i.revision,
    },
  };
  const attest = async (now: number, prepared?: string) => {
    const [active, record, wal, v, protectedSource] = await Promise.all([
      inStandby(w, i, s.az, disk.volumeId),
      required<Enrollment>(w.db, enrollKey(w.s.id, id)),
      required<WalRecord>(w.db, walKey(w.s.id, disk.volumeId)),
      describeVolume(w.s, disk.volumeId),
      protection(w, s, now),
    ]);
    validateBlank(active.node, v, s.keyArn, s.performance, disk.createdAt);
    const expected = prepared ? { ...enrollment, phase: 'PREPARED', bootId: prepared } : enrollment;
    requireEvidence(
      isDeepStrictEqual(record.value, expected) &&
        record.value.expiresAt > now &&
        wal.value.owner === id &&
        wal.value.volumeId === disk.volumeId &&
        wal.value.revision === i.revision &&
        (prepared
          ? wal.value.disposition === 'NEW_EMPTY' &&
            wal.value.mount?.bootId === prepared &&
            wal.value.uuid &&
            wal.value.uuid !== s.uuid
          : wal.value.disposition === 'ENROLLING' && !wal.value.uuid),
      'REBOOT_FENCED',
    );
    return [...active.guards, check(record, now), check(wal), ...protectedSource];
  };
  await w.read(
    'prepare-reboot',
    async (now) => {
      const intent = await begin(w.db, w.ref, effect, now);
      requireEvidence(!['BLOCKED', 'FAILED'].includes(intent.phase), 'REBOOT_BLOCKED');
      return intent.actionId;
    },
    enrollment.expiresAt,
  );
  await w.write(
    'issue-reboot',
    async (now) => {
      const claimed = await issue(w.db, w.ref, effect, now, () => attest(now));
      if (!claimed) return false;
      try {
        await scopedMutation(
          w,
          [
            {
              Effect: 'Allow',
              Action: 'ec2:RebootInstances',
              Resource: ec2Resource(w.s, 'instance/' + id),
            },
          ],
          (sdk) => sdk.send(new RebootInstancesCommand({ InstanceIds: [id] }), bounded()),
        );
      } catch (error) {
        requireEvidence(reason(error, false) !== 'ACCESS_DENIED', 'ACCESS_DENIED');
      }
      return true;
    },
    enrollment.expiresAt,
  );
  const fresh = await preparedHost(w, enrollment, 'ingress', plan);
  requireEvidence(
    fresh.bootId !== i.bootId &&
      fresh.mount?.volumeId === disk.volumeId &&
      fresh.mount.filesystemUuid !== s.uuid,
    'PREPARATION_NOT_PROVEN',
  );
  await w.read(
    'confirm-reboot',
    (now) =>
      settle(
        w.db,
        w.ref,
        effect,
        now,
        'VERIFIED',
        { bootId: fresh.bootId, mount: fresh.mount, revision: i.revision },
        () => attest(now, fresh.bootId),
      ),
    enrollment.expiresAt,
  );
  return w.success('NEW_EMPTY', i.revision);
}
