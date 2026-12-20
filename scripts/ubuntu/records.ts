import { existsSync, lstatSync, readdirSync, renameSync, unlinkSync, rmdirSync } from 'node:fs';
import { requireProof, type Prepared } from './authority.js';
import type { MountReceipt, ReaderEvidence, Recovery, Unit } from './contract.js';
import type { replayOrigin } from './replay-scope.js';
import {
  atomic,
  bootId,
  checkedDirectory,
  hash,
  readState,
  runRoot,
  stateRoot,
  trustedFile,
  writeState,
} from './system.js';
import { checkMount, geometry, observeMount } from './storage.js';

export type Candidate = Prepared & {
  replayOrigin?: ReturnType<typeof replayOrigin>;
  queueGeneration?: number;
  routeGeneration?: number;
  baselineRef?: string;
  replayQueues?: readonly string[];
  manifestDigest: string;
  schemaDigest: string;
  files: Record<string, string>;
  variant?: '00' | '01' | '10' | '11';
  processStart?: string;
};
export type UnitRecord = {
  preparedRevision?: string;
  staged?: Candidate;
  installed?: Candidate;
  absentRevision?: string;
  lastStopped?: { revision: string; invocationId: string; startId: string; cleanExit: boolean };
  blocked?: string;
};
const pathFor = (unit: Unit) => stateRoot + '/units/' + unit + '.json';
export function record(unit: Unit) {
  return readState<UnitRecord>(pathFor(unit)) ?? {};
}
export function update(unit: Unit, data: UnitRecord) {
  writeState(pathFor(unit), data);
}
export const runtimeFolder = (unit: Unit) =>
  unit === 'collector' ? '/run/otelcol' : '/run/otel-forwarder';
export function filesPath(item: Candidate, stage: boolean) {
  requireProof(
    /^r[0-9]{4,32}$/.test(item.revision) && /^[a-f0-9]{64}$/.test(item.challenge),
    'CANDIDATE',
  );
  return runtimeFolder(item.unit) + '/' + (stage ? 'stage-' + item.challenge : item.revision);
}
export function checkFiles(item: Candidate, stage: boolean) {
  const dir = filesPath(item, stage);
  const gid = item.unit === 'collector' ? 981 : 982;
  const attrs = lstatSync(dir);
  requireProof(
    attrs.isDirectory() &&
      attrs.uid === 0 &&
      attrs.gid === gid &&
      (attrs.mode & 0o7777) === 0o750 &&
      Object.keys(item.files).length > 0 &&
      Object.keys(item.files).length === readdirSync(dir).length,
    'RUNTIME_FILES',
  );
  for (const [file, digest] of Object.entries(item.files)) {
    requireProof(/^[a-z]+\.[a-z]+$/.test(file), 'RUNTIME_PATH');
    const path = dir + '/' + file;
    const st = lstatSync(path);
    const rootOnly = file === 'collector.env';
    requireProof(
      st.gid === (rootOnly ? 0 : gid) &&
        (st.mode & 0o7777) === (rootOnly ? 0o600 : 0o640) &&
        hash(trustedFile(path)) === digest,
      'RUNTIME_CHANGED',
    );
  }
}
export function removeFiles(item: Candidate, stage: boolean) {
  const dir = filesPath(item, stage);
  if (!existsSync(dir)) return;
  checkFiles(item, stage);
  for (const file of Object.keys(item.files)) unlinkSync(dir + '/' + file);
  rmdirSync(dir);
}
export function installFiles(item: Candidate, prior?: Candidate) {
  checkFiles(item, true);
  if (prior) removeFiles(prior, false);
  const path = filesPath(item, false);
  requireProof(!existsSync(path), 'RUNTIME_CONFLICT');
  renameSync(filesPath(item, true), path);
  checkFiles(item, false);
}
export function prepareFolder(unit: Unit, challenge: string) {
  const gid = unit === 'collector' ? 981 : 982;
  const root = runtimeFolder(unit);
  checkedDirectory(root, 0o750, gid);
  requireProof(/^[a-f0-9]{64}$/.test(challenge), 'CHALLENGE');
  const dir = root + '/stage-' + challenge;
  requireProof(!existsSync(dir), 'DUPLICATE_STAGE');
  checkedDirectory(dir, 0o750, gid);
  return dir;
}
export function receiptPath() {
  return runRoot + '/mount.json';
}
export function mountReceipt() {
  return readState<MountReceipt | null>(receiptPath()) ?? undefined;
}
export function recordMount(mount: MountReceipt | null) {
  atomic(receiptPath(), JSON.stringify(mount), 0o644);
}
export function verifiedMount(mount = mountReceipt()): MountReceipt {
  requireProof(mount && mount.bootId === bootId(), 'MISSING_MOUNT');
  const actual = observeMount(mount.volumeId, mount.volumeGeneration, mount.filesystemUuid);
  checkMount(mount, actual);
  const { deviceBytes, freeBytes, blocks, blockSize } = geometry(actual.device);
  return { ...mount, deviceBytes, freeBytes, filesystemBytes: blocks * blockSize };
}
export const readerPath = stateRoot + '/units/reader.json';
export type ReaderRecord = ReaderEvidence &
  Pick<
    Recovery,
    'operationId' | 'instanceId' | 'manifestDigest' | 'terminalOrdinals' | 'deliveryProofDigest'
  > & {
    bootId: string;
    job: string;
    output: string;
    expectedQueues: string[];
  };
export function unresolvedReader() {
  return readState<ReaderRecord>(readerPath);
}
export const reconciliationPath = stateRoot + '/units/reconciliation.json';
export type ReconciliationRecord = ReaderEvidence & {
  bootId: string;
  actionId: string;
  volumeGeneration: number;
  mountId: number;
  filesystemUuid: string;
  reconciliationDigest: string;
  selected: readonly string[];
};
export function localReconciliation() {
  return readState<ReconciliationRecord>(reconciliationPath);
}
export const probePath = runRoot + '/probe.json';
export const admissionPath = runRoot + '/admission.json';
export type AdmissionReceipt = {
  bootId: string;
  instanceIp: string;
  startId: string;
  expiresAt: number;
  invocationId: string;
  certificateDaysRemaining: number;
  admitted: boolean;
};
export function readAdmission() {
  const receipt = readState<AdmissionReceipt>(admissionPath);
  return receipt;
}
