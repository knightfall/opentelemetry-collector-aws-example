import type { Environment, Workflow } from '../types.js';

export const DISPOSITION_MEMORY_MIB = 512;

export const commonWorkflows = [
  'deployConfiguration',
  'refreshCollectors',
  'updateCollectors',
  'drainCollector',
] as const;
const ebsWorkflows = ['expandWalVolume', 'recoverWalVolume'] as const;
const shared = [
  'registerRelease',
  'approveRelease',
  'configureInventory',
  'dispatchDeployment',
  'hook',
  'retention-watchdog',
  'reconciler',
] as const;
const ebs = ['verifyMarkers', 'readJournal'] as const;
const msk = ['observeKafka', 'initializeOffsets', 'dispositions'] as const;
export type Handler =
  Workflow | (typeof shared)[number] | (typeof ebs)[number] | (typeof msk)[number];

export function workflows(props: Environment): Workflow[] {
  return [...commonWorkflows, ...(!props.egress ? ebsWorkflows : [])];
}

export function handlers(props: Environment): Handler[] {
  return [...workflows(props), ...shared, ...(props.egress ? msk : ebs)];
}

export function isWorkflow(handler: Handler): handler is Workflow {
  return [...commonWorkflows, ...ebsWorkflows].some((entry) => entry === handler);
}

export const logName = (deploymentId: string, handler: Handler) =>
  '/aws/lambda/otel-' + deploymentId + '-' + handler;
