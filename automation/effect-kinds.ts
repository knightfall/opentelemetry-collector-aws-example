import { hostVerbs } from '../scripts/ubuntu/contract.js';

// Every side effect issued by Run.effect has a recovery contract and
// participates in the before/after interruption suite.
export const effectKinds = [
  'authorize-growth',
  'refresh-fleet',
  'pause-refresh',
  'run-recovery',
  'snapshot',
  'lock-snapshot',
  'create-volume',
  'attach-volume',
  'detach-volume',
  'enter-standby',
  'exit-standby',
  'suspend-balancing',
  'restore-balancing',
  'capacity-bootstrap',
  'capacity-minimum',
  'capacity-surge',
  'retire-owned-spare',
  'dispose-retained',
  'publish-active',
  'initialize-offsets',
  'publish-graph',
  'ModifyVolume',
  ...hostVerbs.map((verb) => `ssm-${verb}` as const),
] as const;
export type EffectKind = (typeof effectKinds)[number];
