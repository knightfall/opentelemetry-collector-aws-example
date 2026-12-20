import type { Settings } from '../../lib/configuration/schema.js';
import type { BufferPlan } from '../../lib/types.js';
import { renderEbs, replayGraph } from './ebs.js';
import { renderMskEgress } from './kafka-consumer.js';
import { renderMskIngress } from './kafka-producer.js';

type Input =
  | { role: 'ingress' | 'egress'; buffer: BufferPlan; brokers?: readonly string[] }
  | { role: 'replay'; buffer: BufferPlan; originalYaml: string; queueIds: readonly string[] };

export function renderCollector(settings: Settings, options: Input) {
  const { buffer } = options;
  if (settings.durability === 'ebs' && buffer.durability === 'ebs') {
    if (options.role === 'replay') return replayGraph(options.originalYaml, options.queueIds);
    if (options.role === 'ingress' && !options.brokers) return renderEbs(settings, buffer);
  }
  if (
    settings.durability === 'msk' &&
    buffer.durability === 'msk' &&
    options.role !== 'replay' &&
    options.brokers &&
    buffer.partitions === settings.msk.partitionsPerSignal &&
    buffer.brokers === settings.msk.brokers &&
    buffer.kafkaVersion === settings.msk.kafkaVersion &&
    buffer.brokerClass === settings.msk.brokerClass
  ) {
    if (options.role === 'ingress') return renderMskIngress(settings, options.brokers);
    if (options.role === 'egress') return renderMskEgress(settings, options.brokers);
  }
  throw new Error('Invalid release role or buffer binding');
}
