import { expect, it } from 'vitest';
import { parseGraph } from '../../collector/render/graph.js';
import { renderMskIngress } from '../../collector/render/kafka-producer.js';
import { ProducerAdmission } from '../../collector/render/admission.js';
import { signals } from '../../lib/configuration/schema.js';
import { variants } from '../../lib/releases/manifest.js';
import { SenderJournal } from '../../scripts/ubuntu/sender.js';
import { settingsFor } from '../fixtures/services.js';

const brokers = [1, 2, 3].map((id) => 'b-' + id + '.example.invalid:9098');
for (const code of variants)
  it('renders exactly one synchronous producer and both static flags ' + code, () => {
    const { settings } = settingsFor('msk', code);
    const graph = parseGraph(renderMskIngress(settings, brokers));
    expect(Object.keys(graph.exporters)).toEqual(['kafka/msk']);
    expect(Object.keys(graph.receivers)).toEqual(['otlp']);
    expect(Object.keys(graph.service.pipelines)).toHaveLength(3);
    const sender = graph.exporters['kafka/msk']!;
    expect(sender).toMatchObject({
      brokers,
      auth: {
        sasl: { mechanism: 'AWS_MSK_IAM_OAUTHBEARER', aws_msk: { region: 'ap-southeast-2' } },
      },
      tls: { insecure: false, insecure_skip_verify: false },
      record_headers: [
        { name: 'otelcol.route.a', value: code[0] },
        { name: 'otelcol.route.b', value: code[1] },
      ],
      include_metadata_keys: [],
      producer: {
        required_acks: -1,
        allow_auto_topic_creation: false,
        max_message_bytes: 5242880,
        flush_max_messages: 32,
      },
      timeout: '5s',
      sending_queue: { enabled: false },
      retry_on_failure: { enabled: false },
    });
    for (const signal of signals) {
      expect(sender[signal]).toEqual({ topic: 'example.' + signal, encoding: 'otlp_proto' });
      expect(graph.service.pipelines[signal]).toEqual({
        receivers: ['otlp'],
        processors: ['memory_limiter'],
        exporters: ['kafka/msk'],
      });
    }
  });

it('rejects duplicate, wrong-region and malformed seeds before rendering', () => {
  const { settings } = settingsFor('msk', '11');
  for (const seeds of [
    [],
    [...brokers, brokers[0]!],
    ['example.invalid:9092'],
    ['127.0.0.1:9098'],
    ['b-1.group.kafka.ap-south-1.amazonaws.com:9098'],
    ['${env:HOST}:9098'],
  ]) {
    expect(() => renderMskIngress(settings, seeds)).toThrow(/broker/);
  }
  expect(() => renderMskIngress(settingsFor('ebs', '11').settings, brokers)).toThrow();
});

const limits = { requests: 2, bytes: 1024, concurrency: 2, openBytes: 1024 };
const policy = {
  aggregate: limits,
  sources: { sender: { ...limits, concurrency: 1 }, second: limits },
  maxAgeMs: 5000,
  clients: ['producer'],
  partitions: 12,
  deploymentId: 'example',
};
function witness() {
  const journal = new SenderJournal(
    {
      deploymentId: policy.deploymentId,
      role: 'msk-ingress',
      revision: 'r0042',
      startId: 'start',
      bootId: 'boot',
      invocationId: 'invocation',
      routes: ['main'],
      baselineRef: 'baseline',
    },
    () => {},
  );
  let now = 0;
  const admission = new ProducerAdmission(
    policy,
    'start',
    (event) => journal.accept(event, now / 1000),
    () => now,
  );
  return {
    journal,
    admission,
    clock: (value: number) => {
      now = value;
    },
  };
}
const input = {
  source: 'sender',
  signal: 'logs',
  client: 'producer',
  bytes: 512,
  records: 1,
} as const;
it('retains cancelled calls through retry and producer callbacks before a clean handoff', () => {
  const { journal, admission, clock } = witness();
  const [record] = admission.admit(input)!;
  const attempt = admission.attempt(record!);
  admission.returned(attempt, 'cancelled');
  clock(4000);
  expect(journal.evidence(4)).toMatchObject({
    outstanding: 1,
    acknowledged: 0,
    oldestUnsettledSeconds: 4,
  });
  expect(admission.admit(input)).toBeUndefined();
  expect(admission.admit({ ...input, client: 'unauthorized' })).toBeUndefined();
  const retry = admission.attempt(record!);
  admission.returned(retry, 'success');
  admission.settle(record!, {
    outcome: 'ack',
    topic: 'example.logs',
    partition: 0,
    offset: '9223372036854775806',
  });
  journal.seal();
  expect(journal.evidence(5)).toMatchObject({
    admitted: 1,
    refused: 2,
    acknowledged: 1,
    outstanding: 0,
    gap: false,
    sealed: true,
  });
});
it('enforces source, aggregate, decoded byte, client buffer and rolling rate bounds', () => {
  const { admission, clock, journal } = witness();
  expect(admission.admit({ ...input, bytes: 1025 })).toBeUndefined();
  expect(admission.admit({ ...input, records: 33 })).toBeUndefined();
  expect(admission.admit({ ...input, source: 'other' })).toBeUndefined();
  const a = admission.admit(input)!;
  const b = admission.admit({ ...input, source: 'second' })!;
  expect(admission.admit({ ...input, source: 'second' })).toBeUndefined();
  for (const id of [...a, ...b]) {
    admission.returned(admission.attempt(id), 'rejected');
    admission.settle(id, { outcome: 'rejected' });
  }
  expect(admission.admit(input)).toBeUndefined();
  clock(1000);
  expect(admission.admit(input)).toHaveLength(1);
  expect(journal.evidence(1)).toMatchObject({ outstanding: 1, refused: 5, rejected: 2 });
});
it('stops after stall, unknown outcome, unbound callbacks or missing evidence', () => {
  const { admission, journal, clock } = witness();
  const [record] = admission.admit(input)!;
  admission.returned(admission.attempt(record!), 'cancelled');
  clock(5001);
  expect(admission.admit({ ...input, source: 'second' })).toBeUndefined();
  admission.settle(record!, { outcome: 'unknown' });
  expect(journal.evidence(6)).toMatchObject({ gap: true, unknown: 1, outstanding: 1 });
  expect(() => admission.admit(input)).toThrow();
  const another = witness();
  const [entry] = another.admission.admit(input)!;
  another.admission.returned(another.admission.attempt(entry!), 'success');
  expect(() =>
    another.admission.settle(entry!, {
      outcome: 'ack',
      topic: 'wrong.logs',
      partition: 0,
      offset: '0',
    }),
  ).toThrow();
  expect(
    () =>
      new ProducerAdmission(
        policy,
        'start',
        () => 0,
        () => 0,
      ),
  ).toThrow();
});
