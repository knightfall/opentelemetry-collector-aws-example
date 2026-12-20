import { execFileSync } from 'node:child_process';
import { expect, it } from 'vitest';
import { COLLECTOR_LOCK } from '../../lib/releases/collector-lock.js';
import { requireRuntimeGuards } from '../../collector/render/guards.js';

it('reproduces lost acknowledged items on the locked queue and keeps production EBS gated', () => {
  expect(COLLECTOR_LOCK.version).toBe('0.167.0');
  const text = execFileSync('bash', ['tests/fixtures/wal/probe.sh'], {
    encoding: 'utf8',
    timeout: 300000,
    maxBuffer: 1024 * 1024,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  for (const name of [
    'TestInventory',
    'TestHoldOnAmbiguity',
    'TestRejectLink',
    ...[
      'success',
      'dispatch-read',
      'dispatch-metadata',
      'dispatch-decode',
      'enqueue-full',
      'unwritable',
    ].map((kind) => 'TestDurableDispatch/' + kind),
    ...['requeue-full', 'metadata-read', 'restore'].map((kind) => 'TestRecoveryCopies/' + kind),
  ]) {
    expect(text).toContain('--- PASS: ' + name + ' (');
  }
  expect(
    text.match(/admitted=1 delivered=0 persisted=0 inventory=empty qualification=blocked/g),
  ).toHaveLength(3);
  for (const role of ['ebs-ingress', 'wal-replay'] as const)
    expect(() => requireRuntimeGuards(role, COLLECTOR_LOCK.binarySha256)).toThrow(/not qualified/);
}, 320000);
