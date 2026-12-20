import { readFileSync, readdirSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { diagnose } from '../../tools/operator/drill.js';

const alerts = readdirSync('tests/operator/fixtures').filter((file) => file.endsWith('.json'));
describe('T40 operator rehearsal', () => {
  it('preserves offset precision, ambiguous delivery and elapsed time in the independent drill', () => {
    const input = JSON.parse(readFileSync('tests/operator/fixtures/ambiguous.json', 'utf8'));
    const report = diagnose(input);
    expect(report).toMatchObject({
      shortestKnown: { kind: 'retention', seconds: 415 },
      known: [
        { kind: 'retention', seconds: 415 },
        { kind: 'broker', seconds: 1255 },
      ],
      position: { paused: true, delivery: 'unknown', nextAboveStart: '1', nextBehindEnd: '160000' },
    });
    expect(report.stop).toMatch(/hold/i);
    expect(report.recovery).toMatch(/receipt/i);
    input.symptom.logStart = '9007199254900996';
    expect(() => diagnose(input)).toThrow('INCONSISTENT_ALERT');
  });
  it('covers each incident family with an identified subject, evidence and stop condition', () => {
    expect(alerts.length).toBeGreaterThanOrEqual(7);
    const guides = new Set<string>();
    for (const file of alerts) {
      const input = JSON.parse(readFileSync('tests/operator/fixtures/' + file, 'utf8'));
      const output = diagnose(input);
      expect(output.resource).toBeTruthy();
      expect(output.stop.length).toBeGreaterThan(15);
      expect(output.escalate).toBeTruthy();
      expect(output.recovery.length).toBeGreaterThan(20);
      expect(output.inspect).toMatch(/^npm run operator -- (status|workflow)/);
      expect(output.inspect).not.toContain('submit');
      expect(output.authority).toBe('READ_ONLY');
      guides.add(output.section);
    }
    expect(guides.size).toBeGreaterThanOrEqual(6);
  });
  it('reports the shortest logical or physical window and leaves stale results incomplete', () => {
    const input = JSON.parse(readFileSync('tests/operator/fixtures/growth.json', 'utf8'));
    const report = diagnose(input);
    expect(report.shortestKnown?.kind).toBe('queue');
    expect(report.shortestKnown?.seconds).toBe(300);
    expect(report.coverage).toBe('COMPLETE');
    input.windows[0].sampledAt -= 300;
    expect(diagnose(input).coverage).toBe('INCOMPLETE');
    input.windows[0].bytesPerSecond = -1;
    expect(() => diagnose(input)).toThrow();
  });
  it('refuses raw credentials, arbitrary target IDs and unsupported modes', () => {
    const input = JSON.parse(readFileSync('tests/operator/fixtures/partition.json', 'utf8'));
    expect(diagnose(input).shortestKnown?.seconds).toBe(600);
    expect(diagnose(input).coverage).toBe('COMPLETE');
    const broker = input.windows.find((w: { kind: string }) => w.kind === 'broker');
    broker.availableBytes = 10;
    expect(diagnose(input).shortestKnown?.kind).toBe('broker');
    broker.replicasHealthy = false;
    expect(diagnose(input).coverage).toBe('INCOMPLETE');
    expect(diagnose(input).replicationRisk).toBe(true);
    expect(() => diagnose({ ...input, payload: 'private' })).toThrow();
    expect(() => diagnose({ ...input, mode: 'ebs' })).toThrow();
    expect(() => diagnose({ ...input, deploymentId: 'unsafe --submit' })).toThrow();
  });
});
