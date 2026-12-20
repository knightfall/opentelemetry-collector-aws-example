import { mkdtempSync, writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, expect, it } from 'vitest';
import { sha256 } from '../../tools/sandbox-plan.js';
import { approvedPlan } from '../../tools/sandbox-preflight.js';
import { fixture, signApproval, fixtureDigest } from './fixture.js';
let dir: string;
afterEach(() => {
  if (dir) rmSync(dir, { recursive: true, force: true });
});
it('consumes independently signed, digest-pinned artifacts before live verification', () => {
  dir = mkdtempSync(join(tmpdir(), 'approval-'));
  const { context, plan, key } = fixture();
  writeFileSync(join(dir, 'approval.json'), JSON.stringify(signApproval(plan)));
  mkdirSync(join(dir, 'evidence'));
  expect(() => approvedPlan(dir, context, key)).toThrow();
  const file = join(dir, 'evidence', fixtureDigest);
  writeFileSync(file, 'fixture');
  expect(() => approvedPlan(dir, context, key)).toThrow();
  for (const report of plan.checks) {
    const body = JSON.stringify({
      task: report.task,
      commit: plan.commit,
      selected: report.selected,
      passed: report.selected,
      failed: 0,
      skipped: 0,
      report: fixtureDigest,
    });
    report.sha256 = sha256(body);
    writeFileSync(join(dir, 'evidence', report.sha256), body);
  }
  writeFileSync(join(dir, 'approval.json'), JSON.stringify(signApproval(plan)));
  expect(approvedPlan(dir, context, key)).toEqual(plan);
  writeFileSync(file, 'edited');
  expect(() => approvedPlan(dir, context, key)).toThrow(/digest/);
});
