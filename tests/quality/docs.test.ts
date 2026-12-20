import { expect, it } from 'vitest';
import { audit, readDocuments } from '../../tools/check-docs.js';
import { localEndpoint } from '../../tools/local-endpoint.js';

const approved = readDocuments();

it('validates the linked approved graph', () => {
  expect(audit(approved)).toMatchObject({
    tasks: 48,
    requirements: 21,
    decisions: 12,
    scenarios: 23,
    issues: 48,
  });
});

it.each([
  ['README.md', '](LICENSE)', '](not-a-real-file)', /link/],
  [
    'docs/tasks/T05.md',
    'test:unit -- resolve context',
    'test:cdk -- resolve context',
    /T05.*resolve/,
  ],
  ['docs/tasks/T04.md', 'test:quality', 'test:unknown', /T04.*unknown/],
  [
    'docs/tasks/T07.md',
    'test:cdk -- network',
    'test:cdk -- network removedTest',
    /T07.*removedTest/,
  ],
  ['docs/testing/scenarios.md', '### V02 ', '### V99 ', /V02|link/],
  ['docs/tasks/foundation.md', '## T02', '## T01', /duplicate|link/],
  ['docs/tasks/T02.md', '[T01](T01.md)', '[T04](T04.md)', /T02/],
  [
    'docs/tasks/README.md',
    '| [T01](T01.md) | Initialize the reusable CDK application | [PR',
    '| [T01](T01.md) | Initialize the reusable CDK application | T04 [PR',
    /T01|cycle/,
  ],
  ['docs/requirements/traceability.md', '[T01](../tasks/foundation.md#t01), ', '', /R01/],
  [
    'docs/tasks/README.md',
    '[#2](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/2)',
    '[#2](https://github.com/knightfall/opentelemetry-collector-aws-example/issues/3)',
    /issue/,
  ],
] as const)('detects broken references in %s', (path, before, after, reason) => {
  const draft = new Map(approved);
  const body = draft.get(path) ?? '';
  expect(body).toContain(before);
  draft.set(path, body.replace(before, after));
  expect(() => audit(draft)).toThrow(reason);
});

it.each([
  'https://s3.amazonaws.com',
  'http://127.0.0.1.evil.invalid:4566',
  'http://169.254.169.254:80',
  'http://evil@127.0.0.1:4566',
  'http://localhost:4566/redirect',
])('rejects a nonfixture target %s', (target) => {
  expect(() => localEndpoint(target)).toThrow('LOCAL_ENDPOINT_REQUIRED');
});
