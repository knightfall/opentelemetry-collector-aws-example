import { describe, expect, it } from 'vitest';
import { createHash } from 'node:crypto';
import { hostVerbs, parseHostAction } from '../../scripts/ubuntu/contract.js';
import { documents, commandComment, commandParameters } from '../../scripts/ssm/documents.js';

describe('SSM control contracts', () => {
  for (const verb of hostVerbs)
    it('pins a single helper entrypoint for ' + verb, () => {
      const { name, content, sha256 } = documents('example')[verb];
      expect(name).toMatch(/^otel-example-[A-Za-z]+-v3$/);
      expect(sha256).toEqual(createHash('sha256').update(JSON.stringify(content)).digest('hex'));
      expect(content.mainSteps).toHaveLength(1);
      expect(content.mainSteps[0].inputs.runCommand).toEqual([
        'exec /usr/local/sbin/otel-control ' + verb,
      ]);
      for (const value of Object.values(content.parameters))
        expect(value.interpolationType).toBe('ENV_VAR');
      const fixture = {
        DeploymentId: 'example',
        OperationId: 'deploy-1',
        ActionId: 'a-1',
        HostGeneration: '4',
        ExpectedRevision: 'r0041',
        Revision: 'r0042',
        VolumeId: 'vol-00000000000000001',
        VolumeGeneration: '3',
        FilesystemUuid: '00000000-0000-0000-aaaa-000000000000',
        TargetGiB: '515',
        SnapshotId: 'snap-00000000000000002',
        SourceVolumeId: 'vol-00000000000000003',
      };
      const env = Object.fromEntries(
        Object.keys(content.parameters).map((k) => [
          'SSM_' + k,
          fixture[k as keyof typeof fixture],
        ]),
      );
      const action = parseHostAction(verb, env);
      expect(commandParameters(action)).toEqual(
        Object.fromEntries(Object.entries(env).map(([k, v]) => [k.slice(4), [v]])),
      );
      if (verb === 'inspect') expect(action.expectedRevision).toBeUndefined();
      else expect(action.expectedRevision).toBe('r0041');
    });
  it('binds long comments to the full pair and refuses shell metacharacters', () => {
    expect(commandComment('operation', 'inspect-1')).toBe('operation/inspect-1');
    expect(commandComment('a'.repeat(96), 'b'.repeat(96))).toMatch(/^otel-[0-9a-f]{64}$/);
    expect(() => documents('foo$bar')).toThrow();
    expect(() =>
      commandParameters({
        deploymentId: 'example',
        verb: 'stage',
        operationId: 'bad;input',
        hostGeneration: 1,
        actionId: 'example',
      }),
    ).toThrow();
  });
});
