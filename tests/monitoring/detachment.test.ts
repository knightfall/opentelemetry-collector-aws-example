import { afterEach, expect, it, vi } from 'vitest';
import { DescribeVolumesCommand, EC2Client } from '@aws-sdk/client-ec2';
import { watchServices } from '../../automation/monitor-fleet.js';
import { promiseCommands } from '../fixtures/commands.js';
import { s, id, disk } from './fixtures.js';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
});

it.each([
  'detaching',
  'available',
  'owner',
  'device',
  'multiple',
  'state',
  'key',
  'zone',
  'deletion',
  'deployment',
] as const)(
  'distinguishes WAL attachment propagation from contradictory %s evidence',
  async (fault) => {
    vi.stubEnv('WAL_KEY_ARN', 'fixture-key');
    const attachment = {
      InstanceId: fault === 'owner' ? 'i-00000000000000000' : id,
      VolumeId: disk,
      DeleteOnTermination: fault === 'deletion',
      State: fault === 'state' ? 'attached' : 'detaching',
      Device: fault === 'device' ? '/dev/sda1' : '/dev/sdf',
    };
    const volume = {
      VolumeId: disk,
      State: fault === 'available' ? 'available' : 'in-use',
      Encrypted: true,
      Size: 10,
      VolumeType: 'gp3',
      KmsKeyId: fault === 'key' ? 'other' : 'fixture-key',
      AvailabilityZone: fault === 'zone' ? 'other' : 'zone-a',
      Tags: [
        { Key: 'DeploymentId', Value: fault === 'deployment' ? 'other' : s.id },
        { Key: 'Fleet', Value: 'ingress' },
        { Key: 'StorageRole', Value: 'wal' },
      ],
      Attachments:
        fault === 'available' ? [] : fault === 'multiple' ? [attachment, attachment] : [attachment],
    };
    promiseCommands(EC2Client.prototype).mockImplementation(async (cmd) => {
      if (!(cmd instanceof DescribeVolumesCommand)) throw new Error('unexpected request');
      expect(cmd.input.VolumeIds).toEqual([disk]);
      return { Volumes: [volume] };
    });
    const actual = watchServices(s).detached(disk, id, 'zone-a');
    if (fault === 'deployment') await expect(actual).rejects.toThrow('VOLUME_BINDING');
    else expect(await actual).toBe(fault === 'detaching' ? 'detaching' : fault === 'available');
  },
);
