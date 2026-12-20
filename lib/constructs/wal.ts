import type { aws_ec2 as ec2 } from 'aws-cdk-lib';
import type { BufferPlan } from '../types.js';

/** Only the verified enrollment session can tag the data volume for growth after launch. */
export function walMapping(
  plan: BufferPlan,
  keyArn: string,
): ec2.CfnLaunchTemplate.BlockDeviceMappingProperty {
  if (
    plan.durability !== 'ebs' ||
    ![plan.walGiB, plan.maxWalGiB, plan.iops, plan.throughputMiBps, plan.queueBytesPerSignal].every(
      (value) => Number.isSafeInteger(value) && value > 0,
    ) ||
    plan.walGiB > plan.maxWalGiB ||
    plan.queueBytesPerSignal > plan.walGiB * 1024 ** 3 ||
    plan.iops < 3000 ||
    plan.iops > Math.min(80_000, Math.max(3000, plan.walGiB * 500)) ||
    plan.throughputMiBps < 125 ||
    plan.throughputMiBps > Math.min(2000, plan.iops / 4)
  ) {
    throw new Error('CAPACITY_INVALID gp3 WAL');
  }
  return {
    deviceName: '/dev/sdf',
    ebs: {
      deleteOnTermination: false,
      encrypted: true,
      kmsKeyId: keyArn,
      volumeType: 'gp3',
      volumeSize: plan.walGiB,
      iops: plan.iops,
      throughput: plan.throughputMiBps,
    },
  };
}
