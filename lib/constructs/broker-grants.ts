import { names } from './names.js';
import { Fn } from 'aws-cdk-lib';
import { groupIds } from '../msk-groups.js';
import type { Grants } from './grants.js';
import type { Storage } from '../stacks/storage.js';

export function brokerAccess(
  grants: Grants,
  storage: Storage,
  kind: 'producer' | 'consumer' | 'observer' | 'initializer',
) {
  const { msk } = storage;
  if (!msk) throw new Error('Broker authority requires an MSK deployment');
  const cluster = msk.cluster.attrArn;
  const { prefix, arn } = names(grants.props);
  const groups = arn('kafka', 'group/' + prefix + '/' + Fn.select(2, Fn.split('/', cluster)));
  const { deploymentId, routes } = grants.props;
  grants.allow(
    [
      'kafka-cluster:Connect',
      ...(kind === 'initializer' ? [] : ['kafka-cluster:DescribeCluster']),
      ...(kind === 'producer' ? ['kafka-cluster:WriteDataIdempotently'] : []),
    ],
    [cluster],
  );
  grants.allow(
    [
      'kafka-cluster:DescribeTopic',
      ...(kind === 'producer'
        ? ['kafka-cluster:WriteData']
        : kind === 'observer'
          ? []
          : ['kafka-cluster:ReadData']),
    ],
    msk.topics.map((topic) => topic.attrTopicArn),
  );
  if (kind !== 'producer') {
    grants.allow(
      ['kafka-cluster:DescribeGroup', ...(kind === 'observer' ? [] : ['kafka-cluster:AlterGroup'])],
      groupIds(
        deploymentId,
        routes.map(({ role }) => role),
      ).map(({ group }) => groups + '/' + group),
    );
  }
}
