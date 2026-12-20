import { sanitized, scope, type LambdaIdentity } from './aws.js';
import { brokerIdentity, connect, readGroup, validateGroup } from './broker.js';

// A separate IAM session grants DescribeGroup/DescribeTopic only. No consumer is constructed.
export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'observeKafka');
    const group = validateGroup(s, event);
    const { cluster } = brokerIdentity(s);
    const admin = connect(s);
    try {
      return await readGroup(admin, s.id, cluster, group);
    } finally {
      await admin.close();
    }
  });
}
