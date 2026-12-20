import { z } from 'zod';
import { MAX_MSK_GROUP_MEMBERS, MAX_MSK_PARTITIONS } from '../msk-groups.js';

export const identifier = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,126}$/);
export const deploymentId = z.string().regex(/^[a-z][a-z0-9-]{0,30}$/);
export const digest = z.string().regex(/^[0-9a-f]{64}$/);
export const secretVersion = z.string().regex(/^[A-Za-z0-9-]{32,64}$/);
export const secretArn = z
  .string()
  .regex(/^arn:aws:secretsmanager:[a-z0-9-]+:\d{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}$/);
export const parameterName = z.string().regex(/^\/(?:[a-zA-Z0-9_.-]+\/)*[a-zA-Z0-9_.-]+$/);
export const hostname = z
  .string()
  .max(253)
  .regex(/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?$/);
const key = z
  .string()
  .regex(/^arn:aws:kms:[a-z0-9-]+:\d{12}:key\/(?:mrk-[a-f0-9]{32}|[a-f0-9-]{36})$/);
const pos = z.number().positive();
const integer = z.int().positive();
const fraction = pos.lt(1);
const groups = z.array(z.string().regex(/^sg-(?:[0-9a-f]{8}|[0-9a-f]{17})$/));
const cidr = z.cidrv4().refine((s) => !s.endsWith('/0'));
const fleet = {
  instanceType: z.string().regex(/^[a-z][a-z0-9-]+\.[a-z0-9]+$/),
  min: z.int().min(3),
  desired: integer,
  max: integer,
};
const selection = z.strictObject({
  subnetId: z.string().regex(/^subnet-[a-f0-9]{8,17}$/),
  availabilityZone: z.string().regex(/^[a-z]+-[a-z-]+-\d[a-z]$/),
});
const subnets = z.tuple([selection, selection, selection]);
const network = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('create'), cidr, nat: z.enum(['none', 'per-az']) }),
  z.strictObject({
    kind: z.literal('import'),
    vpcId: z.string().regex(/^vpc-[a-f0-9]{8,17}$/),
    app: subnets,
    broker: subnets.optional(),
  }),
]);
const route = {
  role: z.enum(['main', 'a', 'b']),
  destinationId: identifier,
  allowedHost: hostname,
  port: integer.max(65535),
  path: z.enum(['private', 'filtered-egress']),
  allowedCidrs: z.array(cidr),
  targetSecurityGroupIds: groups,
};

const base = {
  schemaVersion: z.literal(1),
  deploymentId,
  env: z.strictObject({
    account: z.string().regex(/^\d{12}$/),
    region: z.string().regex(/^[a-z]+-[a-z-]+-\d$/),
  }),
  network,
  listener: z.strictObject({
    fqdn: hostname,
    zoneId: z.string().regex(/^Z[A-Z0-9]+$/),
    allowedCidrs: z.array(cidr),
    allowedSecurityGroupIds: groups,
    trustBundleRef: identifier,
    tlsSecretArn: secretArn,
    tlsSecretVersionId: secretVersion,
    tlsKmsKeyArn: key.optional(),
  }),
  compute: z.strictObject({
    operatingSystem: z.literal('ubuntu-24.04'),
    architecture: z.literal('amd64'),
    availabilityZones: z.literal(3),
    ...fleet,
  }),
  deployment: z.strictObject({
    strategy: z.enum(['instance-refresh', 'ssm']),
    drainTimeoutSeconds: integer.max(900),
    onDrainTimeout: z.literal('pause-and-preserve'),
  }),
  sizing: z.strictObject({
    requireMeasuredThroughput: z.literal(true),
    outageHours: pos.min(24),
    measuredInputBytesPerSecond: pos,
    measuredDeliveryBytesPerSecondPerSink: pos,
    signalWeights: z.strictObject({ traces: pos, metrics: pos, logs: pos }),
    destinationEncodingFactors: z.strictObject({ main: pos, a: pos.optional(), b: pos.optional() }),
    busiestSurvivingHostShare: pos.max(1),
    measurementRef: identifier,
  }),
  exporters: z.strictObject({
    clickhouse: z.strictObject({
      enabled: z.literal(true),
      destinationId: identifier,
      endpoint: z.string().regex(/^tcp:\/\/[a-z0-9.-]+:9440$/),
      database: z.string().regex(/^[a-zA-Z_][a-zA-Z0-9_]{0,62}$/),
      schemaVersion: identifier,
      schemaGuardRef: identifier,
      secretArn,
      secretVersionId: secretVersion,
      kmsKeyArn: key.optional(),
    }),
    otlpUrl: z
      .strictObject({
        enabled: z.boolean().default(false),
        destinationId: identifier,
        endpointParameter: parameterName,
        parameterVersion: integer,
        kmsKeyArn: key,
      })
      .optional(),
    otlpHeaders: z
      .strictObject({
        enabled: z.boolean().default(false),
        destinationId: identifier,
        endpoint: z
          .string()
          .regex(/^https:\/\/[a-z0-9.-]+(?::[1-9][0-9]{0,4})?(?:\/[a-zA-Z0-9._~-]*)*$/),
        headersSecretArn: secretArn,
        headersSecretVersionId: secretVersion,
        kmsKeyArn: key.optional(),
      })
      .optional(),
  }),
  routes: z
    .array(
      z.union([
        z.strictObject({ ...route, trust: z.literal('system') }),
        z.strictObject({ ...route, trustBundleRef: identifier }),
      ]),
    )
    .min(1)
    .max(3),
  operations: z.strictObject({
    alarmsRef: identifier,
    costCeilingRef: identifier,
    alarmTopicArn: z.string().regex(/^arn:aws:sns:[a-z0-9-]+:\d{12}:[a-zA-Z0-9_-]+$/),
    artifactRetentionDays: integer,
  }),
};

export const configurationSchema = z.discriminatedUnion('durability', [
  z.strictObject({
    ...base,
    durability: z.literal('ebs'),
    wal: z.strictObject({
      iops: integer.min(3000),
      throughputMiBps: integer.min(125),
      physicalMultiplier: pos.min(1),
      reserveGiB: z.number().nonnegative(),
      initialUtilizationTarget: fraction,
      queueHeadroomFactor: pos.min(1),
      maxGiB: integer,
    }),
    evidence: z.strictObject({
      apiId: z.string().regex(/^[a-z0-9]{10}$/),
      stage: identifier,
      endpointId: z
        .string()
        .regex(/^vpce-[a-f0-9]{8,17}$/)
        .nullable(),
      host: hostname,
      contractVersion: identifier,
      limitsRef: identifier,
    }),
    markerVerifier: z.strictObject({
      viewsRef: identifier,
      httpsPort: z.literal(8443),
      secretArn,
      versionId: secretVersion,
      kmsKeyArn: key.optional(),
    }),
  }),
  z.strictObject({
    ...base,
    durability: z.literal('msk'),
    egress: z.strictObject({ ...fleet, max: integer.max(MAX_MSK_GROUP_MEMBERS) }),
    msk: z.strictObject({
      brokerClass: z.string().regex(/^kafka\.[a-z0-9]+\.[a-z0-9]+$/),
      kafkaVersion: identifier,
      brokers: integer.multipleOf(3),
      partitionsPerSignal: integer.max(MAX_MSK_PARTITIONS),
      retentionHours: integer,
      brokerInputBytesPerSecond: pos,
      storageMultiplier: pos.min(1),
      brokerSkew: pos.min(1),
      targetOccupancy: fraction,
      maxBrokerGiB: integer,
    }),
  }),
]);

export type Settings = z.infer<typeof configurationSchema>;
export type Role = Settings['routes'][number]['role'];
export const signals = ['traces', 'metrics', 'logs'] as const;
export type Signal = (typeof signals)[number];
export function configurationJsonSchema() {
  return z.toJSONSchema(configurationSchema, { io: 'input' });
}

// Error messages contain only known field paths. Parser errors often echo private YAML fragments.
export function validate<T>(schema: z.ZodType<T>, value: unknown, field: string): T {
  const result = schema.safeParse(value);
  if (!result.success) {
    const path = result.error.issues[0]?.path.map(String).join('.');
    throw new Error(`Invalid ${field}${path ? '.' + path : ''}`);
  }
  return result.data;
}
