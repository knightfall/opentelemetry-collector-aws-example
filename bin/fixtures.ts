import type { Environment } from '../lib/index.js';

/**
 * Synthetic foundations from docs/specifications/release-example.md.
 * These inputs allow offline composition only. No release has been registered.
 */
export function exampleEnvironment(durability: 'ebs' | 'msk' = 'ebs'): Environment {
  const env = { account: '111122223333', region: 'ap-southeast-2' };
  const arnScope = `${env.region}:${env.account}`;
  const secretPrefix = `arn:aws:secretsmanager:${arnScope}:secret:example`;
  const common = {
    deploymentId: 'example',
    env,
    phase: 'foundations',
    release: null,
    network: { kind: 'create', cidr: '10.70.0.0/16', nat: 'none' },
    listener: {
      fqdn: 'otlp.example.invalid',
      zoneId: 'Z000000000000EXAMPLE',
      allowedCidrs: ['10.50.0.0/16'],
      allowedSecurityGroupIds: [],
      tlsSecretArn: `${secretPrefix}/tls-AbCdEf`,
      trustBundleRef: 'private-ca-v1',
    },
    host: {
      amiId: 'ami-00000000000000000',
      architecture: 'amd64',
      instanceType: 'm7i.large',
      min: 3,
      desired: 3,
      max: 6,
      templateGeneration: 1,
      acceptedTemplate: null,
    },
    routes: [
      {
        role: 'main',
        destinationId: 'main-tenant-1',
        allowedHost: 'clickhouse.example.invalid',
        port: 9440,
        path: 'private',
        trust: 'system',
        allowedCidrs: ['10.60.0.0/24'],
        targetSecurityGroupIds: [],
      },
      {
        role: 'a',
        destinationId: 'a-tenant-1',
        allowedHost: 'url.example.invalid',
        port: 443,
        path: 'private',
        trustBundleRef: 'private-ca-v1',
        allowedCidrs: ['10.60.1.0/24'],
        targetSecurityGroupIds: [],
      },
      {
        role: 'b',
        destinationId: 'b-tenant-1',
        allowedHost: 'headers.example.invalid',
        port: 443,
        path: 'private',
        trustBundleRef: 'private-ca-v1',
        allowedCidrs: ['10.60.2.0/24'],
        targetSecurityGroupIds: [],
      },
    ],
    policy: {
      alarmsRef: 'alarm-policy-v1',
      costCeilingRef: 'cost-policy-v1',
      measurementRef: 'fixture-only',
      drainTimeoutSeconds: 900,
      rollbackRevision: null,
    },
    clickhouse: { database: 'otel', schemaVersion: 'ch-v1' },
    grants: {
      clickhouseSecretArn: `${secretPrefix}/ch-AbCdEf`,
      url: {
        parameterName: '/otel/example/otlp-url',
        kmsKeyArn: `arn:aws:kms:${arnScope}:key/12345678-1234-4123-8123-123456789abc`,
      },
      headers: { secretArn: `${secretPrefix}/b-AbCdEf` },
    },
    alarmTopicArn: `arn:aws:sns:${arnScope}:example-ops`,
    artifactRetentionDays: 90,
  } as const;

  if (durability === 'msk') {
    return {
      ...common,
      buffer: {
        durability,
        brokerGiB: 389,
        maxBrokerGiB: 1000,
        brokerClass: 'kafka.m7g.large',
        brokers: 3,
        kafkaVersion: '3.9.x.kraft',
        partitions: 12,
        retentionMs: 172_800_000,
      },
      egress: { ...common.host, instanceType: 'm7i.2xlarge', desired: 6, max: 9 },
      brokerSeeds: null,
    };
  }

  return {
    ...common,
    buffer: {
      durability,
      walGiB: 343,
      maxWalGiB: 700,
      queueBytesPerSignal: 36_238_786_560,
      iops: 3000,
      throughputMiBps: 125,
    },
    markerVerifier: {
      secretArn: `${secretPrefix}/marker-Ver1Fy`,
      versionId: '44444444-4444-4444-8444-444444444444',
      viewsRef: 'ch-v1-marker-views',
      httpsPort: 8443,
    },
    evidence: {
      apiId: 'abcde12345',
      stage: 'live',
      endpointId: null,
      host: `abcde12345.execute-api.${env.region}.amazonaws.com`,
      contractVersion: 'journal-v1',
      limitsRef: 'journal-measurements-v1',
    },
  };
}
