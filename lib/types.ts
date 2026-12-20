import type { Stack, aws_ec2 as ec2 } from 'aws-cdk-lib';

// The caller supplies resolved, non-secret settings. See docs/architecture/cdk-contract.md.
export type ThreeSubnets = readonly [ec2.ISubnet, ec2.ISubnet, ec2.ISubnet];
export type Network =
  | { kind: 'create'; cidr: string; nat: 'none' | 'per-az' }
  | { kind: 'import'; vpc: ec2.IVpc; app: ThreeSubnets; broker?: ThreeSubnets };

export type BufferPlan =
  | {
      durability: 'ebs';
      walGiB: number;
      maxWalGiB: number;
      reserveGiB?: number;
      queueBytesPerSignal: number;
      iops: number;
      throughputMiBps: number;
    }
  | {
      durability: 'msk';
      brokerGiB: number;
      maxBrokerGiB: number;
      brokerClass: string;
      brokers: number;
      kafkaVersion: string;
      partitions: number;
      retentionMs: number;
    };

export type Fleet = {
  amiId: string;
  architecture: 'amd64';
  instanceType: string;
  min: number;
  desired: number;
  max: number;
  templateGeneration: number;
  acceptedTemplate: { id: string; version: number } | null;
};
export type Workflow =
  | 'deployConfiguration'
  | 'refreshCollectors'
  | 'updateCollectors'
  | 'drainCollector'
  | 'expandWalVolume'
  | 'recoverWalVolume';
export type Environment = {
  deploymentId: string;
  /** Versioned host bootstrap artifact required before the first instance can launch. */
  bootstrap?: { key: string; versionId: string; sha256: string };
  /** Optional immutable qualification reference. It cannot override a disqualified build. */
  qualification?: { key: string; versionId: string; sha256: string };
  /** Local path to the bundled, immutable Lambda assets, for embedded CDK applications. */
  functionAssetPath?: string;
  /** Optional, separately approved GitHub environment restricted to sandbox qualification. */
  liveCi?: { providerArn: string; repository: string; environment: string };
  env: { account: string; region: string };
  network: Network;
  listener: {
    fqdn: string;
    zoneId: string;
    allowedCidrs: readonly string[];
    allowedSecurityGroupIds: readonly string[];
    tlsSecretArn: string;
    tlsKmsKeyArn?: string;
    trustBundleRef: string;
  };
  host: Fleet;
  routes: readonly ({
    role: 'main' | 'a' | 'b';
    destinationId: string;
    allowedHost: string;
    port: number;
    path: 'private' | 'filtered-egress';
    allowedCidrs: readonly string[];
    targetSecurityGroupIds: readonly string[];
  } & ({ trust: 'system'; trustBundleRef?: never } | { trust?: never; trustBundleRef: string }))[];
  policy: {
    alarmsRef: string;
    costCeilingRef: string;
    measurementRef: string;
    drainTimeoutSeconds: number;
    rollbackRevision: string | null;
  };
  release: { revision: string; manifestKey: string; versionId: string; sha256: string } | null;
  clickhouse: { database: string; schemaVersion: string };
  grants: {
    clickhouseSecretArn: string;
    clickhouseKmsKeyArn?: string;
    url?: { parameterName: string; kmsKeyArn: string };
    headers?: { secretArn: string; kmsKeyArn?: string };
  };
  alarmTopicArn: string;
  artifactRetentionDays: number;
  phase: 'foundations' | 'empty' | 'serving';
} & (
  | {
      buffer: Extract<BufferPlan, { durability: 'ebs' }>;
      egress?: never;
      brokerSeeds?: never;
      markerVerifier: {
        secretArn: string;
        versionId: string;
        kmsKeyArn?: string;
        viewsRef: string;
        httpsPort: 8443;
      };
      evidence: {
        apiId: string;
        stage: string;
        endpointId: string | null;
        host: string;
        contractVersion: string;
        limitsRef: string;
      };
    }
  | {
      buffer: Extract<BufferPlan, { durability: 'msk' }>;
      egress: Fleet;
      markerVerifier?: never;
      evidence?: never;
      brokerSeeds: {
        clusterArn: string;
        region: string;
        hosts: readonly string[];
        observedAt: string;
        sha256: string;
      } | null;
    }
);

export type CollectorStacks = {
  networking: Stack;
  storage: Stack;
  permissions: Stack;
  collector: Stack;
  monitoring: Stack;
  automation: Stack;
  outputs: {
    fqdn: string;
    grpcPort: 4317;
    httpPort: 4318;
    revisionParameter: string;
    registrationAliasArn: string;
    dashboardName: string;
    deploymentAliasArn: string;
    deploymentId: string;
    trustBundleRef: string;
    dashboardUrl: string;
    workflowAliases: Partial<Record<Workflow, string>>;
  };
};
