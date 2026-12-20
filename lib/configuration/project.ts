import { createHash } from 'node:crypto';
import { objectRefSchema } from '../releases/manifest.js';
import type { BufferPlan, Environment, Fleet, Network } from '../types.js';
import { validateSettings } from './resolve.js';
import { digest, hostname, identifier, type Settings } from './schema.js';

export type BrokerSeeds = NonNullable<Environment['brokerSeeds']>;
type FleetInventory = Pick<Fleet, 'amiId' | 'templateGeneration' | 'acceptedTemplate'>;
export type DeploymentInventory = Pick<
  Environment,
  'phase' | 'release' | 'bootstrap' | 'qualification' | 'functionAssetPath' | 'liveCi'
> & {
  host: FleetInventory;
  egress?: FleetInventory;
  network?: Extract<Network, { kind: 'import' }>;
  rollbackRevision: string | null;
  brokerSeeds?: BrokerSeeds | null;
  now?: number;
  maxSeedAgeMs?: number;
  // Populated by the independently authenticated inventory lookup on the live path.
  live?: {
    deploymentId: string;
    env: Environment['env'];
    approvedPolicies: readonly string[];
    keyBySecret: Readonly<Record<string, string | 'service-managed'>>;
    initialized: boolean;
    images: Readonly<
      Record<
        string,
        {
          rootDeviceName: string;
          rootGiB: number;
          architecture: 'x86_64';
          operatingSystem: 'ubuntu-24.04';
          region: string;
        }
      >
    >;
    mskCapability?: {
      region: string;
      kafkaVersion: string;
      brokerClass: string;
      availabilityZones: readonly string[];
      supportsTopicOperations: boolean;
      private: boolean;
    };
  };
};

export function verifyBrokerSeeds(
  seeds: BrokerSeeds,
  env: Environment['env'],
  now: number,
  maxAgeMs: number,
): void {
  const { clusterArn, region, hosts, observedAt } = seeds;
  const hash = createHash('sha256')
    .update(JSON.stringify({ clusterArn, region, hosts, observedAt }))
    .digest('hex');
  const age = now - Date.parse(observedAt);
  if (
    !Number.isFinite(now) ||
    !Number.isFinite(age) ||
    !Number.isFinite(maxAgeMs) ||
    maxAgeMs <= 0 ||
    age < 0 ||
    age > maxAgeMs ||
    region !== env.region ||
    !clusterArn.startsWith(`arn:aws:kafka:${region}:${env.account}:cluster/`) ||
    !/^arn:aws:kafka:[^:]+:\d+:cluster\/[a-zA-Z0-9-]+\/[a-zA-Z0-9-]+$/.test(clusterArn) ||
    hosts.length === 0 ||
    new Set(hosts).size !== hosts.length ||
    hosts.some((h) => !h.endsWith(':9098') || !hostname.safeParse(h.slice(0, -5)).success) ||
    seeds.sha256 !== hash
  )
    throw new Error('Invalid or expired brokerSeeds');
}

function networkFor(s: Settings, inventory: DeploymentInventory): Network {
  const spec = s.network;
  if (spec.kind === 'create') {
    if (inventory.network) throw new Error('Unexpected import network');
    return spec;
  }
  const supplied = inventory.network;
  if (!supplied || supplied.vpc.vpcId !== spec.vpcId) throw new Error('NETWORK_AZ_MISMATCH vpc');
  for (const key of ['app', 'broker'] as const) {
    const selected = supplied[key];
    if (
      Boolean(selected) !== Boolean(spec[key]) ||
      spec[key]?.some(
        (v, i) =>
          selected?.[i]?.subnetId !== v.subnetId ||
          selected[i]?.availabilityZone !== v.availabilityZone,
      )
    ) {
      throw new Error('NETWORK_AZ_MISMATCH ' + key);
    }
  }
  return supplied;
}

function fleetFor(
  fleet: Pick<Fleet, 'instanceType' | 'min' | 'desired' | 'max'>,
  facts: FleetInventory | undefined,
  phase: Environment['phase'],
): Fleet {
  if (
    !facts ||
    !/^ami-[a-f0-9]{17}$/.test(facts.amiId) ||
    !Number.isSafeInteger(facts.templateGeneration) ||
    facts.templateGeneration < 1
  )
    throw new Error('Invalid fleet inventory');
  const template = facts.acceptedTemplate;
  if (
    (phase === 'serving') !== Boolean(template) ||
    (template &&
      (!/^lt-[a-f0-9]{8,17}$/.test(template.id) ||
        !Number.isSafeInteger(template.version) ||
        template.version < 1))
  )
    throw new Error('Invalid acceptedTemplate');
  const { instanceType, min, desired, max } = fleet;
  return {
    instanceType,
    min,
    desired,
    max,
    architecture: 'amd64',
    amiId: facts.amiId,
    templateGeneration: facts.templateGeneration,
    acceptedTemplate: template,
  };
}

export function projectEnvironment(
  input: Settings,
  plan: { buffer: BufferPlan; qualified?: boolean },
  inventory: DeploymentInventory,
): Environment {
  const { live, phase, release, rollbackRevision, bootstrap, qualification, functionAssetPath } =
    inventory;
  const s = validateSettings(input, !!live);
  const { clickhouse, otlpUrl, otlpHeaders } = s.exporters;
  const { operations, sizing, listener, deploymentId, env, routes } = s;
  const { buffer } = plan;
  if (
    (phase === 'foundations') !== (release === null) ||
    (phase !== 'foundations' && !bootstrap) ||
    (qualification !== undefined && !objectRefSchema.safeParse(qualification).success) ||
    (bootstrap !== undefined && !objectRefSchema.safeParse(bootstrap).success) ||
    (release &&
      (!identifier.safeParse(release.revision).success ||
        release.manifestKey !== `releases/${release.revision}/manifest.json` ||
        !release.versionId ||
        release.versionId === 'null' ||
        !digest.safeParse(release.sha256).success)) ||
    (rollbackRevision !== null &&
      (!identifier.safeParse(rollbackRevision).success || phase !== 'serving'))
  ) {
    throw new Error('Invalid phase or immutable release binding');
  }
  if (live) {
    for (const f of [inventory.host, inventory.egress]) {
      if (!f) continue;
      const image = live.images[f.amiId];
      if (
        !image ||
        image.rootDeviceName !== '/dev/sda1' ||
        image.region !== env.region ||
        !Number.isSafeInteger(image.rootGiB) ||
        image.rootGiB < 1 ||
        image.rootGiB > 32 ||
        image.architecture !== 'x86_64' ||
        image.operatingSystem !== s.compute.operatingSystem
      ) {
        throw new Error('Unverified Ubuntu image or incompatible root disk');
      }
    }
    if (s.durability === 'msk') {
      const capability = live.mskCapability;
      if (
        !capability?.private ||
        !capability.supportsTopicOperations ||
        capability.region !== env.region ||
        capability.brokerClass !== s.msk.brokerClass ||
        capability.kafkaVersion !== s.msk.kafkaVersion ||
        new Set(capability.availabilityZones).size !== 3 ||
        capability.availabilityZones.some((zone) => !zone.startsWith(env.region))
      ) {
        throw new Error('Unverified MSK broker class, Kafka version or topic operations');
      }
    }
    const policies = [
      operations.alarmsRef,
      operations.costCeilingRef,
      sizing.measurementRef,
      clickhouse.schemaGuardRef,
      listener.trustBundleRef,
      ...routes.flatMap((r) => ('trustBundleRef' in r ? [r.trustBundleRef] : [])),
      ...(s.durability === 'ebs' ? [s.evidence.limitsRef, s.markerVerifier.viewsRef] : []),
    ];
    if (
      live.initialized !== (phase === 'serving') ||
      !plan.qualified ||
      live.deploymentId !== deploymentId ||
      env.account !== live.env.account ||
      env.region !== live.env.region ||
      policies.some((p) => !live.approvedPolicies.includes(p))
    ) {
      throw new Error('Live inventory or capacity policy mismatch');
    }
    const checkKey = (arn: string, key?: string) => {
      if (live.keyBySecret[arn] !== (key ?? 'service-managed'))
        throw new Error('KMS policy mismatch');
    };
    checkKey(listener.tlsSecretArn, listener.tlsKmsKeyArn);
    checkKey(clickhouse.secretArn, clickhouse.kmsKeyArn);
    if (otlpHeaders) checkKey(otlpHeaders.headersSecretArn, otlpHeaders.kmsKeyArn);
    if (s.durability === 'ebs') checkKey(s.markerVerifier.secretArn, s.markerVerifier.kmsKeyArn);
  }
  const common = {
    deploymentId,
    env,
    network: networkFor(s, inventory),
    routes,
    phase,
    release,
    ...(bootstrap && { bootstrap }),
    ...(qualification && { qualification }),
    ...(functionAssetPath && { functionAssetPath }),
    ...(inventory.liveCi && { liveCi: inventory.liveCi }),
    host: fleetFor(s.compute, inventory.host, phase),
    policy: {
      alarmsRef: operations.alarmsRef,
      costCeilingRef: operations.costCeilingRef,
      measurementRef: sizing.measurementRef,
      drainTimeoutSeconds: s.deployment.drainTimeoutSeconds,
      rollbackRevision,
    },
    artifactRetentionDays: operations.artifactRetentionDays,
    alarmTopicArn: operations.alarmTopicArn,
    listener: {
      fqdn: listener.fqdn,
      zoneId: listener.zoneId,
      allowedCidrs: listener.allowedCidrs,
      allowedSecurityGroupIds: listener.allowedSecurityGroupIds,
      tlsSecretArn: listener.tlsSecretArn,
      trustBundleRef: listener.trustBundleRef,
      ...(listener.tlsKmsKeyArn && { tlsKmsKeyArn: listener.tlsKmsKeyArn }),
    },
    clickhouse: { database: clickhouse.database, schemaVersion: clickhouse.schemaVersion },
    grants: {
      clickhouseSecretArn: clickhouse.secretArn,
      ...(clickhouse.kmsKeyArn && { clickhouseKmsKeyArn: clickhouse.kmsKeyArn }),
      ...(otlpUrl && {
        url: { parameterName: otlpUrl.endpointParameter, kmsKeyArn: otlpUrl.kmsKeyArn },
      }),
      ...(otlpHeaders && {
        headers: {
          secretArn: otlpHeaders.headersSecretArn,
          ...(otlpHeaders.kmsKeyArn && { kmsKeyArn: otlpHeaders.kmsKeyArn }),
        },
      }),
    },
  };
  if (s.durability === 'ebs' && buffer.durability === 'ebs') {
    if (
      inventory.egress ||
      inventory.brokerSeeds ||
      (buffer.reserveGiB !== undefined && buffer.reserveGiB !== s.wal.reserveGiB) ||
      buffer.maxWalGiB !== s.wal.maxGiB ||
      buffer.iops !== s.wal.iops ||
      buffer.throughputMiBps !== s.wal.throughputMiBps ||
      buffer.walGiB > buffer.maxWalGiB
    )
      throw new Error('EBS plan mismatch');
    const { secretArn, versionId, viewsRef, kmsKeyArn, httpsPort } = s.markerVerifier;
    return {
      ...common,
      buffer: { ...buffer, reserveGiB: s.wal.reserveGiB },
      evidence: s.evidence,
      markerVerifier: {
        secretArn,
        versionId,
        viewsRef,
        httpsPort,
        ...(kmsKeyArn && { kmsKeyArn }),
      },
    };
  }
  if (
    s.durability !== 'msk' ||
    buffer.durability !== 'msk' ||
    buffer.partitions !== s.msk.partitionsPerSignal ||
    buffer.brokers !== s.msk.brokers ||
    buffer.brokerClass !== s.msk.brokerClass ||
    buffer.kafkaVersion !== s.msk.kafkaVersion ||
    buffer.retentionMs !== s.msk.retentionHours * 3600000 ||
    buffer.maxBrokerGiB !== s.msk.maxBrokerGiB ||
    buffer.brokerGiB > buffer.maxBrokerGiB
  ) {
    throw new Error('MSK plan mismatch');
  }
  const brokerSeeds = inventory.brokerSeeds ?? null;
  if (brokerSeeds)
    verifyBrokerSeeds(brokerSeeds, env, inventory.now ?? NaN, inventory.maxSeedAgeMs ?? NaN);
  else if (phase !== 'foundations') throw new Error('Missing brokerSeeds');
  return { ...common, buffer, brokerSeeds, egress: fleetFor(s.egress, inventory.egress, phase) };
}
