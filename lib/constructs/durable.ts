import { createHash } from 'node:crypto';
import { renderBootstrap } from './bootstrap.js';
import { objectRefSchema } from '../releases/manifest.js';
import { reviewedException } from '../compliance/index.js';
import { resolve } from 'node:path';
import {
  Duration,
  RemovalPolicy,
  aws_iam as iam,
  aws_lambda as lambda,
  type Stack,
} from 'aws-cdk-lib';
import { documents } from '../../scripts/ssm/documents.js';
import type { Collector } from '../stacks/collector.js';
import type { Workflow, Environment } from '../types.js';
import type { FleetBindings } from './fleet.js';
import { DISPOSITION_MEMORY_MIB, handlers, isWorkflow, type Handler } from './functions.js';
import { names } from './names.js';

export type AutomationBindings = FleetBindings & { fleets: Collector };
const hours: Record<Workflow, number> = {
  deployConfiguration: 72,
  refreshCollectors: 24,
  updateCollectors: 24,
  drainCollector: 1,
  expandWalVolume: 12,
  recoverWalVolume: 24,
};

function environment(
  props: Environment,
  bindings: AutomationBindings,
  handler: Handler,
  dispositionHost?: string,
) {
  const { network, store, access, fleets } = bindings;
  const { role } = names(props);
  const vars: Record<string, string> = {
    DEPLOYMENT_ID: props.deploymentId,
    MODE: props.buffer.durability,
  };
  const main = props.routes.find((route) => route.role === 'main');
  if (!main) throw new Error('Missing main destination policy');
  const inventory = handler === 'configureInventory';
  const controller =
    isWorkflow(handler) || ['reconciler', 'hook', 'retention-watchdog'].includes(handler);
  if (!['verifyMarkers', 'readJournal', 'observeKafka'].includes(handler)) {
    vars.CONTROL_TABLE = store.control.ref;
  }
  if (handler === 'approveRelease' || handler === 'registerRelease') {
    vars.APPROVAL_BUCKET = store.artifacts.ref;
    vars.APPROVAL_PREFIX = 'approvals/';
  }
  if (controller || inventory || ['registerRelease', 'approveRelease'].includes(handler))
    vars.ARTIFACT_BUCKET = store.artifacts.ref;
  if (inventory || controller || handler === 'dispatchDeployment') {
    vars.INGRESS_ASG = fleets.ingress.group.ref;
    if (fleets.egress) vars.EGRESS_ASG = fleets.egress.group.ref;
    vars.TARGET_GROUP_ARNS = network.targets.map((target) => target.ref).join(',');
    if (!inventory) vars.ALARM_TOPIC_ARN = props.alarmTopicArn;
  }
  if (inventory) {
    if (props.qualification) {
      const ref = objectRefSchema.safeParse(props.qualification);
      if (
        !ref.success ||
        !ref.data.key.startsWith('approvals/qualification/') ||
        ref.data.key.endsWith('/')
      )
        throw new Error('Expected exact, independently approved qualification reference');
      vars.QUALIFICATION_REF = JSON.stringify(ref.data);
    }
    const projection = ({
      min,
      desired,
      max,
      templateGeneration,
      amiId,
      instanceType,
      acceptedTemplate,
    }: Environment['host']) => ({
      min,
      desired,
      max,
      templateGeneration,
      amiId,
      instanceType,
      acceptedTemplate,
    });
    vars.VOLUME_KEY_ARN = store.keys.volume.attrArn;
    vars.FLEET_PLAN = JSON.stringify({
      ingress: projection(props.host),
      ...(props.egress ? { egress: projection(props.egress) } : {}),
    });
    if (props.bootstrap) {
      // Bind inventory discovery to the exact reviewed user data for each role.
      const digest = (role: Parameters<typeof renderBootstrap>[0]['role']) =>
        createHash('sha256')
          .update(
            renderBootstrap({
              ...props.bootstrap!,
              role,
              deploymentId: props.deploymentId,
              bucket: names(props).bucket,
              region: props.env.region,
            }),
          )
          .digest('hex');
      vars.BOOTSTRAP_DIGESTS = JSON.stringify(
        props.egress
          ? { ingress: digest('msk-ingress'), egress: digest('msk-egress') }
          : { ingress: digest('ebs-ingress'), replay: digest('wal-replay') },
      );
    }
    vars.BUFFER_PLAN = JSON.stringify(props.buffer);
    vars.POLICY = JSON.stringify(props.policy);
    vars.INGRESS_TEMPLATE_ID = fleets.ingress.template.ref;
    if (fleets.egress) vars.EGRESS_TEMPLATE_ID = fleets.egress.template.ref;
    vars.APP_SUBNETS = network.app.map((subnet) => subnet.subnetId).join(',');
    vars.DEPLOYMENT_PHASE = props.phase;
    vars.LISTENER_FQDN = props.listener.fqdn;
    vars.TRUST_BUNDLE_REF = props.listener.trustBundleRef;
    const secondaryGroup = props.egress ? network.groups.egress : network.groups.replay;
    if (!secondaryGroup) throw new Error('Missing secondary host boundary');
    vars.INGRESS_GROUP_ID = network.groups.ingress.securityGroupId;
    vars.SECONDARY_GROUP_ID = secondaryGroup.securityGroupId;
    vars.INGRESS_PROFILE_ARN = access.ingress.profile.attrArn;
    vars.SECONDARY_PROFILE_ARN = access.secondary.profile.attrArn;
  }
  if (isWorkflow(handler) || handler === 'reconciler') {
    vars.SSM_DOCUMENTS = JSON.stringify(
      Object.fromEntries(
        Object.entries(documents(props.deploymentId)).map(([verb, { name, sha256 }]) => [
          verb,
          { name, sha256 },
        ]),
      ),
    );
  }
  if (handler === 'hook') vars.HOOK_KEY_ARN = store.keys.hook.attrArn;
  if (props.markerVerifier && handler === 'verifyMarkers') {
    vars.MARKER_SECRET_ARN = props.markerVerifier.secretArn;
    vars.MARKER_SECRET_VERSION = props.markerVerifier.versionId;
    vars.MARKER_VIEWS = props.markerVerifier.viewsRef;
    vars.CLICKHOUSE_HOST = main.allowedHost;
    vars.CLICKHOUSE_DATABASE = props.clickhouse.database;
    vars.CLICKHOUSE_PORT = String(props.markerVerifier.httpsPort);
  }
  if (props.evidence && (handler === 'readJournal' || inventory)) {
    vars.JOURNAL_HOST = props.evidence.host;
    vars.JOURNAL_STAGE = props.evidence.stage;
  }
  if (fleets.recovery && props.buffer.durability === 'ebs') {
    if (controller) {
      vars.WAL_KEY_ARN = store.keys.volume.attrArn;
      vars.MAX_WAL_GIB = String(props.buffer.maxWalGiB);
    }
    if (inventory || handler === 'recoverWalVolume') {
      vars.RECOVERY_TEMPLATE_ID = fleets.recovery.ref;
    }
    if (handler === 'recoverWalVolume') {
      const zones = network.app.map((subnet) => [subnet.availabilityZone, subnet.subnetId]);
      // Fn::GetAZs values are tokens and cannot be object keys in CDK's toJsonString.
      vars.RECOVERY_SUBNETS =
        '{' + zones.map(([zone, subnet]) => `"${zone}":"${subnet}"`).join(',') + '}';
      if (!network.groups.replay) throw new Error('Missing recovery security group');
      vars.RECOVERY_GROUP_ID = network.groups.replay.securityGroupId;
      vars.RECOVERY_PROFILE_ARN = access.secondary.profile.attrArn;
      vars.ARTIFACT_KEY_ARN = store.keys.artifacts.attrArn;
      vars.REPLACEMENT_ROLE_ARN = role('replacement');
      vars.SNAPSHOT_RETENTION_DAYS = String(props.artifactRetentionDays);
    }
    if (handler === 'recoverWalVolume' || handler === 'refreshCollectors')
      vars.ENROLLMENT_ROLE_ARN = role('enrollment');
  }
  if (store.msk) {
    if (inventory || handler === 'initializeOffsets' || handler === 'observeKafka') {
      vars.MSK_DESTINATIONS = JSON.stringify(
        Object.fromEntries(props.routes.map(({ role, destinationId }) => [role, destinationId])),
      );
    }
    if (
      inventory ||
      ['reconciler', 'observeKafka', 'initializeOffsets', 'dispositions'].includes(handler)
    ) {
      vars.CLUSTER_ARN = store.msk.cluster.attrArn;
      if (props.brokerSeeds) vars.BROKER_SEEDS = props.brokerSeeds.hosts.join(',');
      if (!inventory) {
        vars.DISPOSITION_TABLE = store.msk.dispositions.ref;
        vars.EGRESS_ROLE_ID = access.secondary.role.attrRoleId;
      }
    }
    if (handler === 'initializeOffsets') vars.INITIALIZER_ROLE_ARN = role('offsetSession');
    if (inventory && dispositionHost) {
      vars.DISPOSITION_HOST = dispositionHost;
      vars.DISPOSITION_STAGE = 'live';
      vars.INGRESS_BROKER_ROLE_ARN = role('ingressBroker');
      vars.EGRESS_BROKER_ROLE_ARN = role('egressBroker');
    }
  }
  return vars;
}

export function installHandlers(
  scope: Stack,
  props: Environment,
  bindings: AutomationBindings,
  dispositionHost?: string,
) {
  const { network, access } = bindings;
  const { prefix } = names(props);
  const code = lambda.Code.fromAsset(resolve(props.functionAssetPath ?? 'dist/lambda'));
  const aliases = new Map<Handler, lambda.Alias>();
  const privateGroups = {
    verifyMarkers: network.groups.marker,
    readJournal: network.groups.reader,
    observeKafka: network.groups.observer,
    initializeOffsets: network.groups.initializer,
  };
  for (const id of handlers(props)) {
    const group = Object.entries(privateGroups).find(([entry]) => entry === id)?.[1];
    // Permissions owns every identity policy, including VPC and execution state access.
    const role = iam.Role.fromRoleArn(scope, id + 'Identity', access.execution(id).attrArn, {
      mutable: false,
    });
    const fn = new lambda.Function(scope, id, {
      functionName: prefix + '-' + id,
      code,
      handler: id + '.handler',
      role,
      runtime: lambda.Runtime.NODEJS_24_X,
      timeout: Duration.seconds(id === 'registerRelease' ? 300 : 120),
      memorySize:
        id === 'registerRelease' ? 1024 : id === 'dispositions' ? DISPOSITION_MEMORY_MIB : 512,
      currentVersionOptions: { removalPolicy: RemovalPolicy.RETAIN },
      environment: environment(props, bindings, id, dispositionHost),
      loggingFormat: lambda.LoggingFormat.JSON,
      applicationLogLevelV2: lambda.ApplicationLogLevel.ERROR,
      ...(group
        ? { vpc: network.vpc, vpcSubnets: { subnets: network.app }, securityGroups: [group] }
        : {}),
      ...(isWorkflow(id)
        ? {
            durableConfig: {
              executionTimeout: Duration.hours(hours[id]),
              retentionPeriod: Duration.days(30),
            },
          }
        : {}),
    });
    const resource = fn.node.defaultChild;
    if (!(resource instanceof lambda.CfnFunction) || resource.runtime !== 'nodejs24.x')
      throw new Error('Runtime differs from the pinned Lambda contract');
    reviewedException(
      resource,
      'L1',
      'T42 pins the qualified Node.js 24 handler and durable SDK while the CDK runtime catalog includes a newer major.',
      'Verify the pinned runtime and version in synthesis. Requalify node and durable replay together before a major upgrade.',
    );
    const alias = fn.addAlias('live');
    alias.applyRemovalPolicy(RemovalPolicy.RETAIN);
    aliases.set(id, alias);
  }
  function alias(id: Handler) {
    const selected = aliases.get(id);
    if (!selected) throw new Error('Missing handler binding');
    return selected;
  }
  return alias;
}

export type AliasLookup = ReturnType<typeof installHandlers>;
