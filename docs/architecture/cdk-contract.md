# CDK interface and synthesis fixtures

For T01, T03, T07–T10, T13, T20 and T42. The declarations below specify the **future** TypeScript surface. The fixtures describe selected properties. They are not an application or complete CloudFormation templates. Read only the heading linked from your task.

## Public API

Export the factory from `lib/index.ts`. Keep file loading and CDK context in `bin/example.ts`. The caller supplies a validated environment and exactly one network variant. Passing a VPC does not transfer ownership of its subnets, endpoints or routes. The deployment still owns its NLB, target groups, rules and private DNS record.

```typescript
import {
  App, Stack, Validations, Duration, aws_ec2 as ec2,
  aws_autoscaling as asg, aws_elasticloadbalancingv2 as elbv2,
  aws_msk as msk, aws_lambda as lambda
} from 'aws-cdk-lib'
import { AwsSolutionsChecks } from 'cdk-nag'
import type { Construct } from 'constructs'

type ThreeSubnets = readonly [ec2.ISubnet, ec2.ISubnet, ec2.ISubnet]
type Network =
  | { kind: 'create', cidr: string }
  | { kind: 'import', vpc: ec2.IVpc, app: ThreeSubnets, broker?: ThreeSubnets }

type BufferPlan =
  | { durability: 'ebs', walGiB: number, maxWalGiB: number,
      queueBytesPerSignal: number }
  | { durability: 'msk', brokerGiB: number, maxBrokerGiB: number,
      brokerClass: string, brokers: number, kafkaVersion: string,
      partitions: number, retentionMs: number }

type Environment = {
  deploymentId: string
  env: { account: string, region: string }
  network: Network
  buffer: BufferPlan
  listener: { fqdn: string, zoneId: string, allowedCidrs: readonly string[],
              tlsSecretArn: string }
  host: { amiId: string, instanceType: string, desired: number, max: number }
  release: { revision: string, manifestKey: string, versionId: string, sha256: string } | null
  grants: { clickhouseSecretArn: string, urlParameterName?: string,
            headersSecretArn?: string, decryptKeyArns: readonly string[] }
  alarmTopicArn: string
  artifactRetentionDays: number
}

type CollectorStacks = {
  networking: Stack, storage: Stack, permissions: Stack, collector: Stack,
  monitoring: Stack, automation: Stack
  outputs: { fqdn: string, grpcPort: 4317, httpPort: 4318,
             revisionParameter: string, dashboardName: string,
             deploymentAliasArn: string }
}

declare function createCollectorStacks(
  scope: Construct, id: string, props: Environment
): CollectorStacks

declare const resolved: Environment
const app = new App()
Validations.of(app).addPlugins(new AwsSolutionsChecks(app))
const example = createCollectorStacks(app, 'Example', resolved)
```

`Environment` is the normalized CDK projection. The [source measurements and exporter settings](../specifications/release-example.md) also feed the calculator and release renderer. The launch template consumes a pointer to the resulting manifest. Keep client endpoint values and credentials out of CDK outputs. The example app registers [CDK Nag](https://github.com/cdklabs/cdk-nag) once at app scope. For an existing app, make the app owner responsible for registering it once.

| Condition | Resolver response before synthesis |
| --- | --- |
| Import contains two subnets in the same AZ, missing broker subnets in MSK mode or a subnet from another VPC | `NETWORK_AZ_MISMATCH` with the offending selection |
| Ceiling below calculated capacity, unsupported broker release or missing measured workload | `CAPACITY_INVALID` with field and unit |
| Any optional destination selected but its grant not provisioned | `GRANT_REQUIRED` with the logical destination ID |
| Switch-only change with identical infrastructure | No replacement of VPC, NLB, stateful resource or ASG. Release controller owns the runtime change. |

## Stack bindings

Resolve the [stack order](stacks.md#public-composition) through explicit construct references. Keep the owning stack in the left column. In particular, avoid a cycle where a target group references its ASG while the ASG imports its target group.

| Owner | Concrete resources | Downstream binding |
| --- | --- | --- |
| Networking | `ec2.Vpc` or supplied `IVpc`, security groups, `NetworkLoadBalancer` and two empty `NetworkTargetGroup` objects | Return VPC, private subnet IDs grouped by AZ, security groups and target group ARNs. Collector uses `targetGroupArns`. |
| Storage | KMS, versioned S3, `otel-example-control` DynamoDB table with `pk` and `sk` strings, optional `msk.CfnCluster` with three `msk.CfnTopic` resources | Return object and key ARNs, table ARN and cluster ARN. Export broker addresses via cluster-specific discovery after readiness. No host-assumed role in the key definition. |
| Permissions | Role per authority, EC2 instance profiles and scoped identity policies | Grant data access here using Storage references. Use the regional account's service-linked role grant for encrypted Auto Scaling volumes. Avoid a Storage → Permissions reverse reference. |
| Collector | `ec2.CfnLaunchTemplate`, `asg.CfnAutoScalingGroup`, lifecycle hooks | Bind numbered template versions and predeclared role names. Publish group and template IDs. Group creation must not launch traffic before the handlers exist. |
| Monitoring | CloudWatch dashboard, log groups, named alarms and SNS topic binding | Import the approved notification topic by ARN or create it at the composition boundary before resolving props. Use stable resource names for automation metrics. |
| Automation | Durable function versions and `live` aliases, failure queues, EventBridge rules, Scheduler, pinned SSM documents | Consume earlier outputs. Scope each document and target. Use named hooks and event discovery, never a Collector stack dependency on the automation function. |

Keep the active pointer and other runtime ledger state out of recurring template writes. Before a CDK deployment, compare the recorded successful template and live group state. Block stale updates that would undo runtime promotion. Initial empty groups and steady-state groups are separate deployment phases. The release controller records the owned version and desired capacity during the transition.

## First deployment without a circular dependency

1. For an explicitly approved bootstrap only, resolve `release: null`. Deploy Networking, Storage and Permissions. Synthesize Collector with minimum and desired capacity zero. The input `host.desired` is the eventual steady-state target. No launch may fall back to an unversioned object.
2. Use the new bucket and control table to [publish r0041](../specifications/release-example.md#release-and-manifest) with no predecessor. Resolve the verified manifest reference and synthesize again. Deploy the remaining stacks with the groups still empty. Verify the hooks, launch template, alarms, document versions and controller aliases.
3. The controller checks that no active parameter or existing instances exist, creates the initial pointer under lock and reads it back. Then raise capacity and verify launch receipts and both target groups. Keep clients isolated until the [launch checks](../deployment/rollouts.md#prepare-the-first-deployment) pass. On failure keep the pending state, block traffic and reconcile the partial fleet. Never repeat the create as an overwrite.
4. Record actual template versions and steady-state capacity before the next infrastructure deployment. Reject a null release for an initialized environment. Later releases require predecessor checks and fleet convergence **before** pointer replacement.

## Network fixture

Place the NLB and ingress targets in three private application subnets, one per AZ. For an owned `10.70.0.0/16` fixture, allocate private application `/20`, isolated broker `/24` and public NAT `/24` subnets per AZ without overlap. The NLB remains internal even when public egress is configured. An imported VPC must already provide corresponding reachability. Reuse the operator's private hosted zone.

| Source → destination | Protocol and port | Constraint |
| --- | --- | --- |
| Allowed clients → NLB | TCP 4317 and 4318 | Server certificate matches private alias. No TLS offload at the NLB. |
| NLB security group → ingress group | TCP 4317, 4318 and 13134 | Only 13134 serves the readiness HTTP path. It has no client listener. |
| Local services → Collector | TCP 8888 and 13133 | Loopback metrics and liveness. Separate from readiness. |
| Local exporter → forwarding service | TCP 14318 and 14319 | A and B respectively. Restrict callers and bind loopback only. |
| Authorized writers → ClickHouse or OTLP | TCP 9440 or 443 in this fixture | Verified destination TLS. Use approved private routes or controlled outbound access. |
| MSK ingress and egress → brokers | TCP 9098 | Private IAM over TLS. Broker security group allows required inter-broker traffic. |
| Instance groups → AWS interface endpoints | TCP 443 | Private DNS, endpoint policies and allowed groups. Use an S3 gateway endpoint for assets. |

```typescript
const targetProperties = (port: 4317 | 4318, vpcId: string) => ({
  vpcId, port, protocol: 'TCP', targetType: 'instance',
  healthCheckProtocol: 'HTTP', healthCheckPort: '13134',
  healthCheckPath: '/readyz', healthCheckIntervalSeconds: 10,
  healthyThresholdCount: 3, unhealthyThresholdCount: 3,
  targetGroupAttributes: [
    { key: 'deregistration_delay.timeout_seconds', value: '180' },
    { key: 'deregistration_delay.connection_termination.enabled', value: 'true' }
  ]
} satisfies elbv2.CfnTargetGroupProps)
```

Each TCP listener forwards to its own target group. Enable cross-zone balancing. Probe the assigned host's private address, never the public client DNS name from the host. Verify both groups independently. Readiness requires a functioning local admission path. A dead upstream alone with usable buffering must not evict every host.

## Termination protection

Attach hooks when the ASG is created, before admitting the first instance. This property slice belongs to the ingress group. Use different names for the egress group so alarm and event matching remain unambiguous across fleets. No NLB group belongs to egress.

```typescript
const hookProperties = {
  lifecycleHookSpecificationList: [
    { lifecycleHookName: 'otel-example-launch',
      lifecycleTransition: 'autoscaling:EC2_INSTANCE_LAUNCHING',
      heartbeatTimeout: 300, defaultResult: 'ABANDON' },
    { lifecycleHookName: 'otel-example-terminate',
      lifecycleTransition: 'autoscaling:EC2_INSTANCE_TERMINATING',
      heartbeatTimeout: 300, defaultResult: 'ABANDON' }
  ],
  instanceLifecyclePolicy: { retentionTriggers: { terminateHookAbandon: 'retain' } }
} satisfies Pick<asg.CfnAutoScalingGroupProps,
  'lifecycleHookSpecificationList' | 'instanceLifecyclePolicy'>
```

A failed launch stays outside traffic. The [termination retention trigger](https://docs.aws.amazon.com/autoscaling/ec2/userguide/configure-instance-retention.html) applies to abandoned terminations. Preserve the EBS disk independently since abrupt loss bypasses graceful retirement.

## MSK topic fixture

Use private MSK Provisioned Standard, TLS between brokers and clients, SASL IAM, encryption at rest, explicit broker security groups and no public access. Resolve `BootstrapBrokerStringSaslIam` from `GetBootstrapBrokers` on the selected cluster and split the comma-separated result. Require a nonempty private seed list. Do not hardcode the sample addresses in the [Collector YAML](../specifications/rendered-configs.md).

```typescript
const topicProps = (
  clusterArn: string, signal: 'traces' | 'metrics' | 'logs'
) => ({
  clusterArn, topicName: 'example.' + signal,
  partitionCount: 12, replicationFactor: 3,
  configs: Buffer.from([
    'cleanup.policy=delete',
    'min.insync.replicas=2',
    'max.message.bytes=6291456',
    'retention.ms=172800000'
  ].join('\n'), 'utf8').toString('base64')
} satisfies msk.CfnTopicProps)
```

The example uses 12 partitions per signal and 48 hours of retention. Derive actual values from [measurements](../sizing/capacity.md#msk-envelope). Set broker `auto.create.topics.enable=false` and `unclean.leader.election.enable=false`. Check the cluster release and Region support [topic operations](https://docs.aws.amazon.com/msk/latest/developerguide/msk-topic-operations-information.html). Decode and compare [the effective topic properties](https://docs.aws.amazon.com/msk/latest/developerguide/describe-topic-cli.html) before opening ingress. Recheck the broker byte cap, message size, ISR and offset retention. A retention reduction can expire data and needs a migration review.

For the [MSK ingress example](../specifications/rendered-configs.md#msk-ingress), accept up to 4 MiB per OTLP request and configure the producer for 5 MiB. Use [MSK broker settings](https://docs.aws.amazon.com/msk/latest/developerguide/msk-configuration-properties.html) `message.max.bytes=6291456` and `replica.fetch.max.bytes=8388608`. The topic accepts 6 MiB batches and consumers use an 8 MiB fetch setting. Fetch settings are sizing inputs, not an admission limit. Test a near-limit request with incompressible payload and both route headers through replication and consumption. Reject oversize intake with an explicit error and no successful acknowledgement.

## Durable Lambda fixture

```typescript
const drainRuntime = {
  runtime: lambda.Runtime.NODEJS_24_X,
  timeout: Duration.seconds(45),
  durableConfig: {
    executionTimeout: Duration.hours(1),
    retentionPeriod: Duration.days(30)
  }
} satisfies Pick<lambda.FunctionProps, 'runtime' | 'timeout' | 'durableConfig'>
```

This [durable configuration](https://docs.aws.amazon.com/lambda/latest/dg/durable-getting-started-iac.html) separates a short invocation from the workflow envelope. Keep the 900-second drain deadline in durable state. Dispatch a command and poll it through bounded SDK steps rather than holding a Lambda invocation open. For an operation lasting hours, such as an EBS modification, use a separate bounded envelope and reconciliation. Configure a failure queue, scope checkpoint and execution-state permissions to the specific function, publish the version and target the alias. See the [operation protocol](../automation/protocol.md).

## Proof for a pull request

For each of the four combinations of network ownership and durability, inspect the synthesized resource graph and resolve the two listener targets. Assert the correct hook policy and join paths. Reject any default resource that changes the mode's data path. Verify CloudFormation dependencies with imported resources as well as newly created ones. Capture a failing fixture for a missing hook, unsafe egress, public listener or lost disk retention. Follow [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege) and retain live checks for V19.
