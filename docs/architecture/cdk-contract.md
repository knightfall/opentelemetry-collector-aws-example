# CDK interface and synthesis fixtures

For T01, T03, T07–T10, T13, T20 and T42. The declarations below specify the **future** TypeScript surface. The fixtures describe selected properties. They are not an application or complete CloudFormation templates. Read only the heading linked from your task.

## Public API

Export the factory from `lib/index.ts`. Keep file loading and CDK context in `bin/example.ts`. The caller supplies a validated environment and exactly one network variant. Passing a VPC does not transfer ownership of its subnets, endpoints or routes. The deployment still owns its NLB, target groups, rules and private DNS record.

```typescript
import {
  App, Stack, Validations, Duration, RemovalPolicy, aws_ec2 as ec2,
  aws_autoscaling as asg, aws_elasticloadbalancingv2 as elbv2,
  aws_msk as msk, aws_lambda as lambda
} from 'aws-cdk-lib'
import { AwsSolutionsChecks } from 'cdk-nag'
import type { Construct } from 'constructs'

type ThreeSubnets = readonly [ec2.ISubnet, ec2.ISubnet, ec2.ISubnet]
type Network =
  | { kind: 'create', cidr: string, nat: 'none' | 'per-az' }
  | { kind: 'import', vpc: ec2.IVpc, app: ThreeSubnets, broker?: ThreeSubnets }

type BufferPlan =
  | { durability: 'ebs', walGiB: number, maxWalGiB: number,
      queueBytesPerSignal: number, iops: number, throughputMiBps: number }
  | { durability: 'msk', brokerGiB: number, maxBrokerGiB: number,
      brokerClass: string, brokers: number, kafkaVersion: string,
      partitions: number, retentionMs: number }

type Fleet = {
  amiId: string, architecture: 'amd64', instanceType: string, min: number, desired: number, max: number
  acceptedTemplate: { id: string, version: number } | null
}
type Workflow = 'deployConfiguration' | 'refreshCollectors' | 'updateCollectors'
  | 'drainCollector' | 'expandWalVolume' | 'recoverWalVolume'
type Environment = {
  deploymentId: string
  env: { account: string, region: string }
  network: Network
  listener: { fqdn: string, zoneId: string, allowedCidrs: readonly string[],
              allowedSecurityGroupIds: readonly string[], tlsSecretArn: string, trustBundleRef: string }
  host: Fleet
  routes: readonly { destinationId: string, allowedHost: string, port: number,
                     path: 'private' | 'filtered-egress', trustBundleRef: string,
                     allowedCidrs: readonly string[], targetSecurityGroupIds: readonly string[] }[]
  policy: { alarmsRef: string, costCeilingRef: string, measurementRef: string,
            drainTimeoutSeconds: number, rollbackRevision: string | null }
  release: { revision: string, manifestKey: string, versionId: string, sha256: string } | null
  grants: { clickhouseSecretArn: string, urlParameterName?: string,
            headersSecretArn?: string, decryptKeyArns: readonly string[] }
  alarmTopicArn: string
  artifactRetentionDays: number
  phase: 'foundations' | 'empty' | 'serving'
} & (
  | { buffer: Extract<BufferPlan, { durability: 'ebs' }>, egress?: never }
  | { buffer: Extract<BufferPlan, { durability: 'msk' }>, egress: Fleet }
)

type CollectorStacks = {
  networking: Stack, storage: Stack, permissions: Stack, collector: Stack,
  monitoring: Stack, automation: Stack
  outputs: { fqdn: string, grpcPort: 4317, httpPort: 4318,
             revisionParameter: string, dashboardName: string,
             deploymentAliasArn: string, deploymentId: string, trustBundleRef: string,
             dashboardUrl: string, workflowAliases: Partial<Record<Workflow, string>> }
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

### Resolve each fleet independently

`host` always means ingress. Only MSK accepts `egress`. Validate each steady-state triple as `3 ≤ min ≤ desired < max` with enough zone-local headroom for one failure plus configured maintenance. Check the measured requirement before every operation, including an SSM decrement. If desired equals minimum, add verified temporary surge first. Capacity fields are targets. For `foundations` and `empty` render actual ASG minimum and desired as zero. `foundations` alone allows a null release, `empty` requires the verified candidate, and `serving` requires the accepted template ID and positive version of every live fleet. Never pass `$Latest`. An already initialized group cannot return to either bootstrap phase.

Resolve the policy references to approved, immutable values before synthesis. Compare projected resource cost, including recovery headroom, with the declared ceiling. Reject a missing policy. Validate private or filtered routes for every pre-authorized logical destination, including currently disabled grants. Keep credential-bearing URLs out of this projection. Accept only independently declared nonsecret DNS and port allowlists. Reject a DNS name that contains authentication material. Require at least one approved CIDR or security group at each boundary. For filtered egress select a reviewed DNS-aware gateway or proxy path. Provision NAT per AZ only on explicit request for public egress, and reject incompatible `nat: none` routes. Resolve each versioned trust reference to a verified CA bundle for that listener or upstream. Do not infer a route from producer-supplied metadata. Populate every applicable workflow alias. Require all four common aliases and the two WAL aliases in EBS only. `deploymentAliasArn` is the `deployConfiguration` alias. Provide the nonsecret trust bundle reference and dashboard URL. Restrict operational outputs to authorized readers.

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

Keep the active pointer and other runtime ledger state out of recurring template writes. Before a CDK deployment, compare the recorded successful template and live group state. Never bind a live ASG to `attrLatestVersionNumber`. Synthesize the previously accepted numeric version while publishing a candidate, allow the controller alone to advance the group and reconcile the next template to the observed accepted version before other changes. Omit steady-state `DesiredCapacity` writes once runtime scaling owns the group. Validate the phase transition with a change set, keeping minimum zero until the controller completes initialization. Block stale updates that would undo runtime promotion. Initial empty groups and steady-state groups are separate deployment phases. The release controller records the owned version and desired capacity during the transition.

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
| Instance groups → AWS interface endpoints | TCP 443 | Private DNS, endpoint policies and allowed groups for SSM, messaging, secret resolution, monitoring and required regional services. |
| Private application route tables → S3 and DynamoDB gateway endpoints | TCP 443 | Allow deployment assets and strongly consistent control reads using regional prefix lists and scoped policies. Check every AZ, including imported subnets. |
| Automation initializer → private brokers | TCP 9098 | Dedicated security group, TLS and a one-time scoped offset session. No shared observer role. |
| Automation observer → private brokers | TCP 9098 | TLS and read-only membership, topic and offset probes. Permit the observer's group separately. |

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

## Recovery and observation resources

**EBS only.** Collector owns a numbered recovery launch template with encrypted disposable root, reserved service IDs and SSM bootstrap. Networking provides an isolated recovery security group, one private application subnet per AZ, no inbound client path, no target groups and no scaling group. Keep zero recovery instances by default. Recovery automation launches one On-Demand instance in the source AZ via `RunInstances` with a deterministic client token per authorized attempt. Pin template, profile, subnet and group, tag the instance at creation, verify identity and wait for SSM readiness. Track the instance before attaching a verified same-AZ clone. Require [exclusive replay](../specifications/durability.md#recovery-ownership), clean stop, unmount and confirmed detachment before terminating the tagged replay host. Expiry alerts never authorize disposal of unresolved storage. No live ASG host shares these termination permissions.

**MSK only.** Automation owns a private read-only observer Lambda, separate from the durable orchestration functions. Put its ENIs in the three application subnets with an observer security group, VPC execution permissions, private DNS and TCP 9098 to the broker group. A pinned IAM-authenticated Kafka admin client queries membership, per-partition commits and start/end offsets. Grant `kafka-cluster:Connect` and `DescribeCluster` on the selected cluster, `DescribeTopic` on these signal topics and `DescribeGroup` on the approved groups. Provide regional bootstrap discovery through a private API path or the verified seed list produced during Storage readiness. Limit Lambda invocation to the controller. Persist evidence under the controller role. A missing response blocks the transition. Test both presence in MSK mode and absence in EBS mode.

Provide a second MSK-only Lambda for [first-position initialization](../automation/protocol.md#initialise-idle-kafka-partitions). Assign separate private ENIs, a dedicated security group with broker ingress authorized from that group on TCP 9098, regional STS reachability, and a distinct execution role. Only the rollout controller may invoke it with the verified creation intent. Assume a short-lived session per exact group and signal topic as described in [group initialization grants](../security/controls.md#enforce-each-boundary). Allow no other user of that role. The handler performs no subscriptions or record fetches. Do not grant offset mutations to the observer or general durable functions. Close the client and prevent further use of the session before removing the join fence.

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

Encode LF-separated UTF-8 Kafka property lines in Base64 for [CloudFormation Configs](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-msk-topic.html). The [MSK CLI readback example](https://docs.aws.amazon.com/msk/latest/developerguide/describe-topic-cli.html) decodes to property lines. Require actual creation and readback in V21 before certifying a cluster version. Compare parsed key/value pairs independently of line order.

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
  timeout: Duration.seconds(120),
  currentVersionOptions: { removalPolicy: RemovalPolicy.RETAIN },
  durableConfig: {
    executionTimeout: Duration.hours(1),
    retentionPeriod: Duration.days(30)
  }
} satisfies Pick<lambda.FunctionProps, 'runtime' | 'timeout' | 'currentVersionOptions' | 'durableConfig'>
```

This [durable configuration](https://docs.aws.amazon.com/lambda/latest/dg/durable-getting-started-iac.html) separates a short invocation from the workflow envelope. Keep the 900-second drain deadline in durable state. Dispatch a command and poll it through bounded SDK steps rather than holding a Lambda invocation open. For an operation lasting hours, such as an EBS modification, use a separate bounded envelope and reconciliation. Configure a failure queue, scope checkpoint and execution-state permissions to the specific function, publish the version and target the alias. See the [operation protocol](../automation/protocol.md).

## Proof for a pull request

Test an imported VPC with no NAT, private sinks, three ingress and six egress hosts. Resolve the [DynamoDB route](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-ddb.html), asset route, private service endpoints including regional STS when assuming sessions, and observer path before boot. Verify that each active group consumes its own capacity and numbered template. Fail if the import needs a route change the caller has not supplied. After an SSM promotion from r0041 to r0042 using template 11, use the accepted template 11 and the r0042 pointer in a fresh synth. An unrelated dashboard update must neither create a new launch template version for a runtime-only change nor revert the release or accepted capacity. Repeat with template 12 after native refresh and reject stale version 11.

For each of the four combinations of network ownership and durability, inspect the synthesized resource graph and resolve the two listener targets. Assert the correct hook policy and join paths. Reject any default resource that changes the mode's data path. Verify CloudFormation dependencies with imported resources as well as newly created ones. Capture a failing fixture for a missing hook, unsafe egress, public listener or lost disk retention. Follow [V02](../testing/scenarios.md#v02-stack-boundaries-and-least-privilege) and retain live checks for V19.
