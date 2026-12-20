# Infrastructure implementation

The [CDK contract](../architecture/cdk-contract.md) and [security controls](../security/controls.md) govern these examples. The [example app](../../bin/example.ts) uses reserved names, synthetic resource identifiers, a documentation-only domain and zero hosts. Keep those inputs offline. Synthesis creates local assets and templates. Live work requires separate authorization.

## Reproduce the checks

Use the Node and npm versions in the [package manifest](../../package.json) and the checked-in lockfile.

```sh
npm ci
npm run build
npm run bundle
npm run test:cdk
npm run test:unit -- composition
npm run cdk:nag
npm run synth -- -c network=create -c durability=ebs
npm run synth -- -c network=import -c durability=ebs
npm run synth -- -c network=create -c durability=msk
npm run synth -- -c network=import -c durability=msk
```

The [example context](../../cdk.json) enables the default CloudFormation validation rules as errors. The [composition test](../../tests/unit/composition.test.ts) expects an intentionally empty stack to fail and requires six populated deployment templates on every profile. The example runs the CLI in strict mode without lookups. It requires a real handler bundle in `dist/lambda`. CDK tests use a data-only asset to isolate resource assertions from packaging. The [test fixture](../../tests/infrastructure/synthetic.ts) must never be deployed. The packaged failure test in `npm run test:resilience -- failures` additionally requires the generated Lambda directory and a loopback socket. Both synthesis and asset bundling need verification against the same release commit. If an assertion fails, preserve the failing report alongside the corrected run.

## Compose a deployment

An embedding app owns synthesis and [registers AWS Solutions checks once](../../lib/compliance/index.ts). The library does not create an app on import. Supply a concrete account, Region and unique deployment ID. The same ID names account-wide IAM roles, so use a distinct ID even for a second Region in the same account.

```ts
const app = new App({ autoSynth: false });
registerCompliance(app);
const settings = resolveConfig(source);
const plan = calculateCapacity(settings, measurements);
const props = projectEnvironment(settings, plan, deploymentInventory);
if (props.network.kind === 'import') verifyNetworkInventory(props, networkInventory);
verifyFleetChange(props, fleetInventory);
const stacks = createCollectorStacks(app, 'Telemetry', props);
app.synth();
```

The variables above stand for authenticated, independently captured evidence. See the [configuration projection](../../lib/configuration/project.ts), [network evidence](../../lib/constructs/network.ts) and [fleet preflight](../../lib/constructs/fleet.ts) types. A preflight validates only its inputs. Repeat the comparison against current state immediately before a change set is authorized. Isolate application code, approval evidence and live inventory from untrusted pull requests. Review the resolved role policy sizes against [IAM quotas](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_iam-quotas.html) and keep the aggregate [Lambda environment](https://docs.aws.amazon.com/lambda/latest/dg/configuration-envvars.html) below 4 KB per function. No credential material belongs in those inputs, tags, outputs or user data.

### Required account and network bindings

- Select three distinct supported Availability Zones in one Region. The owned path uses the first three entries returned by CloudFormation and creates application subnets, plus isolated broker subnets for MSK. Verify the chosen zones and available addresses before deployment. Pass the current regional managed prefix lists as the Networking parameters `s3PrefixListId` and `dynamodbPrefixListId`. The three NAT gateways are optional and require an explicit per-zone request.
- In an imported VPC supply concrete application and optional broker subnets, their route table IDs and the VPC owner's endpoint inventory. Each application route table must reach both gateways. In MSK allow the isolated offset initializer to call DynamoDB GetItem on the control table over the gateway, in addition to the host reads. Check private DNS, subnet access, endpoint policy and group membership for SSM, SSM Messages, EC2, Secrets Manager, KMS, monitoring, logs, API Gateway and regional STS for MSK. The import leaves these resources under their current owner. The owner must authorize the selected caller groups and verify flow logging. Repeat the probes from every application subnet, including recovery. Reject incomplete or stale evidence.
- Provide a private DNS zone and certificate for the producer hostname. The internal NLB passes TCP 4317 and 4318 to ingress. Only NLB probes use HTTP 13134 at `/readyz`. Clients verify the host certificate. Confirm approved routes to sinks and an independent DNS-aware filter for filtered egress. A NAT gateway provides address translation only. Private connectivity beyond the VPC, egress filtering and DNS ownership remain external prerequisites.
- Provide pre-approved destination bindings, exact secret and parameter grants, matching KMS keys and an encrypted SNS operations topic. Its resource and key policies must allow the scoped alarm and notification publishers. Confirm subscriber delivery independently. Pre-create the EC2 Auto Scaling service-linked role for volume key grants. For MSK check [Application Auto Scaling](https://docs.aws.amazon.com/autoscaling/application/userguide/services-that-can-integrate-msk.html) permissions, regional Kafka capabilities and the account-level API Gateway CloudWatch logging role.
- For EBS provide an independent append-only journal, its private API policy and a read-only marker credential with verified views. Owned networking starts with a null journal endpoint ID. Authorize the resulting endpoint in the journal policy and probe it before activation. Imports require an exact endpoint match. Hosts can append. Only the journal reader can retrieve intervals. Only the marker verifier connects on TCP 8443. Writers use native TLS on TCP 9440.

### Authorities

Supply distinct, approved same-account IAM role ARNs through the Permissions parameters. Inspect role trust, permission boundaries, identity policies, endpoint policies and key policies together before use. There are no default operator principals. The CloudFormation rule compares each pair of mutating principal ARNs and rejects identical values. Separately check shared administrators, delegated trust and permission to assume multiple roles.

| Parameter | Authority |
| --- | --- |
| `publisherPrincipalArn` | Upload bootstrap and release versions, read exact versions, invoke registration |
| `reviewerPrincipalArn` | Upload approval evidence, read its exact version, invoke approval |
| `deployerPrincipalArn` | Invoke the deployment dispatcher using an approved request |
| `inventoryAdminPrincipalArn` | Commission trusted inventory and host policy through its dedicated function |
| `inspectorPrincipalArn` | Read bounded state and non-token failure evidence without redrive |
| `recoveryOperatorPrincipalArn` | Request independently approved retained-instance disposal in either mode and WAL recovery in EBS mode |
| `storageReadinessPrincipalArn` | MSK only. Inspect the deployed cluster and topic configuration and obtain private bootstrap addresses |

Artifact uploads inherit the deployment key. The policy rejects a different key and [customer-provided encryption keys](https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-s3-c-encryption.html). Publishers cannot write the ledger or upload approvals. Only the validation handlers can create registration and approval rows. Controllers use [transaction-only permissions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis-iam.html) for coordination writes, with explicit partition limits, no scans and no blanket update rights. Every row in the host-readable partitions must remain nonsecret. Sort keys provide no additional permission boundary.

Only an explicitly supplied `liveCi` creates an OIDC trust. Pin the account-owned GitHub provider, repository and protected environment. Restrict branch and reviewer access externally. Audit the separate CDK bootstrap deploy and file publishing roles before using them. Require a dedicated sandbox and restrict IAM privilege delegation there. No live role or Actions job is enabled by the example.

## Bootstrap and later changes

1. **Foundations.** Start with null release and no accepted template. Deploy Networking and protected Storage for the initial upload. Storage retains versioned, locked artifacts, access logs, keys and the point-in-time recoverable control ledger. MSK also retains topics and a separate disposition table. The application does not create an active pointer. Other stacks synthesized in this phase have zero instances and disabled event routes. In MSK, read back all three topics with `validateTopicReadback`, verify cluster identity and capture private IAM seed hosts. The [readiness policy](../../lib/stacks/permissions.ts) includes the [dependent topic description actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonmanagedstreamingforapachekafka.html).
2. **Empty.** Supply immutable, verified bootstrap and release object versions with their SHA-256 digests. For MSK include a fresh, digested seed inventory. Install Permissions, Collector, Monitoring and Automation in [dependency order](../../lib/stacks/index.ts). Confirm both minimum and desired counts remain zero. Commission inventory and review the candidate independently. Register through the registration alias. Wait for the [bootstrap alarm set](../../automation/release-health.ts) to report OK. Both independent sweeps must report success. Directly verify membership, delivery and both target groups before activation. Enable expected-presence gates for serving in the next infrastructure phase. The deployment alias names the dispatcher. Keep the worker aliases private. Exercise the [first deployment protocol](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency) before allowing ordinary scaling.
3. **Serving.** Re-read the active pointer and accepted numbered template for each fleet. Reject stale or mismatched ownership, template regression, a return to a bootstrap phase, or limits excluding the current desired count. The serving template omits desired capacity. Host user data contains only the bootstrap identity and loader. A release switch alone must leave the ASGs and launch templates unchanged.

The EBS root on `/dev/sda1` is disposable. The separate encrypted gp3 WAL on `/dev/sdf` survives instance termination. Only an independently verified enrollment enables growth. The isolated replay template has no ASG or producer ingress. MSK uses private IAM/TLS brokers with three replicas, at least two in sync, no automatic topic creation and a storage ceiling. Ingress, egress, offset initialization and observation have separate authorities. The private disposition API accepts the assigned egress identity through the approved endpoint using IAM.

### Verify each serving generation

[Inventory registration](../../automation/configureInventory.ts) reads launch templates and subnets in the deployment account. Bind the exact instance profile, security group, three private subnet IDs, AMI and metadata policy before issuing launch permits. Recheck the accepted predecessor while both generations are present. A numeric template version alone cannot detect a changed network interface. Both the [controller](../../automation/compute.ts) and [host](../../scripts/ubuntu/network.ts) compare the actual interface and instance metadata against those bindings. Unexpected interfaces, public addresses and identity drift must hold the launch.

Store the instance type and encrypted gp3 disk settings with each numbered template. Check the deployment volume key, device names, sizes, IOPS, throughput and deletion flags. Accept omitted template IOPS or throughput only when the approved value equals the gp3 default of 3,000 IOPS or 125 MiB/s respectively. Every fleet uses a disposable 32 GiB root. EBS ingress also requires the planned retained blank WAL at launch. The [shared checks](../../scripts/ubuntu/host-capacity.ts) compare actual EC2 attachments and disk settings on the controller and host. A tagged WAL can grow up to its configured ceiling. Standby replacement and replay require their separate attachment and enrollment checks.

During refresh, bind the prior profile to the exact accepted ASG template and verify its numeric version again. When upgrading an older inventory without recorded capacity, register the unchanged approved capacity before requesting a different one. A missing policy or an ambiguous volume response blocks admission.

Set each MSK destination up before the first consumption. A disabled but provisioned A or B still owns three groups and retains its prior position. A destination absent at installation has no grants or initial offsets. Validate the [MSK limits and migration rules](../specifications/configuration.md#compatibility-and-migration) before staging any changes.

## Operations and evidence

The [scale-out alarms](../specifications/monitoring.md#scale-out-from-measured-fleet-signals) apply independently to each serving fleet. The three-minute EBS ingress signal reflects local capacity pressure. In MSK mode the example adds one host to an affected group after three consecutive one-minute CPU averages of at least 70%. Scale-out can accept new work. Only recovery of the blocked destination and its stored backlog resolves the associated lag. Keep the retention, delivery and per-volume growth alarms active.

Monitor the operations dashboard and the [alarm definitions](../../lib/constructs/alarms.ts). `Otel/Collector` uses bounded deployment, workflow and fleet dimensions. EBS attachment alarms are [reconciled per generation](../../lib/constructs/attachment-alarms.ts) from the actual CloudWatch Agent dimensions. Investigate missing series, warnings at 60%, sustained growth signals at 70% and critical occupancy at 85%. An alarm cannot authorize a resize. Revalidate the current attachment and budget before every operation. In V19 verify regional `ec2:DescribeVolumes`, `ec2:DescribeVolumesModifications` and `servicequotas:ListServiceQuotas` readback by the expansion role, including the gp3 ceiling. Test `ssm:ListCommands` reconciliation after a lost reply. Never interpret missing broker lag as zero. See the [reconciliation procedures](reconciliation.md) for active and disabled groups, worker holds and failure inspection.

Automation uses Node.js 24, retained versions, live aliases and immutable SSM document names. Durable execution envelopes and handler timeouts are [explicit](../../lib/constructs/durable.ts). The [failure routes](../../lib/constructs/failure-routes.ts) separate delivery failures, execution failures and restricted hook payloads. All three queues retain encrypted evidence for fourteen days. Reconcile from authoritative state and inspect the original intent before retrying. A lifecycle token requires the privileged hook path. Never log queue payloads or redrive blindly.

`npm run cdk:nag` records sanitized checks and per-resource reviews in `cdk.out/reviews/`. Each exception identifies the exact rule, scope, rationale, control, review date and expiry. The static examples expire on 2027-06-19 UTC. Re-evaluate changes and renew justified exceptions before expiry. A synthesis exception carries no live operator approval. Review the [negative tests](../../tests/infrastructure/nag.test.ts), [recovery grants](../../lib/constructs/recovery-grants.ts) and [security scenarios](../testing/scenarios.md#v19-live-network-and-access-controls) with the account owner.

Before cleanup, follow the [operations runbook](../runbooks/operations.md). Storage termination protection and retain policies are intentional. Inventory unresolved hosts, WAL volumes, clones, snapshots, broker storage, keys, versions, evidence queues, documents and logs. Assign an owner, a funded retention window and a disposal review to every remainder. Never remove a key or delete unresolved data during stack cleanup.
