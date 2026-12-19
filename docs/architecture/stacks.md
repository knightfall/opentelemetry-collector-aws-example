# CDK composition and instance lifecycle

See [TypeScript props, references and synthesis fixtures](cdk-contract.md) for the concrete resource bindings.

Related tasks T01, T05, T07–T13, T18–T21, T24, T28 and T42. Verify through V01, V02, V11 and V19.

## Public composition

Export a TypeScript factory `createCollectorStacks(scope, id, props)` for an existing CDK app or stage. Give it concrete account and Region, a stable deployment ID, [validated inputs](../specifications/configuration.md) and optional existing VPC with explicitly selected private subnets. Return the six stack references and the non-secret connection and operations outputs. The runnable CDK app uses the same factory and creates its own VPC by default. Importing a VPC changes network ownership only. Each deployment always receives a dedicated NLB.

Use CDK v2, pinned constructs and CLI versions, TypeScript strict mode and a checked-in dependency lock. Keep resource IDs stable across configuration changes. Avoid lookups in CI by supplying synthetic explicit IDs, AZs and account data. Use real regional lookups only during an approved release preparation.

```mermaid
flowchart TD
    N[NetworkingStack] --> S[StorageStack]
    N --> C[CollectorStack]
    S --> P[PermissionsStack]
    P --> C
    S --> C
    C --> M[MonitoringStack]
    M --> A[AutomationStack]
    P --> A
    C --> A
    S --> A
    N --> A
```

An arrow points from prerequisite to consumer. Keep deployment dependencies acyclic. Resolve host resources by scoped deployment tags and service APIs. Define the names of revision parameters, documents and workflow aliases upfront. Bind resource-specific policies in the stack with both references where necessary. Never require a foundational stack to import a future workflow ARN.

| Stack | Owns | Contract with its consumers |
| --- | --- | --- |
| Networking | VPC or import, route tables for owned networks, endpoints, security groups and rules, internal NLB, listeners, two target groups and private DNS alias | VPC, per-AZ subnet IDs, security group IDs, target group ARNs and client name |
| Storage | Keys, private versioned artifact bucket, lock and recovery ledger table, retention settings, optional MSK cluster, topics and disposition table | Key ARNs, artifact prefix, table, WAL specification, bootstrap discovery and topic IDs |
| Permissions | Collector, producer, consumer, recovery, operator and narrowly scoped automation roles and profiles | Role and instance profile references. Operators cannot obtain destination values by default. |
| Collector | Numbered launch templates, Auto Scaling groups, instance lifecycle policy, termination hooks and instance bootstrap, EBS-only recovery template | Group names, template IDs, host role tags, hook names and revision discovery |
| Monitoring | Log groups, metrics, alarms, dashboard, SNS topic binding and alarm routing inputs | Named alarm ARNs and notification destination. Discover workflow names by agreed deployment prefix. |
| Automation | Versioned TypeScript durable functions, dispatchers, schedules, event rules, SSM documents, failure queues, recovery orchestration, lifecycle watchdog, dynamic attachment alarms, release registration, sealed hook actions, EBS-only marker verification and MSK-only observer, initializer and [disposition handler](cdk-contract.md#msk-record-dispositions) | Entrypoints for deploy, inspect, recover and reconcile operations |

Use a retained, encrypted table with point-in-time recovery. Distinguish operations and locks from WAL inventory. A volume is created per launch through the Collector launch template using Storage's policy. The root is disposable. The WAL has deletion on termination disabled. No shared multi-attach volume. In MSK mode omit WAL devices, growth permissions and WAL alarm triggers. In EBS mode omit the brokers, topics and egress fleet.

## Traffic and compute

- Use three distinct Availability Zones. Give an owned VPC private application subnets, isolated broker subnets and one zone-local NAT gateway per AZ for approved public egress when needed. Provide private AWS service endpoints as detailed in [security](../security/controls.md), including DynamoDB and S3 gateways on every application route table, and regional STS for broker sessions. Check address space and endpoint reachability for imported networks.
- Attach an NLB security group at creation. Use cross-zone balancing, TCP listeners and TCP targets on 4317 and 4318, with TLS passthrough to the Collector. Require a matching private DNS name and server certificate supplied by the consumer. Apply a bounded deregistration interval to both groups.
- Enable only the restricted HTTP readiness probe from the NLB group. Check that the local OTLP listeners, required storage and configuration are ready. An exporter outage with usable buffering capacity must not cause repeated ASG replacement. If no durable path remains, refuse ingestion locally and alert. An [NLB can fail open](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/target-group-health-checks.html) when every target is unhealthy.
- Use On-Demand instances for baseline capacity. Start with at least one instance per AZ in each active fleet, then size for one unavailable AZ, connection skew and one maintenance operation. Never begin a voluntary drain without checked headroom. Reserve surge capacity. Scale ingress on sustained saturation and accepted throughput, consumers on progress and lag within partition limits. Block routine scale-in during rollout or unresolved backlog. Process unavoidable terminations through the same hook.
- An unreachable exporter is a delivery incident. A missing filesystem, mismatched device or corrupt revision is a bootstrap failure. Report these separately so the operator can select the right recovery path.

## Bootstrap contract

1. Resolve Canonical's public Ubuntu Server 24.04 LTS stable AMI for the target architecture. Validate publisher, architecture and EBS backing. Record a numeric launch-template version with the **concrete AMI ID**. Roll forward to new AMIs through reviewed refreshes.
2. Verify IMDSv2, encrypted root, synchronized time, DNS and network access. Check that exactly one [Snap SSM Agent](https://docs.aws.amazon.com/systems-manager/latest/userguide/agent-install-ubuntu-64-snap.html) is responsive. Install CloudWatch Agent, XFS utilities and verified runtime assets through a pinned bootstrap manifest. Record package versions.
3. Identify the EBS device by its actual AWS volume ID. Verify tags, instance, role, AZ and encryption. Only a positively identified new, unformatted WAL volume with a matching creation record may be initialized. Never automatically reopen an uncertain or nonempty original. Preserve it, snapshot and recover from a verified clone under [exclusive ownership](../specifications/durability.md#recovery-ownership). Mount by filesystem UUID at `/var/lib/otelcol/wal`. A recovery launch can never format a volume.
4. Fetch the appropriate immutable configuration by release ID. Verify its digest and binary compatibility. Resolve necessary credentials on-host, validate configuration and start unprivileged systemd units. Make startup depend on the verified mount in EBS mode. A stopped mount must not redirect writes to root.
5. Report release ID, boot health and WAL identity, then verify readiness through both target groups. Egress and replay hosts have no ingress target. Require their own processing and health signals.
6. Before exposing a new deployment, bring up monitoring, lifecycle handling and automation with the groups empty. Upload the first manifest before the empty phase. Register it through Automation only after that stack exists. Use the [activation sequence](cdk-contract.md#first-deployment-without-a-circular-dependency) to raise capacity. Suppress only expected bootstrap noise during that bounded window.

## Lifecycle safeguards

Require a reviewed CDK diff for replacements, IAM changes and network exposure. A single owner controls ASG revision changes through [rollouts](../deployment/rollouts.md). Record the successful template in the deployment inputs before another infrastructure update. Reject stale infrastructure revisions that would revert a fast deployment.

Enable termination protection on stateful stacks and retain buffered data, encryption access and recovery records on deletion or replacement. Before teardown, fence new releases, stop new ingress, drain, reconcile retained hosts and volumes, inspect running durable executions and export recovery evidence. Delete disposable resources in reverse order after approval, keeping recovery dependencies available until data disposition is explicit. Inventory retained obligations and their ongoing cost.
