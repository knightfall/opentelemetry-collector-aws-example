# Security boundaries and evidence

Apply these controls to both deployment modes. T07–T12, T14–T16, T20, T24, T30, T38 and T42–T47 implement distinct parts. V02, V06, V11, V16 and V19 require negative tests.

## Trust boundaries

Producers are trusted to submit telemetry only. Operators may select reviewed releases. Hosts resolve secrets needed by their own role. A queue, crash dump, artifact or log can contain sensitive customer information. Treat retained data and its access paths accordingly.

- Accept producer traffic only from explicitly allowed security groups or private networks. Attach the [NLB security group at creation](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/load-balancer-security-groups.html). Restrict target ingress to the NLB group on OTLP and probe ports. No public IPs, public listener, public broker, inbound SSH or externally reachable management ports.
- Use private DNS, certificate SAN validation and server-authenticated TLS from producers through the NLB to the host. Server TLS establishes server identity. Network access rules authorize producer networks. Environments that need per-client identity require an additional authentication design. Restrict internal metrics, control sockets and credential forwarding to the host.
- Allow only declared egress paths to ClickHouse, optional endpoints, private MSK and AWS APIs. Use [private Systems Manager connectivity](https://docs.aws.amazon.com/systems-manager/latest/userguide/setup-create-vpc.html) for SSM and agent messaging, plus S3, Secrets Manager, KMS, monitoring and log delivery endpoints where available. Scope endpoint policies. Validate private DNS. Use approved DNS-aware egress controls where dynamic public destinations require host allowlists. NAT alone does not enforce an allowlist.
- Enforce [IMDSv2](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-instance-metadata-service.html), minimal hop limit, encrypted root and WAL, patchable Ubuntu base images and unprivileged service units. Permit administrative access only through audited, time-limited Session Manager roles. Limit the data processes' ability to access instance credentials.
- Treat tenant-supplied attributes, URLs, headers and metric labels as untrusted. Restrict request size and rate through configured receiver and client budgets. Never let producer metadata select a destination, credential or topic.

## Permission matrix

Use distinct roles. Separate the ability to publish from the ability to deploy. Grant actions on exact resources or narrowly tagged resources when supported. Where AWS requires wildcard discovery, constrain by account, Region and available conditions, then review the individual finding.

| Principal | Allowed | Must be denied |
| --- | --- | --- |
| Local and ordinary CI tests | Dummy identities and isolated endpoints | Production AWS credentials and live endpoints |
| Authorized deployment CI | Short-lived OIDC role limited to trusted repo, ref, environment and bootstrap scope | Persistent access keys, arbitrary pass-role and secret reads |
| Publisher | Write a new artifact version under the deployment prefix and record its digest | Replacing active revision, mutating hosts or reading destination values |
| Host bootstrap | Read assigned assets, current and pending revision records, host TLS material and write scoped readiness and telemetry | Publishing revisions, modifying EBS or starting deployments |
| EBS Collector or MSK egress | Resolve assigned destination references, decrypt with constrained keys, use the correct exporter identity | Unrelated secret paths, administrative schema changes |
| MSK ingress | Connect, describe assigned topics, write and use scoped idempotent production where required | Consumer groups, topic administration, downstream secrets |
| MSK egress | Connect and read designated signal topics, describe and alter assigned groups | Write, create or delete topics |
| Rollout and drain | Inspect tagged groups, manage refresh, Standby, hooks and revision promotion, invoke pinned SSM documents on assigned instances | Arbitrary shell commands, unconstrained targeting, credential contents |
| WAL expansion | Inspect metrics and devices, modify assigned tagged data volumes, invoke vetted filesystem expansion document | Root disks, unrelated volumes, attachment changes and deletion |
| Recovery | Claim retained volume, attach to a matching isolated replay host, resolve authorized replay configuration | Duplicate ownership, automatic deletion or unrestricted ingress |
| Workflow runtime | Own checkpoints, state reads, bounded operation records, encrypted failure queues and scoped metrics | Access to other workflows' state or credentials |

Review the cluster, topic and group resource scopes separately using [MSK IAM actions](https://docs.aws.amazon.com/msk/latest/developerguide/iam-access-control-use-cases.html). Add only required cluster-level permissions. Pre-create topics through infrastructure privileges. Use [Auto Scaling service-linked role grants](https://docs.aws.amazon.com/autoscaling/ec2/userguide/key-policy-requirements-EBS-encryption.html) for encrypted launch volumes. Verify that recovery retains key access after the originating EC2 instance disappears. Prevent disabling a key still required for retained data.

## Secrets and release integrity

1. Keep A's full HTTPS URL in a customer-key-encrypted [Parameter Store SecureString](https://docs.aws.amazon.com/systems-manager/latest/userguide/secure-string-parameter-kms-encryption.html). Allow exact parameter reads with decryption only for authorized hosts. Avoid broad path and version history grants. Store B's header map, ClickHouse credentials and private certificate material as separate Secrets Manager entries.
2. Resolve values at runtime on the host. Use memory or owner-only ephemeral files. Keep secret values out of template output, artifacts, SSM arguments, history, environment diagnostics, core dumps, process arguments, access logs and metric dimensions. Restrict the local forwarding service to fixed routes and deny redirects. See [Collector contract](../specifications/collector.md).
3. Validate certificate chains and expected destination identity before rotating credentials. Test a canary first, permit a limited overlap, then revoke the predecessor. Retain a rollback reference while valid. A revoked secret must never be automatically restored. If identity changes, isolate the old queue for explicit disposition.
4. Require versioned S3 objects, block public access, enforce TLS, encryption and limited writers. Record exact source release, verified checksum, immutable object version, renderer and binary compatibility. Recompute the digest at staging and boot. Reject a mismatched or untrusted object. Prevent artifact expiration while a live or retained queue depends on it.
5. Use synthetic data for tests. Explicitly set log and recovery retention with the data owner. Audit deployments, SSM execution, lock transitions, KMS access and storage changes through CloudTrail and sanitized operation records. Alert on unapproved access or policy drift.

## Review gates

Apply [CDK Nag](https://github.com/cdklabs/cdk-nag) AWS Solutions checks to all six stacks and both durability variants. With v3, register the pack using the CDK validation plugin API. Require a narrow finding acknowledgement with the affected resource, reason, compensating control, owner and review date. Reject blanket exemptions. Keep strict synthesis, ESLint, dependency checks, secret scanning and role-denial tests independent. A static check cannot establish operational least privilege. The approved AWS tests must demonstrate allowed and denied calls.
