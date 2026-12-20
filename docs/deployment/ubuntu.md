# Ubuntu 24.04 EC2 host contract

This is the implementation specification for T11–T13, T18–T19, T23–T26 and T30. The fragments show the intended generated files and API inputs. No service, AMI or SSM document has been built or deployed. The illustrative environment is `example` in `ap-southeast-2`. Revision `r0041` exports to ClickHouse, A and B. Revision `r0042` disables A and keeps its earlier eligible backlog.

## Resolve an image and render a launch template

Use the [Canonical public parameter](https://ubuntu.com/aws/docs/aws-how-to/instances/find-ubuntu-images/) during an authorised release preparation. These example lookups are read-only. Record the AMI ID, owner, creation date, root device and snapshot in the release lock. Check that the image is available, published by Canonical in the target partition, EBS-backed, HVM and `x86_64` for the `amd64` artifacts.

```bash
region=ap-southeast-2
parameter=/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id
image_id=$(aws ssm get-parameter --region "$region" --name "$parameter" \
  --query 'Parameter.Value' --output text)
aws ec2 describe-images --region "$region" --owners 099720109477 \
  --image-ids "$image_id" \
  --query 'Images[].{Id:ImageId,Owner:OwnerId,Created:CreationDate,State:State,Arch:Architecture,VM:VirtualizationType,Root:RootDeviceName,Type:RootDeviceType,Disks:BlockDeviceMappings}'
```

The following CloudFormation fragment illustrates the `LaunchTemplateData` for the EBS ingress group `otel-example-ingress`. Verify that the locked AMI uses `/dev/sda1` and its root snapshot fits in 32 GiB. The instance size and I/O values are test inputs subject to [capacity validation](../sizing/capacity.md). The ASG selects the private subnets. Its normal refresh moves from numbered template version `11` to `12`. A compatible SSM-only change leaves the template unchanged.

```yaml
LaunchTemplateData:
  ImageId: { Ref: LockedUbuntuAmiId }
  InstanceType: m7i.large
  Monitoring: { Enabled: true }
  IamInstanceProfile:
    Arn: { Ref: IngressInstanceProfileArn }
  MetadataOptions:
    HttpEndpoint: enabled
    HttpTokens: required
    HttpPutResponseHopLimit: 1
    InstanceMetadataTags: disabled
  NetworkInterfaces:
    - DeviceIndex: 0
      AssociatePublicIpAddress: false
      Groups:
        - { Ref: IngressSecurityGroupId }
  BlockDeviceMappings:
    - DeviceName: /dev/sda1
      Ebs:
        VolumeType: gp3
        VolumeSize: 32
        Iops: 3000
        Throughput: 125
        Encrypted: true
        KmsKeyId: { Ref: VolumeKeyArn }
        DeleteOnTermination: true
    - DeviceName: /dev/sdf
      Ebs:
        VolumeType: gp3
        VolumeSize: 343
        Iops: 3000
        Throughput: 125
        Encrypted: true
        KmsKeyId: { Ref: VolumeKeyArn }
        DeleteOnTermination: false
  TagSpecifications:
    - ResourceType: volume
      Tags:
        - { Key: DeploymentId, Value: example }
        - { Key: Fleet, Value: ingress }
    - ResourceType: instance
      Tags:
        - { Key: DeploymentId, Value: example }
        - { Key: Fleet, Value: ingress }
        - { Key: HostRole, Value: ebs-ingress }
        - { Key: TemplateGeneration, Value: '12' }
  UserData: { Ref: EncodedBootstrap }
```

Use a concrete image ID and base64-encoded, non-secret bootstrap payload. Use the template generation tag only to correlate the verified template and controller inventory. Keep user data limited to the deployment identity, role, bootstrap asset version, digest and verified loader. The [launch template volume tag](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-ec2-launchtemplate-tagspecification.html) can affect **both** disks. Never mark all launch volumes eligible for growth. The launch controller checks EC2's instance mappings, root device name, encryption key, AZ, attachment and [volume properties](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-ec2-launchtemplate-ebs.html). It adds `StorageRole=wal` and `AllowWalGrowth=true` only to the verified `/dev/sdf` data volume and records its ID in the recovery inventory. The host cannot assign those tags.

MSK ingress and `otel-example-egress` omit the second mapping, WAL mount and growth permissions. A recovery host starts from the approved recovery template with only its disposable root, outside every ASG and NLB target group. The controller attaches one authorised [same-AZ snapshot clone](../automation/protocol.md#wal-open-and-replay) at a time. Inspection and replay always use different clones. The original remains detached and protected.

## Prepare the instance

1. **Establish identity.** Read the instance identity document with [IMDSv2](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-instance-metadata-service.html). Match the instance type and AMI in IMDSv2 and EC2 to the exact numbered template in the controller's record. Verify account, Region, instance, private address, AZ, role and ASG. Check every attached volume against the [recorded disk settings](../implementation/infrastructure.md#verify-each-serving-generation). Wait for working DNS, time synchronisation and private AWS API connectivity. For an ASG launch keep the hook pending. The controller sends the ASG heartbeats. For recovery verify the isolated launch intent and absence of any ASG membership instead.
2. **Install prerequisites.** Use a reviewed Ubuntu package snapshot or mirrored packages with locked versions. Include `ca-certificates`, `util-linux`, `nvme-cli`, `xfsprogs`, `curl` and the dependencies of the bootstrap loader. Verify the [CloudWatch Agent Ubuntu amd64 package and signature](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/download-CloudWatch-Agent-on-EC2-Instance-commandline-first.html) before mirroring. Install the pinned artifact and start independent host monitoring. Use the [Snap SSM Agent](https://docs.aws.amazon.com/systems-manager/latest/userguide/agent-install-ubuntu-64-snap.html) already present on supported Canonical images. Require one running agent, its expected instance identity and Systems Manager online status. A second deb-based agent is a bootstrap error.
3. **Resolve the revision.** For recovery use the [historical preparation record](#inspect-a-disposable-wal-copy). For live hosts read `/otel/example/active` and strongly read `PENDING`, `ROUTES` and this host's `ENROLL#…` in `otel-example-control`. Apply the [launch and rollback rules](rollouts.md#coordinate-releases-and-scale-out). Only [first deployment](../architecture/cdk-contract.md#first-deployment-without-a-circular-dependency) permits a confirmed absent pointer. Require a current bootstrap `PENDING` with null predecessor, the exact enrolled ASG, role, numbered template, route generation and registered manifest. Require a permit for this host and each unit before starting. A read error, stale override or mismatch blocks launch. Obtain the exact S3 object version for `releases/r0042/manifest.json` when selected. Verify the digest and each listed artifact, architecture, component inventory and reader compatibility before executing anything from that release. Select the exact pre-rendered MSK role variant for the approved flags or routes and verify its own digest. A [controlled replacement reboot](../automation/protocol.md#replace-a-live-disk-in-standby) is preparation only. Keep the installed predecessor stopped and restage the pending target without activating either revision.
4. **Establish storage.** For live WAL roles follow the identity and mount gate below. Recovery boots with no data mount and both data services stopped. Wait for a fenced `stage` for the applicable recovery phase. Prepare the local action journal on root storage independently. An unavailable data disk must leave inspection, SSM and host monitoring operational.
5. **Stage and activate.** For service starts resolve only the approved, unrevoked secret versions for the selected role and [eligible destinations](../specifications/collector.md). Build the runtime files with a restrictive umask and validate the candidate using the selected binary under the Collector account. Obtain the [start permits](../automation/protocol.md#start-permits-and-route-changes). Start and verify required forwarding listeners before starting the Collector. Report the observed revision and readiness through inspection. The controller verifies results before completing the launch hook, then verifies both NLB registrations for ingress. Only the controller publishes the active parameter at promotion after fleet convergence.

The initial cloud-init run installs the boot units once. Every later boot repeats preparation and the [per-unit start checks](#service-ordering). Treat an interrupted action journal, uncertain prior writer or unresolved revision as recovery work. Keep data services stopped until the controller authorises each start. Require SSM Agent **3.3.2746.0 or later** before accepting commands.

### Files and principals

T11 owns `otel-control`, the preparation and readiness units, service accounts and the host runtime. Install a checksum-pinned standalone Node.js 24 runtime and verified bundled JavaScript for the helper, readiness service and forwarder. Launch them using root-owned absolute paths. Record the exact runtime, bundle and loader digests in the release lock. No package installation from public registries at boot. T42 supplies the immutable command documents and controller contract.

Reserve numeric UID **981** and GID **981** for the non-login `otelcol` account on every base and recovery image. Refuse mismatched names or numeric collisions before touching the WAL. Never recursively change ownership of a recovered store. Run the forwarder and readiness helper as separate non-login principals.

| Path | Owner and mode | Lifetime and purpose |
| --- | --- | --- |
| `/usr/local/sbin/otel-control` | `root:root` 0750 | Verified host helper called by fixed SSM documents |
| `/opt/otel/releases/r0042/` | `root:root` 0755 | Read-only release tree for service users. Binaries 0755 and non-secret manifest 0644 |
| `/var/lib/otel-control/units/` | `root:root` 0700 | Independent `collector` and `forwarder` records at 0600 for installed, staged and observed state |
| `/run/otelcol/r0042/` | `root:otelcol` 0750 | Volatile `collector.yaml`, `tls.crt` and `tls.key` at 0640 when required. Root-only `collector.env` at 0600 for systemd |
| `/run/otel-forwarder/r0042/` | `root:otel-forwarder` 0750 | Separate service-private route files at 0640. Omit A entirely for `r0042` |
| `/var/lib/otel-control/actions/` | `root:root` 0700 | Atomic, non-secret per-operation journals at 0600. The DynamoDB ledger survives host loss |
| `/var/lib/otelcol/wal` | `root:root` 0000 while unmounted | Empty directory on root. Its parent is root-owned and unwritable by the Collector |
| Mounted XFS root at the same path | `981:981` 0700 | Persistent files owned by `otelcol:otelcol` on active and recovery hosts |
| `/etc/systemd/system/otel*.service` | `root:root` 0644 | Unit definitions contain paths and non-secret options only |

Stage into a separate directory on the same filesystem, verify every path and reject symlinks. After the drain and stop gates, generate each unit's absolute binary, configuration and environment paths from its verified permit revision. Atomically install that unit's files, reload systemd and verify the loaded paths and graph digest before start. Never switch a shared symlink. Rebuild volatile files after reboot. Retain credentials only while needed and preserve compatible binaries for parked queues.

Journal each unit's revision, presence, graph digest, boot, invocation and last verified stop separately. Staging leaves installed state unchanged. For mutations check `ExpectedRevision` against the addressed unit's running revision or verified last stopped revision, using the prepared revision on first boot. For an omitted forwarder record `ABSENT` against the revision that omitted it and prove no slot, job, process or listener. Use that revision when adding it back. Host-wide mutations check the Collector. After the forwarder moves to `r0042`, a stopped `r0041` Collector still requires `ExpectedRevision=r0041`. Use [read-only inspection](#read-only-inspection) to reconcile partial transitions before rollback or retry.

The [runtime environment](../specifications/rendered-configs.md#inputs-and-local-ports) supplies `OTEL_PRIVATE_IP`, `OTEL_TLS_CERT_FILE` and `OTEL_TLS_KEY_FILE` for ingress. Set `OTEL_WAL_DIRECTORY=/var/lib/otelcol/wal` only on verified WAL mounts. Supply `CLICKHOUSE_USERNAME` and `CLICKHOUSE_PASSWORD` only to a ClickHouse writer. Keep Ubuntu's `ca-certificates` current. [ClickHouse Cloud](../specifications/collector.md#clickhouse) uses system roots for verified TLS. Do not install a separate CA file, change global trust or override `SSL_CERT_FILE` or `SSL_CERT_DIR`.

Generate the environment file with systemd-compatible escaping, never by sourcing arbitrary shell text. Prevent environment dumps, debug payloads and core dumps. The forwarding service alone receives A's URL or B's header values. Restrict local access to its loopback ports 14318 and 14319 to the Collector service identity. See the [permission matrix](../security/controls.md#permission-matrix).

Install a persistent default-deny firewall for both IMDS addresses before starting any untrusted service. Permit only root and the explicitly identified bootstrap and managed-agent principals. Block forwarded access, remove network administration privileges from untrusted units and verify denial for data-service and unrelated UIDs after every reboot. Failed firewall verification blocks activation.

### Local credential and sender services

T11 orders the applicable root-managed systemd units after `otel-prepare.service`. Use `Type=notify`, `NotifyAccess=main`, a bounded startup timeout and `Restart=no`. Only signal readiness after loading the verified policy and opening the required socket. Add `BindsTo=` and `After=` for each required service to the Collector. Keep the services available through shutdown and final inspection. On loss block new work, close admission, alert and reconcile before controlled restart.

Use Unix stream sockets under `/run/otel-control/` (root-owned, no client writes to the directory), mode 0660 `root:otelcol`. Both ends verify `SO_PEERCRED`. The privileged daemon additionally checks its client's expected executable, live PID, process start, UID, systemd unit and invocation. The unprivileged client requires the expected root-owned directory and socket, safe modes and peer UID 0. Never require it to inspect a root daemon's [restricted executable link](https://man7.org/linux/man-pages/man5/proc_pid_exe.5.html) or elevate its privileges. Accept only the authorised client for each verb. Frame each message as a four-byte big-endian length and one UTF-8 JSON object of at most 16 KiB. Require version 1, request ID and a matching reply within five seconds. Reject invalid lengths, duplicate or unknown fields, unexpected peers and timeouts. Never log frames.

After `HELLO`, keep one FIFO per WAL route and signal or Kafka group and partition. Allow up to 128 active keys and 256 waiting requests per connection. A NACK, timeout or missing response must hold the affected work. One journal event may bind at most 96 item IDs. The host retains up to 4,096 active items and 1,024 recent transitions per route and signal. Require proof from the independent journal for evicted history. Keep producer `request-<sequence>` IDs separate from partition `claim-<epoch>-<sequence>-<UUIDv4>` IDs. See the [sender and journal limits](../implementation/host.md#sender-and-journal-limits) before sizing or upgrading either side.

- **MSK ingress and egress.** T11 runs `otel-credential-broker.service` as root on `credentials.sock`. Set `AWS_CONFIG_FILE=/run/otelcol/aws/config` and `AWS_EC2_METADATA_DISABLED=true` for the Collector. The root-owned default profile specifies `credential_process = /usr/local/bin/otel-credentials`. Only that unprivileged child of the approved Collector can request `GET` with no arguments. The broker selects the host's single assigned Kafka role. Return only its temporary session to the client, which emits the SDK's `Version`, `AccessKeyId`, `SecretAccessKey`, `SessionToken` and `Expiration` JSON to the requesting SDK. Deny role selection, fallback credentials and forwarder access. Test refresh across expiry and fail closed on renewal failure.
- **MSK ingress, MSK egress and WAL replay.** T28 supplies `observe-sender` for `otel-observe-sender.service` on `sender.sock`. Only the root helper can arm, inspect or seal a launch. Before exec, `consume-start collector` arms the protected journal with the start ID, boot, invocation, revision, routes and the producer baseline, inventory or Kafka position reference. For ingress bind the original request, derived records and [final broker callbacks](../specifications/monitoring.md#sender-accounting), independent of caller lifetime. Return their bounded settlement evidence through `inspect`. Require an acknowledged `HELLO` from the actual Collector main process before dispatch. Follow [sender accounting](../specifications/monitoring.md#sender-accounting) with sequenced `BEGIN`, child attempt and return, and `END` events carrying start and dispatch IDs, route, signal, batch or record identity, applicable attempt ID and bounded outcome. Acknowledge each durable record by sequence before advancing. A gap, full journal, missing acknowledgement or disconnect blocks sends and clean handoff. Preserve outstanding work across failures.
- **MSK egress and WAL replay.** Run `otel-monitor.service` separately so a blocked metric publication cannot delay sender acknowledgements. Hold on loss of observer evidence. Distinguish normal, time-limited startup and planned shutdown from continuity faults.
- **MSK egress only.** T22's root `otel-disposition-client.service` verifies the guard and start slot on `disposition.sock` at registration. Authenticate subsequent requests locally against the sealed session without reading the fleet control record per delivery. Use the instance profile, separate from Kafka credentials, to sign [private REST `POST /dispositions`](../architecture/cdk-contract.md#msk-record-dispositions) with SigV4. Require [current assignment and epoch](../automation/protocol.md#guarded-partition-ownership) before sending or marking.
- **EBS ingress and WAL replay only.** T18's root `otel-journal.service` accepts events on `journal.sock` only from the verified Collector under its matching permit. Sign [`POST /journal/events`](../architecture/cdk-contract.md#external-ebs-evidence) with the instance role. Require synchronous, matching receipts at each [journal boundary](../specifications/durability.md#independent-ebs-recovery-evidence). Preserve unresolved work on missing proof. Give MSK hosts no journal socket or access.

On all four roles, each socket registration checks the installed routes, route generation and applicable baseline against the current permit. A change requires a new authorized start. The host validates recovery metadata before moving files from staging.

For EBS ingress and WAL replay, the host verifies the queue generation against the WAL registry and records it at installation. Both permit consumption and socket registration require the same generation and writable mount. Renewing a short lease cannot authorize a different queue generation.

For WAL replay, installation also records the operation, original recovery and route generations, verified source volume, original writer, snapshot, inspection volume and digest, reader and any proof of delivery or reconciliation. The host checks these against the recovery record before consuming the permit, at sender `ARM` and at each service’s `HELLO`. A changed source, recovery generation or inspection blocks registration even if the queues still match.

The host also checks the installed queue selection against the current recovery, permit, inspection digest and credential binding. Neither frame accepts a queue list. The sender and journal each require the exact route and signal before acknowledging a dispatch or posting an event. For example, approval for A logs and B metrics excludes A metrics and B logs. Any mismatch blocks that operation. A rejected sender event also marks the generation incomplete.

## Verify the Nitro disk before mounting

The launch name `/dev/sdf` is an EC2 attachment label. [Nitro exposes EBS IDs through NVMe serial numbers](https://docs.aws.amazon.com/ebs/latest/userguide/identify-nvme-ebs-device.html). The enumeration order can change at boot. The example inventory expects `vol-0123456789abcdef0`, local serial `vol0123456789abcdef0` and filesystem UUID `89abcdef-0123-4567-89ab-cdef01234567`.

1. Resolve the controller record for this instance and operation. Require one matching, encrypted gp3 attachment in the expected AZ with deletion on termination disabled. Check owner, KMS key, role tags, volume ID and any recovery claim. Wait for tags and attachment visibility within the registration deadline. Before mounting require either a creation-only `ENROLLING` record for a verified blank disk or a [permitted existing disk](../automation/protocol.md#wal-open-and-replay). Never mount an uncertain, nonempty or parked original on reboot. Even mounting XFS can change disk contents.
2. Enumerate whole disks after udev settles. Normalise only the expected optional dash in an EBS serial. Require a unique matching disk with the Amazon EBS model. Reject the root device, any ancestor of the root filesystem, instance storage, unexpected partitions, holders, another mount or an ambiguous serial.
3. A new disk can be initialised once with unpartitioned XFS only when the controller's creation record identifies it as new, the exclusive claim is current and device inspection proves absence of partitions and signatures. Journal the intent and serial durably **before** initialisation, then record the UUID and result. A timeout between initialisation and registration requires inspection. Never initialise an unknown disk, a recovered volume or one with any existing signature. A previously journaled operation may supply evidence for reconciliation but cannot grant a second format.
4. For an existing disk, compare the actual XFS UUID with the inventory and confirm the UUID symlink resolves to that exact NVMe device. Reject duplicate UUIDs. Generate the following [systemd mount unit](https://www.freedesktop.org/software/systemd/man/latest/systemd.mount.html) in `/run/systemd/system/var-lib-otelcol-wal.mount` after inspection. Mount by [filesystem UUID](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-using-volumes.html). Repeat the identity check after mounting, before enabling writes.

```ini
[Unit]
Description=Verified example Collector XFS queue volume
Before=otelcol.service

[Mount]
What=/dev/disk/by-uuid/89abcdef-0123-4567-89ab-cdef01234567
Where=/var/lib/otelcol/wal
Type=xfs
Options=rw,nodev,nosuid,noexec
TimeoutSec=60
```

The privileged preparation helper loads the generated unit, asks systemd to mount it and verifies the read-write mount, filesystem type, device number, UUID and directory permissions. It publishes only these non-secret facts to the local health guard. A later identity change immediately closes readiness and stops intake. Refuse any fallback to root storage.

### Enrol a new active disk

1. The `refreshCollectors` launch observer in `observe-launch` mode verifies the current launch hook, group, template, instance and AZ. Read `DescribeInstances` and `DescribeVolumes`, exclude the actual root mapping, require one matching `/dev/sdf` attachment with the approved encryption, deployment tag and retention settings. For a fresh replacement after parking, require an equivalent controller-owned replacement intent and an isolated host. Never infer eligibility from a path or deployment tag alone.
2. Only the trusted enrolment writer may assume the WAL tagging role. Narrow its session to `ec2:CreateTags` on the verified volume ARN, for example `arn:aws:ec2:ap-southeast-2:111122223333:volume/vol-0123456789abcdef0`. Require existing `DeploymentId=example`, both exact requested values `StorageRole=wal` and `AllowWalGrowth=true`, and no other tag keys. Verify the mapping and tags again before recording the new, unformatted data volume. Never grant tagging to the host or growth handler. Never mark a replay clone eligible for growth.
3. Issue a creation-only `ENROLL#i-0123456789abcdef0` intent and `ENROLLING` disposition linked to that exact new device under current host and volume leases. On first launch the boot preparation unit waits for this record. On replacement the host must stay in Standby through a [controller-requested reboot](../automation/protocol.md#replace-a-live-disk-in-standby). A new boot reruns the privileged oneshot. Require a boot ID different from the one bound to the replacement request. Never reuse a completed oneshot for an unrelated disk.
4. The privileged preparation unit follows the one-time creation and mount procedure above. It sets `981:981` ownership only on a new filesystem, [regenerates the disk metrics configuration](#inspect-and-extend-xfs) and leaves the units stopped. Return the boot ID, data volume, creation journal status, NVMe serial, XFS UUID, mount identity and permissions through a fenced `inspect`. Inspection cannot initialise, mount or activate anything.
5. The controller validates the individual invocation and independently rechecks the EC2 attachment. Persist the receipt in `HOST#example#i-0123456789abcdef0`. Require new `disk_used_percent`, `disk_free` and `disk_total` samples after this mount with the actual dimensions. Record sample times and measurement identity. Conditionally bind the UUID and transition `ENROLLING → NEW_EMPTY` at `DEPLOY#example` and `WAL#vol-0123456789abcdef0` under current host and volume generations. A duplicate must match exactly. Missing registration, a conflicting UUID or unverified fresh metrics blocks the start permit and traffic.
6. Registration ends here. The first writer requires an independent permit, a transition to `OPEN` and the final checks below. On a replacement boot, return from preparation with both units stopped and wait for the controller's new `activate` action. Verify the installed predecessor and restaged target separately. Never fetch a disabled predecessor's credentials or open a preserved original.

### Service ordering

The boot target runs `otel-prepare.service` as a oneshot with `RemainAfterExit=yes`. Publish preparation state to SSM and exit with both data units stopped. Neither unit can start if preparation fails. A separate launch helper ordered **after** preparation polls the assigned slots and permits every 5 seconds on a normal launch. Neither data unit depends on the helper completing. Disable this launch path on replacement and recovery boots. Only `activate` or `replay-wal`, respectively, may initiate their starts.

1. During preparation or fenced staging, persist a separate challenge for each required unit under the local lock with the boot ID, unit, prepared revision, graph digest, routes and storage identity. A fenced `inspect` only reads those challenges. Resolve outstanding grants before replacing a challenge. For SSM use a separate `activate` or `replay-wal` action ID per unit. Bind the unit and its [one-use permit](../automation/protocol.md#start-permits-and-route-changes) in the trusted intent. Only the Collector grant can transition a WAL to `OPEN`.
2. Use the same synchronous sequence for launch, activation, rollback and replay. Start the required forwarder first. Run `otel-forwarder.service` as `otel-forwarder` with `Requisite=otel-prepare.service`, `After=otel-prepare.service`, `Type=notify`, `NotifyAccess=main` and `Restart=no`. Its last pre-start command is `ExecStartPre=+/usr/local/sbin/otel-control consume-start forwarder`. The main process sends `READY=1` only after loading the approved routes and credentials and binding exactly the enabled loopback listeners and restricted metrics endpoint.
3. Wait for that start job to succeed. Independently verify the running invocation, route digest, ownership of the expected sockets on 14318 and/or 14319, absence of disabled listeners and a valid response at `127.0.0.1:8889/metrics`. Return from the forwarder action. Only after a fresh `inspect` confirms readiness may the controller grant the Collector permit and issue its start. Repeat the local forwarder checks in `consume-start collector` immediately before consuming its own permit. When no route requires forwarding, require the forwarder stopped and both route sockets absent. Ordering alone or a queued `--no-block` job cannot prove readiness.
4. Bound both starts by their permit and action deadlines. On failed notification, missing or stale evidence, a changed invocation or timeout, refuse the Collector start, keep admission closed and reconcile both slots and any running process. A fresh `inspect` must confirm each actual systemd invocation, revision, graph and listener set before the controller confirms that unit. Keep hook heartbeats independent.

Use the following Collector service for a permit selecting `r0042`. Generate the corresponding revision paths in the WAL drop-in and forwarder unit too.

```ini
[Unit]
Description=OpenTelemetry Collector Contrib
Requisite=otel-prepare.service
After=network-online.target otel-prepare.service otel-forwarder.service
StartLimitIntervalSec=300
StartLimitBurst=3

[Service]
Type=simple
Slice=otelcol.slice
User=otelcol
Group=otelcol
UMask=0077
EnvironmentFile=/run/otelcol/r0042/collector.env
ExecStartPre=/opt/otel/releases/r0042/otelcol-contrib validate --config=/run/otelcol/r0042/collector.yaml
ExecStartPre=+/usr/local/sbin/otel-control consume-start collector
ExecStart=/opt/otel/releases/r0042/otelcol-contrib --config=/run/otelcol/r0042/collector.yaml
Restart=no
KillSignal=SIGTERM
TimeoutStopSec=90s
SendSIGKILL=no
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
LimitCORE=0
```

Generate exactly one `/etc/systemd/system/otelcol.service.d/role.conf` with the following `[Unit]` entries. Check the loaded dependencies after every reload. Keep the admission service off egress and replay hosts.

| Role | Required services | Startup order |
| --- | --- | --- |
| EBS ingress | `BindsTo=otel-admission.service otel-journal.service` | `After=otel-admission.service otel-journal.service` |
| MSK ingress | `BindsTo=otel-admission.service otel-credential-broker.service otel-observe-sender.service` | `After=otel-admission.service otel-credential-broker.service otel-observe-sender.service` |
| MSK egress | `BindsTo=otel-credential-broker.service otel-observe-sender.service otel-disposition-client.service otel-monitor.service` | `After=otel-credential-broker.service otel-observe-sender.service otel-disposition-client.service otel-monitor.service` |
| WAL replay | `BindsTo=otel-observe-sender.service otel-journal.service otel-monitor.service` | `After=otel-observe-sender.service otel-journal.service otel-monitor.service` |

Add `/etc/systemd/system/otelcol.service.d/wal.conf` only for EBS ingress and replay. [Requisite and After](https://www.freedesktop.org/software/systemd/man/latest/systemd.unit.html) require an already active mount without starting it. Never pull the mount into a service start with `BindsTo=`, `Requires=` or an automount. The unprivileged preflight helper compares the live mount with the trusted preparation receipt on every start. The bound admission service or replay observer must continue watching that identity. On loss or change block admission and sends, stop the Collector and preserve the WAL.

```ini
[Unit]
Requisite=var-lib-otelcol-wal.mount
After=var-lib-otelcol-wal.mount
AssertPathIsMountPoint=/var/lib/otelcol/wal

[Service]
ExecStartPre=
ExecStartPre=/opt/otel/releases/r0042/otel-check-wal
ExecStartPre=/opt/otel/releases/r0042/otelcol-contrib validate --config=/run/otelcol/r0042/collector.yaml
ExecStartPre=+/usr/local/sbin/otel-control consume-start collector
ReadWritePaths=/var/lib/otelcol/wal
```

The empty `ExecStartPre=` resets the inherited list so the WAL check runs first. The [privileged command prefix](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html) applies only to the fixed, root-owned start helper. It accepts no caller paths or shell text. `consume-start` is local to the unit, never an SSM verb. Disable any other respawn path.

Under a local exclusive lock, verify the live boot challenge, unconsumed permit, slot, unit, generations, deadline, graph digest, identity, storage and route permissions via strongly consistent controller inputs. For an isolated replay verify the [recovery branch](../automation/protocol.md#isolated-replay-permits) against the current `RECOVERY#` and `ROUTES` records instead of requiring an open rollout grant. Match the recovery credential binding and block on any unauthorized route, paused recovery or changed generation. Journal the consumed challenge and systemd invocation with sync and atomic rename before returning. Never hold the action lock across a call that waits for this pre-start helper. On stale or uncertain approval fail the unit and leave the slot unresolved for inspection. Reboot, automatic recovery, direct systemd start, rollback and replay cannot reuse a permit. A start racing a fence must be reconciled through [verified withdrawal or abort](../automation/protocol.md#close-a-route-without-racing-a-join), including any queued job. The minute reconciler may initiate a fresh controlled start only after disposition of the previous unit and WAL.

### Forwarder socket ownership

Reserve `otelcol.slice` for the Collector alone. Install the following restrictions in `/etc/systemd/system/otelcol.slice` for every role. Also deny `tcp:14317` in this slice outside EBS ingress.

```ini
[Slice]
SocketBindDeny=tcp:14318-14319
SocketBindDeny=tcp:8889
```

T11 reserves TCP 14318, 14319 and 8889 for the forwarder for the lifetime of the boot, including service failure. Place its root-managed service alone in a dedicated top-level slice, outside `system.slice`. Before starting untrusted workloads, enforce [SocketBindDeny](https://man7.org/linux/man-pages/man5/systemd.resource-control.5.html) for `tcp:14318-14319` and `tcp:8889` on every other workload slice including system, user and machine slices. Cover both IP families, wildcard binds and any additional slices. Restrict creation of new slices, movement between control groups, descriptor passing, network administration and BPF changes to trusted management. Give the forwarder a dedicated non-login UID. Refuse startup unless the host supports and enforces these controls, the ports are outside automatic allocation and there is no other listener. Keep the outgoing Collector UID restriction independently.

Verify actual listener ownership continuously and on any service transition. A missing forwarder must leave failed connects and retryable work, with no replacement listener until fresh activation. On policy loss isolate local forwarding, alert and reconcile exposed attempts as ambiguous before resumption. After startup a forwarder failure must preserve retryable work and keep healthy destinations available.

### Ingress admission and readiness

T11 runs `otel-admission.service` as root on ingress hosts. Order the Collector after it and bind the Collector to it. Signal service readiness once the default-deny rules are verified. Keep access to both private TLS listeners on 4317 and 4318 closed even while the Collector is binding. Monitor the actual process, revision, sockets, served certificates, `127.0.0.1:13133/healthz` and durable admission. Before starting a ClickHouse writer verify schema, identity, TLS and discovery grants.

1. For a verified empty EBS start reserve TCP 14317 exclusively for the Collector using its own top-level slice and `SocketBindDeny=tcp:14317` on every other workload slice as [above](#forwarder-socket-ownership). Verify the serving process owns exactly `127.0.0.1:14317` for this receiver. Independently restrict connects to the admission unit's trusted helper. Only after a successful first scrape allow that helper to send the [marker fixture](../specifications/collector.md#empty-ebs-marker-verification) for this permit's `probeId` by plaintext loopback OTLP/gRPC to **main only**. Never send probes to A or B. Close the exception after use.
2. Report bounded probe status through `inspect`. The controller checks the private Automation verifier's readback. The admission service strongly reads the exact slot and permit and requires `PASS` with `RUNNING` for the same probe, start, boot, invocation, process start, revision and schema. MSK ingress requires its own verified `RUNNING` and broker admission without the marker.
3. Open the TLS listeners only through the NLB security group and atomically publish a short-lived root-owned receipt at `/run/otel-control/admission.json`. Refresh only while checks hold. The unprivileged `otel-readiness.service` consumes only that receipt, exposes `/readyz` privately on 13134 to the NLB group and reports certificate expiry from the observed chain. It has no controller or firewall authority. On stale proof, restart or supervision failure invalidate the receipt and close ingress, with expiring firewall allowances as a backstop. A destination outage alone does not evict a host with durable capacity.

For both MSK fleets and WAL replay require the [sender baseline](#local-credential-and-sender-services) and, for ClickHouse, the [first-insert guard or qualified build](../specifications/collector.md#startup-and-replay-gate) before joining or opening backlog. Block startup on missing protection.

Ingress gets 90 seconds for clean process exit after the [15-minute drain gate](rollouts.md#shared-drain-gate). MSK egress includes shutdown and broker handoff within its 15 minutes. On timeout keep the instance isolated, its start slot unresolved and its data protected. Never force-kill a hung writer or detach a mounted disk. If local shutdown is impossible, require an authorised EC2 stop after ASG isolation, independently verify compute fencing and treat the volume as crash-consistent through [snapshot recovery](../automation/protocol.md#wal-open-and-replay).

## SSM action boundary

Use a separate immutable Command document per verb, schema `2.2`, exactly one document version `1` and a single Linux step named `control`. A revised document requires a new resource name and reviewed ARN. Pin the [exact ARN, version and SHA-256](../automation/protocol.md#ssm-command-contract) on each dispatch. An operator who may inspect a host does not thereby have permission to activate a release or grow a disk. Never accept arbitrary shell commands, paths, storage device names, URLs or credential text as document inputs.

| Document | Literal helper verb | Host effect after validation |
| --- | --- | --- |
| `otel-example-StageRevision-v3` | `stage` | Verify the target release, render protected inputs and validate the staged graph. Keep the serving process intact |
| `otel-example-InspectCollector-v3` | `inspect` | [Read both unit states](#read-only-inspection) even when the installed revision is unknown or differs from the controller's record. No `ExpectedRevision` |
| `otel-example-StopCollector-v3` | `stop` | Require the approved isolation, cancellation or handoff phase for the role. Seal starts, cancel queued jobs, request graceful stop and verify exit |
| `otel-example-ActivateRevision-v3` | `activate` | Select the staged revision, start the permitted unit and verify what actually loaded. Use fresh actions with the prior revision for rollback |
| `otel-example-GrowWal-v3` | `grow-wal` | Extend the verified, mounted data filesystem after the cloud resize. Report measured geometry |
| `otel-example-UnmountWal-v3` | `unmount-wal` | Require fenced and stopped readers and writers, verified volume identity and no holders. Stop the generated mount unit, disable remount and confirm absence of all mounts by device. No lazy or forced unmount |
| `otel-example-InspectWalCopy-v3` | `inspect-wal-copy` | Start one offline reader on the fenced disposable inspection clone only. Never start the Collector, forwarder or replay |
| `otel-example-ReplayWal-v3` | `replay-wal` | On the isolated host use the trusted intent to select mount-only preparation or a separate unit start for eligible queues with a compatible reader and one-use permit. Keep live ingress closed |

All parameters are strings. Constrain identifiers with allowlists and anchored patterns. Use [environment-variable interpolation](https://docs.aws.amazon.com/systems-manager/latest/userguide/documents-syntax-data-elements-parameters.html) and require [SSM Agent 3.3.2746.0 or later](https://docs.aws.amazon.com/systems-manager/latest/userguide/parameter-troubleshooting.html). Fail closed when a required variable is absent. This illustrative stage document demonstrates how a fixed command receives validated identifiers.

```yaml
schemaVersion: '2.2'
description: Stage a verified revision for one example host
parameters:
  DeploymentId:
    type: String
    allowedValues: [example]
    interpolationType: ENV_VAR
  OperationId:
    type: String
    allowedPattern: '^[a-z0-9][a-z0-9-]{0,95}$'
    interpolationType: ENV_VAR
  ActionId:
    type: String
    allowedPattern: '^[a-z0-9][a-z0-9-]{0,95}$'
    interpolationType: ENV_VAR
  HostGeneration:
    type: String
    allowedPattern: '^[1-9][0-9]{0,15}$'
    interpolationType: ENV_VAR
  ExpectedRevision:
    type: String
    allowedPattern: '^r[0-9]{4,}$'
    interpolationType: ENV_VAR
  Revision:
    type: String
    allowedPattern: '^r[0-9]{4,}$'
    interpolationType: ENV_VAR
mainSteps:
  - action: aws:runShellScript
    name: control
    precondition:
      StringEquals: [platformType, Linux]
    inputs:
      timeoutSeconds: '120'
      runCommand:
        - exec /usr/local/sbin/otel-control stage
```

The helper reads `SSM_DeploymentId`, `SSM_OperationId`, `SSM_ActionId` and `SSM_HostGeneration` for every action. Every verb except `inspect` also requires `SSM_ExpectedRevision`, including `inspect-wal-copy`. Stage and activate add `SSM_Revision`. Growth, unmount, copy inspection and replay add `SSM_VolumeId`, `SSM_VolumeGeneration` and `SSM_FilesystemUuid`. Only growth adds `SSM_TargetGiB`. Only copy inspection adds `SSM_SnapshotId` and `SSM_SourceVolumeId`. Validate numeric values as bounded integers and reject any input inconsistent with the trusted operation. Never interpolate inputs into shell text.

1. For `deploy-r0042-01` and `stage-001`, take a local action lock. Read the [host projection](../automation/protocol.md#ledger-and-fencing) from `otel-example-control` using `pk=DEPLOY#example` and `sk=INTENT#i-0123456789abcdef0#deploy-r0042-01#stage-001`. Verify the verb, deployment, local instance `i-0123456789abcdef0`, expiry, expected `r0041` and requested `r0042`. Only `ISSUING` or `OBSERVING` permits action execution. A service start also requires its own permit. Resolve the manifest from `RELEASE#example` and `REV#r0042`. The host has no operation-partition access or ledger write permissions.
2. Check the host lease at `DEPLOY#example` and `LOCK#HOST#i-0123456789abcdef0`. The owner must match and the host generation must be `18`. Inspect the volume lease for storage actions. Use strongly consistent reads immediately before effects. Reject a new mutation unless more than 60 seconds remain on each applicable lease. Keep deployment, host and volume generations distinct. Observe the pending egress route fence on restarts and scale-out.
3. Record the non-secret input digest and intended effect before acting. Store results by operation and action in the host journal using a temporary file, sync and rename. An identical completed action returns its stored result without repeating the effect. Reject reuse with different inputs. Re-observe incomplete work before deciding whether to continue. An old action result alone cannot prove current readiness.
4. Enforce the action's absolute 120-second start deadline on the host. The dispatcher's `SendCommand.TimeoutSeconds = 120` limits delivery. The plugin's separate `timeoutSeconds` limits execution after start. Within its five-minute command observation budget the controller checks actual effects, renews leases and services lifecycle hooks independently. A late response requires reconciliation.
5. Return a bounded JSON result on standard output with zero exit status only on verified success. Use a nonzero exit status and sanitised failure reason for refusal, timeout or uncertainty. Verify the individual invocation, step and instance with the [Run Command status rules](https://docs.aws.amazon.com/systems-manager/latest/userguide/monitor-commands.html).

```json
{
  "schemaVersion": 1,
  "actionId": "stage-001",
  "instanceId": "i-0123456789abcdef0",
  "hostGeneration": 18,
  "status": "OK",
  "observedRevision": "r0041",
  "stagedRevision": "r0042"
}
```

This example still serves `r0041`. After isolation and the verified drain, activate the forwarder and confirm B's listener ready and A's listener absent. A separate `activate-001` action must show the `r0042` Collector running. If A has parked work, retain the original volume and locked snapshot, then enrol a fresh active disk before activation. Only the controller returns a healthy host to service.

### Read-only inspection

`InspectCollector-v3` takes only the four common parameters. Require the authorised caller, pinned document, exact deployment and local instance, current operation and action intent, permitted phase, live lease owner and generation, local lock and deadline. Reject stale authority. Never require the caller to predict a revision or refuse a valid observation because the host state is unexpected or unknown. After a lost response use a fresh inspection action ID.

Return a bounded, sanitised sample with boot ID, sample time and one record each for `collector` and `forwarder`. Report prepared, installed, staged, last stopped and running revisions separately, graph digest, challenge if present, slot, queued job, invocation, PID and process start, listeners, readiness and relevant journal evidence. Distinguish verified `ABSENT`, stopped and `UNKNOWN` states. Include applicable mount identity, offline reader, queue and in-flight observations. Exclude TCP `LISTEN` and `TIME_WAIT` from active ingress counts. Missing evidence stays unknown. A successful inspection establishes only what was observed. It never changes a challenge, starts a unit, mounts storage or clears a conflicting action.

### Inspect a disposable WAL copy

On recovery boot, wait within the registration budget for a consistent read of `DEPLOY#example` / `RECOVERY#<instanceId>`. Match the isolated host, launch, operation, attempt, source, snapshot, phase and expiry. Verify the [historical revision, registered manifest and reader digest](../automation/protocol.md#recovery-artifacts), then prepare that reader before inspection. Keep the data units stopped. Never substitute the active release. Missing or conflicting projection data blocks recovery.

Use separate fenced `stage` actions for inspection and replay with `ExpectedRevision` and `Revision` both set to the historical revision. The first verifies the offline reader without credentials. For replay, reread the projection after inspection and verified detach. Fetch the [derived replay YAML](../specifications/rendered-configs.md#ebs-recovery) only from its approved S3 bucket, key and version. Verify the digest, reader, new clone, queue set, current route permissions and destination identities. Stage only required runtime inputs. Resolve credentials exclusively from the approved recovery projection's `credentialVersions`, reference map and destination IDs. The historical revision selects the reader and layout. Never inherit revoked credentials or use a floating selector. Verify the credential binding again before each unit start. Validate with the historical binary against the verified replay mount. Recheck the projection and unit permit before exec. No caller-supplied location, stage action or inspection result grants a start.

Only the recovery controller may dispatch `inspect-wal-copy` to the isolated recovery host. Bind `VolumeId` and `VolumeGeneration` to the disposable inspection clone, `FilesystemUuid` to the expected XFS UUID, `SnapshotId` to the locked image and `SourceVolumeId` to its detached original. The UUID is shared by restored copies. Require the exact [claim and lineage](../automation/protocol.md#wal-open-and-replay), current host, source and clone leases, matching AZ and verified [Nitro identity](#verify-the-nitro-disk-before-mounting). Reject the source, any live or replay disk, a second attachment, a conflicting job or a stale intent before mounting.

1. Seal both data-service starts and verify absence of serving processes and queued jobs. Journal the dedicated inspection mount and reader invocation. Keep any XFS journal recovery confined to this copy. Require a verified read-only view for the pinned, release-compatible offline reader. Deny network access to that reader and provide no destination credentials. Never format, repair, initialise missing queue state or invoke Collector startup to inspect a queue.
2. Return a bounded launch receipt. Fresh `inspect` actions observe that same job through exit. Record its reader digest, source and copy identities, per-queue metadata, pending ranges, dispatched counts, decodability results and inventory digest. Return only bounded, sanitised evidence. Missing entries, an incomplete scan, an unknown gap or unreadable state blocks replay. Reconcile an interrupted command against the journal and actual job before taking another action.
3. Verify reader exit, no holders and `unmount-wal` for that copy. The controller independently verifies normal detach and records the inspection copy as held. Preserve and isolate on uncertainty. Never promote this disk to `REPLAY_READY`. Only a fresh, distinct clone of the same protected image may enter the [replay workflow](../automation/workflows.md#recover-a-retained-wal).

### Mount-only replay preparation

For [`PREPARE_MOUNT`](../automation/protocol.md#mount-the-replay-clone) execute only the mounting branch of `replay-wal`. Verify the signed-off inspection result, boot and operation, live leases, replay purpose, snapshot lineage, untouched clone attachment, Nitro serial, unpartitioned XFS UUID and empty mount point under the local action lock. Require no other mount or matching UUID, no serving processes and no unit permits. Journal and sync the identity before a normal XFS mount at `/var/lib/otelcol/wal`. Any journal recovery occurs only on this disposable replay clone. Never format, initialize queues, repair or open a database.

Sync a receipt with action, boot, volume, generation, device, UUID, mount ID and verified writable path. Bind later checks to that same mount. Reconcile an interrupted mount with `inspect`. A different boot, conflicting evidence or uncertain mutation blocks reuse. Require `REPLAY_MOUNTED` before final staging. Each `START_UNIT` must verify the same live mount and a fresh unit permit. A missing mount fails the start without remounting.

When [confirmed deliveries remain physically dispatched](../implementation/recovery.md#when-the-sink-confirmed-delivery-before-a-crash), the mount action starts a separate, one-shot `otel-reconcile-wal` job. Only the replay role installs it. The mounting code itself never opens the databases. The job runs as `otelcol` with private networking, no capabilities, a fixed WAL path and a bounded plan on standard input. The [host verifier](../../scripts/ubuntu/clone-reconciliation.ts) matches the archived inspection to the exact selected queues and verifies the executable digest before launch. Check a fresh job observation and successful output before staging, starting or unmounting. The ordinary inspection executable has no write mode.

## Inspect and extend XFS

Merge this [Classic CloudWatch Agent disk configuration](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-Agent-common-scenarios.html) into the root-managed `/opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json` after verifying the active WAL mount. Preserve the built-in instance expression. Inject the **actual verified volume ID** as a literal custom dimension for this mount only. Never copy the example volume ID to other hosts.

```json
{
  "metrics": {
    "namespace": "CWAgent",
    "append_dimensions": { "InstanceId": "${aws:InstanceId}" },
    "metrics_collected": {
      "disk": {
        "resources": ["/var/lib/otelcol/wal"],
        "measurement": ["used_percent", "free", "total"],
        "metrics_collection_interval": 60,
        "drop_device": false,
        "append_dimensions": { "VolumeId": "vol-0123456789abcdef0" }
      }
    }
  }
}
```

On every boot or attachment change regenerate and atomically replace the complete configuration. Have the privileged helper apply it through the agent control tool. Require successful translation, agent health and fresh series before enrolment or growth.

```bash
/opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -s -c file:/opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json
```

Verify fresh `disk_used_percent`, `disk_free` and `disk_total` series using their complete emitted dimension sets. Match the instance, volume, mount, filesystem and current device before consulting the growth policy. Never substitute host-wide or root metrics. After reattachment, restart the trend window on the new identity and keep historical measurements for incident analysis.

These local reads show the evidence required by the inspection action. Run only on the intended host with authorised diagnostics. The NVMe example assumes inventory already resolved `/dev/nvme1n1` on this boot. Do not persist that name or use it to select a volume on another boot.

```bash
systemctl is-active snap.amazon-ssm-agent.amazon-ssm-agent.service
systemctl is-active amazon-cloudwatch-agent.service otelcol.service
systemctl show otelcol.service otel-forwarder.service --property=MainPID,ActiveState,SubState,NRestarts,InvocationID,FragmentPath,DropInPaths
findmnt --target / --output TARGET,SOURCE,FSTYPE,MAJ:MIN
lsblk --bytes --output NAME,TYPE,PKNAME,MAJ:MIN,SIZE,MODEL,SERIAL,FSTYPE,UUID,MOUNTPOINTS
nvme id-ctrl -V /dev/nvme1n1
findmnt --mountpoint /var/lib/otelcol/wal --output TARGET,SOURCE,FSTYPE,UUID,MAJ:MIN,OPTIONS
blockdev --getsize64 /dev/nvme1n1
xfs_info /var/lib/otelcol/wal
df --block-size=1 /var/lib/otelcol/wal
```

Evaluate the exact mount before interpreting `df`. A parent filesystem can satisfy a directory lookup after the mount is lost. Compare the serial, device number and UUID to the controller record. On a reboot the device name may change while the volume and filesystem identities remain stable.

### Example growth decision

The [durable expansion workflow](../automation/workflows.md#ebs-expansion-and-recovery) owns `ModifyVolume`. The host helper has no permission to call it. Assume the forecast fits the minimum step. The requested target is `ceil(343 × 1.5) = 515 GiB`. The next minimum would be `ceil(515 × 1.5) = 773 GiB`, above the approved 700 GiB ceiling. Alert on this limitation after the first expansion. Never issue a partial second increase.

| Required observation | Example |
| --- | --- |
| Target instance and WAL | `i-0123456789abcdef0` and `vol-0123456789abcdef0` |
| Volume generation at the [growth decision](../automation/protocol.md#wal-operations) | `9` for `grow-wal-0042-01`. Bind the filesystem action to the current generation if the controller reacquires the lease |
| Filesystem | Mounted, writable, unpartitioned XFS, UUID `89abcdef-0123-4567-89ab-cdef01234567` |
| Original device size | 368,293,445,632 bytes |
| Approved new device size | 552,977,039,360 bytes |
| Service state | Matching EBS modification in `optimizing` or `completed` |

1. Verify the current host and volume leases, action deadline, opt-in tags and exclusive attachment. Hold the local storage lock against shutdown, unmount and detach. Recheck the exact mount and device size. A smaller device means wait and observe again. An unexpected larger device requires reconciliation of the competing change.
2. If the filesystem already spans the approved device, verify the recorded result and return without another extension. Otherwise the only permitted mutation is the equivalent of the fixed argument vector below. It is executed by the privileged helper after checks. No caller-provided path, partition edit, format, remount or service restart is part of growth.

   ```json
   ["/usr/sbin/xfs_growfs", "-d", "/var/lib/otelcol/wal"]
   ```

3. Follow the [AWS Linux filesystem extension procedure](https://docs.aws.amazon.com/ebs/latest/userguide/recognize-expanded-volume-linux.html). Compare pre- and post-growth XFS data blocks and block size, filesystem capacity and free bytes. Require the same device, mount and UUID with geometry consistent with the enlarged disk. Filesystem overhead makes usable bytes smaller than the raw device. Concurrent writes may change free space during the check.
4. Report observations to the controller. Require fresh CloudWatch disk measurements for this volume, recalculate runway and monitor the EBS modification until `completed`. The exporter byte caps do not change. If the device grew but XFS did not, retry only the verified filesystem phase. If telemetry, ownership or device identity is uncertain, preserve the volume, block further mutation and alert.

## Acceptance evidence

Use [V09, V11–V16 and V20](../testing/scenarios.md) to capture boot order, the mount identity before and after a reboot, rejected root and foreign volumes, observed revision transitions, duplicate action handling, interruption before and after growth, live filesystem capacity and eligible queue recovery. A VM proves the Linux behaviour. An authorised AWS run must independently establish Nitro mapping, IAM, lifecycle timing, SSM delivery and real EBS growth.
