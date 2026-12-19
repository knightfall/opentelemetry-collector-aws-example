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

The following CloudFormation fragment illustrates the `LaunchTemplateData` for the EBS ingress group `otel-example-ingress`. Substitute the locked AMI's actual root mapping. Size root storage at least as large as its snapshot. The instance size and I/O values are test inputs subject to [capacity validation](../sizing/capacity.md). The ASG selects the private subnets. Its normal refresh moves from numbered template version `11` to `12`. A compatible SSM-only change leaves the template unchanged.

```yaml
LaunchTemplateData:
  ImageId: { Ref: LockedUbuntuAmiId }
  InstanceType: m7i.large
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
        Encrypted: true
        KmsKeyId: { Ref: RootKeyArn }
        DeleteOnTermination: true
    - DeviceName: /dev/sdf
      Ebs:
        VolumeType: gp3
        VolumeSize: 343
        Iops: 3000
        Throughput: 125
        Encrypted: true
        KmsKeyId: { Ref: WalKeyArn }
        DeleteOnTermination: false
  TagSpecifications:
    - ResourceType: volume
      Tags:
        - { Key: DeploymentId, Value: example }
  UserData: { Ref: EncodedBootstrap }
```

Use a concrete image ID and base64-encoded, non-secret bootstrap payload. Keep user data limited to the deployment identity, role, bootstrap asset version, digest and verified loader. The [launch template volume tag](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-ec2-launchtemplate-tagspecification.html) can affect **both** disks. Never mark all launch volumes eligible for growth. The launch controller checks EC2's instance mappings, root device name, encryption key, AZ, attachment and [volume properties](https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-properties-ec2-launchtemplate-ebs.html). It adds `StorageRole=wal` and `AllowWalGrowth=true` only to the verified `/dev/sdf` data volume and records its ID in the recovery inventory. The host cannot assign those tags.

MSK ingress and `otel-example-egress` omit the second mapping, WAL mount and growth permissions. A recovery host starts with its own disposable root only. The controller attaches the retained data volume in the original AZ after the old writer is fenced. It never registers the recovery host with either NLB target group.

## Prepare the instance

1. **Establish identity.** Read the instance identity document with [IMDSv2](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-instance-metadata-service.html). Verify account, Region, instance, private address, AZ, role, ASG and launch template against the controller's record. Wait for working DNS, time synchronisation and private AWS API connectivity. Keep the launch hook pending. The controller sends the ASG heartbeats.
2. **Install prerequisites.** Use a reviewed Ubuntu package snapshot or mirrored packages with locked versions. Include `ca-certificates`, `util-linux`, `nvme-cli`, `xfsprogs`, `curl` and the dependencies of the bootstrap loader. Verify the [CloudWatch Agent Ubuntu amd64 package and signature](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/download-CloudWatch-Agent-on-EC2-Instance-commandline-first.html) before mirroring. Install the pinned artifact and start independent host monitoring. Use the [Snap SSM Agent](https://docs.aws.amazon.com/systems-manager/latest/userguide/agent-install-ubuntu-64-snap.html) already present on supported Canonical images. Require one running agent, its expected instance identity and Systems Manager online status. A second deb-based agent is a bootstrap error.
3. **Resolve the revision.** Read `/otel/example/active` and the pending operation in `otel-example-control`. Apply the [launch and rollback rules](rollouts.md#coordinate-releases-and-scale-out). Reject a stale candidate override. Obtain the exact S3 object version for `releases/r0042/manifest.json` when selected. Verify the digest and each listed artifact, architecture, component inventory and reader compatibility before executing anything from that release.
4. **Establish storage.** For WAL roles follow the identity and mount gate below. Prepare the local action journal on root storage independently. An unavailable data disk must leave inspection, SSM and host monitoring operational.
5. **Stage and activate.** Resolve only credentials for the selected role and [eligible destinations](../specifications/collector.md). Build the runtime files with a restrictive umask and validate the candidate using the selected binary under the Collector account. Start the required forwarding listeners before the Collector. Publish the observed host revision and readiness. Complete the launch hook after local checks, then verify both NLB registrations for ingress. The host never publishes the deployment's active parameter.

The initial cloud-init run installs the boot units once. Every later boot repeats the identity, release, mount and secret checks through `otel-prepare.service`. Treat an interrupted action journal or an unresolved earlier revision as recovery work. Do not start two writers or blindly continue a previous activation.

### Files and principals

| Path | Owner and mode | Lifetime and purpose |
| --- | --- | --- |
| `/usr/local/sbin/otel-control` | `root:root` 0750 | Verified host helper called by fixed SSM documents |
| `/opt/otel/releases/r0042/` | `root:root` 0755 | Read-only release tree for service users. Binaries 0755 and non-secret manifest 0644 |
| `/opt/otel/current` | Root-owned symlink | One selected release, for example `releases/r0042`. Only the helper can change the parent directory |
| `/run/otelcol/r0042/` | `root:otelcol` 0750 | Volatile `collector.yaml`, `tls.crt` and `tls.key` at 0640 when required. Root-only `collector.env` at 0600 for systemd |
| `/run/otel-forwarder/r0042/` | `root:otel-forwarder` 0750 | Separate service-private route files at 0640. Omit A entirely for `r0042` |
| `/var/lib/otel-control/actions/` | `root:root` 0700 | Atomic, non-secret per-operation journals at 0600. The DynamoDB ledger survives host loss |
| `/var/lib/otelcol/wal` | `root:root` 0000 while unmounted | Empty directory on root. Its parent is root-owned and unwritable by the Collector |
| Mounted XFS root at the same path | `otelcol:otelcol` 0700 | Persistent files owned by a fixed service UID and GID that match on recovery hosts |
| `/etc/systemd/system/otel*.service` | `root:root` 0644 | Unit definitions contain paths and non-secret options only |

Each release directory has a root-managed `runtime` symlink to its corresponding volatile directory. Stage into a separate directory on the same filesystem, verify every path and refuse unexpected symlinks. Replace the `current` symlink by atomic rename only after the drain and stop gates. Bind the forwarder's revision to the same selection. Reconstruct volatile files after a reboot. Clean obsolete credentials after activation or rollback. Keep the known compatible binaries for parked queues.

The [runtime environment](../specifications/rendered-configs.md#inputs-and-local-ports) supplies `OTEL_PRIVATE_IP`, `OTEL_TLS_CERT_FILE` and `OTEL_TLS_KEY_FILE` for ingress. Set `OTEL_WAL_DIRECTORY=/var/lib/otelcol/wal` only on verified WAL mounts. Supply `CLICKHOUSE_USERNAME` and `CLICKHOUSE_PASSWORD` only to a ClickHouse writer. Generate the environment file with systemd-compatible escaping, never by sourcing arbitrary shell text. Prevent environment dumps, debug payloads and core dumps. The forwarding service alone receives A's URL or B's header values. Restrict local access to its loopback ports 14318 and 14319 to the Collector service identity. See the [permission matrix](../security/controls.md#permission-matrix).

## Verify the Nitro disk before mounting

The launch name `/dev/sdf` is an EC2 attachment label. [Nitro exposes EBS IDs through NVMe serial numbers](https://docs.aws.amazon.com/ebs/latest/userguide/identify-nvme-ebs-device.html). The enumeration order can change at boot. The example inventory expects `vol-0123456789abcdef0`, local serial `vol0123456789abcdef0` and filesystem UUID `89abcdef-0123-4567-89ab-cdef01234567`.

1. Resolve the launch-controller record for this instance and operation. Require one matching, encrypted gp3 attachment in the expected AZ with deletion on termination disabled. Check owner, KMS key, role tags, volume ID and any recovery claim. Wait for tags and attachment visibility within the launch deadline.
2. Enumerate whole disks after udev settles. Normalise only the expected optional dash in an EBS serial. Require a unique matching disk with the Amazon EBS model. Reject the root device, any ancestor of the root filesystem, instance storage, unexpected partitions, holders, another mount or an ambiguous serial.
3. A new disk can be initialised once with unpartitioned XFS only when the controller's creation record identifies it as new, the exclusive claim is current and device inspection proves absence of partitions and signatures. Persist the resulting UUID before the first Collector write. A timeout between initialisation and registration requires inspection. Never initialise an unknown disk, a recovered volume or one with any existing signature.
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

### Service ordering

The boot target starts the preparation service first. Once the generated mount is loaded and verified, preparation queues the role's service units. Avoid a boot transaction that tries to resolve the generated mount before preparation has created it. Use the following Collector service as the common base.

```ini
[Unit]
Description=OpenTelemetry Collector Contrib
Requires=otel-prepare.service
After=network-online.target otel-prepare.service otel-forwarder.service
StartLimitIntervalSec=300
StartLimitBurst=3

[Service]
Type=simple
User=otelcol
Group=otelcol
UMask=0077
EnvironmentFile=/opt/otel/current/runtime/collector.env
ExecStartPre=/opt/otel/current/otelcol-contrib validate --config=/opt/otel/current/runtime/collector.yaml
ExecStart=/opt/otel/current/otelcol-contrib --config=/opt/otel/current/runtime/collector.yaml
Restart=on-failure
RestartSec=10s
KillSignal=SIGTERM
TimeoutStopSec=90s
SendSIGKILL=no
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
LimitCORE=0
```

Keep `otel-prepare.service` as a successful oneshot with `RemainAfterExit=yes`. Its failure blocks the Collector. Add the following EBS-only drop-in at `/etc/systemd/system/otelcol.service.d/wal.conf`. The unprivileged preflight helper compares the current mount with the trusted preparation record on every start. [Binding and ordering the mount](https://www.freedesktop.org/software/systemd/man/latest/systemd.unit.html) also propagates an unexpected disappearance to the service.

```ini
[Unit]
BindsTo=var-lib-otelcol-wal.mount
After=var-lib-otelcol-wal.mount
AssertPathIsMountPoint=/var/lib/otelcol/wal

[Service]
ExecStartPre=/opt/otel/current/otel-check-wal
ReadWritePaths=/var/lib/otelcol/wal
```

Start `otel-forwarder.service` under `otel-forwarder` only where a selected destination needs it. The supervisor verifies its listeners before opening the affected route. Forwarder failure must preserve retryable work and keep healthy destinations available. The ingress-only `otel-readiness.service` checks the expected revision, local Collector health at `127.0.0.1:13133/healthz`, both TLS listeners and durable admission. Expose `/readyz` on the private address at 13134 to the NLB security group only. A destination outage alone does not make a host unhealthy while it can still accept data durably.

The 90-second process exit budget starts **after** the [15-minute drain gate](rollouts.md#shared-drain-gate). A stop timeout leaves the instance isolated. Verify process death and queue ownership before any restart, handoff or detach. The timeout does not grant permission to kill the writer.

## SSM action boundary

Use a separate Command document per verb, schema `2.2`, initial document version `1` and a single Linux step named `control`. Pin the numeric document version in each dispatch. An operator who may inspect a host does not thereby have permission to activate a release or grow a disk. Never accept arbitrary shell commands, paths, storage device names, URLs or credential text as document inputs.

| Document | Literal helper verb | Host effect after validation |
| --- | --- | --- |
| `otel-example-StageRevision` | `stage` | Verify the target release, render protected inputs and validate the staged graph. Keep the serving process intact |
| `otel-example-InspectCollector` | `inspect` | Report non-secret process, revision, mount, socket, queue and in-flight observations with sample time |
| `otel-example-StopCollector` | `stop` | Require the approved isolation and handoff phase for the role. Request graceful stop and verify exit |
| `otel-example-ActivateRevision` | `activate` | Select the staged revision, start applicable units and verify what actually loaded. Use the same action with the prior revision for rollback |
| `otel-example-GrowWal` | `grow-wal` | Extend the verified, mounted data filesystem after the cloud resize. Report measured geometry |
| `otel-example-ReplayWal` | `replay-wal` | On a designated recovery host, open only claimed eligible queues using their compatible reader. Keep live ingress closed |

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

The helper reads `SSM_DeploymentId`, `SSM_OperationId`, `SSM_ActionId`, `SSM_HostGeneration` and `SSM_ExpectedRevision` for every action. Stage and activate add `SSM_Revision`. Growth and replay add `SSM_VolumeId`, `SSM_VolumeGeneration` and `SSM_FilesystemUuid`. Only growth adds `SSM_TargetGiB`. Validate numeric values as bounded integers and reject any input inconsistent with the trusted operation. Never interpolate inputs into shell text.

1. For `deploy-r0042-01` and `stage-001`, take a local action lock. Read the exact [action record](../automation/protocol.md#ledger-and-fencing) from `otel-example-control` using `pk=OP#example#deploy-r0042-01` and `sk=ACTION#stage-001`. Verify the verb, deployment, local instance `i-0123456789abcdef0`, expiry, expected `r0041` and requested `r0042`. Only `ISSUING` or `OBSERVING` permits a new start. Resolve the manifest from the authorised release record.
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

This example still serves `r0041`. After isolation and the verified drain, a separate `activate-001` action must show `r0042` running, B's listener ready and A's listener absent. A's parked files retain their original identities. Only the controller returns a healthy host to service.

## Inspect and extend XFS

Merge this [CloudWatch Agent disk configuration](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/CloudWatch-Agent-Configuration-File-Details.html) into the host's root-managed `/opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json` for mounted EBS roles. Keep the dollar expressions literal through CDK and bootstrap rendering. The agent resolves them on EC2.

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
        "append_dimensions": { "VolumeId": "${aws:VolumeId}" }
      }
    }
  }
}
```

Verify fresh `disk_used_percent`, `disk_free` and `disk_total` series using their complete emitted dimension sets. Match the instance, volume, mount, filesystem and current device before consulting the growth policy. Never substitute host-wide or root metrics. After reattachment, restart the trend window on the new identity and keep historical measurements for incident analysis.

These local reads show the evidence required by the inspection action. Run only on the intended host with authorised diagnostics. The NVMe example assumes inventory already resolved `/dev/nvme1n1` on this boot. Do not persist that name or use it to select a volume on another boot.

```bash
systemctl is-active snap.amazon-ssm-agent.amazon-ssm-agent.service
systemctl is-active amazon-cloudwatch-agent.service otelcol.service
systemctl show otelcol.service --property=MainPID,ActiveState,SubState,NRestarts
readlink -e /opt/otel/current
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
