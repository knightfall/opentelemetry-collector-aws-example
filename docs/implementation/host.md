# Ubuntu host and delivery evidence

This handoff covers T11, T12, the host sides of T18, T19, T22, T23 and T28, and T33 against the [approved blueprint](https://github.com/knightfall/opentelemetry-collector-aws-example/tree/e04a6f9b245582bbcc301ec66a06c9a7aa8fcdf6).

**Production starts are blocked.** The upstream [Contrib 0.167.0 release](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.167.0) can validate configurations and produce compatible queue files. It lacks the synchronous hooks required for safe dispatch, durable evidence, sender settlement and guarded ownership. Both data units call [the runtime gate](../../collector/render/guards.ts) before any start. A fabricated approval cannot qualify these bytes. The tested Noble cloud image also failed [the port reservation check](#ubuntu-port-reservation). Keep serving capacity at zero until a reviewed release, host qualification, live integration and the relevant [acceptance scenarios](../testing/scenarios.md) establish those properties.

## Why the host build uses Go

The CDK application and durable Lambda workflows use TypeScript. The infrastructure build and synthesis require no Go toolchain. The Linux release builder uses Go for two single-purpose binaries.

| Helper | When it runs | Why this implementation |
| --- | --- | --- |
| [WAL reader](../../scripts/ubuntu/wal-reader/main.go) | During offline inspection of an EBS recovery copy | Reads bbolt in read-only mode and decodes the pinned Collector's protobuf records with its Go data types. It reports counts and digests and never repairs a queue. The EBS release manifest binds the compatible reader to the queue layout. |
| [ClickHouse writer check](../../collector/schema/writer-check/main.go) | Before enabling a writer | Uses the native ClickHouse driver and system trust on TLS port 9440. Reads the writer's insert setting, grants and table descriptions. The [TypeScript guard](../../collector/schema/guard.ts) verifies that evidence. A successful HTTP probe alone cannot establish those properties for the native connection. |

The builder supplies compiled artifacts. An EC2 host does not download Go modules or run a compiler. Go test files exercise the helpers and reproduce storage faults with the upstream queue packages in temporary directories. The [C bridge](../../scripts/ubuntu/native.c) exposes Linux peer credentials and service readiness to Node. The [installer](../../scripts/ubuntu/install.py) uses Ubuntu's Python runtime to place the verified files and units.

## Build and verify

Use an unprivileged Linux amd64 builder and a clean checkout. The package needs the official Node 24.22.3 Linux x64 executable and matching headers under `../include/node` relative to its executable directory, npm 11, a C compiler, Python 3.12 or newer, Go 1.27.4, GNU tar, gzip, curl, dpkg-deb, OpenSSL, GnuPG and gpgv. The release check used cosign 2.6.2. Keep both Go projects in the same module cache through packaging and testing. Run these commands from the repository root.

```bash
npm ci --ignore-scripts --no-audit --no-fund
node --import tsx tools/verify-release.ts --refresh
export GOTOOLCHAIN=local CGO_ENABLED=0
go -C scripts/ubuntu/wal-reader mod download
go -C collector/schema/writer-check mod download
go -C scripts/ubuntu/wal-reader mod verify
go -C collector/schema/writer-check mod verify
bash tests/host/prepare.sh
export GOPROXY=off
go -C scripts/ubuntu/wal-reader build \
  -trimpath -mod=readonly -o "$PWD/dist/wal-reader-linux-amd64" .
npm run package:host -- --assets .local/ubuntu/vm/assets
```

The release check verifies stable metadata, archive and executable hashes, Sigstore provenance, architecture, version and components. The `--refresh` option fails on a changed upstream release. Review provenance, components, templates, metrics and layout before updating [the lock](../../lib/releases/collector-lock.ts). For offline verification retain `latest.json`, the archive, `.sha256`, `.sigstore.json` and an independently trusted Sigstore root. Use `node --import tsx tools/verify-release.ts --cache dist/release-cache --trustedRoot "$TRUSTED_ROOT"`. Supply `--manifest "$MANIFEST" --reader dist/wal-reader-linux-amd64` to verify the reader against a real EBS manifest and clean source revision. The verifier reads the binary's Go metadata without executing it. It checks the module, exact version and revision, trimpath, target, disabled CGO and dependency checksums against [go.sum](../../scripts/ubuntu/wal-reader/go.sum). Build the reader from the clean reviewed checkout and retain each compatible binary with its manifest and rollback record.

Local re-verification on 2026-12-20 checked the signed Linux amd64 archive and executable against the lock and the release workflow identity. The binary reported 108 receivers, 37 processors, 48 exporters and 40 extensions. The development reader carried `vcs.modified=true` and failed the clean-source check as required. These results establish neither a signed reader build nor production suitability.

[The cache helper](../../tests/host/prepare.sh) authenticates the [dated Ubuntu guest](https://cloud-images.ubuntu.com/noble/20261215/), the signed Ubuntu package index and [CloudWatch Agent](https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/download-CloudWatch-Agent-on-EC2-Instance-commandline-first.html). It needs the builder's trusted `/usr/share/keyrings/ubuntu-archive-keyring.gpg` and `/usr/share/keyrings/ubuntu-cloudimage-keyring.gpg`. Check the [image package pins](../../scripts/ubuntu/packages.json) against the separately verified Canonical AMI in each target Region. A changed image or runner requires review. There is no network package download during instance boot.

The full package command writes `dist/host/bootstrap.tar.gz`, `bootstrap-lock.json` and `forwarder.mjs`. The lock records the loader source, Node and Go versions, content hashes, archive key and digest. The release publisher uses the separately versioned forwarder bundle. Bind the exact S3 version and digest before generating user data. The [loader](../../lib/constructs/bootstrap.ts) obtains an IMDSv2 session, signs the exact version request, verifies the bytes before opening the tar archive and calls [the installer](../../scripts/ubuntu/install.py). A build without `--assets` produces developer bundles only.

## Runtime and evidence

- [The host entry point](../../scripts/ubuntu/runtime.ts) restricts local helpers by principal. Its eight [SSM actions](../../scripts/ubuntu/actions.ts) consume only validated environment parameters. `inspect` takes no expected revision. It never consumes a challenge or installs, mounts or starts anything.
- [The AWS adapter](../../scripts/ubuntu/cloud.ts) reads IMDSv2, EC2 and `HOST_POLICY#<role>`. It verifies the active manifest reference against the immutable ledger. A previous AMI is accepted only on the exact prior numbered launch template during a fleet transition. [Network checks](../../scripts/ubuntu/network.ts) match the actual instance profile, the single private IPv4 interface and address, approved security group and subnet, and IMDS settings. The host repeats those checks on attachment and immediately before consuming each start. No host writes to the controller ledger.
- [Preparation](../../scripts/ubuntu/boot.ts) waits for the host projection. A replacement requires the former boot ID and stays stopped. [Staging](../../scripts/ubuntu/stage.ts) verifies release inputs and writes per-unit volatile candidates. Each [start](../../scripts/ubuntu/starts.ts) requires its own permit, challenge, boot, lease, graph, routes and actual unit identity. `consume-start` runs only inside the corresponding pre-start job.
- [Storage checks](../../scripts/ubuntu/storage.ts) compare the verified EC2 mapping, NVMe identity, filesystem and mount evidence. A one-use creation journal precedes formatting. The unprivileged preflight checks the effective XFS view in the service's private mount namespace. The privileged final permit check and supervisor independently verify the recorded mount ID in PID 1's namespace. [Reader launch](../../scripts/ubuntu/reader.ts) accepts only the disposable inspection copy. The unprivileged Go reader requires read-only XFS, inspects the exact queue set and fails closed on an incomplete or unsupported layout. It reports pending requests and dispatched requests separately from the combined number of telemetry items. The controller compares item counts against the independent journal. A replay requires a separate clone.
- [Local services](../../scripts/ubuntu/sockets.ts) check peer identity, executable, invocation and process start. Only the assigned temporary Kafka credentials pass through the credential socket. Journal and partition calls use the instance profile. Sequenced sender evidence survives caller cancellation. Unknown outcomes preserve the hold.
- [Supervision](../../scripts/ubuntu/supervisor.ts) verifies actual listeners, the served chains, delivery coverage, process-specific counters and WAL identity. Ingress runs these checks in `otel-admission.service`. MSK egress and WAL replay run a separate `otel-monitor.service` so a slow systemd query cannot stall the sender observer. [Port rules](../../scripts/ubuntu/isolation.ts) use the [systemd socket binding restrictions](https://freedesktop.org/software/systemd/man/latest/systemd.resource-control.html) and expiring nftables sets. The read-only readiness process needs a fresh receipt. A failed baseline leaves missing measurements unknown. No force-kill, detach or restart is issued on timeout.

### Credentials at each start

Each service's final pre-start command independently resolves the exact approved credential versions for its role, variant and companion service. It checks the listener chain, key and validity, native writer grants, schema, broker profile and enabled forwarding destinations as applicable. It reconstructs the expected credential files in memory and compares them against the staged or installed digests without replacing them. MSK ingress reads only its listener. WAL inspection reads no credentials. Replay uses only the current recovery projection's authorized subset and its approved versions. Rollback still requires a readable, valid predecessor.

A missing or changed value, denied read, rejected trust chain or Secrets Manager version label containing `revoked` in any case leaves the start unconsumed. The [marker verifier](../../automation/verifyMarkers.ts) checks the same label before opening a database connection. Parameter Store reads require the exact numbered SecureString. If a version must be withdrawn, ensure the pinned read fails and revoke the upstream credential. A change to the current version alone leaves explicit previous versions selectable. Preserve the unresolved slot and reconcile before another start. Never log the returned values.

### Sender and journal limits

The [sender journal](../../scripts/ubuntu/sender.ts) starts with a synced checkpoint and appends ordered calls. It checkpoints again at 8 MiB, on seal and at final settlement. An atomic replacement preserves the generation, sequence, counters, open requests and records, unresolved dispatches, child attempts, returns and broker callback positions. The open state is limited to 512 KiB. A failed write or oversized state prevents acknowledgement. The [observer](../../scripts/ubuntu/sockets.ts) truncates and syncs a separate, pre-existing continuity file on failure. It exits if invalidation itself fails. Missing continuity, unsealed state or a lost observer prevents a clean handoff. Recovery must reconcile the retained evidence independently.

For [producer admission](../../collector/render/admission.ts), `ADMIT` and `REFUSE` use `request-<sequence>`. Record IDs append a zero-based index in order, such as `request-2-0` and `request-2-1`. Each producer dispatch uses exactly its record ID. Every sender `ATTEMPT` uses `attempt-<sequence>` with its own positive decimal event sequence. A matching `RETURN` closes only that child. Checkpoints retain every open child, the most recent return and cumulative outcome counts for each active dispatch. Old, repeated or out-of-order identities break continuity. A successful sink dispatch needs a confirmed child return. The producer also checks a broker acknowledgement against the deployment and signal before accepting it. Qualify sender hooks and observer together for a new start. Never restore an incompatible or unsealed generation. Independent journal and partition attempt IDs retain their separate wire formats.

The [journal client](../../scripts/ubuntu/delivery.ts) bounds each route and signal to 4,096 active item IDs and caches the most recent 1,024 completed transitions. The cache cannot authorize a historical send. On an evicted or replayed admission the independent endpoint must supply the [receipt](../../scripts/ubuntu/contract.ts) with `prior.sourceVolumeId`, `prior.queueGeneration` and one `ADMITTED` or `RETRY` state per item in request order. The response digest binds the entire event including ordered IDs, writer, route, signal and attempt. Retain every item in the external journal until authorized disposition. Keep unresolved requests in the separate local stream outboxes.

The [synthetic sizing test](../../tests/host/journal-capacity.ts) filled all nine streams with 128-character IDs. With Node 24.22.3 the 147,438 transitions left 36,864 active and 9,216 cached identities. Retained heap grew by 17.7 MiB after garbage collection. The process used about 180 MiB of resident memory including Node, the TypeScript loader and SDK. This test excludes IPC buffers, signing, storage and network traffic. Size the complete process under load. Each successful batch needs four journal events per destination, plus two events per retry. Each acknowledged event needs two atomic outbox writes and a channel update. If the host cannot publish that update, it exits the bound service so stale coverage cannot pass inspection.

The [socket protocol](../../scripts/ubuntu/ipc.ts) serializes control messages and retains order per WAL route and signal or Kafka partition and group. One connection can process up to 128 keys concurrently and queue 256 waiting requests, each at most 16 KiB. A caller must correlate the request ID, require an ACK and validate its receipt before acting. A NACK, deadline, disconnect or malformed reply confers no authority. The journal accepts at most 96 IDs per request. Its nine possible streams and the sequenced sender observer place additional limits on concurrency. These bounds do not establish a sustained throughput. Measure signing, syncs, external calls and catch-up under the intended workload before qualification.

The [consumer hook](../../collector/render/partition-delivery.ts) and host use [one claim format](../../scripts/ubuntu/partition-attempt.ts) for a granted Kafka assignment. The ID is `claim-<epoch>-<sequence>-<UUIDv4>` with lowercase UUID and positive decimal numbers. Start at sequence 1 and increment once per claim, including retries and subsequent offsets. Settle using exactly that ID. The host advances its counter before contacting the controller and refuses old, skipped or malformed IDs. An uncertain response seals the grant. Only a newly verified higher epoch can reset the counter. The controller independently tracks durable dispositions and duplicate attempts. Upgrade the hook and helper together before any new assignment.

The [metric window](../../scripts/ubuntu/monitor.ts) records previously seen series for one process generation. Independent admission events distinguish HTTP, gRPC and startup probe traffic. Missing transport information marks both client paths as potentially active. Dispatch and failure evidence stays scoped to a destination and signal. Never-observed counters can contribute a zero only with a matching uninterrupted idle proof. A missing in-flight gauge also needs proof of no open calls. A series that disappears, a counter reset, a lost observation or regressed activity invalidates the window.

## Reproduce local checks

```bash
npx --no-install vitest run tests/unit/bootstrap.test.ts tests/unit/collector-lock.test.ts \
  tests/unit/host-credentials.test.ts tests/automation/marker-credentials.test.ts --maxWorkers=1
node --expose-gc --max-old-space-size=256 --import tsx tests/host/journal-capacity.ts
go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly ./...
go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly -tags reconcile ./...
OTELCOL_BINARY="$PWD/dist/release-cache/otelcol-contrib" \
  go -C scripts/ubuntu/wal-reader test -count=1 -mod=readonly -tags integration -v ./...
OTEL_HOST_PACKAGE="$PWD/dist/host" npm run test:host
```

The default Go target builds the read-only reader. Release verification rejects tagged readers. The separate `reconcile` target builds a replay-role-only executable for the [disposable clone procedure](recovery.md#when-the-sink-confirmed-delivery-before-a-crash). Both Go suites run before the guest check. The ingress guest alone cannot qualify the replay host. Require evidence from a real isolated replay job on XFS, including failed jobs and handoffs, before enabling this procedure.

On 2026-12-20 the four-file Vitest command passed all 83 checks. The Go integration case runs the locked binary on loopback with synthetic telemetry and a temporary store. It confirms the three signal queue gauges, checks the idle-to-active transition, interrupts only the fixture child and decodes the resulting stores.

The VM harness needs `qemu-system-x86_64`, `qemu-img`, SeaBIOS and `genisoimage`. On an Ubuntu builder with current signed APT metadata, `bash tests/host/prepare.sh --tools` extracts the distribution tools under the cache and verifies that they run. This optional step can need additional shared libraries on minimal systems. The local run used QEMU 10.2.1 and genisoimage 1.1.11. The guest has two emulated CPUs, 1.5 GiB of RAM, no network adapter, no attached host devices and a ten-minute timeout per boot. It rejects a physical host, the wrong DMI identity or another root device. All writable disks are scratch files.

Look for the reported `reports/host/stock.*` or `reports/host/candidate.*` directory. Each run saves its own toolchain, input hashes and bounded fixture diagnostics. Require a fresh `complete.log` and inspect the binding verdict separately. The offline CloudWatch Agent translator can report unavailable metadata. The harness checks that translation succeeds and that only the current volume ID appears.

On 2026-12-20 all six stock boots passed their local checks. The seed repeated the file installation, checked loaded units and unprivileged services, delayed forwarder readiness and exhausted a 1 MiB observer filesystem. The remaining boots created a 512 MiB XFS fixture, inspected a read-only copy from a clean root, grew the mounted filesystem to 1 GiB and tested interrupted enrollment across a reboot. Each of three queues had one pending and one dispatched request, two decoded items and a content digest. Wrong identities, bare root directories, stale receipts and a second format attempt were rejected. The [fixture](../../tests/host/guest.ts) substitutes the Amazon model string only after matching the exact emulated NVMe device. It does not authorize a production Collector start.

The current harness adds two boots to those earlier results. Run `npm run test:host` after changing either reader or the host package. The `seed` and `replayseed` guests start from separate, unprovisioned images. Both repeat installation. Only `wal-replay` may contain the writable helper. The `copy` boot inspects three synthetic bbolt files on a read-only XFS copy. The `reconcile` boot attaches a second copy under a different serial number, passes one dispatched logs ordinal through systemd standard input and verifies the exit status and completion marker. The logs file must change, the metrics and traces files must remain byte-identical and the source image checksum must still match. After closing the writable mount, reopen that copy read-only. Check that the logs queue has one pending item, no outstanding dispatches and the same remaining identity digest the inspection predicted. The growth boot also compares all three files with their original fixture bytes. Require `OTEL_VM_RECONCILED` in the run's `reconcile.log`.

The [guest harness](../../tests/host/guest.ts) supplies synthetic queue metadata and the emulated block device model. It exercises the packaged helper as the unprivileged service account. It cannot verify the AWS volume identity, authorize an operation or qualify a runtime. Keep the [replay checks](recovery.md#verify-the-result) in force.

On 2026-12-20 the eight-boot stock run completed on the pinned Noble image. Both role installations, creation, inspection, reconciliation, growth, interruption and the subsequent hold passed. The guest emitted `OTEL_VM_RECONCILED` and the source checksum matched. The separate `OTEL_VM_BINDREFUSED` result still prevents a production start.

## Ubuntu port reservation

The signed 20261215 Ubuntu 24.04 amd64 cloud image shipped systemd `255.4-1ubuntu8.19` with `-BPF_FRAMEWORK`. The guest loaded the configured `SocketBindDeny` directives and still allowed an unrelated service running as UID 983 to bind the reserved port 14318. The [production probe](../../scripts/ubuntu/isolation.ts) rejected this image. `OTEL_VM_BINDREFUSED` in the fixture means the startup gate rejected the platform. The harness continues testing independent controls on synthetic data with no guest network. An isolated test pass cannot lift this hold.

The [Ubuntu package archive](https://archive.ubuntu.com/ubuntu/pool/main/s/systemd/) also supplied builds `255.4-1ubuntu8` and `255.4-1ubuntu8.18` without the required feature. Inspect [the systemd implementation](https://github.com/systemd/systemd-stable/blob/387a14a7b67b8b76adaed4175e14bb7e39b2f738/src/core/bpf-socket-bind.c#L227-L239) alongside the live binding test. Socket activation would require a compatible receiver. The pinned [OTLP receiver](https://github.com/open-telemetry/opentelemetry-collector/blob/4dccf43b584079dac758d402948213a91d34bb04/receiver/otlpreceiver/otlp.go#L147) opens its own listener through [confignet](https://github.com/open-telemetry/opentelemetry-collector/blob/4dccf43b584079dac758d402948213a91d34bb04/config/confignet/confignet.go#L78-L89).

The first rebuilt guest still rejected a deny-only policy on `system.slice`. [The generated slice rules](../../scripts/ubuntu/units.ts) pair every TCP denial with an explicit `SocketBindAllow=ipv4:udp:1` in the common slice drop-in. This keeps an explicit entry in both [binding lists](https://github.com/systemd/systemd-stable/blob/387a14a7b67b8b76adaed4175e14bb7e39b2f738/src/core/bpf-socket-bind.c#L56-L110). No TCP exception is added. The root slice clears both settings from that drop-in. The installer refuses pre-existing binding rules in other slice files or drop-ins, including parent and transient policies. It also rejects an unprivileged port threshold that permits UDP 1. No kernel setting is changed.

During preparation on each boot, the unprivileged probes in six slices must demonstrate that UDP 1 remains privileged, an ordinary ephemeral TCP bind succeeds and every reserved TCP port behaves exactly as required. The [guest checks](../../tests/host/services.ts) also try loopback addresses independently on both families before the forwarder runs and after it stops. Only the forwarder slice may bind 14318, 14319 and 8889. Only the EBS ingress Collector slice may bind the private marker port 14317. A busy port fails the probe because it gives no proof of policy enforcement.

The optional [build experiment](../../tests/host/build-systemd.sh) uses the original Ubuntu source, distribution patches and Meson options `-Dbpf-framework=enabled -Dbpf-compiler=clang`. The [dependency lock](../../tests/host/noble-build.sha256) records hashes from signed Noble package and source indexes. Check those indexes independently before changing the lock. If a package disappears from the archive, preserve the lock and recover the exact bytes from a trusted archive. The guest builds on two emulated CPUs with 2.5 GiB RAM, sparse storage and a five-hour timeout. It has no network interface or access to host disks.

```bash
bash tests/host/build-systemd.sh --download
bash tests/host/build-systemd.sh
OTEL_VM_TEST_BUILD_SHA256="$VERIFIED_TEST_HASH" OTEL_HOST_PACKAGE="$PWD/dist/host" npm run test:host
```

Use the SHA-256 printed by the build for `VERIFIED_TEST_HASH`. The separate disposable guest checks the candidate pair, installs it, reboots and requires positive `OTEL_VM_ISOLATED` and `OTEL_VM_REPROBED` results before and after the service exercises. On 2026-12-20 the offline build completed in about 71 minutes. The guest and host agreed on the test archive SHA-256 `b4012e03f06527a2cfff614fe8618aafe46be7d8e173c9dbc0c199fed713eaea`. Both rebuilt packages reported `+BPF_FRAMEWORK` in their binaries.

The hashes below identify this local test run. Verify and record each fresh build independently. The [guest installer](../../tests/host/candidate.py) accepts only the two named packages in that order, with matching amd64 metadata and distribution version. The package version alone cannot distinguish this build from the stock one.

| File | SHA-256 |
| --- | --- |
| `noble-server-cloudimg-amd64.img` | `8b30889c4dd7210ebb9a875fb57ea0a678064afcbeea2c73fc921352dacf8757` |
| `tests/host/noble-build.sha256` | `46e6c94dc164d0065e5922962320178b8362a81d7be60eb5f6e8b408ee2e704a` |
| `systemd_255.4-1ubuntu8.19_amd64.deb` | `e0b46d8a50ae6b938b81e5030d78ba3238201325ad6bca35a089bfd61c6dc231` |
| `libsystemd-shared_255.4-1ubuntu8.19_amd64.deb` | `b09f01dbbc0bbc3d1499926377e1b4709a22e86fb789f5d5def2851ac03e07b6` |
| `bootstrap.tar.gz` | `a4f9e8bf11f7bdc98827ed79622175bd8acb10e433cb30995e904c148a8e2bf6` |
| `forwarder.mjs` | `0b6ac9b47119c2ffe61c9dbca8f654bce943691e028e8e2800158e6e821fcec8` |

The first post-service probe stopped on the forwarder slice. On a repeat with the same bootstrap and forwarder bytes, `ss` showed `TIME-WAIT` on TCP 8889 about 31 seconds after shutdown. An unprivileged wildcard bind from UID 982 in the approved slice independently returned `EADDRINUSE`. The fixture records `OTEL_VM_TIMEWAIT` only after both observations. It requires every remaining connection on these ports to be in that state and allows up to 38 two-second polls for expiry before repeating the full checks. It never reuses a busy address or counts it as an access denial. Production behavior is unchanged.

On 2026-12-20 the second wildcard and loopback checks both passed after kernel expiry. The guest repeated all positive and negative binds, including the low UDP refusal and ordinary ephemeral TCP success. Between probes, the fixture ran the generated EBS ingress forwarder service under UID 982 using a synthetic route and a delayed pre-start command in place of production authorization. It checked readiness expiry, peer authentication and an exhausted sender filesystem. `OTEL_VM_DENIED` confirms that the Collector service stayed blocked without its prerequisites. Neither the live EC2 launch path nor a production start permit was exercised.

The complete candidate run passed all seven boots between 03:08 and 03:26 UTC on 2026-12-20. After `candidate` and `seed`, `create` passed the unprivileged XFS preflight. On a separate root, `copy` verified the three read-only queues, their content digests and replacement volume dimensions. The `grow` boot expanded the mounted filesystem from 512 MiB to 1 GiB and verified that repeating growth preserved the block count. The `interrupt` and `hold` boots preserved the `ISSUING` record across restart and rejected a second creation attempt. The blank disk still had no signature or mount unit. The harness exited successfully and removed its writable disks.

These unsigned test packages skip distribution tests and have no authorized production path. Never install them on a workstation, an AMI or a running fleet. Production needs an independently reviewed, supported Canonical image with the required behavior, regular security updates and a fresh positive probe on each boot. Do not change the AMI owner requirement or weaken the port policy.

## Clean rebuild after the writer dependency update

On 2026-12-20 a separate, clean checkout of [`f95d9b89a73f1e7c1100b0c2e6ed2a5e4aaf4ae2`](https://github.com/knightfall/opentelemetry-collector-aws-example/commit/f95d9b89a73f1e7c1100b0c2e6ed2a5e4aaf4ae2) used Node 24.22.3, npm 11.19.1 and Go 1.27.4. The checks used `npm ci --offline --ignore-scripts --no-audit --no-fund`, the local Go toolchain with `GOPROXY=off` and the previously verified guest and package caches. Both Go modules passed `go mod verify`.

Two runs of `npm run package:host` with the same inputs and distinct output directories produced byte-identical archives, locks, runtime bundles, native modules, forwarders and embedded writer executables. The following digests identify this clean rebuild separately from the earlier guest test.

| File | SHA-256 |
| --- | --- |
| `bootstrap.tar.gz` | `f46716c89aea0a6cdd1871a312358da891a05cc49c87544a1b9bef3f2976a039` |
| `bootstrap-lock.json` | `150504607090ce0e22ba4fcd824d4ba30ab00a78f2b6fe9d6b4a573e5f95a8bb` |
| `runtime.cjs` | `11028c269c5e3d4df795828e44398d1fd4bd2949a52982f3ff78ee153081834b` |
| `native.node` | `c47b6a1767b58e78f38bf9e2212582e05a659bb9a446ba33d5e795e26df703c1` |
| `forwarder.mjs` | `14b84a10e1152a929afe71ec6a2b38be5cb23ce47204e872790f00d25e5edbab` |
| `otel-writer-check` in the archive | `7293a1881291e9fda79a655e52b557cc8f2747bec7144a5c145a8596b72dfdeb` |
| Separately built WAL reader | `b053eb5d89cd81fd85804d26242ad304324dad100419e2c6a04ddec8e3b70507` |

`go version -m -json` confirmed that both writer copies and the independently built reader recorded the complete commit above as `vcs.revision`, `vcs.modified=false`, Linux amd64, `-trimpath=true` and `CGO_ENABLED=0`. All 16 linked writer dependency checksums matched [the writer's go.sum](../../collector/schema/writer-check/go.sum), including `github.com/klauspost/compress` v1.20.2, `go.opentelemetry.io/otel` v1.47.0 and `go.opentelemetry.io/otel/trace` v1.47.0. The reader also passed [the build metadata check](../../lib/releases/collector-lock.ts). This verifies the local binaries only. An immutable release still requires independent provenance and manifest verification.

### Seven boots of the clean rebuild

The offline `npm run test:host` run passed all seven phases from 03:34 to 03:53 UTC on 2026-12-20. It used the same signed Ubuntu image and test-only systemd pair identified above. The guest input record matched the clean bootstrap, lock and forwarder digests. The harness rebuilt the WAL reader separately and obtained the same SHA-256.

| Boot | Observed result |
| --- | --- |
| `candidate` | The isolated guest verified the test archive, installed the two amd64 packages and rebooted. |
| `seed` | Both wildcard and loopback checks passed before and after the forwarder ran. TCP 8889 left `TIME-WAIT` before the second check. The unauthorized Collector start was refused. Readiness expiry, peer checks and full observer storage passed. |
| `create` | The unprivileged service verified the new XFS mount. The fixture created queue data and translated the CloudWatch Agent configuration. |
| `copy` | The reader inspected three queues on the read-only copy, verified item counts and content digests and exited. The replacement volume dimension passed and the mount was released. |
| `grow` | The original mounted filesystem grew from 512 MiB to 1 GiB. Repeating growth preserved its block count. It unmounted cleanly. |
| `interrupt`, `hold` | A restart preserved the interrupted creation record. The second attempt was refused and the disk remained blank. |

The harness returned zero, removed the writable guest disks and left the source checkout clean. This run verified packaging and installation of the updated writer. It did not exercise a live ClickHouse connection, AWS credentials or production startup.

## Evidence still required

Use [V11 and V12](../testing/scenarios.md#v11-ubuntu-bootstrap-and-volume-identity) for real launch and drain qualification, [V17](../testing/scenarios.md#v17-monitoring-and-notification) for metric delivery and [V20](../testing/scenarios.md#v20-live-ebs-recovery) for AWS recovery. The local fixtures cannot verify IMDS, managed SSM status, EC2 attachment and KMS enforcement, real NLB traffic, CloudWatch delivery, private API receipts, durable dispatch hooks or an end-to-end protected replay. A clean-source reader provenance check and a retained, versioned release with a qualified binary are separate release gates.
