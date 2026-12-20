# WAL fault and recovery record

[T18](../tasks/T18.md), [T19](../tasks/T19.md), [T30](../tasks/T30.md) and [T36](../tasks/T36.md) share the [durability contract](../specifications/durability.md). This record separates observations of the Linux amd64 Collector, Go storage fault tests and simulated AWS operations. All records are synthetic. None of the commands requires a cloud disk.

## Reproduce each boundary

Use the [verified 0.167.0 binary](host.md#build-and-verify), [local components](delivery.md#delivery-checks), Go 1.27.4, the checked-in module locks and Node.js 24. Use an unprivileged account. Run the component tests one suite at a time.

```bash
bash tests/fixtures/wal/build-reader.sh
npm run test:integration -- wal
npm run test:resilience -- wal
npm run test:automation -- journal
npm run test:durable -- drain growth recovery
```

The [Go probe](../../tests/fixtures/wal/probe.sh) builds with its own module and build caches under `.local/queue-go`. Prepare the dependencies before using `GOPROXY=off`. The [synthetic reader](../../tests/fixtures/wal/reader_test.go) runs only in a test executable. Production [mount and identity checks](../../scripts/ubuntu/wal-reader/main.go) remain mandatory.

## Pinned Collector observations

The [reader crash test](../../scripts/ubuntu/wal-reader/collector_test.go) passed two rounds with all three signals, logs alone and no input. The unused files had a structurally empty default bucket. The [controller tests](../../tests/unit/recoverWalVolume.test.ts) require separate proof before clearing one. The [drain test](../../tests/durable/drain.test.ts) retained a stopped A writer's audit across a local simulated restart without A. These checks cover offline inspection. They do not resolve the dispatch losses below.

```bash
OTELCOL_BINARY="$PWD/.local/bin/otelcol-contrib" go -C scripts/ubuntu/wal-reader test -mod=readonly -tags integration -count=2 -run TestRealCollectorCrashCopy .
npm run test:unit -- recoverWalVolume
npm run test:durable -- drain
```

The [crash tests](../../tests/integration/wal.test.ts) send one unique log through OTLP/HTTP Protobuf per boundary. A is held. The active Collector is interrupted, the source is sealed and one copy is inspected offline. A separate fresh copy opens only queues with inventory. Repeat the read on another source copy and verify the same counts and digests. Count independent ClickHouse rows and authenticated receiver receipts by identity.

| Interruption | ClickHouse | URL A | Header B |
| --- | ---: | ---: | ---: |
| Immediately after successful intake | 1 | 1 | 1 |
| In the batching interval before any A attempt | 1 | 1 | 1 |
| After A starts receiving, before it records success | 1 | 1 | 1 |
| After A records the item but its reply is lost | 1 | 2 | 1 |

These counts were observed on 2026-12-20 in native and network-isolated runs. They demonstrate duplicate risk after an ambiguous reply. They cannot bound all possible schedules.

In a separate run A's logical limit was reduced to 4 MiB. The filesystem still had more than 128 MiB free when the first HTTP 503 occurred. ClickHouse and B had already received the refused request. Retrying that identity after recovery added one duplicate to each healthy destination and none to A. Enlarging gp3 would leave this logical limit unchanged.

## Storage failure results

The [public Go queue and storage harness](../../tests/fixtures/wal/probe/queue_test.go) uses an actual file storage extension in a temporary directory and an instrumented client. It controls one storage operation at a time. The success case and refused admissions are controls. The [assertion](../../tests/resilience/wal.test.ts) deliberately checks for the unsafe behavior of the pinned version.

| Injected event | Observation | Required decision |
| --- | --- | --- |
| Normal offer and dispatch | One receipt, empty store | The control works |
| Full or unwritable storage on offer | Caller sees a refusal | Keep the refused identity separate from admitted items |
| Transient read error on dispatch | One admitted, zero receipts, empty inventory | Block |
| No space while advancing dispatch metadata | One admitted, zero receipts, empty inventory | Block |
| Undecodable value returned during dispatch | One admitted, zero receipts, empty inventory | Block |
| Restore an interrupted dispatch on a fresh copy | Clean restore delivers once. A failed requeue or metadata read produces no receipt. An ambiguous second interruption fails offline inspection. | Preserve the source for another authorized attempt |

**V08 failed its no-loss criterion.** An apparently empty store cannot prove delivery. Even a correct snapshot taken after these faults may contain no trace of the missing item. The [runtime gate](../../collector/render/guards.ts) therefore refuses both EBS roles on these bytes. Require a reviewed replacement preserving acknowledged items across these failures and an independent append-only evidence service. Requalify the reader, queue layout, event ordering and sender together. An operator approval alone cannot pass this gate.

## Resuming a resize

The [growth cases](../../tests/durable/growth.test.ts) resume after the original request, usable block device, XFS extension and first fresh filesystem measurement. The worker waits for both EC2 views to converge within its original deadline. A target of 600 GiB conflicts with the recorded 515 GiB expansion. A different volume generation blocks a change even if it appears during the final status poll. The pressure and alarm paths never issue a second modification to resolve uncertainty.

The [WAL monitor](../../automation/monitor-wal.ts) tolerates an absent change or the previous completed modification for less than 120 seconds immediately after an authorized request. The [alarm cases](../../tests/monitoring/wal.test.ts) exercise both sides of that boundary. The grace period only affects reporting. The host cannot grow the filesystem without confirmed device geometry. If a draining host delegates the extension, the [earlier of the two deadlines](../../automation/growth-queue.ts) applies. The [drain tests](../../tests/durable/drain.test.ts) deny a 95-second remaining window and reject an expired owner even when its state still reads `RUNNING`.

Keep the six attachment alarms in service while the exact collector slot and permit agree on a bounded transition. Verify the boot, writer, queue generation, disk and filesystem. A start permit has at most 120 seconds remaining. A stop permit expires within 90 seconds of the request. Expired or mismatched evidence raises a gap. Only a confirmed running writer can trigger new growth.

The collector slot may already be retired while the last journal read runs. Keep monitoring in the original stop window only with matching stop authorization and exit receipts, an absent slot and the exact stopped permit. The window cannot be renewed by a sweep.

The sweep retries alarm retirement for an isolated source even after its snapshot has been recorded. Recheck snapshot protection, the detached disk and the original binding generation. The old instance can still be in Standby. Record retirement only after the exact alarms are absent in CloudWatch. A subsequent sweep can safely finish an interrupted retirement.

## What remains open

The [durable growth test](../../tests/durable/growth.test.ts) observed one modification and one filesystem operation after a lost API response. The control record reached `COMPLETED` at 515 GiB. The [guest tests](host.md) exercise XFS on disposable virtual devices. Follow [recovery ownership](recovery.md) for the independent inventory, retention and replay procedure. V09 and V20 still require authorized CloudWatch, EBS, KMS and lifecycle evidence in the target Region. V22 requires a separately funded 24-hour outage and measured catch-up.
