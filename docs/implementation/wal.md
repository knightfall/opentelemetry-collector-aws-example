# WAL fault and recovery record

[T18](../tasks/T18.md), [T19](../tasks/T19.md), [T30](../tasks/T30.md) and [T36](../tasks/T36.md) share the [durability contract](../specifications/durability.md). This record separates observations of the Linux amd64 Collector, Go storage fault tests and simulated AWS operations. All records are synthetic. None of the commands requires a cloud disk.

## Reproduce each boundary

Use the [verified 0.167.0 binary](host.md#build-and-verify), [local components](delivery.md#delivery-checks), Go 1.27.4, the checked-in module locks and Node.js 24. Use an unprivileged account. Run the component tests one suite at a time.

```bash
bash tests/fixtures/wal/build-reader.sh
npm run test:integration -- wal
npm run test:resilience -- wal
npm run test:automation -- journal
```

The [Go probe](../../tests/fixtures/wal/probe.sh) builds with its own module and build caches under `.local/queue-go`. Prepare the dependencies before using `GOPROXY=off`. The [synthetic reader](../../tests/fixtures/wal/reader_test.go) runs only in a test executable. Production [mount and identity checks](../../scripts/ubuntu/wal-reader/main.go) remain mandatory.

## Pinned Collector observations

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

## What remains open

See the [host evidence](host.md) for the VM checks. Durable recovery and growth, live attachment evidence and the full outage test are separate prerequisites to a production claim.
