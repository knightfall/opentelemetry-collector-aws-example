import { expect, it } from 'vitest';
import { renderCollector } from '../../collector/render/index.js';
import { enabledRoles } from '../../collector/render/routes.js';
import { signals } from '../../lib/configuration/schema.js';
import { variants } from '../../lib/releases/manifest.js';
import { LocalRun, eventually } from '../fixtures/local.js';
import { ClickHouse } from '../fixtures/clickhouse.js';
import { RecordingPair } from '../fixtures/recorders.js';
import { LocalKafka } from '../fixtures/kafka.js';
import { BrokerGroups, syntheticBrokers } from '../fixtures/groups.js';
import { nativeObserver, serve, settingsFor } from '../fixtures/services.js';
import { Traffic, transports } from '../fixtures/traffic.js';
import { DeliveryLedger, compare, receipts } from '../fixtures/ledger.js';

it('detects a known duplicate, a missing branch and unexpected off-period delivery separately', () => {
  const record = {
    mode: 'ebs',
    variant: '01',
    signal: 'logs',
    transport: 'grpc',
    id: '1'.repeat(32),
    time: 1,
    revision: 'r0042',
    result: 'accepted',
    attempt: 1,
  } as const;
  const receipt = { signal: 'logs', id: record.id, unit: 'logs', role: 'main' } as const;
  const rows = compare([record], [receipt, receipt, { ...receipt, role: 'a' }]);
  expect(rows[0]).toMatchObject({ missing: 1, duplicates: 1, unexpected: 1 });
});

for (const mode of ['ebs', 'msk'] as const)
  it(
    'reconciles all 36 ' + mode + ' delivery cells with an external sender ledger',
    async () => {
      await using run = new LocalRun();
      const ledger = new DeliveryLedger(run);
      const db = await ClickHouse.start(run);
      await db.install();
      const tls = await nativeObserver(run, db.nativePort);
      const pair = await RecordingPair.start(run);
      const kafka = mode === 'msk' ? await LocalKafka.start(run) : undefined;
      const positions = kafka ? new BrokerGroups(kafka) : undefined;
      if (kafka && positions) {
        await kafka.createTopics(12);
        await positions.seed();
      }
      for (const [index, variant] of variants.entries()) {
        const { settings, buffer } = settingsFor(mode, variant);
        const roles = enabledRoles(settings);
        await pair.activate(variant);
        const brokers = kafka ? { brokers: syntheticBrokers } : {};
        const producer = renderCollector(settings, { role: 'ingress', buffer, ...brokers });
        const consumer = kafka
          ? renderCollector(settings, { role: 'egress', buffer, ...brokers })
          : undefined;
        run.assertNoLeaks(producer, consumer ?? '');
        const worker =
          consumer && kafka
            ? await serve(run, consumer, { clickhouse: tls.port, brokers: kafka.ports })
            : undefined;
        if (positions) await positions.settled(roles);
        const intake = await serve(
          run,
          producer,
          kafka
            ? { brokers: kafka.ports }
            : { clickhouse: tls.port, wal: run.folder('wal-' + variant) },
        );
        const sender = new Traffic(run, intake);
        for (const signal of signals)
          for (const transport of transports)
            for (const attempt of [1, 2, 3]) {
              const result = await ledger.send(sender, {
                mode,
                variant,
                signal,
                transport,
                attempt,
                revision: 'r00' + (41 + index),
              });
              expect(
                result,
                mode +
                  ' ' +
                  variant +
                  ' ' +
                  signal +
                  ' ' +
                  transport +
                  ' ' +
                  intake.process.diagnostics(),
              ).toBe('accepted');
            }
        if (positions) await positions.settled(roles);
        await eventually(
          async () => {
            intake.process.alive();
            worker?.process.alive();
            const measured = await receipts(db, pair, ledger.records());
            return compare(ledger.records(), measured).every((row) => row.missing === 0);
          },
          16000,
          'delivery of all eligible ' + mode + ' ' + variant + ' IDs',
          450,
        );
        const metrics = await intake.metrics();
        expect(metrics).toMatch(/otelcol_receiver_accepted/);
        if (worker) {
          const workerMetrics = await worker.metrics();
          expect(workerMetrics).toMatch(/otelcol_exporter_sent/);
          run.assertNoLeaks(workerMetrics);
        }
        run.assertNoLeaks(metrics);
        await intake.process.stop();
        await worker?.process.stop();
        if (positions) await positions.settled(roles, 'Empty');
        expect(pair.a.authFailures + pair.b.authFailures).toBe(0);
      }
      const rows = ledger.report(mode, await receipts(db, pair, ledger.records()));
      expect(rows).toHaveLength(36);
      if (rows.some((row) => row.duplicates)) {
        await db.query('SYSTEM FLUSH LOGS');
        const summary = await db.query(
          "SELECT exception_code, count() FROM system.query_log WHERE initial_user='otel_writer' AND type IN ('ExceptionWhileProcessing','ExceptionBeforeStart') GROUP BY exception_code",
        );
        throw new Error(
          'Clean-profile duplicate delivery. ClickHouse exception codes and counts ' + summary,
        );
      }
      for (const row of rows)
        expect(row).toMatchObject({
          accepted: 3,
          missing: 0,
          unexpected: 0,
          duplicates: 0,
          refused: 0,
          unknown: 0,
          partial: 0,
        });
      expect(tls.negotiated.length).toBeGreaterThan(0);
      expect(tls.negotiated.every(Boolean)).toBe(true);
      run.assertNoLeaks(JSON.stringify(rows));
    },
    240000,
  );
