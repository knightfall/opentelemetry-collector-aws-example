import { randomBytes } from 'node:crypto';
import { request } from 'node:https';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { grantsSql, markerViewsSql, schemaSql } from '../../collector/schema/ddl.js';
import {
  components,
  eventually,
  freePort,
  LocalRun,
  localhost,
  type ManagedProcess,
} from './local.js';

export class ClickHouse {
  private readonly verifierSecret = randomBytes(18).toString('hex');
  private server?: ManagedProcess;
  private readonly config: string;
  private constructor(
    readonly run: LocalRun,
    readonly nativePort: number,
    readonly httpPort: number,
  ) {
    const path = run.folder('clickhouse');
    this.config = run.file(
      'clickhouse.xml',
      `<clickhouse>
      <logger><level>error</level><console>true</console></logger>
      <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>250</flush_interval_milliseconds></query_log>
      <listen_host>127.0.0.1</listen_host>
      <tcp_port_secure>${nativePort}</tcp_port_secure><https_port>${httpPort}</https_port>
      <openSSL><server><certificateFile>${run.cert}</certificateFile><privateKeyFile>${run.key}</privateKeyFile>
      <verificationMode>none</verificationMode><disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols></server></openSSL>
      <path>${path}/</path><tmp_path>${path}/tmp/</tmp_path><user_files_path>${path}/user_files/</user_files_path>
      <access_control_path>${path}/access/</access_control_path>
      <max_thread_pool_size>160</max_thread_pool_size>
      <background_schedule_pool_size>4</background_schedule_pool_size>
      <background_buffer_flush_schedule_pool_size>2</background_buffer_flush_schedule_pool_size>
      <background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
      <background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
      <background_pool_size>8</background_pool_size><background_merges_mutations_concurrency_ratio>4</background_merges_mutations_concurrency_ratio>
      <memory_worker_use_cgroup>0</memory_worker_use_cgroup>
      <max_server_memory_usage>4294967296</max_server_memory_usage>
      <mark_cache_size>67108864</mark_cache_size><uncompressed_cache_size>33554432</uncompressed_cache_size>
      <profiles><default><max_threads>2</max_threads><async_insert>0</async_insert><log_queries>1</log_queries></default></profiles>
      <users><default><password></password><networks><ip>127.0.0.1</ip></networks>
      <profile>default</profile><quota>default</quota><access_management>1</access_management></default></users>
      <quotas><default></default></quotas>
    </clickhouse>`,
    );
  }
  static async start(run: LocalRun) {
    const db = new ClickHouse(run, await freePort(), await freePort());
    await db.restart();
    return db;
  }
  async restart() {
    await this.server?.stop();
    this.server = this.run.launch(
      'ClickHouse',
      join(components, 'clickhouse/usr/bin/clickhouse'),
      ['server', '--config-file=' + this.config],
      { CLICKHOUSE_WATCHDOG_ENABLE: '0' },
    );
    let last = '';
    await eventually(
      async () => {
        this.server!.alive();
        try {
          return (await this.query('SELECT 1')) === '1';
        } catch (e) {
          last = e instanceof Error ? e.message : 'Unknown';
          return false;
        }
      },
      20000,
      'ClickHouse TLS',
    ).catch(() => {
      throw new Error('ClickHouse TLS ' + last + ' ' + this.server!.diagnostics());
    });
  }
  async install() {
    for (const user of ['otel_writer', 'otel_verifier']) {
      await this.query(
        `CREATE USER ${user} IDENTIFIED WITH sha256_password BY '${user === 'otel_writer' ? this.run.password : this.verifierSecret}'`,
      );
    }
    for (const source of [schemaSql(), markerViewsSql(), grantsSql()]) {
      for (const statement of source.split(';')) if (statement.trim()) await this.query(statement);
    }
  }
  async query(sql: string, role: 'admin' | 'writer' | 'verifier' = 'admin'): Promise<string> {
    return new Promise((resolve, reject) => {
      const requestBody = Buffer.from(sql);
      const req = request(
        {
          hostname: localhost,
          port: this.httpPort,
          servername: 'localhost',
          ca: readFileSync(this.run.ca),
          rejectUnauthorized: true,
          minVersion: 'TLSv1.2',
          method: 'POST',
          path: role === 'admin' ? '/?log_queries=0' : '/',
          agent: false,
          timeout: 3000,
          headers: {
            'X-ClickHouse-User': role === 'admin' ? 'default' : 'otel_' + role,
            'X-ClickHouse-Key':
              role === 'admin' ? '' : role === 'writer' ? this.run.password : this.verifierSecret,
            'Content-Length': requestBody.length,
          },
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on('data', (chunk: Buffer) => chunks.push(chunk));
          res.on('error', () => reject(new Error('ClickHouse interrupted')));
          res.once('end', () => {
            const value = Buffer.concat(chunks).toString('utf8').trim();
            if (res.statusCode !== 200 && (sql === 'SELECT 1' || value.includes('Code: 241')))
              reject(
                new Error(
                  'ClickHouse memory usage ' + (value.match(/[0-9.]+ [MKGT]iB/g) ?? []).join(' '),
                ),
              );
            else if (res.statusCode === 200) resolve(value);
            else
              reject(
                new Error(
                  'ClickHouse returned ' +
                    res.statusCode +
                    ' ' +
                    (value.match(/Code: \d+/)?.[0] ?? ''),
                ),
              );
          });
        },
      );
      req.on('timeout', () => req.destroy());
      req.once('error', (e: NodeJS.ErrnoException) =>
        reject(new Error('ClickHouse TLS unavailable ' + e.code)),
      );
      req.end(requestBody);
    });
  }
}
