import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import kafkaJs, { type AclEntry } from 'kafkajs';
import { BrokerFaults } from './kafka-faults.js';
import { signals } from '../../lib/configuration/schema.js';
import {
  components,
  eventually,
  freePort,
  LocalRun,
  localhost,
  portAvailable,
  type ManagedProcess,
} from './local.js';

const {
  Kafka,
  logLevel,
  AclOperationTypes: Op,
  AclResourceTypes: Resource,
  ResourcePatternTypes: Pattern,
  AclPermissionTypes: Permission,
} = kafkaJs;
const java = join(components, 'jre/bin/java');
const classes = join(components, 'kafka/libs/*');
const opts = [
  '-Xms48m',
  '-Xmx192m',
  '-XX:ActiveProcessorCount=2',
  '-XX:+UseSerialGC',
  '-XX:MaxDirectMemorySize=128m',
];
type Principal = 'observer' | 'producer' | 'consumer' | 'initializer';
const principals: Principal[] = ['producer', 'consumer', 'observer', 'initializer'];

// A separate KRaft controller keeps the quorum alive while two replica brokers are deliberately stopped.
export class LocalKafka {
  private readonly nodes = new Map<number, { config: string; process: ManagedProcess }>();
  private readonly cluster = randomBytes(16).toString('base64url');
  private readonly logConfig: string;
  private readonly keystore: string;
  private constructor(
    readonly run: LocalRun,
    readonly ports: number[],
    readonly replicas: number[],
    readonly controller: number,
  ) {
    this.logConfig = run.file(
      'log4j.properties',
      [
        'log4j.rootLogger=WARN, stderr',
        'log4j.appender.stderr=org.apache.log4j.ConsoleAppender',
        'log4j.appender.stderr.Target=System.err',
        'log4j.appender.stderr.layout=org.apache.log4j.PatternLayout',
        'log4j.appender.stderr.layout.ConversionPattern=%p %m%n',
        '',
      ].join('\n'),
    );
    this.keystore = join(run.dir, 'broker.p12');
    execFileSync(
      'openssl',
      [
        'pkcs12',
        '-export',
        '-in',
        run.cert,
        '-inkey',
        run.key,
        '-certfile',
        run.ca,
        '-out',
        this.keystore,
        '-passout',
        'stdin',
      ],
      { input: run.password + '\n', stdio: ['pipe', 'ignore', 'ignore'] },
    );
  }
  readonly faults = new BrokerFaults();
  readonly testPorts: number[] = [];
  private readonly testUpstream: number[] = [];
  static async start(run: LocalRun, withFaults = false) {
    const ports = new Set<number>();
    while (ports.size < 7) ports.add(await freePort());
    const selected = [...ports];
    const kafka = new LocalKafka(run, selected.slice(0, 3), selected.slice(3, 6), selected[6]!);
    if (withFaults) {
      for (let i = 0; i < 3; i++) {
        const port = await freePort();
        kafka.testUpstream.push(port);
        kafka.testPorts.push(await kafka.faults.bind(run, port));
      }
    }
    kafka.launch(0);
    await eventually(
      () => kafka.nodes.get(0)!.process.alive() && portAvailable(kafka.controller),
      15000,
      'Kafka controller',
    );
    for (const id of [1, 2, 3]) kafka.launch(id);
    await eventually(
      async () => {
        for (const { process } of kafka.nodes.values()) process.alive();
        return (await Promise.all(kafka.ports.map(portAvailable))).every(Boolean);
      },
      30000,
      'Kafka data brokers',
    );
    const admin = kafka.client('initializer').admin();
    try {
      await admin.connect();
      await eventually(
        async () => (await admin.describeCluster()).brokers.length === 3,
        20000,
        'Kafka metadata',
      );
      const acl = (
        user: Principal,
        resourceType: AclEntry['resourceType'],
        operation: AclEntry['operation'],
      ): AclEntry => ({
        host: '*',
        principal: 'User:' + user,
        resourceType,
        operation,
        permissionType: Permission.ALLOW,
        resourceName: resourceType === Resource.CLUSTER ? 'kafka-cluster' : '*',
        resourcePatternType: Pattern.LITERAL,
      });
      await admin.createAcls({
        acl: [
          acl('observer', Resource.CLUSTER, Op.DESCRIBE),
          acl('observer', Resource.TOPIC, Op.DESCRIBE),
          acl('observer', Resource.GROUP, Op.DESCRIBE),
          acl('observer', Resource.TOPIC, Op.DESCRIBE_CONFIGS),
          acl('producer', Resource.TOPIC, Op.WRITE),
          acl('producer', Resource.CLUSTER, Op.IDEMPOTENT_WRITE),
          acl('consumer', Resource.TOPIC, Op.READ),
          acl('consumer', Resource.GROUP, Op.READ),
        ],
      });
    } finally {
      await admin.disconnect();
    }
    return kafka;
  }

  password(role: string) {
    if (!principals.some((name) => name === role)) throw new Error('Unknown synthetic principal');
    return this.run.kafkaPassword(role);
  }
  private properties(id: number) {
    const controlled = (ports: number[]) =>
      ports.length ? ',FAULT://' + localhost + ':' + ports[id - 1] : '';
    const jaas =
      'org.apache.kafka.common.security.plain.PlainLoginModule required ' +
      principals.map((p) => 'user_' + p + '="' + this.password(p) + '"').join(' ') +
      ';';
    const listeners =
      id === 0
        ? ['process.roles=controller', `listeners=CONTROLLER://${localhost}:${this.controller}`]
        : [
            'process.roles=broker',
            `listeners=CLIENT://${localhost}:${this.ports[id - 1]},REPLICA://${localhost}:${this.replicas[id - 1]}${controlled(this.testUpstream)}`,
            `advertised.listeners=CLIENT://${localhost}:${this.ports[id - 1]},REPLICA://${localhost}:${this.replicas[id - 1]}${controlled(this.testPorts)}`,
            'sasl.enabled.mechanisms=PLAIN',
            'listener.name.client.plain.sasl.jaas.config=' + jaas,
            'listener.name.fault.plain.sasl.jaas.config=' + jaas,
            'ssl.keystore.type=PKCS12',
            'ssl.keystore.location=' + this.keystore,
            'ssl.keystore.password=' + this.run.password,
            'ssl.key.password=' + this.run.password,
            'ssl.enabled.protocols=TLSv1.2,TLSv1.3',
            'ssl.client.auth=none',
          ];
    return [
      ...listeners,
      'authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer',
      'super.users=User:ANONYMOUS;User:initializer',
      'allow.everyone.if.no.acl.found=false',
      'node.id=' + id,
      'controller.listener.names=CONTROLLER',
      'listener.security.protocol.map=CONTROLLER:PLAINTEXT,CLIENT:SASL_SSL,REPLICA:PLAINTEXT,FAULT:SASL_SSL',
      'inter.broker.listener.name=REPLICA',
      'controller.quorum.voters=0@' + localhost + ':' + this.controller,
      'log.dirs=' + this.run.folder('kafka-' + id),
      'num.partitions=2',
      'num.network.threads=2',
      'num.io.threads=3',
      'background.threads=3',
      'num.replica.fetchers=1',
      'num.recovery.threads.per.data.dir=1',
      'offsets.topic.replication.factor=3',
      'offsets.topic.num.partitions=6',
      'transaction.state.log.replication.factor=3',
      'transaction.state.log.min.isr=2',
      'group.initial.rebalance.delay.ms=100',
      'auto.create.topics.enable=false',
      'unclean.leader.election.enable=false',
      'message.max.bytes=6291456',
      'replica.fetch.max.bytes=8388608',
      'log.retention.hours=48',
      'controlled.shutdown.enable=false',
      'broker.session.timeout.ms=6000',
      'broker.heartbeat.interval.ms=1000',
      'log.segment.bytes=16777216',
      'log.cleaner.dedupe.buffer.size=8388608',
      '',
    ].join('\n');
  }
  private launch(id: number) {
    const args = [
      ...opts,
      '-Dlog4j.configuration=file:' + this.logConfig,
      '-Djava.io.tmpdir=' + this.run.dir,
      '-cp',
      classes,
    ];
    let config = this.nodes.get(id)?.config;
    if (!config) {
      config = this.run.file('kafka-' + id + '.properties', this.properties(id));
      try {
        execFileSync(
          java,
          [...args, 'kafka.tools.StorageTool', 'format', '-t', this.cluster, '-c', config],
          {
            env: { PATH: '/usr/bin:/bin', HOME: this.run.dir },
            timeout: 15000,
            stdio: 'ignore',
          },
        );
      } catch {
        throw new Error('Kafka disposable log initialization failed');
      }
    }
    const child = this.run.launch('Kafka ' + id, java, [...args, 'kafka.Kafka', config]);
    this.nodes.set(id, { config, process: child });
  }

  client(principal: Principal, ports = this.ports) {
    return new Kafka({
      clientId: 'local-' + principal,
      brokers: ports.map((n) => localhost + ':' + n),
      logLevel: logLevel.NOTHING,
      ssl: {
        ca: readFileSync(this.run.ca),
        rejectUnauthorized: true,
        minVersion: 'TLSv1.2',
        servername: 'localhost',
      },
      sasl: { mechanism: 'plain', username: principal, password: this.password(principal) },
      retry: { retries: 5, initialRetryTime: 200, maxRetryTime: 2000 },
      requestTimeout: 7000,
      connectionTimeout: 4000,
    });
  }

  async createTopics(partitions = 2, deploymentId = 'example') {
    const admin = this.client('initializer').admin();
    try {
      await admin.connect();
      await admin.createTopics({
        waitForLeaders: true,
        topics: signals.map((signal) => ({
          topic: deploymentId + '.' + signal,
          numPartitions: partitions,
          replicationFactor: 3,
          configEntries: [
            { name: 'min.insync.replicas', value: '2' },
            { name: 'cleanup.policy', value: 'delete' },
            { name: 'max.message.bytes', value: '6291456' },
            { name: 'retention.ms', value: '172800000' },
          ],
        })),
      });
    } finally {
      await admin.disconnect();
    }
    for (const signal of signals) await this.waitForReplicas(deploymentId + '.' + signal, 3);
  }

  async waitForReplicas(topic: string, replicas: number) {
    const admin = this.client('observer').admin();
    try {
      await admin.connect();
      await eventually(
        async () => {
          const state = await admin.fetchTopicMetadata({ topics: [topic] });
          const partitions = state.topics[0]?.partitions;
          return (
            !!partitions?.length &&
            partitions.every((p) => p.leader >= 0 && p.isr.length === replicas)
          );
        },
        30000,
        'Kafka ISR reconciliation',
        250,
      );
    } finally {
      await admin.disconnect();
    }
  }

  async stopBroker(id: number) {
    if (![1, 2, 3].includes(id)) throw new Error('Expected data broker');
    await this.nodes.get(id)!.process.stop(true);
  }
  async restartBroker(id: number) {
    await this.stopBroker(id);
    this.launch(id);
    await eventually(
      () => this.nodes.get(id)!.process.alive() && portAvailable(this.ports[id - 1]!),
      20000,
      'Kafka broker restart',
    );
  }
}
