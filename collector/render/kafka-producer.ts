import { hostname, signals, type Settings } from '../../lib/configuration/schema.js';
import { validateSettings } from '../../lib/configuration/resolve.js';
import { asYaml } from './graph.js';
import { routeProjection } from '../../lib/releases/eligibility.js';
import {
  healthCheck,
  ingressReceivers,
  ingressPipelines,
  memoryLimiter,
  telemetry,
} from './receiver.js';

export function kafkaConnection(input: Settings, brokers: readonly string[]) {
  const settings = validateSettings(input);
  if (settings.durability !== 'msk') throw new Error('Expected MSK environment');
  const { region } = settings.env;
  if (
    !brokers.length ||
    brokers.length > settings.msk.brokers ||
    new Set(brokers).size !== brokers.length ||
    brokers.some((address) => {
      const host = address.slice(0, -5);
      return (
        !address.endsWith(':9098') ||
        !hostname.safeParse(host).success ||
        !(
          host.endsWith('.kafka.' + region + '.amazonaws.com') ||
          (settings.sizing.measurementRef === 'fixture-only' && host.endsWith('.invalid'))
        )
      );
    })
  )
    throw new Error('Invalid MSK broker addresses');
  return {
    brokers: [...brokers],
    tls: { insecure: false, insecure_skip_verify: false },
    auth: { sasl: { mechanism: 'AWS_MSK_IAM_OAUTHBEARER', aws_msk: { region } } },
  };
}

/** The deployment resolver validates the age, cluster binding and digest of the supplied seeds. */
export function renderMskIngress(settings: Settings, brokers: readonly string[]): string {
  const connection = kafkaConnection(settings, brokers);
  const { headers } = routeProjection(settings);
  const producer = {
    ...connection,
    ...Object.fromEntries(
      signals.map((signal) => [
        signal,
        { topic: settings.deploymentId + '.' + signal, encoding: 'otlp_proto' },
      ]),
    ),
    include_metadata_keys: [],
    record_headers: Object.entries(headers).map(([name, value]) => ({ name, value })),
    producer: {
      required_acks: -1,
      allow_auto_topic_creation: false,
      max_message_bytes: 5242880,
      flush_max_messages: 32,
    },
    timeout: '5s',
    sending_queue: { enabled: false },
    retry_on_failure: { enabled: false },
  };
  return asYaml({
    extensions: { health_check: healthCheck() },
    receivers: ingressReceivers(false),
    processors: { memory_limiter: memoryLimiter() },
    exporters: { 'kafka/msk': producer },
    service: {
      extensions: ['health_check'],
      telemetry: telemetry(),
      pipelines: ingressPipelines(['kafka/msk'], false),
    },
  });
}
