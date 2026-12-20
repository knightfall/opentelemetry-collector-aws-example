import { readFileSync } from 'node:fs';
import { validateGraphs } from './validate-graphs.js';
import { renderEbs, replayGraph } from '../collector/render/ebs.js';
import { renderMskEgress } from '../collector/render/kafka-consumer.js';
import { renderMskIngress } from '../collector/render/kafka-producer.js';
import { queueId } from '../collector/render/routes.js';
import { ebsEvidence } from '../examples/capacity.js';
import { calculateCapacity } from '../lib/configuration/capacity.js';
import { resolveConfig } from '../lib/configuration/resolve.js';
import { COLLECTOR_LOCK } from '../lib/releases/collector-lock.js';
import { variants } from '../lib/releases/manifest.js';

const graphs: Record<string, string> = {};
function validate(name: string, yaml: string) {
  graphs[name] = yaml;
}
for (const code of variants) {
  const context = {
    otlpUrlEnabled: String(code[0] === '1'),
    otlpHeadersEnabled: String(code[1] === '1'),
  };
  const settings = resolveConfig(readFileSync('examples/ebs.yaml', 'utf8'), { context });
  const yaml = renderEbs(settings, calculateCapacity(settings, ebsEvidence).buffer);
  validate('ebs-' + code, yaml);
  const msk = resolveConfig(readFileSync('examples/msk.yaml', 'utf8'), { context });
  const brokers = [1, 2, 3].map((id) => 'b-' + id + '.example.invalid:9098');
  validate('msk-ingress-' + code, renderMskIngress(msk, brokers));
  validate('msk-egress-' + code, renderMskEgress(msk, brokers));
  validate('replay-' + code, replayGraph(yaml, [queueId(code[0] === '1' ? 'a' : 'main', 'logs')]));
}
validateGraphs(graphs);
process.stdout.write(
  `Collector ${COLLECTOR_LOCK.version} validated ${Object.keys(graphs).length} isolated role configurations.\n`,
);
