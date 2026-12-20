import { parseDocument, stringify } from 'yaml';
import { z } from 'zod';
import { validate } from '../../lib/configuration/schema.js';

const components = z.record(z.string(), z.record(z.string(), z.unknown()));
const schema = z.strictObject({
  extensions: components,
  receivers: components,
  processors: components,
  exporters: components,
  service: z.strictObject({
    extensions: z.array(z.string()),
    telemetry: z.record(z.string(), z.unknown()),
    pipelines: z.record(
      z.string(),
      z.strictObject({
        receivers: z.array(z.string()).min(1),
        processors: z.array(z.string()).min(1),
        exporters: z.array(z.string()).min(1),
      }),
    ),
  }),
});
export type CollectorGraph = z.infer<typeof schema>;

export function verifyGraph(input: unknown) {
  const graph = validate(schema, input, 'graph');
  for (const kind of ['extensions', 'receivers', 'processors', 'exporters'] as const) {
    const references =
      kind === 'extensions'
        ? [graph.service.extensions]
        : Object.values(graph.service.pipelines).map((p) => p[kind]);
    const used = new Set(references.flat());
    if (
      !used.size ||
      used.size !== Object.keys(graph[kind]).length ||
      references.some(
        (ids) =>
          ids.length !== new Set(ids).size || ids.some((id) => !Object.hasOwn(graph[kind], id)),
      )
    ) {
      throw new Error('Invalid graph component references');
    }
  }
  for (const p of Object.values(graph.service.pipelines)) {
    if (p.processors[0] !== 'memory_limiter' || p.processors.includes('batch'))
      throw new Error('Unsafe processing order');
  }
  return graph;
}

export function parseGraph(source: string): CollectorGraph {
  if (Buffer.byteLength(source) > 1024 * 1024) throw new Error('Oversized graph');
  const doc = parseDocument(source, { prettyErrors: false, uniqueKeys: true });
  if (doc.errors.length || doc.warnings.length) throw new Error('Invalid YAML graph');
  return verifyGraph(doc.toJS({ maxAliasCount: 0 }));
}
export function asYaml(input: unknown) {
  return stringify(verifyGraph(input), { aliasDuplicateObjects: false, lineWidth: 0 });
}
