// Ordered INSERT shapes for Contrib v0.167.0, with nested columns represented as arrays.
// The trace writer appends the discovered ScopeAttributes column last.
const text = 'String';
const low = 'LowCardinality(String)';
const attrs = 'Map(LowCardinality(String), String)';
const time = 'DateTime64(9)';
const metric = {
  ResourceAttributes: attrs,
  ResourceSchemaUrl: text,
  ScopeName: text,
  ScopeVersion: text,
  ScopeAttributes: attrs,
  ScopeDroppedAttrCount: 'UInt32',
  ScopeSchemaUrl: text,
  ServiceName: low,
  MetricName: low,
  MetricDescription: text,
  MetricUnit: text,
  Attributes: attrs,
  StartTimeUnix: 'DateTime',
  TimeUnix: 'DateTime',
};
const exemplars = {
  'Exemplars.FilteredAttributes': `Array(${attrs})`,
  'Exemplars.TimeUnix': 'Array(DateTime)',
  'Exemplars.Value': 'Array(Float64)',
  'Exemplars.SpanId': 'Array(String)',
  'Exemplars.TraceId': 'Array(String)',
};
const gauge = { ...metric, Value: 'Float64', Flags: 'UInt32', ...exemplars };
const aggregate = { ...metric, Count: 'UInt64', Sum: 'Float64' };
const histogram = {
  ...exemplars,
  Flags: 'UInt32',
  Min: 'Float64',
  Max: 'Float64',
  AggregationTemporality: 'Int32',
};

export const tables = {
  otel_traces: {
    Timestamp: time,
    TraceId: text,
    SpanId: text,
    ParentSpanId: text,
    TraceState: text,
    SpanName: low,
    SpanKind: low,
    ServiceName: low,
    ResourceAttributes: attrs,
    ScopeName: text,
    ScopeVersion: text,
    SpanAttributes: attrs,
    Duration: 'UInt64',
    StatusCode: low,
    StatusMessage: text,
    'Events.Timestamp': `Array(${time})`,
    'Events.Name': `Array(${low})`,
    'Events.Attributes': `Array(${attrs})`,
    'Links.TraceId': 'Array(String)',
    'Links.SpanId': 'Array(String)',
    'Links.TraceState': 'Array(String)',
    'Links.Attributes': `Array(${attrs})`,
    ScopeAttributes: attrs,
  },
  otel_logs: {
    Timestamp: time,
    TraceId: text,
    SpanId: text,
    TraceFlags: 'UInt8',
    SeverityText: low,
    SeverityNumber: 'UInt8',
    ServiceName: low,
    Body: text,
    ResourceSchemaUrl: low,
    ResourceAttributes: attrs,
    ScopeSchemaUrl: low,
    ScopeName: text,
    ScopeVersion: low,
    ScopeAttributes: attrs,
    LogAttributes: attrs,
    EventName: text,
  },
  otel_metrics_gauge: gauge,
  otel_metrics_sum: { ...gauge, AggregationTemporality: 'Int32', IsMonotonic: 'Bool' },
  otel_metrics_histogram: {
    ...aggregate,
    BucketCounts: 'Array(UInt64)',
    ExplicitBounds: 'Array(Float64)',
    ...histogram,
  },
  otel_metrics_exponential_histogram: {
    ...aggregate,
    Scale: 'Int32',
    ZeroCount: 'UInt64',
    PositiveOffset: 'Int32',
    PositiveBucketCounts: 'Array(UInt64)',
    NegativeOffset: 'Int32',
    NegativeBucketCounts: 'Array(UInt64)',
    ...histogram,
  },
  otel_metrics_summary: {
    ...aggregate,
    'ValueAtQuantiles.Quantile': 'Array(Float64)',
    'ValueAtQuantiles.Value': 'Array(Float64)',
    Flags: 'UInt32',
  },
};
export const metricFamilies = [
  'gauge',
  'sum',
  'histogram',
  'exponential_histogram',
  'summary',
] as const;
export const markers = ['traces', 'logs', ...metricFamilies] as const;
export type Marker = (typeof markers)[number];

export function databaseName(database: string) {
  if (!/^[a-zA-Z_][a-zA-Z0-9_]{0,62}$/.test(database))
    throw new Error('Invalid database identifier');
  return database;
}

const quote = (id: string) => '`' + id + '`';
export function schemaSql(database = 'otel') {
  const db = quote(databaseName(database));
  const statements = Object.entries(tables).map(([name, columns]) => {
    const timestamp = name.startsWith('otel_metrics_') ? 'TimeUnix' : 'Timestamp';
    const fields = Object.entries(columns)
      .map(([key, type]) => '  ' + quote(key) + ' ' + type)
      .join(',\n');
    return `CREATE TABLE IF NOT EXISTS ${db}.${quote(name)} (\n${fields}\n) ENGINE = MergeTree\nPARTITION BY toDate(${timestamp})\nORDER BY (ServiceName, ${timestamp});\n`;
  });
  return [
    '-- ch-v1 ' + database,
    'CREATE DATABASE IF NOT EXISTS ' + db + ';',
    '',
    ...statements,
  ].join('\n');
}

// Fixed roles are provisioned separately. Supply secrets out of band, never in these statements.
export function grantsSql(database = 'otel') {
  const db = quote(databaseName(database));
  return (
    [
      ...Object.keys(tables).map(
        (table) => `GRANT SHOW COLUMNS, INSERT ON ${db}.${quote(table)} TO otel_writer;`,
      ),
      ...markers.map(
        (signal) => `GRANT SELECT ON ${db}.${quote('otel_marker_' + signal)} TO otel_verifier;`,
      ),
    ].join('\n') + '\n'
  );
}

const tests: Record<Marker, string> = {
  traces:
    "ScopeAttributes['example.scope.marker'] = concat('span-', probe) AND SpanName = 'startup-probe'",
  logs: "EventName = concat('log-', probe) AND Body = 'startup-probe'",
  gauge: "MetricName = 'example.probe.gauge' AND Value = 11",
  sum: "MetricName = 'example.probe.sum' AND Value = 13 AND IsMonotonic AND AggregationTemporality = 2",
  histogram:
    "MetricName = 'example.probe.histogram' AND Count = 1 AND Sum = 17 AND BucketCounts = [0, 1]",
  exponential_histogram:
    "MetricName = 'example.probe.exponential_histogram' AND Count = 1 AND Sum = 19 AND PositiveBucketCounts = [1]",
  summary:
    "MetricName = 'example.probe.summary' AND Count = 1 AND Sum = 23 AND `ValueAtQuantiles.Value` = [23]",
};

export function markerViewsSql(database = 'otel') {
  const db = quote(databaseName(database));
  return markers
    .map((id) => {
      const table = id === 'traces' || id === 'logs' ? 'otel_' + id : 'otel_metrics_' + id;
      return `CREATE VIEW IF NOT EXISTS ${db}.${quote('otel_marker_' + id)}
SQL SECURITY DEFINER AS
SELECT ResourceAttributes['example.probe.id'] AS probe,
  toUInt8(${tests[id]}) AS ok
FROM ${db}.${quote(table)}
WHERE ServiceName = 'otel-startup-probe' AND match(probe, '^[a-f0-9]{32}$');\n`;
    })
    .join('\n');
}
