import { Client, credentials } from '@grpc/grpc-js';
import protobuf from 'protobufjs';
import { signals, type Signal } from '../../lib/configuration/schema.js';

// Field numbers follow the OTLP proto3 schema. Only fields used by the synthetic marker are included.
const root = protobuf.parse(`
syntax = "proto3";
message Value { string stringValue = 1; }
message KeyValue { string key = 1; Value value = 2; }
message Resource { repeated KeyValue attributes = 1; }
message Scope { string name = 1; string version = 2; repeated KeyValue attributes = 3; }
message Span {
  bytes traceId = 1; bytes spanId = 2; string name = 5; int32 kind = 6;
  fixed64 startTimeUnixNano = 7; fixed64 endTimeUnixNano = 8; repeated KeyValue attributes = 9;
}
message LogRecord {
  fixed64 timeUnixNano = 1; int32 severityNumber = 2; Value body = 5; repeated KeyValue attributes = 6;
  bytes traceId = 9; bytes spanId = 10; fixed64 observedTimeUnixNano = 11; string eventName = 12;
}
message NumberPoint {
  fixed64 startTimeUnixNano = 2; fixed64 timeUnixNano = 3; double asDouble = 4; sfixed64 asInt = 6;
  repeated KeyValue attributes = 7;
}
message Gauge { repeated NumberPoint dataPoints = 1; }
message Sum { repeated NumberPoint dataPoints = 1; int32 aggregationTemporality = 2; bool isMonotonic = 3; }
message HistogramPoint {
  fixed64 startTimeUnixNano = 2; fixed64 timeUnixNano = 3; fixed64 count = 4; double sum = 5;
  repeated fixed64 bucketCounts = 6; repeated double explicitBounds = 7; double min=11; double max=12;
}
message Histogram { repeated HistogramPoint dataPoints=1; int32 aggregationTemporality=2; }
message Buckets { sint32 offset=1; repeated uint64 bucketCounts=2; }
message ExponentialPoint {
  fixed64 startTimeUnixNano=2; fixed64 timeUnixNano=3; fixed64 count=4; double sum=5; sint32 scale=6;
  fixed64 zeroCount=7; Buckets positive=8; Buckets negative=9; double min=12; double max=13;
}
message ExponentialHistogram { repeated ExponentialPoint dataPoints=1; int32 aggregationTemporality=2; }
message Quantile { double quantile=1; double value=2; }
message SummaryPoint {
  fixed64 startTimeUnixNano=2; fixed64 timeUnixNano=3; fixed64 count=4; double sum=5; repeated Quantile quantileValues=6;
}
message Summary { repeated SummaryPoint dataPoints=1; }
message Metric {
  string name=1; Gauge gauge=5; Sum sum=7; Histogram histogram=9;
  ExponentialHistogram exponentialHistogram=10; Summary summary=11;
}
message ScopeSpans { Scope scope=1; repeated Span spans=2; }
message ScopeLogs { Scope scope=1; repeated LogRecord logRecords=2; }
message ScopeMetrics { Scope scope=1; repeated Metric metrics=2; }
message ResourceSpans { Resource resource=1; repeated ScopeSpans scopeSpans=2; }
message ResourceLogs { Resource resource=1; repeated ScopeLogs scopeLogs=2; }
message ResourceMetrics { Resource resource=1; repeated ScopeMetrics scopeMetrics=2; }
message ExportTraces { repeated ResourceSpans resourceSpans=1; }
message ExportLogs { repeated ResourceLogs resourceLogs=1; }
message ExportMetrics { repeated ResourceMetrics resourceMetrics=1; }
`).root;

export function probeData(probeId: string, nowMs: number) {
  if (
    !/^[a-f0-9]{32}$/.test(probeId) ||
    /^0+$/.test(probeId) ||
    !Number.isSafeInteger(nowMs) ||
    nowMs <= 1000
  ) {
    throw new Error('Invalid synthetic probe');
  }
  const attribute = (key: string, stringValue: string) => ({ key, value: { stringValue } });
  const resource = {
    attributes: [
      attribute('example.probe.id', probeId),
      attribute('service.name', 'otel-startup-probe'),
    ],
  };
  const scope = {
    name: 'otel.startup',
    version: '1',
    attributes: [attribute('example.scope.marker', 'span-' + probeId)],
  };
  const ids = {
    traceId: Buffer.from(probeId, 'hex'),
    spanId: Buffer.from(
      probeId.slice(0, 16) === '0'.repeat(16) ? probeId.slice(-16) : probeId.slice(0, 16),
      'hex',
    ),
  };
  const timeUnixNano = String(BigInt(nowMs) * 1000000n);
  const startTimeUnixNano = String(BigInt(nowMs - 1000) * 1000000n);
  const point = { startTimeUnixNano, timeUnixNano };
  const span = {
    ...ids,
    name: 'startup-probe',
    kind: 1,
    startTimeUnixNano,
    endTimeUnixNano: timeUnixNano,
  };
  const log = {
    ...ids,
    timeUnixNano,
    observedTimeUnixNano: timeUnixNano,
    severityNumber: 9,
    body: { stringValue: 'startup-probe' },
    eventName: 'log-' + probeId,
  };
  const metrics = [
    { name: 'example.probe.gauge', gauge: { dataPoints: [{ ...point, asDouble: 11 }] } },
    {
      name: 'example.probe.sum',
      sum: {
        aggregationTemporality: 2,
        isMonotonic: true,
        dataPoints: [{ ...point, asDouble: 13 }],
      },
    },
    {
      name: 'example.probe.histogram',
      histogram: {
        aggregationTemporality: 2,
        dataPoints: [
          {
            ...point,
            count: 1,
            sum: 17,
            min: 17,
            max: 17,
            bucketCounts: [0, 1],
            explicitBounds: [10],
          },
        ],
      },
    },
    {
      name: 'example.probe.exponential_histogram',
      exponentialHistogram: {
        aggregationTemporality: 2,
        dataPoints: [
          {
            ...point,
            count: 1,
            sum: 19,
            min: 19,
            max: 19,
            scale: 0,
            positive: { offset: 4, bucketCounts: [1] },
          },
        ],
      },
    },
    {
      name: 'example.probe.summary',
      summary: {
        dataPoints: [
          { ...point, count: 1, sum: 23, quantileValues: [{ quantile: 0.5, value: 23 }] },
        ],
      },
    },
  ];
  return {
    traces: { resourceSpans: [{ resource, scopeSpans: [{ scope, spans: [span] }] }] },
    logs: { resourceLogs: [{ resource, scopeLogs: [{ scope, logRecords: [log] }] }] },
    metrics: { resourceMetrics: [{ resource, scopeMetrics: [{ scope, metrics }] }] },
  };
}

export function encodeExports(data: Record<Signal, object>) {
  function encode(typeName: string, payload: object) {
    const type = root.lookupType(typeName);
    return Buffer.from(type.encode(type.fromObject(payload)).finish());
  }
  return {
    traces: encode('ExportTraces', data.traces),
    metrics: encode('ExportMetrics', data.metrics),
    logs: encode('ExportLogs', data.logs),
  };
}

export function syntheticProbe(probeId: string, nowMs: number) {
  return encodeExports(probeData(probeId, nowMs));
}
export async function sendMarker(probeId: string): Promise<void> {
  const messages = syntheticProbe(probeId, Date.now());
  const client = new Client('127.0.0.1:14317', credentials.createInsecure(), {
    'grpc.enable_retries': 0,
    'grpc.max_receive_message_length': 1024,
    'grpc.enable_http_proxy': 0,
  });
  const services = { traces: 'TraceService', metrics: 'MetricsService', logs: 'LogsService' };
  const deadline = Date.now() + 5000;
  try {
    for (const signal of signals) {
      await new Promise<void>((resolve, reject) => {
        client.makeUnaryRequest<Buffer, Buffer>(
          `/opentelemetry.proto.collector.${signal === 'traces' ? 'trace' : signal}.v1.${services[signal]}/Export`,
          (body) => body,
          (body) => body,
          messages[signal],
          { deadline },
          (error, response) => {
            // The pinned receiver serializes an empty partial_success submessage on full success.
            if (
              error ||
              !response ||
              (response.length !== 0 && !response.equals(Buffer.from([10, 0])))
            )
              reject(new Error('Marker incomplete'));
            else resolve();
          },
        );
      });
    }
  } finally {
    client.close();
  }
}
