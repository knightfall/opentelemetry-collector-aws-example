import protobuf from 'protobufjs';
import type { Signal } from '../../lib/configuration/schema.js';

// Read only length-delimited OTLP envelopes. Do not expand untrusted telemetry into an object graph.
function fields(
  bytes: Uint8Array,
  visit: (id: number, wire: number, reader: protobuf.Reader) => boolean,
) {
  const reader = protobuf.Reader.create(bytes);
  while (reader.pos < reader.len) {
    const tag = reader.uint32();
    const id = tag >>> 3;
    const wire = tag & 7;
    if (id === 0 || ![0, 1, 2, 5].includes(wire)) throw new Error('Malformed OTLP field');
    if (!visit(id, wire, reader)) reader.skipType(wire);
    if (reader.pos > reader.len) throw new Error('Truncated OTLP field');
  }
}

function children(bytes: Uint8Array, ids: readonly number[], visit: (bytes: Uint8Array) => void) {
  fields(bytes, (id, wire, reader) => {
    if (!ids.includes(id)) return false;
    if (wire !== 2) throw new Error('Incorrect OTLP message type');
    visit(reader.bytes());
    return true;
  });
}

export function countItems(signal: Signal, bytes: Uint8Array) {
  let count = 0;
  children(bytes, [1], (resource) =>
    children(resource, [2], (scope) =>
      children(scope, [2], (record) => {
        if (signal !== 'metrics') count++;
        else
          children(record, [5, 7, 9, 10, 11], (metric) =>
            children(metric, [1], () => {
              count++;
            }),
          );
      }),
    ),
  );
  return count;
}

export function partialResponse(count: number, warning: boolean) {
  const writer = protobuf.Writer.create();
  if (count > 0 || warning) {
    writer.uint32(10).fork();
    if (count > 0) writer.uint32(8).int64(count);
    if (warning) writer.uint32(18).string('Remote delivery warning');
    writer.ldelim();
  }
  return Buffer.from(writer.finish());
}

// Export{Trace,Logs,Metrics}ServiceResponse share the same wire layout. The signal selects the count unit.
export function safeSuccess(bytes: Uint8Array, submitted: number) {
  let partial = false;
  let rejected: number | undefined;
  let warning = false;
  let hadMessage = false;
  children(bytes, [1], (message) => {
    if (partial) throw new Error('Ambiguous OTLP response');
    partial = true;
    fields(message, (id, wire, reader) => {
      if (id === 1) {
        if (wire !== 0 || rejected !== undefined) throw new Error('Invalid rejection count');
        rejected = Number(reader.int64());
        if (!Number.isSafeInteger(rejected) || rejected < 0 || rejected > submitted)
          throw new Error('Invalid rejection count');
        return true;
      }
      if (id === 2) {
        if (wire !== 2 || hadMessage) throw new Error('Invalid status details');
        hadMessage = true;
        warning = new TextDecoder('utf8', { fatal: true }).decode(reader.bytes()).length > 0;
        return true;
      }
      return false;
    });
  });
  const count = rejected ?? 0;
  return { rejected: count, warning, body: partialResponse(count, warning) };
}
