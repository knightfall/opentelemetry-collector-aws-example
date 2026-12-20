import { strict as assert } from 'node:assert';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { promisify } from 'node:util';
import type { AttributeValue } from '@aws-sdk/client-dynamodb';
import { marshall, unmarshall } from '@aws-sdk/util-dynamodb';
import type { WorkRow } from '../../automation/contracts.js';
import { functionArn } from '../../automation/dispatch.js';
import type { Present } from '../../automation/store.js';
import { localEndpoint } from '../../tools/local-endpoint.js';
import type { MemoryStore } from '../automation/memory.js';
import { s } from '../monitoring/fixtures.js';

// Load the actual built asset in a disposable child, including the bundled SDKs.
// Forbid sockets except this test's loopback listener even if endpoint settings drift.
const driver = `
 import {Socket} from 'node:net';
 const real=Socket.prototype.connect;
 Socket.prototype.connect=function(...args){
   const connect=Array.isArray(args[0])?args[0][0]:args[0];
   const target=new URL(process.env.AWS_ENDPOINT_URL);
   if(connect?.host!=='127.0.0.1' || String(connect.port)!==target.port)throw new Error('FORBIDDEN_CONNECTION');
   return Reflect.apply(real,this,args);
 };
 const [name,input,context]=process.argv.slice(1);
 const {handler}=await import('./dist/lambda/'+name+'.js');
 try{console.log(JSON.stringify({result:await handler(JSON.parse(input),JSON.parse(context))}));}
 catch(error){console.log(JSON.stringify({error:error.message}));}
`;
type Wire = {
  failStart: boolean;
  failRead: boolean;
  invocations: string[];
  metrics: { MetricName: string }[];
  run: (name: 'dispatchDeployment' | 'reconciler', event: unknown) => Promise<unknown>;
};
const table = 'otel-example-control';
type Item = Record<string, AttributeValue>;
type Request = {
  TableName: string;
  ConsistentRead: boolean;
  Key: Item;
  ExpressionAttributeValues: Item;
  TransactItems: { Put?: Mutation; ConditionCheck?: Mutation }[];
  Namespace: string;
  MetricData: Wire['metrics'];
};
type Mutation = {
  TableName: string;
  Key: Item;
  Item: Item;
  ConditionExpression: string;
  ExpressionAttributeValues?: Item;
};
function encode(r: Present<unknown>) {
  return marshall({ ...r.key, ...(r.value as object), _stamp: r.stamp });
}
function transaction(db: MemoryStore, body: Request) {
  const updates: Present<unknown>[] = [];
  for (const { Put, ConditionCheck } of body.TransactItems) {
    const op = Put ?? ConditionCheck;
    assert(op && op.TableName === table);
    const { pk, sk, _stamp, ...value } = unmarshall(op.Key ?? op.Item) as {
      pk: string;
      sk: string;
      _stamp: string;
    };
    const before = db.rows.get(JSON.stringify([pk, sk]));
    if (before) {
      assert.equal(op.ConditionExpression, '#v = :v');
      assert.equal(before.stamp, op.ExpressionAttributeValues?.[':v']?.S);
    } else assert.equal(op.ConditionExpression, 'attribute_not_exists(pk)');
    if (Put) updates.push({ key: { pk, sk }, stamp: _stamp, value });
  }
  for (const row of updates) db.rows.set(JSON.stringify([row.key.pk, row.key.sk]), row);
}

// Only the request shapes used by this scenario are implemented. This fixture
// asserts wire identity and effects, not managed-service retry or IAM semantics.
export async function wire(
  db: MemoryStore,
  initial: WorkRow,
  arn: string,
  test: (fixture: Wire) => Promise<void>,
) {
  const errors: unknown[] = [];
  let fixture: Wire;
  async function reply(req: IncomingMessage, res: ServerResponse) {
    const parts: Buffer[] = [];
    for await (const chunk of req) parts.push(Buffer.from(chunk as Uint8Array));
    const text = Buffer.concat(parts).toString();
    const target = String(req.headers['x-amz-target'] ?? '')
      .split('.')
      .pop();
    const url = decodeURIComponent(req.url!);
    res.setHeader('content-type', 'application/x-amz-json-1.0');
    const fail = () => {
      res.writeHead(503);
      res.end(JSON.stringify({ __type: 'ServiceUnavailable', message: 'DO_NOT_COPY' }));
    };
    if (req.method === 'POST' && url.includes('/functions/')) {
      assert.equal(url, '/2015-03-31/functions/' + initial.functionArn + '/invocations');
      assert.equal(req.headers['x-amz-durable-execution-name'], initial.executionName);
      assert.equal(req.headers['x-amz-invocation-type'], 'Event');
      fixture.invocations.push(text);
      if (fixture.failStart) return fail();
      res.writeHead(202, { 'x-amz-durable-execution-arn': arn });
      return res.end();
    }
    if (req.method === 'GET') {
      assert.equal(url, '/2025-12-01/durable-executions/' + arn + '?IncludeExecutionData=false');
      return res.end(
        JSON.stringify({
          DurableExecutionArn: arn,
          DurableExecutionName: initial.executionName,
          FunctionArn: arn.split('/')[0],
          Status: 'FAILED',
          StartTime: Math.floor(Date.now() / 1000),
          Error: { Message: 'DO_NOT_COPY' },
        }),
      );
    }
    const ec2 = new URLSearchParams(text);
    if (ec2.get('Action') === 'DescribeInstances') {
      assert.equal(ec2.get('Filter.1.Name'), 'tag:DeploymentId');
      assert.equal(ec2.get('Filter.1.Value.1'), s.id);
      assert.equal(ec2.get('Filter.2.Name'), 'tag:Fleet');
      assert.equal(ec2.get('Filter.2.Value.1'), 'replay');
      assert.equal(ec2.get('MaxResults'), '100');
      res.setHeader('content-type', 'text/xml');
      return res.end(
        '<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><requestId>test</requestId><reservationSet/></DescribeInstancesResponse>',
      );
    }
    const body = JSON.parse(text) as Request;
    if (target === 'PutMetricData') {
      assert.equal(body.Namespace, 'Otel/Collector');
      fixture.metrics.push(...body.MetricData);
      return res.end('{}');
    }
    if (target === 'TransactWriteItems') {
      transaction(db, body);
      return res.end('{}');
    }
    assert.equal(body.TableName, table);
    assert.equal(body.ConsistentRead, true);
    if (target === 'GetItem') {
      const { pk, sk } = unmarshall(body.Key) as { pk: string; sk: string };
      const row = db.rows.get(JSON.stringify([pk, sk]));
      return res.end(JSON.stringify(row ? { Item: encode(row) } : {}));
    }
    assert.equal(target, 'Query');
    if (fixture.failRead) return fail();
    const values = unmarshall(body.ExpressionAttributeValues) as Record<string, string>;
    const items = await db.list(values[':pk']!, values[':prefix']!);
    return res.end(JSON.stringify({ Items: items.map(encode) }));
  }
  const server = createServer((req, res) => {
    void reply(req, res).catch((error) => {
      errors.push(error);
      res.writeHead(400);
      res.end('{}');
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const address = server.address();
    assert(address && typeof address !== 'string');
    const endpoint = localEndpoint('http://127.0.0.1:' + address.port);
    const fixtureRun: Wire['run'] = async (name, event) => {
      const context = { invokedFunctionArn: functionArn(s, s.id, name) };
      const { stdout, stderr } = await promisify(execFile)(
        process.execPath,
        [
          '--input-type=module',
          '--eval',
          driver,
          name,
          JSON.stringify(event),
          JSON.stringify(context),
        ],
        {
          timeout: 8000,
          env: {
            AWS_ENDPOINT_URL: endpoint,
            AWS_REGION: s.region,
            AWS_CONFIG_FILE: '/dev/null',
            AWS_SHARED_CREDENTIALS_FILE: '/dev/null',
            AWS_EC2_METADATA_DISABLED: 'true',
            AWS_ACCESS_KEY_ID: 'test',
            AWS_SECRET_ACCESS_KEY: 'test',
            AWS_DISABLE_REQUEST_COMPRESSION: 'true',
            CONTROL_TABLE: table,
            MODE: s.mode,
            DEPLOYMENT_ID: s.id,
            MAX_WAL_GIB: '700',
            ALARM_TOPIC_ARN: 'arn:aws:sns:ap-southeast-2:111122223333:example',
          },
        },
      );
      if (errors.length) throw errors[0];
      assert.equal(stderr, '');
      assert(!stdout.includes('DO_NOT_COPY'));
      return JSON.parse(stdout) as unknown;
    };
    fixture = { failStart: false, failRead: false, invocations: [], metrics: [], run: fixtureRun };
    await test(fixture);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}
