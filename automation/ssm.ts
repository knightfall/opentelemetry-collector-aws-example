import { isDeepStrictEqual } from 'node:util';
import {
  DescribeDocumentCommand,
  GetDocumentCommand,
  DescribeInstanceInformationCommand,
  GetCommandInvocationCommand,
  ListCommandsCommand,
  SSMClient,
  SendCommandCommand,
  type Command,
  type DocumentDescription,
  type SendCommandCommandInput,
} from '@aws-sdk/client-ssm';
import { strictJson } from '../lib/releases/manifest.js';
import { commandComment, commandParameters, documents } from '../scripts/ssm/documents.js';
import type { HostInspection, HostResult, HostVerb } from '../scripts/ubuntu/contract.js';
import { bounded, config, env, type Scope } from './aws.js';
import { hash, canonical, requireEvidence, type Role } from './contracts.js';
import { inspectInstance } from './compute.js';
import { parseResult } from './host-result.js';
import type { PreparedHost } from './intents.js';
import type { Run } from './runtime.js';
import { put } from './store.js';
export { parseResult } from './host-result.js';
let sdk: SSMClient | undefined;
export const systems = (s: Scope) => (sdk ??= new SSMClient(config(s)));
type Document = ReturnType<typeof documents>[HostVerb];

export function verifyDocument(
  account: string,
  d: Document,
  meta: DocumentDescription,
  content: string,
) {
  requireEvidence(
    meta.Owner === account &&
      meta.Name === d.name &&
      meta.Status === 'Active' &&
      meta.DocumentType === 'Command' &&
      meta.DocumentVersion === '1' &&
      meta.LatestVersion === '1' &&
      meta.DefaultVersion === '1' &&
      meta.HashType === 'Sha256' &&
      meta.Hash === d.sha256 &&
      isDeepStrictEqual(strictJson(Buffer.from(content)), d.content),
    'UNREVIEWED_DOCUMENT',
  );
}
export function adopt(request: SendCommandCommandInput, candidates: Command[]) {
  const matches = candidates.filter((c) => c.Comment === request.Comment);
  if (!matches.length) return;
  const c = matches[0];
  requireEvidence(
    matches.length === 1 &&
      c?.CommandId &&
      (c.DocumentName === request.DocumentName ||
        c.DocumentName === request.DocumentName?.split('/').at(-1)) &&
      c.DocumentVersion === request.DocumentVersion &&
      isDeepStrictEqual(c.InstanceIds, request.InstanceIds) &&
      isDeepStrictEqual(c.Parameters, request.Parameters),
    'AMBIGUOUS_COMMAND',
  );
  return c.CommandId;
}

export async function findCommand(
  s: Scope,
  id: string,
  request: SendCommandCommandInput,
  since: number,
) {
  let token: string | undefined;
  const items: Command[] = [];
  for (let page = 0; page < 5; page++) {
    const commands = await systems(s).send(
      new ListCommandsCommand({
        InstanceId: id,
        Filters: [{ key: 'InvokedAfter', value: new Date((since - 30) * 1000).toISOString() }],
        MaxResults: 50,
        NextToken: token,
      }),
      bounded(),
    );
    items.push(...(commands.Commands ?? []));
    token = commands.NextToken;
    if (!token) break;
  }
  requireEvidence(!token, 'COMMAND_HISTORY_LIMIT');
  return adopt(request, items);
}

export async function online(s: Scope, id: string) {
  const { InstanceInformationList: list, NextToken } = await systems(s).send(
    new DescribeInstanceInformationCommand({
      Filters: [{ Key: 'InstanceIds', Values: [id] }],
    }),
    bounded(),
  );
  const current = list?.[0];
  return Boolean(
    !NextToken &&
    list?.length === 1 &&
    current?.InstanceId === id &&
    current.PingStatus === 'Online' &&
    current.PlatformType === 'Linux',
  );
}

async function preflight(s: Scope, id: string, role: Role | 'replay', verb: HostVerb) {
  const doc = documents(s.id)[verb];
  const trusted = strictJson(Buffer.from(env('SSM_DOCUMENTS'))) as Partial<
    Record<HostVerb, Pick<Document, 'name' | 'sha256'>>
  >;
  requireEvidence(
    trusted[verb]?.name === doc.name && trusted[verb]?.sha256 === doc.sha256,
    'DOCUMENT_NOT_REGISTERED',
  );
  const params = { Name: doc.name, DocumentVersion: '1' };
  const [identity, live, description, document] = await Promise.all([
    inspectInstance(s, id, role),
    online(s, id),
    systems(s).send(new DescribeDocumentCommand(params), bounded()),
    systems(s).send(new GetDocumentCommand({ ...params, DocumentFormat: 'JSON' }), bounded()),
  ]);
  requireEvidence(
    identity.state === 'running' && live && description.Document && document.Content,
    'MANAGED_INSTANCE_UNAVAILABLE',
  );
  verifyDocument(s.account, doc, description.Document, document.Content);
  return {
    name: 'arn:' + s.partition + ':ssm:' + s.region + ':' + s.account + ':document/' + doc.name,
    hash: doc.sha256,
  };
}

type HostArguments = Omit<
  PreparedHost,
  'instanceId' | 'operationId' | 'actionId' | 'hostGeneration' | 'deploymentId'
>;
export async function command(
  w: Run,
  id: string,
  role: Role | 'replay',
  label: string,
  args: HostArguments,
  deadline = w.deadline,
): Promise<HostResult> {
  const hostGeneration = w.lease('HOST#' + id).generation;
  const action: PreparedHost = {
    ...args,
    instanceId: id,
    hostGeneration,
    operationId: w.ref.operationId,
    deploymentId: w.s.id,
    actionId: w.id(label),
  };
  const doc = await w.read(
    'preflight-' + args.verb,
    () => preflight(w.s, id, role, args.verb),
    deadline,
  );
  const input: SendCommandCommandInput = {
    DocumentName: doc.name,
    DocumentVersion: '1',
    DocumentHashType: 'Sha256',
    DocumentHash: doc.hash,
    InstanceIds: [id],
    TimeoutSeconds: 120,
    MaxConcurrency: '1',
    MaxErrors: '0',
    Parameters: commandParameters(action),
    Comment: commandComment(action.operationId, action.actionId),
  };
  return w.effect<HostResult>({
    id: label,
    verb: `ssm-${args.verb}`,
    parameters: input,
    host: action,
    deadline,
    seconds: Math.min(300, deadline - w.at),
    interval: 5,
    issue: async () =>
      (await systems(w.s).send(new SendCommandCommand(input), bounded())).Command?.CommandId,
    observe: async (serviceId, now, since) => {
      const commandId = serviceId ?? (await findCommand(w.s, id, input, since));
      if (!commandId) return { state: 'waiting' };
      try {
        const r = await systems(w.s).send(
          new GetCommandInvocationCommand({
            CommandId: commandId,
            InstanceId: id,
            PluginName: 'control',
          }),
          bounded(),
        );
        if (['Pending', 'Delayed', 'InProgress'].includes(r.Status ?? ''))
          return { state: 'waiting' };
        // During launch the managed node can become online before cloud-init installs the
        // read-only helper. A positively failed inspection can be retried with a new ID.
        if (
          args.verb === 'inspect' &&
          r.Status === 'Failed' &&
          r.PluginName === 'control' &&
          r.CommandId === commandId &&
          r.InstanceId === id &&
          r.DocumentVersion === '1' &&
          (r.DocumentName === doc.name || r.DocumentName === doc.name.split('/').at(-1))
        )
          return { state: 'failed', code: 'INSPECTION_NOT_READY' };
        requireEvidence(
          r.Status === 'Success' &&
            r.ResponseCode === 0 &&
            r.PluginName === 'control' &&
            r.CommandId === commandId &&
            r.InstanceId === id &&
            r.DocumentVersion === '1' &&
            (r.DocumentName === doc.name || r.DocumentName === doc.name.split('/').at(-1)) &&
            r.StandardOutputContent &&
            !r.StandardErrorContent,
          'COMMAND_UNVERIFIED',
        );
        const receipt = parseResult(action, r.StandardOutputContent);
        if (receipt.inspection)
          requireEvidence(
            receipt.inspection.sampledAt >= since - 3 && receipt.inspection.sampledAt <= now + 3,
            'STALE_INSPECTION',
          );
        return { state: 'verified', result: receipt };
      } catch (error) {
        if (error instanceof Error && error.name === 'InvocationDoesNotExist')
          return { state: 'waiting' };
        throw error;
      }
    },
    commit: async (result, now) => {
      const receipt = await w.db.get<{ digest: string }>({
        pk: 'HOST#' + w.s.id + '#' + id,
        sk: 'RECEIPT#' + action.operationId + '#' + action.actionId,
      });
      const digest = hash(canonical(result));
      requireEvidence(!receipt.value || receipt.value.digest === digest, 'RECEIPT_CONFLICT');
      return receipt.value
        ? []
        : [put(receipt, { digest, receivedAt: now, result, verb: args.verb })];
    },
  });
}
export async function inspect(
  w: Run,
  id: string,
  role: Role | 'replay',
  label: string,
  limit = w.deadline,
): Promise<HostInspection> {
  const result = await command(w, id, role, label, { verb: 'inspect' }, limit);
  requireEvidence(result.inspection, 'NO_INSPECTION');
  return result.inspection;
}
