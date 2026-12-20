import { readRequest, type parse } from './args.js';
import { readOnly, readApproval, submitReviewed } from './aws.js';
import { plan } from './changes.js';
import { diagnose } from './drill.js';
import { status, workflow } from './inspect.js';

export const help = [
  'Use npm run operator -- COMMAND [options]',
  '  help',
  '  drill --incident FILE',
  '  status TARGET',
  '  workflow TARGET --operation ID',
  '  approval TARGET --request ORIGINAL_REVIEW_FILE',
  '  plan TARGET --request FILE',
  '  submit TARGET --request FILE --sha256 REVIEWED_DIGEST',
  'TARGET requires --deployment ID --account ACCOUNT --region REGION.',
  'Help, drill and plan are offline. Status and workflow read AWS metadata.',
  'Approval uses the reviewer session for a read-only lookup of a recovery or disposal decision.',
  'Only submit invokes a change. Obtain separate approval and caller credentials first.',
  'See docs/implementation/operations.md for prerequisites, evidence and stop conditions.',
].join('\n');

export async function execute(
  args: ReturnType<typeof parse>,
  load: (path: string) => unknown = readRequest,
) {
  switch (args.command) {
    case 'help':
      return help;
    case 'drill':
      return diagnose(load(args.incident));
    case 'plan':
      return plan(args.scope, load(args.request));
    case 'status':
      return readOnly(args.scope, (api) => status(args.scope, api));
    case 'workflow':
      return readOnly(args.scope, (api) => workflow(args.scope, args.operation, api));
    case 'approval':
      return readApproval(args.scope, load(args.request));
    case 'submit':
      return submitReviewed(args.scope, load(args.request), args.sha256);
  }
}
