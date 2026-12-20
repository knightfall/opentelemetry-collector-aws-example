import { admit } from './admission.js';
import { clock, dispatcher, sanitized, scope, type LambdaIdentity } from './aws.js';
import { parseDeployment } from './contracts.js';
import { accept } from './dispatch.js';

export function handler(event: unknown, context: LambdaIdentity) {
  return sanitized(async () => {
    const s = scope(context, 'dispatchDeployment');
    const request = parseDeployment(event, s.id);
    const d = dispatcher(s);
    return accept(
      d,
      request,
      'deployConfiguration',
      { kind: 'deploy', request },
      clock(),
      async () => {
        await admit(s, d.db, request, clock());
      },
    );
  });
}
