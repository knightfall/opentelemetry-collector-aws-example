import { releaseRuntime } from '../lib/releases/aws.js';
import { registerRelease } from '../lib/releases/register.js';

// Caller authorization is the deployment-scoped Lambda invocation grant on the live alias.
export async function handler(event: unknown) {
  try {
    const { context, objects, ledger } = releaseRuntime(process.env);
    return await registerRelease(event, context, objects, ledger);
  } catch {
    throw new Error('Registration refused. Verify approval, predecessor, version and digest.');
  }
}
