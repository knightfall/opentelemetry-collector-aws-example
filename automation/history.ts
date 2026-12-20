import type { DurableContext } from '@aws/durable-execution-sdk-js';
import { clock, stepBudget } from './aws.js';
import { Blocked, requireEvidence } from './contracts.js';

export type Steps = Pick<DurableContext, 'step' | 'wait' | 'lambdaContext'>;
type Result<T> =
  | { kind: 'yield' }
  | { kind: 'error'; code: string }
  | { kind: 'retry'; delay: number }
  | { kind: 'ok'; at: number; value: T };
const temporary = new Set([
  'Throttling',
  'ThrottlingException',
  'TooManyRequestsException',
  'RequestLimitExceeded',
  'ServiceUnavailable',
  'ServiceUnavailableException',
  'ServiceException',
  'InternalServerError',
  'InternalServerException',
  'TimeoutError',
  'NetworkingError',
  'RequestTimeout',
  'AbortError',
  'ProvisionedThroughputExceededException',
]);
export function transient(error: unknown) {
  if (!(error instanceof Error)) return false;
  if (error instanceof Blocked) return error.code === 'CONFLICT';
  return (
    temporary.has(error.name) ||
    ('code' in error &&
      ['ETIMEDOUT', 'EAI_AGAIN', 'ECONNRESET', 'ECONNREFUSED'].includes(String(error.code)))
  );
}
export function reason(error: unknown, read = true) {
  if (error instanceof Blocked && /^[A-Z][A-Z0-9_]{0,79}$/.test(error.code)) return error.code;
  if (
    error instanceof Error &&
    ['UnauthorizedOperation', 'AccessDeniedException', 'AccessDenied'].includes(error.name)
  )
    return 'ACCESS_DENIED';
  return read
    ? transient(error)
      ? 'READ_RETRY_EXHAUSTED'
      : 'OBSERVATION_FAILED'
    : 'MUTATION_UNCERTAIN';
}

export class History {
  private calls = 0;
  private waits = 0;
  private bytes = 0;
  at = 0;
  // Called only inside a real step, never when replaying a previously checkpointed result.
  before?: (now: number) => Promise<void>;
  constructor(
    private readonly ctx: Steps,
    private readonly time = clock,
    private readonly jitter = () => Math.random(),
    private readonly remaining = () => ctx.lambdaContext.getRemainingTimeInMillis(),
  ) {}
  private budget(final: boolean, bytes = 60000 + 512) {
    const reserve = final ? 0 : 32;
    requireEvidence(
      this.calls + this.waits < 20000 - reserve &&
        this.bytes + bytes <= 64 * 1024 * 1024 - reserve * 65536,
      'HISTORY_LIMIT',
    );
  }
  get usage() {
    return { operations: this.calls + this.waits, bytes: this.bytes };
  }
  async pause(label: string, seconds: number, final = false) {
    this.budget(final, 256);
    requireEvidence(Number.isInteger(seconds) && seconds > 0 && seconds <= 300, 'INVALID_WAIT');
    await this.ctx.wait('wait-' + ++this.waits + '-' + label, { seconds });
    this.bytes += 256;
  }
  read<T>(label: string, fn: (now: number) => Promise<T>, deadline = Infinity) {
    return this.perform(label, fn, true, deadline);
  }
  write<T>(label: string, fn: (now: number) => Promise<T>, deadline = Infinity) {
    return this.perform(label, fn, false, deadline);
  }
  async perform<T>(
    label: string,
    fn: (now: number) => Promise<T>,
    read: boolean,
    deadline: number,
    final = false,
  ): Promise<T> {
    let attempt = 0;
    let yields = 0;
    for (;;) {
      this.budget(final);
      const name = label + '-' + ++this.calls;
      const status: Result<T> = await this.ctx.step<Result<T>>(name, async () => {
        if (this.remaining() < 30000) return { kind: 'yield' };
        try {
          return await stepBudget.run(Date.now() + 19500, async (): Promise<Result<T>> => {
            const now = this.time();
            requireEvidence(now < deadline, 'DEADLINE_EXCEEDED');
            if (!final && this.before) await this.before(now);
            const at = this.time();
            requireEvidence(at < deadline, 'DEADLINE_EXCEEDED');
            const value = await fn(at);
            const result: Result<T> = { kind: 'ok', at: this.time(), value };
            requireEvidence(Buffer.byteLength(JSON.stringify(result)) <= 60000, 'CHECKPOINT_LIMIT');
            return result;
          });
        } catch (error) {
          if (read && transient(error) && attempt < 2) {
            return { kind: 'retry', delay: 2 ** attempt + Math.round(this.jitter()) };
          }
          return { kind: 'error', code: reason(error, read) };
        }
      });
      this.bytes += Buffer.byteLength(JSON.stringify(status)) + 512;
      switch (status.kind) {
        case 'ok':
          this.at = status.at;
          return status.value;
        case 'error':
          throw new Blocked(status.code);
        case 'retry':
          attempt++;
          await this.pause('retry', status.delay, final);
          break;
        case 'yield':
          requireEvidence(++yields <= 8, 'INVOCATION_BUDGET');
          await this.pause('yield', 1, final);
          break;
      }
    }
  }
}
