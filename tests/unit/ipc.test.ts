import { afterEach, expect, it, vi } from 'vitest';
import { SessionDispatch, type Frame, type Session } from '../../scripts/ubuntu/ipc.js';

afterEach(() => vi.useRealTimers());
const peer = { pid: 123, uid: 981, gid: 981 };
const frame = (id: string, key: string, verb: Frame['verb'] = 'EVENT'): Frame => ({
  version: 1,
  requestId: id,
  verb,
  body: key,
});
async function channel(receive: Session['receive']) {
  const replies: Frame[] = [];
  const closed = vi.fn(),
    disconnect = vi.fn();
  const service = new SessionDispatch(
    {
      key: (f) => String(f.body),
      receive: (f, p) => (f.verb === 'HELLO' ? Promise.resolve({ accepted: true }) : receive(f, p)),
      closed,
    },
    peer,
    (reply) => replies.push(reply),
    disconnect,
  );
  await service.submit(frame('hello', 'first', 'HELLO'));
  expect(replies.pop()?.verb).toBe('ACK');
  return { service, replies, closed, disconnect };
}

it('keeps per-partition order, independent responses, and an exclusive seal', async () => {
  const slow = Promise.withResolvers<void>(),
    calls: string[] = [];
  const { service, replies, closed } = await channel(async (f) => {
    calls.push(f.requestId);
    if (f.requestId === 'blocked') await slow.promise;
    if (f.requestId === 'denied') throw new Error('private');
    return { status: 'ok' };
  });
  await service.submit(frame('blocked', 'a'));
  await service.submit(frame('after', 'a'));
  await service.submit(frame('denied', 'b'));
  await service.submit(frame('healthy', 'c'));
  await new Promise<void>((resolve) => setImmediate(resolve));
  expect(calls).toEqual(['blocked', 'denied', 'healthy']);
  expect(replies.find((r) => r.requestId === 'healthy')?.verb).toBe('ACK');
  expect(replies.find((r) => r.requestId === 'denied')?.verb).toBe('NACK');
  expect(JSON.stringify(replies)).not.toContain('private');
  const seal = service.submit(frame('last', 'all', 'SEAL'));
  slow.resolve();
  await seal;
  expect(calls.slice(-2)).toEqual(['after', 'last']);
  expect(replies.slice(-3).map((r) => r.requestId)).toEqual(['blocked', 'after', 'last']);
  await service.close();
  expect(closed).toHaveBeenCalledOnce();
});
it('expires a delayed partition once and rejects a repeated active ID', async () => {
  vi.useFakeTimers();
  const blocked = Promise.withResolvers<void>();
  const calls: string[] = [];
  const { service, replies, disconnect } = await channel(async (frame) => {
    calls.push(frame.requestId);
    if (frame.body === 'a') await blocked.promise;
    return { ok: true };
  });
  await service.submit(frame('slow', 'a'));
  await expect(service.submit(frame('slow', 'b'))).rejects.toThrow();
  await service.submit(frame('queue', 'a'));
  await vi.advanceTimersByTimeAsync(5001);
  expect(replies.map((r) => r.verb)).toEqual(['NACK', 'NACK']);
  await service.submit(frame('fast', 'b'));
  blocked.resolve();
  await service.idle();
  expect(replies.map((r) => r.verb)).toEqual(['NACK', 'NACK', 'ACK']);
  expect(calls).toEqual(['slow', 'fast']);
  expect(disconnect).not.toHaveBeenCalled();
  await service.close();
});
it('bounds both active and pending requests on one authenticated channel', async () => {
  const blocked = Promise.withResolvers<void>();
  const calls: string[] = [];
  const { service, replies } = await channel(async (f) => {
    calls.push(f.requestId);
    await blocked.promise;
    return { ok: true };
  });
  for (let i = 0; i < 385; i++) await service.submit(frame('r' + i, 'partition-' + i));
  expect(calls).toHaveLength(128);
  expect(replies).toMatchObject([{ verb: 'NACK', requestId: 'r384' }]);
  blocked.resolve();
  await service.idle();
  expect(calls).toHaveLength(384);
  expect(replies.filter((r) => r.verb === 'ACK')).toHaveLength(384);
  await service.close();
});
it('discards buffered work when its peer disconnects, after settling the active attempt', async () => {
  const slow = Promise.withResolvers<void>();
  const { service, replies, closed } = await channel(async () => slow.promise);
  await service.submit(frame('first', 'a'));
  await service.submit(frame('queued', 'a'));
  const closing = service.close();
  expect(closed).not.toHaveBeenCalled();
  slow.resolve();
  await closing;
  expect(closed).toHaveBeenCalledOnce();
  expect(replies).toHaveLength(0);
});
