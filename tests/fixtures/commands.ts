import { vi } from 'vitest';

// Production calls use the Promise overload. Vitest otherwise infers the
// SDK's final callback overload, masking rejected command promises.
export function promiseCommands(client: object) {
  return vi.spyOn(client as { send(command: unknown): Promise<unknown> }, 'send');
}
