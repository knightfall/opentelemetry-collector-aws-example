import { expect, it, vi } from 'vitest';

it('imports the library without constructing an app or a stack', async () => {
  const app = vi.fn();
  const stack = vi.fn();
  vi.doMock('aws-cdk-lib', async () => ({
    ...(await vi.importActual<typeof import('aws-cdk-lib')>('aws-cdk-lib')),
    App: app,
    Stack: stack,
  }));
  try {
    const library = await import('../../lib/index.js');
    expect(library.createCollectorStacks).toBeTypeOf('function');
    expect(app).not.toHaveBeenCalled();
    expect(stack).not.toHaveBeenCalled();
  } finally {
    vi.doUnmock('aws-cdk-lib');
  }
});
