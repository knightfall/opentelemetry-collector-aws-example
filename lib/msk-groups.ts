// Maximum partition count in a complete Admin observation and first-use proof.
export const MAX_MSK_PARTITIONS = 256;
export const mskRoles = ['main', 'a', 'b'] as const;
export const signals = ['metrics', 'logs', 'traces'] as const;

export const groupIds = (id: string, routes: readonly (typeof mskRoles)[number][]) =>
  routes.flatMap((route) =>
    signals.map((signal) => ({ group: id + '.' + route + '.' + signal, route, signal })),
  );
