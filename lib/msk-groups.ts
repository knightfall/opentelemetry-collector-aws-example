// Maximum partition count in a complete Admin observation and first-use proof.
export const MAX_MSK_PARTITIONS = 256;
export const MAX_MSK_GROUP_MEMBERS = 128;
// Each ID may occupy 192 UTF-16 units, escaped up to six bytes each, once
// per member and again per partition. Include offsets and group metadata.
export const MAX_MSK_OBSERVATION_BYTES = 512 * 1024;
export const mskRoles = ['main', 'a', 'b'] as const;
export const signals = ['metrics', 'logs', 'traces'] as const;

export const groupIds = (id: string, routes: readonly (typeof mskRoles)[number][]) =>
  routes.flatMap((route) =>
    signals.map((signal) => ({ group: id + '.' + route + '.' + signal, route, signal })),
  );
