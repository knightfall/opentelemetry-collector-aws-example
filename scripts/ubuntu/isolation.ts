import { randomUUID } from 'node:crypto';
import { readFileSync, unlinkSync } from 'node:fs';
import { requireProof } from './authority.js';
import type { HostRole } from './contract.js';
import {
  atomic,
  hash,
  run,
  runRoot,
  systemctl,
  trustedFile,
  writeState,
  readState,
} from './system.js';
import { bootUnits, firewall } from './units.js';

const nft = '/usr/sbin/nft';
const baseline = runRoot + '/filter.json';
type Fence = 'intake' | 'marker' | 'forwarding';
const legal: Record<Fence, number[]> = {
  intake: [4317, 4318],
  marker: [14317],
  forwarding: [14318, 14319],
};
export function filterUpdate(changes: Partial<Record<Fence, number[]>>) {
  const lines: string[] = [];
  for (const [key, ports] of Object.entries(changes)) {
    const set = key as Fence;
    requireProof(
      Object.hasOwn(legal, set) &&
        new Set(ports).size === ports.length &&
        ports.every((port) => legal[set].includes(port)),
      'UNAPPROVED_EXCEPTION',
    );
    lines.push('flush set inet otel_guard ' + set);
    if (ports.length)
      lines.push(
        'add element inet otel_guard ' +
          set +
          ' { ' +
          ports.map((port) => port + ' timeout ' + (set === 'marker' ? 5 : 8) + 's').join(', ') +
          ' }',
      );
  }
  return lines.join('\n') + '\n';
}
export function filterDigest(raw: string) {
  const input = JSON.parse(raw) as { nftables: Array<Record<string, unknown>> };
  const policy = input.nftables.filter((item) => !item.metainfo);
  const sets = policy
    .filter((item) => item.set)
    .map((item) => {
      const set = item.set as { name: string; elem?: unknown };
      delete set.elem;
      return set.name;
    });
  requireProof(
    policy.some((item) => item.rule) && sets.sort().join(',') === 'forwarding,intake,marker',
    'FILTER_MISSING',
  );
  return hash(JSON.stringify(policy));
}

function observe() {
  return filterDigest(run(nft, ['-j', 'list', 'table', 'inet', 'otel_guard']));
}
export function assertIsolated() {
  const expected = readState<{ digest: string }>(baseline);
  requireProof(expected && expected.digest === observe(), 'FIREWALL_CHANGED');
}
export function allow(changes: Partial<Record<Fence, number[]>>) {
  if (Object.values(changes).some((ports) => ports.length > 0)) assertIsolated();
  // nft opens /dev/stdin for "-". Node's child stdin is a socketpair on
  // Linux and cannot be reopened. Use a root-only tmpfs input per transaction.
  const path = runRoot + '/' + randomUUID() + '.nft';
  atomic(path, filterUpdate(changes));
  try {
    run(nft, ['-f', path]);
  } finally {
    unlinkSync(path);
  }
}
export function isolate() {
  allow({ intake: [], marker: [], forwarding: [] });
}

// Run in an actual transient service in the candidate slice. Bind every
// reserved port on wildcard IPv4 and IPv6. Unrelated slices may bind none.
const probe = `import errno,socket,sys
with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as s:
    try:
        s.bind(("",1))
    except OSError as exc:
        if exc.errno not in (errno.EACCES,errno.EPERM):
            sys.exit(1)
    else:
        sys.exit(1)
for family in (socket.AF_INET,socket.AF_INET6):
    with socket.socket(family,socket.SOCK_STREAM) as s:
        s.bind(("",0))
        if s.getsockname()[1] in (14317,14318,14319,8889):
            sys.exit(1)
    for port in (14317,14318,14319,8889):
        with socket.socket(family,socket.SOCK_STREAM) as s:
            try:
                s.bind(("",port))
            except OSError as exc:
                if exc.errno not in (errno.EACCES,errno.EPERM) or str(port) in sys.argv[1:]:
                    sys.exit(1)
            else:
                if str(port) not in sys.argv[1:]:
                    sys.exit(1)
    for endpoint in (("169.254.169.254",80),("fd00:ec2::254",80)):
        af=socket.AF_INET6 if ":" in endpoint[0] else socket.AF_INET
        with socket.socket(af,socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex(endpoint)==0:
                sys.exit(1)
`;
export function probeIsolation(role: HostRole) {
  const threshold = Number(
    readFileSync('/proc/sys/net/ipv4/ip_unprivileged_port_start', 'utf8').trim(),
  );
  requireProof(
    Number.isInteger(threshold) && threshold > 1 && threshold <= 8889,
    'PRIVILEGED_PORT_RANGE',
  );
  const [low, high] = readFileSync('/proc/sys/net/ipv4/ip_local_port_range', 'utf8')
    .trim()
    .split(/\s+/)
    .map(Number);
  requireProof(
    low &&
      high &&
      Object.values(legal)
        .flat()
        .concat(8889)
        .every((p) => p < low || p > high),
    'EPHEMERAL_PORT_RANGE',
  );
  const slices: [string, number, number[]][] = [
    ['system.slice', 983, []],
    ['user.slice', 983, []],
    ['machine.slice', 983, []],
    ['otelisolationprobe.slice', 983, []],
    ['otelforwarder.slice', 982, [14318, 14319, 8889]],
    ['otelcol.slice', 981, role === 'ebs-ingress' ? [14317] : []],
  ];
  for (const [slice, uid, ports] of slices) {
    try {
      run(
        '/usr/bin/systemd-run',
        [
          '--wait',
          '--collect',
          '--quiet',
          '--slice=' + slice,
          '--uid=' + uid,
          '--gid=' + uid,
          '--property=NoNewPrivileges=yes',
          '--',
          '/usr/bin/python3',
          '-I',
          '-c',
          probe,
          ...ports.map(String),
        ],
        { timeout: 20000 },
      );
    } catch {
      throw new Error('PORT_POLICY_' + slice);
    }
  }
}
export function initializeIsolation(role: HostRole, monitor?: () => void) {
  requireProof(
    systemctl('is-active', 'otel-isolate.service') === 'active' &&
      trustedFile('/etc/otel-control/firewall.nft').toString('utf8') === firewall,
    'UNVERIFIED_FIREWALL',
  );
  for (const [name, value] of Object.entries(bootUnits(role)))
    requireProof(
      trustedFile('/etc/systemd/system/' + name).toString('utf8') === value,
      'BOOT_POLICY',
    );
  run(nft, ['-f', '/etc/otel-control/firewall.nft']);
  writeState(baseline, { digest: observe() });
  assertIsolated();
  monitor?.();
  probeIsolation(role);
  assertIsolated();
}
