import { requireProof } from './authority.js';
import type { HostRole, Unit } from './contract.js';
import { control, mountUnit, node, walPath } from './system.js';

export const roleServices: Record<HostRole, string[]> = {
  'ebs-ingress': ['otel-admission.service', 'otel-journal.service'],
  'msk-ingress': [
    'otel-admission.service',
    'otel-credential-broker.service',
    'otel-observe-sender.service',
  ],
  'msk-egress': [
    'otel-credential-broker.service',
    'otel-observe-sender.service',
    'otel-disposition-client.service',
    'otel-monitor.service',
  ],
  'wal-replay': ['otel-observe-sender.service', 'otel-journal.service', 'otel-monitor.service'],
};

export const firewall = `destroy table inet otel_guard
table inet otel_guard {
  set intake { type inet_service; flags timeout; timeout 8s; }
  set marker { type inet_service; flags timeout; timeout 5s; }
  set forwarding { type inet_service; flags timeout; timeout 8s; }
  chain local_output {
    type filter hook output priority -50; policy accept;
    ip daddr 169.254.169.254 meta skuid != 0 reject
    ip6 daddr fd00:ec2::254 meta skuid != 0 reject
    oifname "lo" tcp dport { 14318, 14319 } meta skuid != 981 reject
    oifname "lo" tcp dport @forwarding accept
    oifname "lo" tcp dport { 14318, 14319 } reject
    oifname "lo" tcp dport @marker meta skuid 984 accept
    oifname "lo" tcp dport 14317 reject
    oifname "lo" tcp dport { 8888, 8889, 13133 } meta skuid != 0 reject
    oifname "lo" tcp dport { 4317, 4318 } meta skuid != 0 reject
  }
  chain local_input {
    type filter hook input priority -50; policy accept;
    iifname != "lo" tcp dport { 14317, 14318, 14319, 8888, 8889, 13133 } drop
    tcp dport 14320 drop
    iifname "lo" tcp dport { 4317, 4318 } accept
    tcp dport @intake accept
    tcp dport { 4317, 4318 } drop
  }
  chain routed {
    type filter hook forward priority -50; policy accept;
    ip daddr 169.254.169.254 drop
    ip6 daddr fd00:ec2::254 drop
  }
}
`;

const prepare = 'otel-prepare.service';
const isolate = 'otel-isolate.service';
const end = ['', '[Install]', 'WantedBy=multi-user.target', ''];
const hardening = [
  'NoNewPrivileges=yes',
  'ProtectSystem=strict',
  'ProtectHome=yes',
  'PrivateTmp=yes',
  'ProtectControlGroups=yes',
  'ProtectKernelModules=yes',
  'ProtectKernelTunables=yes',
  'RestrictNamespaces=yes',
  'RestrictRealtime=yes',
  'LockPersonality=yes',
  'LimitCORE=0',
  'CapabilityBoundingSet=',
  'AmbientCapabilities=',
  'SystemCallFilter=~@mount @reboot @swap bpf ptrace pidfd_getfd',
  'RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK',
];
const dataDefaults = [
  'Restart=no',
  'KillSignal=SIGTERM',
  'TimeoutStopSec=90s',
  'SendSIGKILL=no',
  'TimeoutStartSec=110s',
  'UMask=0077',
  'StandardOutput=null',
  'StandardError=null',
  ...hardening,
];
const denied = ['SocketBindDeny=tcp:14318-14319', 'SocketBindDeny=tcp:8889'];
const markerDeny = 'SocketBindDeny=tcp:14317';
// Noble 255.4 needs a nonempty companion allow list. This one entry
// never intersects protected TCP. The installer rejects other slice
// policies, and the boot probe verifies that UDP 1 remains privileged.
const lowPort = 'SocketBindAllow=ipv4:udp:1';
const conf = (...lines: string[]) => [...lines, ''].join('\n');

export function bootUnits(role: HostRole): Record<string, string> {
  const files: Record<string, string> = {
    'otelcol.slice': conf('[Slice]', ...denied, ...(role === 'ebs-ingress' ? [] : [markerDeny])),
    'otelforwarder.slice': conf('[Slice]', markerDeny),
    // Cover later-created workload slices too. Reset only the root and dedicated slices.
    'slice.d/91-otel.conf': conf('[Slice]', lowPort, ...denied, markerDeny),
    '-.slice.d/99-otel.conf': conf('[Slice]', 'SocketBindAllow=', 'SocketBindDeny='),
    'otelforwarder.slice.d/99-otel.conf': conf('[Slice]', 'SocketBindDeny=', markerDeny),
    'otelcol.slice.d/99-otel.conf': conf(
      '[Slice]',
      'SocketBindDeny=',
      ...denied,
      ...(role === 'ebs-ingress' ? [] : [markerDeny]),
    ),
    [isolate]: conf(
      '[Unit]',
      'DefaultDependencies=no',
      'After=local-fs.target nftables.service',
      'Before=network-pre.target shutdown.target',
      'Conflicts=shutdown.target',
      '[Service]',
      'Type=oneshot',
      'RemainAfterExit=yes',
      'ExecStart=/usr/sbin/nft -f /etc/otel-control/firewall.nft',
      '[Install]',
      'WantedBy=sysinit.target',
    ),
    [prepare]: conf(
      '[Unit]',
      'Requires=' + isolate,
      'Wants=network-online.target',
      'After=' + isolate + ' network-online.target snap.amazon-ssm-agent.amazon-ssm-agent.service',
      '[Service]',
      'Type=oneshot',
      'TimeoutStartSec=600s',
      'RemainAfterExit=yes',
      'UMask=0077',
      'LimitCORE=0',
      'ExecStart=' + control + ' prepare',
      ...end,
    ),
  };
  if (role !== 'wal-replay')
    files['otel-launch.service'] = conf(
      '[Unit]',
      'Requisite=' + prepare,
      'After=' + prepare,
      '[Service]',
      'Type=oneshot',
      'TimeoutStartSec=600s',
      'ExecStart=' + control + ' launch',
      ...end,
    );
  for (const name of roleServices[role]) {
    const verb = name.slice('otel-'.length, -'.service'.length);
    files[name] = conf(
      '[Unit]',
      'Requisite=' + prepare,
      'After=' + prepare,
      'Before=otelcol.service',
      '[Service]',
      'Type=notify',
      'NotifyAccess=main',
      'TimeoutStartSec=30s',
      'Restart=no',
      'UMask=0077',
      'LimitCORE=0',
      'ProtectHome=yes',
      'PrivateTmp=yes',
      'ExecStart=' + control + ' ' + verb,
    );
  }
  if (role.endsWith('ingress'))
    files['otel-readiness.service'] = conf(
      '[Unit]',
      'Requisite=' + prepare,
      'After=' + prepare,
      '[Service]',
      'User=otel-readiness',
      'Group=otel-readiness',
      'Restart=no',
      ...hardening,
      'ExecStart=' + node + ' /opt/otel/host/runtime.cjs readiness',
      ...end,
    );
  return files;
}

export function dataUnits(role: HostRole, revision: string, unit: Unit): Record<string, string> {
  requireProof(/^r[0-9]{4,32}$/.test(revision), 'REVISION');
  const prefix = '/opt/otel/releases/' + revision + '/';
  if (unit === 'forwarder') {
    requireProof(role !== 'msk-ingress', 'FORWARDER_NOT_ALLOWED');
    return {
      'otel-forwarder.service': conf(
        '[Unit]',
        'Requisite=' + prepare,
        'After=' + prepare,
        '[Service]',
        'Type=notify',
        'NotifyAccess=main',
        'Slice=otelforwarder.slice',
        'User=otel-forwarder',
        'Group=otel-forwarder',
        ...dataDefaults,
        'ExecStartPre=+' + control + ' consume-start forwarder',
        'ExecStart=' +
          node +
          ' ' +
          prefix +
          'forwarder.mjs /run/otel-forwarder/' +
          revision +
          '/routes.json',
      ),
    };
  }
  const config = '/run/otelcol/' + revision + '/';
  const bin = prefix + 'otelcol-contrib';
  const arg = ' --config=' + config + 'collector.yaml';
  const pre = [
    'ExecStartPre=' + bin + ' validate' + arg,
    'ExecStartPre=+' + control + ' consume-start collector',
  ];
  const services = roleServices[role].join(' ');
  const files: Record<string, string> = {
    'otelcol.service': conf(
      '[Unit]',
      'Requisite=' + prepare,
      'After=network-online.target ' + prepare + ' otel-forwarder.service',
      'StartLimitIntervalSec=300',
      'StartLimitBurst=3',
      '[Service]',
      'Type=simple',
      'Slice=otelcol.slice',
      'User=otelcol',
      'Group=otelcol',
      'EnvironmentFile=' + config + 'collector.env',
      ...pre,
      'ExecStart=' + bin + arg,
      ...dataDefaults,
    ),
    'otelcol.service.d/role.conf': conf('[Unit]', 'BindsTo=' + services, 'After=' + services),
  };
  if (role === 'ebs-ingress' || role === 'wal-replay') {
    files['otelcol.service.d/wal.conf'] = conf(
      '[Unit]',
      'Requisite=' + mountUnit,
      'After=' + mountUnit,
      'AssertPathIsMountPoint=' + walPath,
      '[Service]',
      'ExecStartPre=',
      'ExecStartPre=' + prefix + 'otel-check-wal',
      ...pre,
      'ReadWritePaths=' + walPath,
    );
  }
  return files;
}
