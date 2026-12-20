import { requireProof } from './authority.js';
import { show, walPath } from './system.js';

export function serviceArguments(executable: string, job: string, output: string, input?: string) {
  const properties = [
    'Type=oneshot',
    'RemainAfterExit=yes',
    'User=otelcol',
    'Group=otelcol',
    'Restart=no',
    // A transient systemd-run property passes through parse_sec(), where
    // zero is immediate expiry. A slow read must stay attached for review.
    'TimeoutStartSec=infinity',
    'UMask=0077',
    'NoNewPrivileges=yes',
    'ProtectSystem=strict',
    'PrivateNetwork=yes',
    'IPAddressDeny=any',
    'PrivateTmp=yes',
    'PrivateDevices=yes',
    'ProtectHome=yes',
    'CapabilityBoundingSet=',
    'RestrictAddressFamilies=AF_UNIX',
    ...(input
      ? ['ReadWritePaths=' + walPath, 'StandardInput=file:' + input]
      : ['ReadOnlyPaths=' + walPath]),
    'LimitCORE=0',
    'StandardError=null',
    'StandardOutput=file:' + output,
    'InaccessiblePaths=/run/otel-control -/run/otelcol -/run/otel-forwarder',
  ];
  return [
    '--no-block',
    '--unit=' + job,
    ...properties.map((p) => '--property=' + p),
    '--',
    executable,
  ];
}

export function serviceExited(job: string) {
  const info = show(
    job,
    'ActiveState',
    'SubState',
    'Result',
    'ExecMainCode',
    'ExecMainStatus',
    'MainPID',
    'ControlPID',
    'InvocationID',
    'LoadState',
  );
  requireProof(info.LoadState === 'loaded' && info.InvocationID, 'MISSING_READER');
  if (info.ActiveState === 'activating') return false;
  requireProof(
    info.ActiveState === 'active' &&
      info.SubState === 'exited' &&
      info.Result === 'success' &&
      info.ExecMainCode === '1' &&
      info.ExecMainStatus === '0' &&
      info.MainPID === '0' &&
      info.ControlPID === '0',
    'READER_EXIT',
  );
  return true;
}
