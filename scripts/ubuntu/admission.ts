import { X509Certificate } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { isIPv4 } from 'node:net';
import { connect, type DetailedPeerCertificate } from 'node:tls';
import { requireProof } from './authority.js';
import type { HostCloud } from './cloud.js';
import type { HostInspection, StartPermit } from './contract.js';
import { allow } from './isolation.js';
import {
  admissionPath,
  filesPath,
  probePath,
  readAdmission,
  type AdmissionReceipt,
  type Candidate,
} from './records.js';
import { atomic, bootId, node, now, readState, run, trustedFile, writeState } from './system.js';
import { event } from './telemetry.js';

async function checkListener(
  ip: string,
  fqdn: string,
  port: number,
  ca: Buffer,
  expected: X509Certificate,
) {
  const socket = connect({
    host: ip,
    port,
    servername: fqdn,
    ca,
    rejectUnauthorized: true,
    ALPNProtocols: port === 4317 ? ['h2'] : ['http/1.1'],
    minVersion: 'TLSv1.2',
  });
  socket.setTimeout(1500, () => socket.destroy(new Error('TLS_TIMEOUT')));
  try {
    await once(socket, 'secureConnect');
    let current: DetailedPeerCertificate | undefined = socket.getPeerCertificate(true);
    requireProof(
      socket.authorized &&
        current.fingerprint256 === expected.fingerprint256 &&
        (port !== 4317 || socket.alpnProtocol === 'h2'),
      'TLS_LISTENER',
    );
    const seen = new Set<string>();
    let expiry = Number.POSITIVE_INFINITY;
    while (current && !seen.has(current.fingerprint256)) {
      seen.add(current.fingerprint256);
      expiry = Math.min(expiry, Date.parse(current.valid_to));
      current = current.issuerCertificate;
    }
    const days = (expiry - Date.now()) / 86400000;
    requireProof(Number.isFinite(days) && days > 0 && seen.size > 0, 'TLS_EXPIRED');
    return days;
  } finally {
    socket.destroy();
  }
}

export async function certificateDays(cloud: HostCloud, item: Candidate) {
  const dir = filesPath(item, false);
  const fqdn = cloud.host.policy.listenerFqdn;
  requireProof(fqdn, 'LISTENER_NAME');
  const ca = trustedFile(dir + '/trust.pem');
  const leaf = new X509Certificate(trustedFile(dir + '/tls.crt'));
  const days = await Promise.all(
    [4317, 4318].map((port) => checkListener(cloud.host.privateIp, fqdn, port, ca, leaf)),
  );
  return Math.min(...days);
}

type Probe = NonNullable<HostInspection['probe']> & { startId: string; invocationId: string };
export function probeFor(startId: string, invocationId: string) {
  const saved = readState<Probe>(probePath);
  if (!saved || saved.startId !== startId || saved.invocationId !== invocationId) return;
  return { status: saved.status, probeId: saved.probeId, schemaDigest: saved.schemaDigest };
}

export function submitProbe(permit: StartPermit, invocationId: string) {
  const { probeId, schemaDigest, startId } = permit;
  requireProof(
    permit.state === 'STARTING' &&
      permit.expiresAt > now() &&
      probeId &&
      schemaDigest &&
      /^[a-f0-9]{32}$/.test(probeId) &&
      !probeFor(startId, invocationId),
    'PROBE_SCOPE',
  );
  const result: Probe = { probeId, schemaDigest, startId, invocationId, status: 'SUBMITTING' };
  // Persist before the first send so a power loss or a lost ACK cannot silently retry.
  writeState(probePath, result);
  allow({ marker: [14317] });
  try {
    run(
      '/usr/bin/setpriv',
      [
        '--reuid=984',
        '--regid=984',
        '--clear-groups',
        '--no-new-privs',
        '--bounding-set=-all',
        '--',
        node,
        '/opt/otel/host/runtime.cjs',
        'marker',
        probeId,
      ],
      { timeout: 6000 },
    );
    writeState(probePath, { ...result, status: 'SUBMITTED' });
    event('PROBE');
  } catch (error) {
    writeState(probePath, { ...result, status: 'FAILED' });
    throw error;
  } finally {
    allow({ marker: [] });
  }
}

export function admission(ip: string, allowed: boolean, startId = '', invocationId = '', days = 0) {
  const receipt: AdmissionReceipt = {
    bootId: bootId(),
    instanceIp: ip,
    admitted: allowed,
    startId,
    invocationId,
    certificateDaysRemaining: days,
    expiresAt: allowed ? now() + 5 : 0,
  };
  allow({ intake: allowed ? [4317, 4318] : [] });
  atomic(admissionPath, JSON.stringify(receipt), 0o644);
}
export function validReceipt(
  receipt: AdmissionReceipt | undefined,
  boot: string,
  ip: string,
  time: number,
) {
  return !!(
    receipt &&
    receipt.admitted &&
    receipt.bootId === boot &&
    receipt.instanceIp === ip &&
    receipt.startId &&
    /^[a-f0-9]{32}$/.test(receipt.invocationId) &&
    receipt.expiresAt > time &&
    receipt.expiresAt <= time + 5 &&
    receipt.certificateDaysRemaining > 0
  );
}

export async function readiness() {
  const identity = readAdmission();
  const boot = bootId();
  requireProof(
    identity?.bootId === boot &&
      isIPv4(identity.instanceIp) &&
      !identity.instanceIp.startsWith('127.'),
    'READINESS_ADDRESS',
  );
  const ip = identity.instanceIp;
  const server = createServer(
    { maxHeaderSize: 4096, requestTimeout: 3000, headersTimeout: 3000 },
    (req, res) => {
      let ready = false;
      if (req.method === 'GET' && req.url === '/readyz') {
        try {
          ready = validReceipt(readAdmission(), boot, ip, now());
        } catch {
          /* deny on missing proof */
        }
      }
      res.writeHead(ready ? 200 : 503, {
        'Content-Type': 'text/plain',
        'Cache-Control': 'no-store',
        Connection: 'close',
      });
      res.end(ready ? 'ready\n' : 'unavailable\n');
    },
  );
  server.maxConnections = 128;
  server.listen(13134, ip);
  await once(server, 'listening');
}
